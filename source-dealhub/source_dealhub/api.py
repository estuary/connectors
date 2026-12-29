import asyncio
import math
import re
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from logging import Logger
from typing import Literal
from urllib.parse import quote as url_quote

import aiohttp
from estuary_cdk.flow import ValidationError
from estuary_cdk.http import Headers, HTTPError, HTTPSession, RateLimiter
from pydantic import ValidationError as PydanticValidationError

from .models import (
    ErrorResponse,
    LineItem,
    PageInfo,
    Product,
    ProductsPage,
    Quote,
    QuoteDetails,
    QuoteLineItemsResponse,
    QuoteListItem,
    QuotesPage,
    User,
    UsersResponse,
    Version,
    VersionsResponse,
)

QUOTES_PATH = "/api/v2/quotes"
USERS_PATH = "/api/v1/users"
VERSIONS_PATH = "/api/v1/versions"

QUOTES_PAGE_SIZE = 50
PRODUCTS_PAGE_SIZE = 1000
# DealHub rejects offsets above this, so at most 10,050 quotes can be listed.
MAX_QUOTES_OFFSET = 10_000
# Reading one quote's details makes DealHub call the customer's CRM about ten
# times. Faster reads used up a customer's CRM request limit and made their own
# quote syncs fail, so DealHub asked for one read every two seconds and none in
# parallel (Dec 2026).
DETAILS_INTERVAL_SECONDS = 2.0

# Quote parts requested from the details endpoint. `info` (creation, sent and
# won dates) and `all` are left out: DealHub answered both with a 400 and
# errorCode 10 for every quote we tested. Line items have their own stream.
QUOTE_FEATURES = ["summary", "approvals", "answers", "deal_room_info"]
LINE_ITEMS_FEATURE = "line_items"
# Seen live from the v2 quote detail endpoint (Dec 2026) for some quotes,
# drafts among them. Its message is only "Something went wrong. Try again or
# contact DealHub support.", so it can also be a temporary failure (see
# _read_each).
DETAILS_UNAVAILABLE_ERROR_CODE = 10
REFUSED_REREAD_DELAY_SECONDS = 300
# Without this, a request DealHub never answers holds up both quote snapshots for
# aiohttp's five minutes, and the CDK sends it up to 16 times.
DETAILS_TIMEOUT = aiohttp.ClientTimeout(total=60)
# A failed snapshot starts over, which can cost hours of paced reads. So a quote
# that gets server or connection errors for this long is set aside and read again
# at the end. This many quotes set aside, after about an hour of errors, are an
# outage and fail the snapshot.
SERVER_ERROR_PATIENCE_SECONDS = 300
SERVER_ERROR_MAX_BACKOFF_SECONDS = 60
MAX_QUOTES_SET_ASIDE = 12
# A quote that has failed this many syncs in a row, while DealHub answered for
# others, no longer fails the next one. Otherwise one broken quote would block both
# quote snapshots for good.
MAX_FAILED_SYNCS_PER_QUOTE = 3
# A quote DealHub returns within this time means that it was almost surely up when
# the read just before failed.
QUICK_ANSWER_SECONDS = 10
# The detail endpoint's plain-text 400 body for a quote that no longer exists.
QUOTE_NOT_FOUND = re.compile(r"Entity \(ID = [^)]*\) not found\.")
# Below this many quotes, refusals for all of them are more likely a few
# refused drafts than a token problem, so they don't fail the snapshot.
MIN_QUOTES_TO_FAIL_ON_REFUSAL = 10
# How many more quotes than in the last good snapshot DealHub may refuse before the
# snapshot fails: this many, or this share of the list if that is more. DealHub
# refuses some new drafts for good, so the number grows a little by itself.
REFUSED_ALLOWANCE = 5
REFUSED_ALLOWANCE_SHARE = 0.05
# A backfill alone clears the checkpointed row count, so nothing would delete the
# rows already in the collection.
ACCEPT_BY_RESET = "backfill this binding with a dataflow reset to accept it."


class DetailsPacer:
    """Lets one quote detail request through at a time, each starting at least
    DETAILS_INTERVAL_SECONDS after the last. quotes and line_items share one,
    because the limit is on the whole DealHub account."""

    def __init__(self) -> None:
        # Waiters are served in order, so two snapshots take turns.
        self._lock = asyncio.Lock()
        self._next_start = 0.0
        # One entry for each snapshot that is reading quotes right now.
        self.snapshots: set[object] = set()

    @contextmanager
    def snapshot(self) -> Generator[None]:
        entry = object()
        self.snapshots.add(entry)
        try:
            yield
        finally:
            self.snapshots.remove(entry)

    async def __aenter__(self) -> None:
        await self._lock.acquire()
        try:
            await asyncio.sleep(max(0.0, self._next_start - time.monotonic()))
        except BaseException:
            self._lock.release()
            raise
        self._next_start = time.monotonic() + DETAILS_INTERVAL_SECONDS

    async def __aexit__(self, *_: object) -> None:
        self._lock.release()


@dataclass
class RefusedQuotes:
    """How many quotes DealHub refused, to tell the ones it always refuses from a
    temporary failure. A draft it answers with "needs an upgrade" isn't refused."""

    # None before the first good snapshot, and in state from before this was saved.
    last_good: int | None = None
    # How many quotes were listed, then and now.
    last_listed: int = 0
    listed: int = 0
    # Those the list doesn't mark as needing an upgrade, then and now.
    last_unexplained: int | None = None
    unexplained: int = 0
    now: int = 0


class DealHubRateLimiter(RateLimiter):
    """The CDK retries a 429 inside http.request, where DetailsPacer can't space
    it, after a delay that is close to zero until 429s add up. This keeps those
    retries at least DETAILS_INTERVAL_SECONDS apart too."""

    def update(self, log: Logger, cur_delay: float, failed: bool) -> None:
        super().update(log, cur_delay, failed)
        if failed:
            self.delay = max(self.delay, DETAILS_INTERVAL_SECONDS)


async def validate_credentials(log: Logger, http: HTTPSession, base_url: str) -> None:
    try:
        await http.request(
            log, base_url + QUOTES_PATH, params={"limit": 1, "offset": 0}
        )
    except HTTPError as err:
        if err.code in (401, 403):
            msg = f"Invalid DealHub API token. Ask a DealHub CPQ administrator to generate a new one.\n\n{err.message}"
        else:
            msg = f"Encountered error validating credentials.\n\n{err.message}"
        raise ValidationError([msg]) from err


async def snapshot_quotes(
    http: HTTPSession,
    base_url: str,
    log: Logger,
    *,
    had_rows: bool = False,
    refused: RefusedQuotes | None = None,
    failing: dict[str, int] | None = None,
    pacer: DetailsPacer | None = None,
) -> AsyncGenerator[Quote, None]:
    """Every quote, each with its details where DealHub returns them.

    `had_rows` says whether the last snapshot had any (see _list_quotes), and
    `refused` how many quotes it was refused. `failing` is updated (see _read_each).
    Without a shared `pacer`, only this snapshot's own requests are paced."""
    refused = refused or RefusedQuotes()
    pacer = pacer or DetailsPacer()
    items = await _list_quotes(http, base_url, log, had_rows)
    failing = failing if failing is not None else {}
    not_returned: list[str] = []
    quotes_not_gone = refused_quotes = unexplained = gone = 0
    async for item, result in _read_each(
        items,
        lambda item: _fetch_quote_details(log, http, base_url, item, pacer),
        failing,
    ):
        if result == "gone":
            gone += 1
            continue
        quotes_not_gone += 1
        if result == "refused" or result == "failing":
            if result == "failing":
                not_returned.append(item.dealhub_quote_id)
            else:
                refused.now += 1
                unexplained += not _needs_upgrade(item)
                refused_quotes += 1
            yield Quote.model_validate(
                {**item.model_dump(), "details_available": False}
            )
            continue
        refused_quotes += not result.details_available
        yield result

    _log_gone(log, gone)
    _check_quote_snapshot_outcome(
        len(items), gone, unexplained, refused, had_rows, "details"
    )
    if refused_quotes:
        log.warning(
            "DealHub refused the details request for some quotes; they were captured with list fields only.",
            {"quotes_without_details": refused_quotes, "quotes": quotes_not_gone},
        )
    _warn_not_returned(log, not_returned, failing, "captured with list fields only")


async def snapshot_line_items(
    http: HTTPSession,
    base_url: str,
    log: Logger,
    *,
    had_rows: bool = False,
    refused: RefusedQuotes | None = None,
    failing: dict[str, int] | None = None,
    pacer: DetailsPacer | None = None,
) -> AsyncGenerator[LineItem, None]:
    """One document per product line on every quote, tagged with its quote.

    `had_rows` says whether the last snapshot had any (see _list_quotes), and
    `refused` how many quotes it was refused. `failing` is updated (see _read_each).
    Without a shared `pacer`, only this snapshot's own requests are paced."""
    refused = refused or RefusedQuotes()
    pacer = pacer or DetailsPacer()
    items = await _list_quotes(http, base_url, log, had_rows)
    failing = failing if failing is not None else {}
    not_returned: list[str] = []
    quotes_not_gone = refused_quotes = unexplained = gone = lines = 0
    async for item, result in _read_each(
        items,
        lambda item: _fetch_line_items(log, http, base_url, item, pacer),
        failing,
    ):
        if result == "gone":
            gone += 1
            continue
        quotes_not_gone += 1
        if result == "failing":
            not_returned.append(item.dealhub_quote_id)
            continue
        if result == "refused" or result == "needs_upgrade":
            refused_quotes += 1
            if result == "refused":
                refused.now += 1
                unexplained += not _needs_upgrade(item)
            continue
        for line_item in result:
            lines += 1
            yield line_item

    _log_gone(log, gone)
    _check_quote_snapshot_outcome(
        len(items), gone, unexplained, refused, had_rows, "line items"
    )
    if had_rows and (refused_quotes or not_returned) and not lines:
        # A few refusals pass the check above, but those quotes may be the only
        # ones with line items. The same goes for quotes that now need an upgrade,
        # or whose requests keep failing. For those a reset is no way out: it would
        # delete the stored rows and clear the counts.
        advice = (
            f"DealHub keeps failing to return these quotes, so send their IDs to "
            f"DealHub support: {', '.join(not_returned)}."
            if not_returned
            else f"If that is right, {ACCEPT_BY_RESET}"
        )
        raise RuntimeError(
            f"DealHub gave no line items for {refused_quotes + len(not_returned)} quotes it "
            "refused, marked as needing an upgrade or kept failing to return, and the "
            f"others have none, but the last snapshot had rows. {advice}"
        )
    if refused_quotes:
        log.warning(
            "DealHub refused the line items request for some quotes; their line items are missing.",
            {"quotes_without_line_items": refused_quotes, "quotes": quotes_not_gone},
        )
    _warn_not_returned(log, not_returned, failing, "captured without line items")


async def snapshot_users(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[User, None]:
    response = UsersResponse.model_validate_json(
        await http.request(log, base_url + USERS_PATH)
    )
    for user in response.users:
        yield user


async def snapshot_versions(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[Version, None]:
    for version in await _fetch_versions(log, http, base_url):
        yield version


async def snapshot_products(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[Product, None]:
    """Products of the ACTIVE price-book versions, each tagged with its version."""
    for version in await _fetch_versions(log, http, base_url):
        if version.status != "ACTIVE":
            continue

        url = f"{base_url}/api/v1/version/{url_quote(str(version.version_id), safe='')}/products"
        offset = 0
        while True:
            page = ProductsPage.model_validate_json(
                await http.request(
                    log, url, params={"offset": offset, "limit": PRODUCTS_PAGE_SIZE}
                )
            )
            for product in page.products:
                product.version_id = version.version_id
                yield product

            offset = _next_offset(page.info, offset, len(page.products))
            if offset is None:
                break


async def _fetch_versions(
    log: Logger, http: HTTPSession, base_url: str
) -> list[Version]:
    response = VersionsResponse.model_validate_json(
        await http.request(log, base_url + VERSIONS_PATH)
    )
    return response.versions


async def _list_quotes(
    http: HTTPSession, base_url: str, log: Logger, had_rows: bool
) -> list[QuoteListItem]:
    """Every quote's list row, without its details.

    The whole list is read before any details, so the offset walk is short
    and the 10,050-quote cap fails before thousands of detail requests. A
    quote created or deleted during the walk shifts later pages: a quote seen
    twice is kept once, and one skipped is picked up by the next snapshot.
    The list is read without `feature`: one quote whose details DealHub
    refuses makes a whole featured page fail.

    An empty list is only accepted when the last snapshot had no rows either.
    Otherwise it would delete every stored row on the word of one response.
    """
    quotes: dict[str, QuoteListItem] = {}
    offset = 0
    while True:
        page = QuotesPage.model_validate_json(
            await http.request(
                log,
                base_url + QUOTES_PATH,
                params={"limit": QUOTES_PAGE_SIZE, "offset": offset},
            )
        )
        for item in page.quotes:
            quotes.setdefault(item.dealhub_quote_id, item)

        offset = _next_offset(page.info, offset, len(page.quotes))
        if offset is None:
            break
        if offset > MAX_QUOTES_OFFSET:
            # A shorter snapshot would delete the rows past its new end. Fail here
            # before either stream can commit an incomplete list.
            raise RuntimeError(
                "DealHub can list at most 10,050 quotes, and this account has more. "
                "The quotes snapshot can't be completed."
            )

    if had_rows and not quotes:
        raise RuntimeError(
            "DealHub returned an empty quote list, but the last snapshot had rows. "
            "Check the API token's permissions with a DealHub CPQ administrator. "
            f"If every quote really was deleted, {ACCEPT_BY_RESET}"
        )

    return list(quotes.values())


def _needs_upgrade(item: QuoteListItem) -> bool:
    return (item.model_extra or {}).get("quote_upgrade_required") is True


async def _read_each[T](
    items: list[QuoteListItem],
    fetch: Callable[[QuoteListItem], Awaitable[T | Literal["refused", "gone"]]],
    failing: dict[str, int],
) -> AsyncGenerator[
    tuple[QuoteListItem, T | Literal["refused", "gone", "failing"]], None
]:
    """Fetch every quote, then the refused ones once more, each at least
    REFUSED_REREAD_DELAY_SECONDS after its refusal. A quote refused twice loses
    its stored details and line items, so a short DealHub outage gets time to
    pass first. They come last, so the ones DealHub always refuses mostly keep
    their row IDs from one snapshot to the next.

    A quote whose request keeps failing is read again at the end too. If it fails
    then as well, so does the snapshot: a server error doesn't say that the quote's
    details are gone. Many such quotes are an outage and fail it early.

    `failing` holds how many syncs in a row each quote has failed that way, and is
    updated here. After MAX_FAILED_SYNCS_PER_QUOTE, the quote is "failing" instead
    of failing the snapshot. It is still read each time, so it recovers by itself.
    A failure only counts if DealHub returns another quote right after it (see
    _read_again), so an outage of every quote never adds to the counts or uses them."""
    listed = {item.dealhub_quote_id for item in items}
    for quote_id in failing.keys() - listed:
        del failing[quote_id]

    # Each quote to read again, when it was last read, and whether it was refused.
    reread: list[tuple[QuoteListItem, float, bool]] = []
    set_aside = 0
    # The last quote DealHub returned with its details or line items.
    answered: QuoteListItem | None = None
    for item in items:
        if failing.get(item.dealhub_quote_id, 0) >= MAX_FAILED_SYNCS_PER_QUOTE:
            # Read it only at the end, since each failure takes at least five
            # minutes. It isn't new, so it doesn't point at an outage either.
            reread.append((item, -math.inf, False))
            continue
        try:
            result = await fetch(item)
        except QuoteRequestFailed:
            set_aside += 1
            if set_aside == MAX_QUOTES_SET_ASIDE:
                raise
            reread.append((item, time.monotonic(), False))
            continue
        if result == "refused":
            reread.append((item, time.monotonic(), True))
            continue
        failing.pop(item.dealhub_quote_id, None)
        if _has_details(result):
            answered = item
        yield item, result

    newly_failing: dict[str, int] = {}
    last_error: QuoteRequestFailed | None = None
    # Grows while it is read: a first refusal here gets its second read too.
    for item, read_at, was_refused in reread:
        quote_id = item.dealhub_quote_id
        reread_at = read_at + REFUSED_REREAD_DELAY_SECONDS
        await asyncio.sleep(max(0.0, reread_at - time.monotonic()))
        result = await _read_again(item, fetch, answered)
        if isinstance(result, QuoteRequestFailed):
            failing[quote_id] = failing.get(quote_id, 0) + 1
            if failing[quote_id] > MAX_FAILED_SYNCS_PER_QUOTE:
                yield item, "failing"
            else:
                # Fail only after the other quotes to read again, so that several
                # broken ones are counted in the same sync.
                newly_failing[quote_id] = failing[quote_id]
                last_error = result
            continue
        if result == "refused" and not was_refused:
            reread.append((item, time.monotonic(), True))
            continue
        failing.pop(quote_id, None)
        if _has_details(result):
            answered = item
        yield item, result

    if last_error:
        raise QuoteRequestFailed(
            "DealHub kept failing for some quotes while it answered for others. Failed "
            f"syncs in a row by quote ID: {newly_failing}. After "
            f"{MAX_FAILED_SYNCS_PER_QUOTE}, the next sync no longer fails for such a "
            f"quote. {last_error}"
        ) from last_error


async def _read_again[T](
    item: QuoteListItem,
    fetch: Callable[[QuoteListItem], Awaitable[T | Literal["refused", "gone"]]],
    answered: QuoteListItem | None,
) -> T | Literal["refused", "gone"] | QuoteRequestFailed:
    """Read a quote again. If that fails, read `answered`, which DealHub returned
    earlier in this snapshot. Returns the error if DealHub still returns that one,
    so only this quote is broken, and raises it if not, since that is an outage."""
    read_twice = False
    while True:
        try:
            return await fetch(item)
        except QuoteRequestFailed as err:
            error = err
        asked_at = time.monotonic()
        try:
            up = answered is not None and _has_details(await fetch(answered))
        except QuoteRequestFailed:
            up = False
        if not up:
            other = (
                "DealHub returned no quote's details or line items in this sync"
                if answered is None
                else "DealHub didn't return another quote either"
            )
            raise QuoteRequestFailed(
                f"{error} {other}, so this looks like an outage."
            ) from error
        if read_twice or time.monotonic() - asked_at <= QUICK_ANSWER_SECONDS:
            return error
        # That read was slow or needed retries, so an outage may have ended during
        # it. Give the quote another chance.
        read_twice = True


def _has_details(result: object) -> bool:
    """Whether DealHub returned a quote's details or line items. A refusal or a
    draft that needs an upgrade doesn't show that it could."""
    if isinstance(result, Quote):
        return result.details_available
    return isinstance(result, list)


class QuoteRequestFailed(Exception):
    """A quote's detail request got only server or connection errors for
    SERVER_ERROR_PATIENCE_SECONDS."""


def _never_retry(status: int, headers: Headers, body: bytes, attempt: int) -> bool:
    return False


async def _request_quote_details(
    log: Logger,
    http: HTTPSession,
    base_url: str,
    item: QuoteListItem,
    features: str | list[str],
    pacer: DetailsPacer,
) -> bytes:
    """The quote's detail response, or QuoteRequestFailed. The CDK would retry server
    errors forever while holding the pacer, and gives up on connection errors after
    up to 16 quick attempts, so both are retried here instead."""
    url = f"{base_url}/api/v2/quote/{url_quote(item.dealhub_quote_id, safe='')}"
    attempt = 1
    started: float | None = None
    while True:
        try:
            async with pacer:
                # Not before: the other snapshot can hold the pacer for minutes.
                started = started or time.monotonic()
                return await http.request(
                    log,
                    url,
                    # A list value is sent as a repeated `feature` parameter.
                    params={"feature": features},
                    should_retry=_never_retry,
                    timeout=DETAILS_TIMEOUT,
                )
        except (HTTPError, aiohttp.ClientError, OSError) as err:
            if isinstance(err, HTTPError) and err.code < 500:
                raise
            if (
                started is not None
                and time.monotonic() - started >= SERVER_ERROR_PATIENCE_SECONDS
            ):
                raise QuoteRequestFailed(
                    f"DealHub's detail requests for quote {item.dealhub_quote_id} kept "
                    "failing. If this quote fails in every sync, send its ID to DealHub "
                    f"support. Last error: {type(err).__name__} {err}."
                ) from err
            log.warning(
                "DealHub server or connection error for a quote (will retry)",
                {
                    "status_code": getattr(err, "code", None),
                    "error_type": type(err).__name__,
                    "attempt": attempt,
                },
            )
        await asyncio.sleep(min(2**attempt, SERVER_ERROR_MAX_BACKOFF_SECONDS))
        attempt += 1


async def _fetch_quote_details(
    log: Logger,
    http: HTTPSession,
    base_url: str,
    item: QuoteListItem,
    pacer: DetailsPacer,
) -> Quote | Literal["refused", "gone"]:
    """The quote with its details, "refused" when DealHub refuses them, or "gone"
    when it was deleted after the list was read."""
    try:
        body = await _request_quote_details(
            log, http, base_url, item, QUOTE_FEATURES, pacer
        )
    except HTTPError as err:
        if _is_quote_gone(err):
            return "gone"
        if _is_details_unavailable(err):
            return "refused"
        raise

    details = QuoteDetails.model_validate_json(body).model_dump()
    # A draft that needs an upgrade can get a 200 with none of the features in it.
    # Without the flag, that is an answer we don't know: don't call it details.
    details_missing = all(details.get(f) is None for f in QUOTE_FEATURES)
    if details_missing and details.get("quote_upgrade_required") is not True:
        return "refused"
    return Quote.model_validate(
        {**item.model_dump(), **details, "details_available": not details_missing}
    )


async def _fetch_line_items(
    log: Logger,
    http: HTTPSession,
    base_url: str,
    item: QuoteListItem,
    pacer: DetailsPacer,
) -> list[LineItem] | Literal["refused", "needs_upgrade", "gone"]:
    """The quote's line items, "refused" when DealHub refuses its details,
    "needs_upgrade" when it leaves them out for that reason, or "gone" when it
    was deleted after the list was read."""
    try:
        body = await _request_quote_details(
            log, http, base_url, item, LINE_ITEMS_FEATURE, pacer
        )
    except HTTPError as err:
        if _is_quote_gone(err):
            return "gone"
        if _is_details_unavailable(err):
            return "refused"
        raise

    response = QuoteLineItemsResponse.model_validate_json(body)
    if not response.line_items and response.quote_upgrade_required:
        # Seen live (Dec 2026) for drafts DealHub marks as needing an upgrade: a
        # 200 with only the quote's ID, status and upgrade flag. Without the flag
        # it is an answer we don't know, and reading it as "no line items" would
        # delete the quote's stored rows.
        return "needs_upgrade"
    if response.line_items is None:
        raise RuntimeError(
            f"DealHub returned no line_items field for quote {item.dealhub_quote_id}."
        )
    for line_item in response.line_items:
        line_item.dealhub_quote_id = item.dealhub_quote_id
    return response.line_items


def _next_offset(info: PageInfo, offset: int, rows: int) -> int | None:
    """The next page's offset, or None after the last page."""
    if not info.more_results_matching_the_request:
        return None
    if rows == 0:
        # Asking again would return the same page forever.
        raise RuntimeError(
            f"DealHub reported more results after offset {offset}, but the page "
            "had no rows, so paging can't advance."
        )
    # Advance by the rows that arrived, not the limit: if DealHub ever sends a
    # short page with more to come, no rows are skipped.
    return offset + rows


def _check_quote_snapshot_outcome(
    listed: int,
    gone: int,
    unexplained: int,
    refused: RefusedQuotes,
    had_rows: bool,
    what: str,
) -> None:
    """Fail before the CDK commits a snapshot that would wrongly replace or
    delete stored rows.

    `unexplained` refusals are those of quotes the list doesn't mark as needing an
    upgrade. If no listed quote could be read, and that isn't only because of
    upgrades, that points at the token, plan or host, not at single quotes. A small
    account may only hold refused drafts, so below MIN_QUOTES_TO_FAIL_ON_REFUSAL
    quotes refusals alone don't fail it. "Not found" for every listed quote always
    does: the list was just read, so the quotes can't all be gone.

    Clearly more refusals than in the last good snapshot look like a temporary
    failure, and so do unexplained refusals for most quotes when it had fewer.
    Growth of the list is allowed on top, since a new quote has nothing stored to
    lose. A dataflow reset clears both the counts and the rows, so it is a way to
    accept the refusals.

    Only counts are compared, so refusals of other quotes than last time go
    unnoticed if as many of the earlier ones were deleted."""
    refused.listed = listed
    refused.unexplained = unexplained
    small = listed < MIN_QUOTES_TO_FAIL_ON_REFUSAL
    message = (
        f"DealHub refused or could not find the {what} for "
        f"{refused.now + gone} of {listed} listed quotes."
    )
    all_gone = listed > 0 and gone == listed
    none_read = (unexplained > 0 or gone * 2 > listed) and refused.now + gone == listed
    if all_gone or (none_read and not small):
        raise RuntimeError(
            f"{message} Check the API token's permissions and the API host with a "
            "DealHub CPQ administrator."
        )

    if refused.last_good is None:
        jumped = False
        now_most = not small and unexplained * 2 > listed
    else:
        last_listed = refused.last_listed or listed
        growth = max(0, listed - last_listed)
        allowance = max(REFUSED_ALLOWANCE, int(listed * REFUSED_ALLOWANCE_SHARE))
        jumped = refused.now > refused.last_good + growth + allowance
        last_unexplained = refused.last_unexplained
        if last_unexplained is None:
            last_unexplained = refused.last_good
        now_most = (
            not small
            and unexplained * 2 > listed
            # Not when the list only got shorter.
            and unexplained > last_unexplained + growth
            and last_unexplained * 2 <= last_listed
        )
    if had_rows and (jumped or now_most):
        last = "unknown" if refused.last_good is None else refused.last_good
        raise RuntimeError(
            f"{message} Refused in the last good sync: {last}. This looks like a "
            "temporary DealHub failure, so the stored rows are kept. If DealHub support "
            f"confirms that it refuses these quotes for good, {ACCEPT_BY_RESET}"
        )


def _log_gone(log: Logger, gone: int) -> None:
    if gone:
        log.info(
            "Some quotes were deleted after the quote list was read; they were skipped.",
            {"deleted_quotes": gone},
        )


def _warn_not_returned(
    log: Logger, quote_ids: list[str], failing: dict[str, int], outcome: str
) -> None:
    for quote_id in quote_ids:
        log.warning(
            f"DealHub keeps failing to return this quote, so it was {outcome}. Send its "
            "ID to DealHub support. Every sync tries it again.",
            {
                "dealhub_quote_id": quote_id,
                "syncs_in_a_row_without_an_answer": failing[quote_id],
            },
        )


def _is_quote_gone(err: HTTPError) -> bool:
    if err.code != 400 or not err.body:
        return False
    return bool(
        QUOTE_NOT_FOUND.fullmatch(err.body.decode("utf-8", errors="replace").strip())
    )


def _is_details_unavailable(err: HTTPError) -> bool:
    if err.code != 400 or not err.body:
        return False
    try:
        error = ErrorResponse.model_validate_json(err.body)
    except PydanticValidationError:
        return False
    return error.errorCode == DETAILS_UNAVAILABLE_ERROR_CODE
