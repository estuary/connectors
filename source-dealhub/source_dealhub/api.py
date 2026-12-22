import asyncio
import re
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from logging import Logger
from typing import Literal
from urllib.parse import quote as url_quote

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
# A failed snapshot starts over, which can cost hours of paced reads, so ride out
# about five minutes of server errors on one quote before giving up.
SERVER_ERROR_ATTEMPTS = 10
SERVER_ERROR_MAX_BACKOFF_SECONDS = 60
# The detail endpoint's plain-text 400 body for a quote that no longer exists.
QUOTE_NOT_FOUND = re.compile(r"Entity \(ID = [^)]*\) not found\.")
# Below this many quotes, refusals for all of them are more likely a few
# refused drafts than a token problem, so they only warn.
MIN_QUOTES_TO_FAIL_ON_REFUSAL = 10
# A backfill alone clears the checkpointed row count, so nothing would delete the
# rows already in the collection.
ACCEPT_EMPTY = "backfill this binding with a dataflow reset to accept it."


class DetailsPacer:
    """Lets one quote detail request through at a time, each starting at least
    DETAILS_INTERVAL_SECONDS after the last. quotes and line_items share one,
    because the limit is on the whole DealHub account."""

    def __init__(self) -> None:
        # Waiters are served in order, so two snapshots take turns.
        self._lock = asyncio.Lock()
        self._next_start = 0.0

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
    pacer: DetailsPacer | None = None,
) -> AsyncGenerator[Quote, None]:
    """Every quote, each with its details where DealHub returns them.

    `had_rows` says whether the last snapshot had any (see _list_quotes).
    Without a shared `pacer`, only this snapshot's own requests are paced."""
    pacer = pacer or DetailsPacer()
    items = await _list_quotes(http, base_url, log, had_rows)
    quotes_not_gone = refused_quotes = unexplained = gone = 0
    async for item, result in _read_each(
        items, lambda item: _fetch_quote_details(log, http, base_url, item, pacer)
    ):
        if result == "gone":
            gone += 1
            continue
        quotes_not_gone += 1
        if result == "refused":
            unexplained += not _needs_upgrade(item)
            result = Quote.model_validate(
                {**item.model_dump(), "details_available": False}
            )
        refused_quotes += not result.details_available
        yield result

    _log_gone(log, gone)
    _check_quote_snapshot_outcome(
        log, quotes_not_gone + gone, refused_quotes, unexplained, gone, "details"
    )
    if refused_quotes and refused_quotes < quotes_not_gone:
        log.warning(
            "DealHub refused the details request for some quotes; they were captured with list fields only.",
            {"quotes_without_details": refused_quotes},
        )


async def snapshot_line_items(
    http: HTTPSession,
    base_url: str,
    log: Logger,
    *,
    had_rows: bool = False,
    pacer: DetailsPacer | None = None,
) -> AsyncGenerator[LineItem, None]:
    """One document per product line on every quote, tagged with its quote.

    `had_rows` says whether the last snapshot had any (see _list_quotes).
    Without a shared `pacer`, only this snapshot's own requests are paced."""
    pacer = pacer or DetailsPacer()
    items = await _list_quotes(http, base_url, log, had_rows)
    quotes_not_gone = refused_quotes = unexplained = gone = lines = 0
    async for item, result in _read_each(
        items, lambda item: _fetch_line_items(log, http, base_url, item, pacer)
    ):
        if result == "gone":
            gone += 1
            continue
        quotes_not_gone += 1
        if result == "refused" or result == "needs_upgrade":
            refused_quotes += 1
            unexplained += result == "refused" and not _needs_upgrade(item)
            continue
        for line_item in result:
            lines += 1
            yield line_item

    _log_gone(log, gone)
    _check_quote_snapshot_outcome(
        log, quotes_not_gone + gone, refused_quotes, unexplained, gone, "line items"
    )
    if had_rows and refused_quotes and not lines:
        # A small account passes the check above, but the refused quotes may be
        # the only ones with line items.
        raise RuntimeError(
            f"DealHub refused the line items for {refused_quotes} quotes and returned none "
            "for the rest, but the last snapshot had rows. If that is right, "
            f"{ACCEPT_EMPTY}"
        )
    if refused_quotes and refused_quotes < quotes_not_gone:
        log.warning(
            "DealHub refused the line items request for some quotes; their line items are missing.",
            {"quotes_without_line_items": refused_quotes},
        )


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
            f"If every quote really was deleted, {ACCEPT_EMPTY}"
        )

    return list(quotes.values())


def _needs_upgrade(item: QuoteListItem) -> bool:
    return (item.model_extra or {}).get("quote_upgrade_required") is True


async def _read_each[T](
    items: list[QuoteListItem],
    fetch: Callable[[QuoteListItem], Awaitable[T | Literal["refused"]]],
) -> AsyncGenerator[tuple[QuoteListItem, T | Literal["refused"]], None]:
    """Fetch every quote, then the refused ones once more, each at least
    REFUSED_REREAD_DELAY_SECONDS after its refusal. A quote refused twice loses
    its stored details and line items, so a short DealHub outage gets time to
    pass first. Refused quotes come last, so the ones DealHub always refuses keep
    their row IDs from one snapshot to the next."""
    refused: list[tuple[QuoteListItem, float]] = []
    for item in items:
        result = await fetch(item)
        if result == "refused":
            refused.append((item, time.monotonic()))
        else:
            yield item, result
    for item, refused_at in refused:
        reread_at = refused_at + REFUSED_REREAD_DELAY_SECONDS
        await asyncio.sleep(max(0.0, reread_at - time.monotonic()))
        yield item, await fetch(item)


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
    """The quote's detail response. The CDK would retry server errors forever and
    while holding the pacer, so they are retried here instead."""
    url = f"{base_url}/api/v2/quote/{url_quote(item.dealhub_quote_id, safe='')}"
    attempt = 1
    while True:
        try:
            async with pacer:
                return await http.request(
                    log,
                    url,
                    # A list value is sent as a repeated `feature` parameter.
                    params={"feature": features},
                    should_retry=_never_retry,
                )
        except HTTPError as err:
            if err.code < 500 or attempt == SERVER_ERROR_ATTEMPTS:
                raise
            log.warning(
                "DealHub server error for a quote (will retry)",
                {"status_code": err.code, "attempt": attempt},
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
    if response.line_items is None:
        # Seen live (Dec 2026) for drafts DealHub marks as needing an upgrade: a
        # 200 with only the quote's ID, status and upgrade flag. Without the flag
        # it is an answer we don't know, and reading it as "no line items" would
        # delete the quote's stored rows.
        if response.quote_upgrade_required:
            return "needs_upgrade"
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
    # A short page can still have more results, so advance by the returned limit
    # even when fewer rows arrived.
    next_offset = offset + info.limit
    if rows == 0 or next_offset <= offset:
        # Asking again would return the same page forever.
        raise RuntimeError(
            f"DealHub reported more results after offset {offset}, but the page "
            f"had {rows} rows and limit {info.limit}, so paging can't advance."
        )
    return next_offset


def _check_quote_snapshot_outcome(
    log: Logger, listed: int, refused: int, unexplained: int, gone: int, what: str
) -> None:
    """Fail before the CDK commits a snapshot that would wrongly replace or
    delete most stored rows.

    Refusals or "not found" answers for every listed quote point at the token,
    plan or host, not at single quotes. So do `unexplained` refusals, those of
    quotes not marked as needing an upgrade, for more than half of them: that
    looks like a DealHub outage. (The highest share seen live is 30%.) A small
    account may only hold refused drafts, so below
    MIN_QUOTES_TO_FAIL_ON_REFUSAL quotes refusals only warn. "Not found" for
    every listed quote always fails: the list was just read, so the quotes
    can't all be gone."""
    all_failed = listed > 0 and refused + gone == listed
    if not all_failed and unexplained * 2 <= listed:
        return
    message = (
        f"DealHub refused or could not find the {what} for "
        f"{refused + gone} of {listed} listed quotes."
    )
    if gone < listed and listed < MIN_QUOTES_TO_FAIL_ON_REFUSAL:
        # The callers already warn when only some quotes were refused.
        if all_failed:
            log.warning(message, {"quotes": listed})
        return
    raise RuntimeError(
        message
        + " Check the API token's permissions and the API host with a DealHub CPQ administrator."
    )


def _log_gone(log: Logger, gone: int) -> None:
    if gone:
        log.info(
            "Some quotes were deleted after the quote list was read; they were skipped.",
            {"deleted_quotes": gone},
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
