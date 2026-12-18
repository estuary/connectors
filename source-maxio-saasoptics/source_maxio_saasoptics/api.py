import asyncio
import math
import time
from collections import deque
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPSession
from estuary_cdk.incremental_json_processor import IncrementalJsonProcessor
from pydantic import BaseModel

from .models import (
    Account,
    ChangeTrackedRecord,
    Deletion,
    Invoice,
    PageMetadata,
)
from .server_time import (
    format_server_time,
    from_server_time,
    parse_server_time,
    server_window,
)

API_PATH = "api/v1.0"

# The most records any list returns in a page. Lists that honor `page_size`
# cap it here, and the rest ignore it and always return this many.
PAGE_SIZE = 100

# Timestamps are stored to the microsecond, and filters compare them exactly.
TICK = timedelta(microseconds=1)

# How far behind the present incremental reads stay. In a day of watching,
# including bulk updates of transactions and invoices counted every minute,
# every record could be read within a minute of its change timestamp. No bulk
# update of the other lists was seen, so this leaves several times that.
VISIBILITY_LAG = timedelta(minutes=5)

# The most requests in flight at once, across every binding. Five is a starting
# guess: the API's rate limit is unpublished and unmeasured, and the token is
# assumed to share it with the account's other integrations.
MAX_CONCURRENT_REQUESTS = 5

# Every change timestamp is after this. Filtering on `>=` it keeps exactly the
# records that have one.
EARLIEST_CHANGE = "1970-01-01T00:00:00.000000"

# The most records a range of change timestamps can hold and still be read
# page by page in one go. Nothing in a range is checkpointed until all of it
# is read, and a record leaving it meanwhile starts the read over, so this
# caps what one such restart costs. A guess: about fifty requests.
MAX_RANGE_RECORDS = 5_000

# How many records the next range is sized to hold, going by the last one.
# Well under MAX_RANGE_RECORDS, so a burst of changes in the next range still
# fits it more often than not.
TARGET_RANGE_RECORDS = 1_000

# How many times wider than the last range the next one can be, so a quiet
# stretch is crossed in a few requests without overshooting what follows by
# much. A guess.
MAX_RANGE_GROWTH = 8

# The first range a backfill reads. What it holds sizes the ranges after it.
FIRST_BACKFILL_RANGE = timedelta(days=1)

# How many times a list is read page by page before the connector gives up on
# seeing all of it. A read starts over when a record joins or leaves the list,
# and the order of some lists isn't stable between requests, so a complete
# read can take a few. Ten is a guess: none of the reads watched, of up to
# hundreds of pages, needed a second.
MAX_LIST_READS = 10

# How many counts of a list can fail before the connector gives up on one that
# makes sense. Which failures count toward it is up to each caller. Ten is a
# guess, like MAX_LIST_READS.
MAX_COUNT_ATTEMPTS = 10

# How long to wait before counting a list again, when a record was created or
# deleted while it was counted. A count takes a few seconds, and thirty is a
# guess at a pause long enough for a brief change to have passed.
RECOUNT_WAIT = timedelta(seconds=30)

# How long one call of a backfill reads before it returns at its next
# checkpoint. The CDK can only stop a backfill between calls, and cancels one
# that hasn't returned 30 minutes after asking it to stop.
BACKFILL_CALL_LIMIT = timedelta(minutes=5)

_requests_in_flight = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)


def api_base_url(account_url: str) -> str:
    return f"{account_url.rstrip('/')}/{API_PATH}"


@dataclass(frozen=True)
class RangeRead:
    """Marks that every record whose change timestamp lies at or before `end`,
    a server-clock time, has been yielded. `next_end` is where the range after
    it is planned to end."""

    end: datetime
    next_end: datetime


@dataclass
class _Crowded:
    """A stretch from the reader's position through `end` that is too much for
    one read. It held about `records` unread records when last counted."""

    end: datetime
    records: int


class UnsettledList(Exception):
    """A list wasn't seen whole: a record joined or left it while it was read
    page by page, or its pages never showed every record it counted."""


async def check_access(log: Logger, http: HTTPSession, base_url: str) -> None:
    _ = await _request_page(
        log, http, f"{base_url}/{Account.PATH}/", {"page_size": 1}, Account
    )


async def fetch_changes[T: ChangeTrackedRecord | Deletion](
    http: HTTPSession,
    url: str,
    model: type[T],
    interval: timedelta,
    log: Logger,
    cursor: LogCursor,
) -> AsyncGenerator[T | datetime, None]:
    """Every document of the list at `url` whose change timestamp falls after
    `cursor` and at least VISIBILITY_LAG before the present. A document changed
    again while it is read can be emitted twice.

    ```
               cursor  cursor + 1µs   horizon = now - VISIBILITY_LAG
    ─────────────┼──────────┼───────────────┼─────▶ time (1µs ticks)
                 │          │               │
    __gte ───────┼──────────[═══════════════╪═════▶
    __lte ═══════╪══════════╪═══════════════]
    emitted ─────┼──────────[═══════════════]
                 │                          └─ a change this recent may
                 │                             not be readable yet
                 └─ read by an earlier poll
    ```

    `__gte` and `__lte` filter on the model's CHANGED_AT, in server time (see
    `server_time.server_window`): around a fall-back changeover, a change can
    be read by the poll after the one whose window it falls in.
    """
    assert isinstance(cursor, datetime)

    horizon = _now() - VISIBILITY_LAG
    # The cursor trails the present by VISIBILITY_LAG, and the CDK counts that
    # against `interval`: it calls again early, or as soon as a poll ends.
    # Wait for an interval's worth of changes instead.
    if horizon - cursor < interval:
        return

    lower, upper = server_window(cursor, horizon)
    last_checkpoint = cursor
    async for item in _read_ranges(log, http, url, model, lower, upper, upper):
        if not isinstance(item, RangeRead):
            yield item
            continue

        if item.end == upper:
            break

        # A checkpoint can only sit on a reading that names one instant.
        checkpoint = from_server_time(item.end)
        if checkpoint is not None and checkpoint > last_checkpoint:
            yield checkpoint
            last_checkpoint = checkpoint

    yield horizon


async def backfill_records(
    http: HTTPSession,
    url: str,
    model: type[ChangeTrackedRecord],
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ChangeTrackedRecord | str, None]:
    """Every record of the list at `url` whose change timestamp falls after
    `start_date` and before `cutoff`, over several calls: each returns at its
    first checkpoint after BACKFILL_CALL_LIMIT. A record that leaves a range
    while it is read can be emitted twice.

    The PageCursor is the next range to read, `<start>/<end>`: two server-clock
    times in SERVER_TIME_FORMAT. Every record at or before `start` has been
    emitted. `end` only sizes the next call's first request.

    ```
             start_date          cutoff - 1µs  cutoff
    ─────────────┼────────────────────┼──────────┼─────▶ time (1µs ticks)
                 │                    │          │
    __gte ───────(════════════════════╪══════════╪═════▶
    __lte ═══════╪════════════════════]          │
    emitted ─────(════════════════════]          │
                                                 └─ the incremental task's
                                                    first change
    ```

    `__gte` and `__lte` filter on the model's CHANGED_AT, in server time.
    Records changed during the backfill leave their range for one the
    incremental task reads.

    The call that starts at the end of the range ends the backfill with the
    records no change filter returns, those without a change timestamp. Such
    invoices are emitted. Records of any other list can't be read: a warning
    says how many there are, unless the list changes too often to count them.
    """
    assert isinstance(cutoff, datetime)

    lower, upper = server_window(start_date, cutoff - TICK)
    first_end = lower + FIRST_BACKFILL_RANGE
    if page is not None:
        assert isinstance(page, str)
        lower, first_end = (parse_server_time(time) for time in page.split("/"))

    if lower < upper:
        started = time.monotonic()
        async for item in _read_ranges(log, http, url, model, lower, upper, first_end):
            if not isinstance(item, RangeRead):
                yield item
                continue

            yield f"{format_server_time(item.end)}/{format_server_time(item.next_end)}"
            if time.monotonic() - started >= BACKFILL_CALL_LIMIT.total_seconds():
                break
        return

    if model is Invoice:
        async for invoice in _invoices_without_change_timestamp(log, http, url):
            yield invoice
    else:
        await _warn_of_records_without_change_timestamp(log, http, url, model)


async def snapshot_accounts(
    http: HTTPSession,
    url: str,
    log: Logger,
) -> AsyncGenerator[Account, None]:
    """Every account, once each, in `id` order."""
    request_params: dict[str, str | int] = {"page_size": PAGE_SIZE}
    accounts: dict[int, Account] = {}
    counted: int | None = None
    for _ in range(MAX_LIST_READS):
        read: dict[int, Account] = {}
        count = 0
        try:
            async for page, metadata in _read_pages(log, http, url, request_params, Account):
                read.update((account.id, account) for account in page)
                count = metadata.count
        except UnsettledList:
            counted = None
            continue

        # After an account is added or removed, some read before may be gone.
        accounts = accounts | read if count == counted else read
        counted = count
        if len(accounts) == count:
            break
    else:
        raise RuntimeError(f"{url} couldn't be read whole in {MAX_LIST_READS} attempts")

    for account in sorted(accounts.values(), key=lambda a: a.id):
        yield account


async def _read_ranges[T: ChangeTrackedRecord | Deletion](
    log: Logger,
    http: HTTPSession,
    url: str,
    model: type[T],
    lower: datetime,
    upper: datetime,
    first_end: datetime,
) -> AsyncGenerator[T | RangeRead, None]:
    """Every record whose change timestamp lies in the server-clock range
    `(lower, upper]`, as consecutive ranges in ascending order, each followed
    by a RangeRead. The first range ends at `first_end`, when it holds few
    enough records.

    A range is read whole or not marked read: one that a record joins or
    leaves while it is read is read again, in smaller ranges, so a record can
    be yielded twice. Only ids are held, never a range's records.
    """
    position = lower
    width = max(first_end - lower, TICK)
    # Innermost last, each inside the one before it.
    crowded: list[_Crowded] = []
    unsettled_reads = 0

    def next_end() -> datetime:
        # The widest crowded stretch whose unread records should fit one read.
        for stretch in crowded:
            if stretch.records <= MAX_RANGE_RECORDS:
                return stretch.end
        if crowded:
            return position + max((crowded[-1].end - position) // 2, TICK)
        return min(position + width, upper)

    end = next_end()
    while position < upper:
        params: dict[str, str | int] = {
            f"{model.CHANGED_AT}__gte": format_server_time(position + TICK),
            f"{model.CHANGED_AT}__lte": format_server_time(end),
            "page_size": PAGE_SIZE,
        }
        first_page = await _request_page(log, http, url, params, model)
        count = first_page[1].count
        # Records that share one timestamp can't be split, however many.
        splittable = end - position > TICK

        if count > MAX_RANGE_RECORDS and splittable:
            if not crowded:
                width = max(width * TARGET_RANGE_RECORDS // count, TICK)
            crowded.append(_Crowded(end, count))
            end = next_end()
            continue

        if not splittable and count > PAGE_SIZE:
            log.info(
                "reading the records that share one change timestamp",
                {"url": url, "changed_at": format_server_time(end), "records": count},
            )

        read = 0
        try:
            async for record in _read_whole_list(log, http, url, params, model, first_page):
                read += 1
                yield record
        except UnsettledList:
            unsettled_reads += 1
            if unsettled_reads == MAX_LIST_READS:
                raise RuntimeError(
                    f"{url} couldn't be read whole in {MAX_LIST_READS} attempts: {params}"
                )
            if splittable:
                # Treated as too many, whatever its count: each half is read
                # sooner, so less can change during it.
                if not crowded or crowded[-1].end != end:
                    crowded.append(_Crowded(end, count))
                for stretch in crowded:
                    stretch.records = max(stretch.records, MAX_RANGE_RECORDS + 1)
                end = next_end()
            continue
        unsettled_reads = 0

        if not crowded:
            width = max(
                min(
                    width * MAX_RANGE_GROWTH,
                    width * TARGET_RANGE_RECORDS // max(read, 1),
                    upper - lower,
                ),
                TICK,
            )
        position = end
        for stretch in crowded:
            stretch.records -= read
        while crowded and crowded[-1].end <= position:
            _ = crowded.pop()
        end = next_end()
        yield RangeRead(position, end)


async def _read_whole_list[T: ChangeTrackedRecord | Deletion](
    log: Logger,
    http: HTTPSession,
    url: str,
    request_params: dict[str, str | int],
    model: type[T],
    first_page: tuple[list[T], PageMetadata],
) -> AsyncGenerator[T, None]:
    """Every record of the list at `url`, once each, ending when as many have
    been yielded as the list counts. `first_page` is its first page, already
    requested. Holds the ids yielded, never the records.

    Raises UnsettledList, after yielding some of the records, when the list
    changes or MAX_LIST_READS reads of it don't show them all."""
    count = first_page[1].count
    seen: set[int] = set()
    first: tuple[list[T], PageMetadata] | None = first_page
    for _ in range(MAX_LIST_READS):
        async for page, metadata in _read_pages(log, http, url, request_params, model, first):
            if metadata.count != count:
                raise UnsettledList
            for record in page:
                if record.id not in seen:
                    seen.add(record.id)
                    yield record
        first = None

        if len(seen) == count:
            return

    raise UnsettledList


async def _read_pages[T: BaseModel](
    log: Logger,
    http: HTTPSession,
    url: str,
    request_params: dict[str, str | int],
    model: type[T],
    first_page: tuple[list[T], PageMetadata] | None = None,
) -> AsyncGenerator[tuple[list[T], PageMetadata], None]:
    """The pages of the list at `url`, in order, starting with `first_page`
    when it was already requested. The pages after the first are requested up
    to MAX_CONCURRENT_REQUESTS at a time, and no more than that many are held.
    Raises UnsettledList when a page counts a different number of records than
    the first."""
    if first_page is None:
        first_page = await _request_page(log, http, url, request_params, model)
    count = first_page[1].count
    yield first_page
    if first_page[1].next is None:
        return

    # Every page before the last holds PAGE_SIZE records.
    numbers = iter(range(2, math.ceil(count / PAGE_SIZE) + 1))
    requested: deque[asyncio.Task[tuple[list[T], PageMetadata]]] = deque()
    try:
        while True:
            while len(requested) < MAX_CONCURRENT_REQUESTS:
                number = next(numbers, None)
                if number is None:
                    break
                requested.append(
                    asyncio.create_task(
                        _request_page(log, http, url, request_params | {"page": number}, model)
                    )
                )
            if not requested:
                return
            records, metadata = await requested.popleft()
            if metadata.count != count:
                log.info(
                    "list changed while it was read",
                    {"url": url, "counts": [count, metadata.count]},
                )
                raise UnsettledList
            yield records, metadata
    finally:
        for task in requested:
            _ = task.cancel()
        _ = await asyncio.gather(*requested, return_exceptions=True)


async def _invoices_without_change_timestamp(
    log: Logger,
    http: HTTPSession,
    url: str,
) -> AsyncGenerator[Invoice, None]:
    """Every invoice without a change timestamp, once each. No filter selects
    them, but the list sorted by change timestamp, newest first, begins with
    them. Raises when that list doesn't hold as many as were counted."""
    params: dict[str, str | int] = {"sort": f"-{Invoice.CHANGED_AT}", "page_size": PAGE_SIZE}
    emitted: set[int] = set()
    expected = 0
    for _ in range(MAX_LIST_READS):
        # Counted before each read, and the sorted read is skipped when there
        # are none: it takes many times longer than any other request.
        expected = await _count_invoices_without_change_timestamp(log, http, url)
        if len(emitted) >= expected:
            return

        page = 1
        while True:
            invoices, metadata = await _request_page(
                log, http, url, params | {"page": page}, Invoice
            )
            without = [i for i in invoices if not i.has_change_timestamp()]
            for invoice in without:
                if invoice.id not in emitted:
                    emitted.add(invoice.id)
                    yield invoice
            if len(without) < len(invoices) or metadata.next is None:
                break
            page += 1

    raise RuntimeError(
        f"{expected} invoices have no change timestamp, but the list sorted by change "
        f"timestamp began with {len(emitted)} in each of {MAX_LIST_READS} reads"
    )


async def _count_invoices_without_change_timestamp(
    log: Logger,
    http: HTTPSession,
    url: str,
) -> int:
    """How many invoices have no change timestamp, as of a count during which
    the list held still. Waits for as long as the list changes. Raises when
    MAX_COUNT_ATTEMPTS counts of a still list find more invoices with a change
    timestamp than invoices."""
    outnumbered = 0
    while outnumbered < MAX_COUNT_ATTEMPTS:
        count = await _try_count_without_change_timestamp(log, http, url, Invoice)
        if count is not None and count >= 0:
            return count
        if count is not None:
            # One deletion and one creation during a count can do this, but
            # not during every count.
            outnumbered += 1

        log.info(
            "invoices changed while they were counted, counting again",
            {"url": url, "wait_seconds": RECOUNT_WAIT.total_seconds()},
        )
        await asyncio.sleep(RECOUNT_WAIT.total_seconds())

    raise RuntimeError(
        "invoices with a change timestamp outnumbered all invoices in "
        f"{MAX_COUNT_ATTEMPTS} counts"
    )


async def _warn_of_records_without_change_timestamp(
    log: Logger,
    http: HTTPSession,
    url: str,
    model: type[ChangeTrackedRecord],
) -> None:
    """Logs a warning when the list at `url` holds records without a change
    timestamp. Gives up after MAX_COUNT_ATTEMPTS counts that the list changed
    during."""
    for _ in range(MAX_COUNT_ATTEMPTS):
        count = await _try_count_without_change_timestamp(log, http, url, model)
        if count is not None and count >= 0:
            if count:
                log.warning(
                    "records without a change timestamp are not captured",
                    {"url": url, "records": count},
                )
            return
        await asyncio.sleep(RECOUNT_WAIT.total_seconds())

    log.info("records without a change timestamp couldn't be counted", {"url": url})


async def _try_count_without_change_timestamp(
    log: Logger,
    http: HTTPSession,
    url: str,
    model: type[ChangeTrackedRecord],
) -> int | None:
    """How many records of the list at `url` have no change timestamp, counted
    once, or None when a record was created or deleted during the count. A
    creation and a deletion during it can leave the count negative."""
    with_timestamp: dict[str, str | int] = {
        f"{model.CHANGED_AT}__gte": EARLIEST_CHANGE,
        "page_size": 1,
    }
    _, before = await _request_page(log, http, url, with_timestamp, model)
    _, every = await _request_page(log, http, url, {"page_size": 1}, model)
    _, after = await _request_page(log, http, url, with_timestamp, model)
    if before.count != after.count:
        return None
    return every.count - before.count


async def _request_page[T: BaseModel](
    log: Logger,
    http: HTTPSession,
    url: str,
    request_params: dict[str, str | int],
    model: type[T],
) -> tuple[list[T], PageMetadata]:
    async with _requests_in_flight:
        _, body = await http.request_stream(log, url, params=request_params)
        processor = IncrementalJsonProcessor(
            body(),
            "results.item",
            model,
            PageMetadata,
        )
        records = [record async for record in processor]
        return records, processor.get_remainder()


def _now() -> datetime:
    return datetime.now(tz=UTC)
