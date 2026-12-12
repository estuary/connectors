import asyncio
import time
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
    MaxioRecord,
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

# How many times a list is read page by page before the connector gives up on
# getting one read during which nothing was added or removed. The order of
# some lists isn't stable between requests, so a complete read can take a few.
# Ten is a guess: no read of a production list has needed a second pass yet.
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
class WindowRead[T: BaseModel]:
    """The records whose change timestamp lies in a server-clock range, ending
    at `end` (inclusive) and starting where the previous read ended."""

    records: list[T]
    end: datetime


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
    async for read in _read_window(log, http, url, model, lower, upper):
        for document in read.records:
            yield document

        if read.end == upper:
            break

        # A checkpoint can only sit on a reading that names one instant.
        checkpoint = from_server_time(read.end)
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
    first checkpoint after BACKFILL_CALL_LIMIT. The PageCursor is the
    server-clock end of the last range read, in SERVER_TIME_FORMAT.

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
    if page is not None:
        assert isinstance(page, str)
        lower = parse_server_time(page)

    if lower < upper:
        started = time.monotonic()
        async for read in _read_window(log, http, url, model, lower, upper):
            for record in read.records:
                yield record
            yield format_server_time(read.end)
            if time.monotonic() - started >= BACKFILL_CALL_LIMIT.total_seconds():
                return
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
    accounts = await _read_whole_list(log, http, url, {"page_size": PAGE_SIZE}, Account)
    for account in sorted(accounts, key=lambda a: a.id):
        yield account


async def _read_window[T: ChangeTrackedRecord | Deletion](
    log: Logger,
    http: HTTPSession,
    url: str,
    model: type[T],
    lower: datetime,
    upper: datetime,
) -> AsyncGenerator[WindowRead[T], None]:
    """Every record whose change timestamp lies in the server-clock range
    `(lower, upper]`, as consecutive reads in ascending order. Each read is a
    single request, so no record can shift between pages while it's read."""
    pending = [(lower, upper)]
    while pending:
        start, end = pending.pop()
        params: dict[str, str | int] = {
            f"{model.CHANGED_AT}__gte": format_server_time(start + TICK),
            f"{model.CHANGED_AT}__lte": format_server_time(end),
            "page_size": PAGE_SIZE,
        }
        records, metadata = await _request_page(log, http, url, params, model)

        if metadata.next is None:
            yield WindowRead(records=records, end=end)
        elif end - start > TICK:
            middle = start + (end - start) // 2
            pending.append((middle, end))
            pending.append((start, middle))
        else:
            # More records than a page share one microsecond. None ever has.
            log.warning(
                "more records than a page share one change timestamp",
                {"url": url, "changed_at": format_server_time(end), "records": metadata.count},
            )
            records = await _read_whole_list(log, http, url, params, model)
            yield WindowRead(records=records, end=end)


async def _read_whole_list[T: MaxioRecord | Deletion](
    log: Logger,
    http: HTTPSession,
    url: str,
    request_params: dict[str, str | int],
    model: type[T],
) -> list[T]:
    """Every record of the list at `url`, once each, as of a read during which
    none was added or removed."""
    records: dict[int, T] = {}
    counts: set[int] = set()
    for attempt in range(1, MAX_LIST_READS + 1):
        page = 1
        while True:
            page_records, metadata = await _request_page(
                log, http, url, request_params | {"page": page}, model
            )
            counts.add(metadata.count)
            for record in page_records:
                records[record.id] = record
            if metadata.next is None:
                break
            page += 1

        if len(counts) == 1 and len(records) in counts:
            return list(records.values())

        if len(counts) > 1:
            # A record was added or removed. Some read before may be gone.
            log.info(
                "list changed while it was read",
                {"url": url, "attempt": attempt, "counts": sorted(counts)},
            )
            records = {}
            counts = set()

    raise RuntimeError(
        f"{url} couldn't be read whole in {MAX_LIST_READS} attempts: {request_params}"
    )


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
