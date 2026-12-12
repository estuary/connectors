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

from . import debug_run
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

    now = _now()
    horizon = now - VISIBILITY_LAG
    # The cursor trails the present by VISIBILITY_LAG, and the CDK counts that
    # against `interval`: it calls again early, or as soon as a poll ends.
    # Wait for an interval's worth of changes instead.
    if horizon - cursor < interval:
        debug_run.emit(
            log,
            "poll skipped",
            list=debug_run.list_name(url),
            horizon_minus_cursor_s=debug_run.seconds(horizon - cursor),
            interval_s=debug_run.seconds(interval),
        )
        return

    async def count(params: dict[str, str | int]) -> int:
        _, metadata = await _request_page(log, http, url, params, model)
        return metadata.count

    await debug_run.audit_poll(log, url, model, count, horizon, now)
    poll_started = time.monotonic()
    requests_before = debug_run.requests_sent(url)
    emitted = windows = checkpoints = skipped_checkpoints = 0

    lower, upper = server_window(cursor, horizon)
    last_checkpoint = cursor
    async for read in _read_window(log, http, url, model, lower, upper):
        windows += 1
        emitted += len(read.records)
        for document in read.records:
            yield document

        if read.end == upper:
            break

        # A checkpoint can only sit on a reading that names one instant.
        checkpoint = from_server_time(read.end)
        if checkpoint is not None and checkpoint > last_checkpoint:
            yield checkpoint
            last_checkpoint = checkpoint
            checkpoints += 1
        else:
            skipped_checkpoints += 1

    debug_run.remember_window(url, lower, upper, emitted)
    debug_run.emit(
        log,
        "poll read",
        list=debug_run.list_name(url),
        # The window in real time, and on the server's clock: they differ
        # only across a clock change.
        window_s=debug_run.seconds(horizon - cursor),
        server_window_s=debug_run.seconds(upper - lower),
        records=emitted,
        windows=windows,
        requests=debug_run.requests_sent(url) - requests_before,
        checkpoints=checkpoints,
        checkpoints_not_taken=skipped_checkpoints,
        took_s=round(time.monotonic() - poll_started, 2),
        # How far behind the present this poll's last record can be when the
        # poll ends, against the 5 to 10 minutes expected.
        cursor_behind_present_s=debug_run.seconds(_now() - horizon),
    )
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

    name = debug_run.list_name(url)
    whole_lower, _ = server_window(start_date, cutoff - TICK)

    if lower < upper:
        started = time.monotonic()
        requests_before = debug_run.requests_sent(url)
        emitted = windows = 0
        first_window_requests: int | None = None
        reason = "reached the cutoff"
        reached = lower
        debug_run.emit(
            log,
            "backfill call started",
            list=name,
            resumed=page is not None,
            range_days=round((upper - lower).total_seconds() / 86400, 2),
        )
        async for read in _read_window(log, http, url, model, lower, upper):
            windows += 1
            emitted += len(read.records)
            reached = read.end
            if first_window_requests is None:
                # What restarting the halving costs each call.
                first_window_requests = debug_run.requests_sent(url) - requests_before
            for record in read.records:
                yield record
            yield format_server_time(read.end)
            if time.monotonic() - started >= BACKFILL_CALL_LIMIT.total_seconds():
                reason = "call limit"
                break
        took = time.monotonic() - started
        debug_run.emit(
            log,
            "backfill call ended",
            list=name,
            reason=reason,
            records=emitted,
            windows=windows,
            requests=debug_run.requests_sent(url) - requests_before,
            requests_before_first_window=first_window_requests,
            took_s=round(took, 1),
            records_per_s=round(emitted / took, 1) if took else None,
            # Share of the whole range's time span behind the checkpoint. Not
            # the share of records: they bunch up in recent years.
            time_span_done_pct=round(
                100 * (reached - whole_lower) / (upper - whole_lower), 2
            ) if upper > whole_lower else 100,
            days_left=round((upper - reached).total_seconds() / 86400, 2),
            max_rss_mb=debug_run.max_rss_mb(),
        )
        return

    end_started = time.monotonic()
    requests_before = debug_run.requests_sent(url)
    emitted = 0
    debug_run.emit(log, "backfill end step started", list=name)
    if model is Invoice:
        async for invoice in _invoices_without_change_timestamp(log, http, url):
            emitted += 1
            yield invoice
    else:
        await _warn_of_records_without_change_timestamp(log, http, url, model)
    debug_run.emit(
        log,
        "backfill finished",
        list=name,
        end_step_records=emitted,
        end_step_requests=debug_run.requests_sent(url) - requests_before,
        end_step_took_s=round(time.monotonic() - end_started, 1),
    )


async def snapshot_accounts(
    http: HTTPSession,
    url: str,
    log: Logger,
) -> AsyncGenerator[Account, None]:
    """Every account, once each, in `id` order."""
    started = time.monotonic()
    accounts = await _read_whole_list(log, http, url, {"page_size": PAGE_SIZE}, Account)
    debug_run.emit(
        log,
        "snapshot read",
        list=debug_run.list_name(url),
        records=debug_run.bucket(len(accounts)),
        took_s=round(time.monotonic() - started, 1),
    )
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
    requests_since_read = 0
    while pending:
        start, end = pending.pop()
        requests_since_read += 1
        params: dict[str, str | int] = {
            f"{model.CHANGED_AT}__gte": format_server_time(start + TICK),
            f"{model.CHANGED_AT}__lte": format_server_time(end),
            "page_size": PAGE_SIZE,
        }
        records, metadata = await _request_page(log, http, url, params, model)

        if metadata.next is None:
            debug_run.emit(
                log,
                "window read",
                list=debug_run.list_name(url),
                width_s=debug_run.seconds(end - start),
                records=len(records),
                # 1 means the range fit a page at the first try.
                requests_for_this_window=requests_since_read,
                ranges_still_pending=len(pending),
            )
            requests_since_read = 0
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
            debug_run.emit(
                log,
                "one-microsecond range paged",
                list=debug_run.list_name(url),
                records=debug_run.bucket(len(records)),
            )
            requests_since_read = 0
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

        debug_run.emit(
            log,
            "whole-list read attempt",
            list=debug_run.list_name(url),
            attempt=attempt,
            pages=page,
            distinct_records=debug_run.bucket(len(records)),
            distinct_counts_seen=len(counts),
            # Positive: paging by number hid records, which another pass may
            # show. Zero with one count: a complete read.
            count_minus_records=max(counts) - len(records),
        )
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
        debug_run.emit(
            log,
            "invoices without a change timestamp counted",
            expected=expected,
            already_emitted=len(emitted),
        )
        if len(emitted) >= expected:
            return

        page = 1
        while True:
            invoices, metadata = await _request_page(
                log, http, url, params | {"page": page}, Invoice
            )
            without = [i for i in invoices if not i.has_change_timestamp()]
            flags = [i.has_change_timestamp() for i in invoices]
            debug_run.emit(
                log,
                "sorted invoice page",
                page=page,
                invoices=len(invoices),
                without_timestamp=len(without),
                # Expected true: every invoice without a timestamp comes
                # before every invoice with one.
                without_come_first=flags == sorted(flags),
                # Of those: no audit entry at all, against one without `modified`.
                without_audit_entry=sum(1 for i in invoices if i.auditentry is None),
                has_next=metadata.next is not None,
            )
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
    debug_run.emit(
        log,
        "records without a change timestamp counted",
        list=debug_run.list_name(url),
        every=debug_run.bucket(every.count),
        every_minus_with_timestamp=every.count - before.count,
        # Not zero: the list changed during the three requests.
        with_timestamp_drift=after.count - before.count,
    )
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
    trace = debug_run.RequestTrace(url, request_params)
    async with _requests_in_flight:
        trace.got_slot()
        try:
            headers, body = await http.request_stream(log, url, params=request_params)
            trace.got_headers(log, headers)
            processor = IncrementalJsonProcessor(
                trace.counting(body()),
                "results.item",
                model,
                PageMetadata,
            )
            records = [record async for record in processor]
            metadata = processor.get_remainder()
        except BaseException as err:
            trace.failed(log, err)
            raise
        trace.done(log, records, metadata.count, metadata.next is not None, model)
        return records, metadata


def _now() -> datetime:
    return datetime.now(tz=UTC)
