"""
Fetch functions for each stream, in the order resources.all_resources lists
them: orders, financial_transactions, settlement_reports, all_orders,
sales_and_traffic_by_date and catalog_items. A stream's fetch_* functions are
its incremental tasks (their LogCursor is a datetime); orders also has
fetch_orders_sweep, which re-reads older updates. Its backfill_* reads history
(its PageCursor is a string). catalog_items has no backfill. Report streams
list, request and read reports through reports.py; client.py paces every
SP-API request.
"""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from logging import Logger
from time import monotonic
from typing import Any, AsyncGenerator, Iterable, cast

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPError
from estuary_cdk.incremental_json_processor import IncrementalJsonProcessor
import ijson  # pyright: ignore[reportMissingTypeStubs]  # no stubs exist for this package

from .client import Operation, Priority, SPAPIClient
from .models import (
    LWA_TOKEN_URL,
    AllOrdersRow,
    CatalogItem,
    SearchCatalogItemsResponse,
    FinancialTransaction,
    ListTransactionsResponse,
    Order,
    ProcessingStatus,
    Report,
    SalesAndTrafficByDate,
    SalesAndTrafficSpecification,
    SearchOrdersResponse,
    SettlementReportRow,
    TransactionReadTime,
)
from .reports import (
    REPORT_RETENTION,
    REUSABLE_STATUSES,
    RETENTION_MARGIN,
    RecentReports,
    ReportColumnsMissing,
    ReportDocumentMissing,
    ReportEncodingError,
    ReportFailed,
    ReportMismatch,
    ReportRequest,
    ReportRoleMissing,
    ReportTimedOut,
    finish_report,
    reuse_matching_report,
    list_reports,
    now,
    read_json_report,
    read_report,
    request_report,
    to_iso,
)

# The resolution of cursors and request bounds. Every order timestamp in
# Amazon's examples has whole seconds; that it never keeps fractions is
# unverified, so orders windows share their edge second.
TICK = timedelta(seconds=1)

# searchOrders and listTransactions reject an upper bound later than two
# minutes before the request. The extra margin absorbs clock skew between us
# and Amazon.
SEARCH_LAG = timedelta(minutes=2, seconds=30)

# The narrowest window an incremental poll requests. Without it, an interval
# shorter than SEARCH_LAG polls continuously and starves the backfill of
# searchOrders' rate budget.
MIN_INCREMENTAL_WINDOW = timedelta(minutes=5)

# At about 180s/page, a 24h token permits about 480 pages, or 48,000 orders
# at Order.PAGE_SIZE (100, assumed). Grow only from windows with at most
# half a page of orders, capped at 30 days; slower windows are halved.
MAX_ORDERS_BACKFILL_WINDOW = timedelta(days=30)
ORDERS_WINDOW_TIME_BUDGET = timedelta(hours=10)

# A window at or under this fails on a rejected page token or an overrun
# instead of shrinking; an orders window that starts this small gets twice
# the time budget.
MIN_SHRUNK_WINDOW = timedelta(hours=1)

# How far behind the present the realtime pass over financial transactions
# stays. Amazon says financial events may take up to 48 hours to appear; the
# late pass catches those. This lag only lets transactions that land within
# minutes of their postedDate be read on the first pass.
TRANSACTIONS_REALTIME_LAG = timedelta(minutes=15)

# How far behind the present the late pass over financial transactions
# stays: Amazon's 48 hours, plus a day of margin.
TRANSACTIONS_LATE_LAG = timedelta(hours=72)

# How far behind the present two more passes stay, between the late pass and
# the final lookback, so a released transaction doesn't show DEFERRED until
# then. Orders held under Amazon's delivery date policy (DD7) are released
# seven days after delivery, commonly within two weeks of posting.
TRANSACTIONS_RELEASE_LAGS = {
    "release_14d": timedelta(days=14),
    "release_30d": timedelta(days=30),
}

# listTransactions returns an empty response for windows longer than this.
MAX_TRANSACTIONS_WINDOW = timedelta(days=180)

# How far each poll for reports reaches back before the previous one ended,
# for reports Amazon lists, or finishes, after their createdTime. How late
# that can be is unverified. A report later than this is missed until the
# binding is backfilled, which reads every report Amazon still keeps.
REPORT_LISTING_OVERLAP = timedelta(days=3)

# The longest data range requested for an order report: a day under
# Amazon's documented 30 days, since what Amazon does with a range at or past
# that limit, a 400 or a CANCELLED read as no data, is unverified.
ALL_ORDERS_MAX_WINDOW = timedelta(days=29)

# How far behind the present all orders windows end. A report's range must
# not end in the future, and this leaves Amazon time to record an update
# before a range ending at it is requested. Amazon's order report page says
# order reports can have up to a 30-minute delay. The lag is exactly that
# delay, and ALL_ORDERS_OVERLAP covers an update recorded at the limit.
ALL_ORDERS_LAG = timedelta(minutes=30)

# How far back the all orders backfill starts at most: a day past the two
# years Amazon's order report page gives ("Order reports only support orders
# that are less than two years old"), which span 731 days when they include
# a 29 February. Reaching past the limit leaves Amazon to enforce it; that
# Amazon accepts a dataStartTime a little over two years back is unverified.
ALL_ORDERS_HISTORY_LIMIT = timedelta(days=731) + timedelta(days=1)

# How far each all orders window reaches back before the previous one
# ended, so the seam is covered whether or not Amazon includes each bound.
ALL_ORDERS_OVERLAP = timedelta(hours=1)

# The shortest all orders interval. Each poll reads the overlap again under
# new report keys, so every line is emitted about 1 + overlap / interval
# times.
ALL_ORDERS_MIN_INTERVAL = timedelta(hours=1)

# The origin catalog request buckets count from.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Far more than an interval in the past, so the first poll refreshes at once.
CATALOG_INITIAL_CURSOR = EPOCH

# How long before a catalog backfill started its report's range ends. Far more
# than the clock skew expected between us and Amazon.
CATALOG_BACKFILL_LAG = timedelta(minutes=5)

# How old a report a restarted catalog backfill still reuses, or still fails on
# if Amazon aborted it. Longer than a day, since a capture restarts daily.
CATALOG_BACKFILL_REUSE = timedelta(days=2)

# Longer than REPORT_TIMEOUT, so a restart while a listings report is running
# lands in the same or the next request bucket and reuses it.
CATALOG_MIN_INTERVAL = timedelta(hours=3)
CATALOG_INTERVAL_ERROR = (
    "catalog_items needs an interval of at least 3 hours, because Amazon can take "
    "up to 2 hours to finish the listings report it reads."
)

# Sales and Traffic is read in whole UTC days.
DAY = timedelta(days=1)

# How many complete days each Sales and Traffic poll reads, the newest new
# and the rest again, in case Amazon revises recent days (assumed, not
# documented). Also the backfill's window; Amazon recommends ranges of 7 to
# 30 days.
SALES_AND_TRAFFIC_WINDOW = timedelta(days=30)

# How far back a Sales and Traffic range starts at most when computed: at
# least a day inside the two years (730 days) Amazon allows, so a request
# sent later that day is inside them too. It cancels a report that starts
# earlier.
SALES_AND_TRAFFIC_HISTORY_LIMIT = timedelta(days=730) - DAY


def floor_to_tick(dt: datetime) -> datetime:
    return dt.replace(microsecond=0)


def ceil_to_tick(dt: datetime) -> datetime:
    floored = floor_to_tick(dt)
    return floored if floored == dt else floored + TICK


def ceil_to_day(dt: datetime) -> datetime:
    midnight = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight if midnight == dt else midnight + timedelta(days=1)


def floor_to_day(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def _shrunk_window_end(start: datetime, end: datetime, divisor: int = 2) -> datetime:
    """The end of a window cut to 1/divisor of its length, but no shorter than MIN_SHRUNK_WINDOW."""
    return floor_to_tick(max(start + (end - start) / divisor, start + MIN_SHRUNK_WINDOW))


class PaginationTokenRejected(RuntimeError):
    """Amazon rejected a pagination token, most likely because it expired."""


class OrdersWindowTimedOut(RuntimeError):
    """Paging an orders window exceeded ORDERS_WINDOW_TIME_BUDGET."""


def _more_pages(item: "Order | SearchOrdersResponse") -> bool:
    """Whether paging continues after `item`; the last page's remainder is past the work."""
    return isinstance(item, Order) or (
        item.pagination is not None and item.pagination.nextToken is not None
    )


def _hour_too_dense(limit: timedelta) -> RuntimeError:
    return RuntimeError(
        f"One hour of orders could not be paged within {limit}; "
        "Amazon's searchOrders rate is too low for this order volume."
    )


def _too_slow_error(started_small: bool, limit: timedelta, at_floor: bool) -> RuntimeError:
    """
    The error for an updated-time orders window that ran out of time after
    `limit`. A window that began at the floor already had the whole budget,
    so its error blames the order volume; any other suggests starting there.
    """
    if started_small:
        return _hour_too_dense(limit)
    if at_floor:
        return RuntimeError(
            f"Orders window retries took over {limit} at one hour; "
            "set Window Size to PT1H so a one-hour window gets "
            f"{2 * ORDERS_WINDOW_TIME_BUDGET}."
        )
    return RuntimeError(
        f"Orders window retries took over {limit}; "
        "set Window Size to PT1H so a one-hour window gets all of it."
    )


async def _search_orders(
    log: Logger,
    client: SPAPIClient,
    marketplace_ids: list[str],
    request_params: dict[str, str],
    priority: Priority,
) -> AsyncGenerator[Order | SearchOrdersResponse, None]:
    """
    Yields every order matching `request_params` across all pages, each page
    followed by its remainder, whose window bounds Amazon echoes back.
    """
    params: dict[str, Any] = {
        **request_params,
        "marketplaceIds": ",".join(marketplace_ids),
        "includedData": ",".join(Order.INCLUDED_DATA),
        "maxResultsPerPage": Order.PAGE_SIZE,
    }

    while True:
        try:
            _, body = await client.get(
                log, Operation.SEARCH_ORDERS, Order.PATH, params, priority
            )
        except HTTPError as err:
            # The access token is refreshed inside this request, so a 400 from
            # Login with Amazon must not be mistaken for a rejected page token.
            if (
                err.code == 400
                and "paginationToken" in params
                and LWA_TOKEN_URL not in err.message
            ):
                raise PaginationTokenRejected(
                    "Amazon rejected an order search pagination token. Tokens expire 24 hours "
                    "after the first page of a window. The connector retries with smaller windows, "
                    "and fails if a one-hour window is still rejected. Contact support if this "
                    f"continues.\n\n{err.message}"
                ) from err
            raise

        processor = IncrementalJsonProcessor(
            body(),
            Order.ITEMS_PREFIX,
            Order,
            SearchOrdersResponse,
        )
        async for order in processor:
            yield order

        remainder = processor.get_remainder()
        # Every page's echo is checked, in case only some pages carry it.
        yield remainder
        next_token = remainder.pagination.nextToken if remainder.pagination else None
        if not next_token:
            return

        params["paginationToken"] = next_token


async def fetch_orders(
    client: SPAPIClient,
    marketplace_ids: list[str],
    window_size: timedelta,
    overlap: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[Order | LogCursor, None]:
    """
    Captures orders updated since the cursor, one window per invocation.
    Rejected pagination tokens halve the window, down to a one-hour floor.

    ```
                      since          cursor        window_end ≤ horizon
    ────────────────────┼──────────────┼────────────────────┼──▶ time (1s)
                        │              │                    │
    lastUpdatedAfter ───[══════════════╪════════════════════╪══▶
    lastUpdatedBefore ══╪══════════════╪════════════════════]
    emitted ────────────[══════════════╪════════════════════]
                        │              │                    └─ new cursor
                        │              └─ the previous window's end
                        └─ cursor−overlap; re-reads orders made
                           searchable after their lastUpdatedTime
    ```

    Both bounds are inclusive. `horizon` is the last whole second at least
    SEARCH_LAG before now, since searchOrders rejects later upper bounds. A
    window narrower than MIN_INCREMENTAL_WINDOW waits for the next poll.
    That Amazon indexes some orders after their lastUpdatedTime, which the
    overlap exists for, is unverified.
    """
    assert isinstance(log_cursor, datetime)
    cursor = log_cursor

    horizon = floor_to_tick(now() - SEARCH_LAG)
    if horizon - cursor < MIN_INCREMENTAL_WINDOW:
        return

    window_end = min(cursor + window_size, horizon)
    async for item in _orders_updated_window(
        log, client, marketplace_ids, cursor, window_end, overlap, Priority.INCREMENTAL
    ):
        if isinstance(item, datetime):
            window_end = item
        else:
            yield item
    yield window_end


async def _orders_updated_window(
    log: Logger,
    client: SPAPIClient,
    marketplace_ids: list[str],
    cursor: datetime,
    window_end: datetime,
    overlap: timedelta,
    priority: Priority,
) -> AsyncGenerator[Order | datetime, None]:
    """Yields a complete updated-time window and its inclusive end."""
    # Each retry after an overrun gets half the previous budget, and all
    # attempts, token rejections included, end within twice the budget.
    budget = ORDERS_WINDOW_TIME_BUDGET.total_seconds()
    deadline = client.clock() + 2 * budget
    # A window that starts at the one-hour floor can't shrink, so it gets all of it.
    started_small = window_end - cursor <= MIN_SHRUNK_WINDOW
    if started_small:
        budget = 2 * budget
    while True:
        # Time only the attempt that finished, so a rejected one doesn't skew the rate.
        started = client.clock()
        request_params = {
            # Starts at the covered second itself, so an update later in that
            # second is not missed if Amazon keeps fractions of a second.
            Order.SINCE_PARAM: to_iso(cursor - overlap),
            Order.BEFORE_PARAM: to_iso(window_end),
        }

        count = 0
        try:
            async for item in _search_orders(
                log, client, marketplace_ids, request_params, priority
            ):
                if _more_pages(item) and client.clock() > deadline:
                    raise _too_slow_error(
                        started_small, 2 * ORDERS_WINDOW_TIME_BUDGET, at_floor=False
                    )
                if _more_pages(item) and client.clock() - started > budget:
                    raise OrdersWindowTimedOut
                if isinstance(item, Order):
                    count += 1
                    yield item
                elif item.lastUpdatedBefore is not None and item.lastUpdatedBefore < window_end:
                    # End the window where Amazon says it searched; the next one reads the rest.
                    searched = floor_to_tick(item.lastUpdatedBefore)
                    if searched <= cursor:
                        raise RuntimeError(
                            f"Amazon searched orders updated only up to {item.lastUpdatedBefore}, "
                            f"not past the window start {cursor}."
                        )
                    log.warning(
                        "Amazon searched a shorter orders window than requested",
                        {"requested_end": window_end, "searched_end": searched},
                    )
                    window_end = searched
        except (PaginationTokenRejected, OrdersWindowTimedOut) as err:
            if window_end - cursor <= MIN_SHRUNK_WINDOW:
                if isinstance(err, OrdersWindowTimedOut):
                    raise _too_slow_error(
                        started_small, timedelta(seconds=budget), at_floor=True
                    ) from err
                raise
            # Over budget, quarter the window as the budget halves, so an
            # evenly busy window gains slack on each retry.
            divisor = 4 if isinstance(err, OrdersWindowTimedOut) else 2
            smaller_end = _shrunk_window_end(cursor, window_end, divisor)
            log.warning(
                (f"shrinking an orders window after exceeding the {timedelta(seconds=budget)} budget"
                 if isinstance(err, OrdersWindowTimedOut) else
                 "shrinking an orders window after Amazon rejected its pagination token"),
                {"window_start": cursor, "window_end": window_end, "new_window_end": smaller_end},
            )
            # Re-emitting orders is safe: the collection reduces by lastUpdatedTime.
            window_end = smaller_end
            if isinstance(err, OrdersWindowTimedOut):
                budget /= 2
            if window_end - cursor <= MIN_SHRUNK_WINDOW:
                # The one-hour floor gets what is left of the deadline.
                budget = max(budget, deadline - client.clock())
            continue
        break

    _log_orders_window(log, client, priority, cursor, window_end, overlap, count, started)
    yield window_end


def _log_orders_window(
    log: Logger,
    client: SPAPIClient,
    priority: Priority,
    cursor: datetime,
    window_end: datetime,
    overlap: timedelta,
    count: int,
    started: float,
) -> None:
    """Logs a finished window: briefly for fetch_orders, in full for the sweep."""
    if priority == Priority.INCREMENTAL:
        log.debug(
            "fetched orders window",
            {"window_start": cursor, "window_end": window_end, "count": count},
        )
    else:
        log.info(
            "swept orders window",
            {
                "window_start": cursor - overlap,
                "window_end": window_end,
                "count": count,
                "window_seconds": (window_end - cursor).total_seconds(),
                "elapsed_seconds": client.clock() - started,
            },
        )


async def fetch_orders_sweep(
    client: SPAPIClient,
    marketplace_ids: list[str],
    lookback: timedelta,
    window_size: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[Order | LogCursor, None]:
    """
    Re-reads updates at least lookback old, at BACKFILL priority, once at
    least a day of updates is due. The datetime cursor records inclusive
    coverage; complete windows remain covered across restarts, even as
    more updates become due.

    ```
                  covered                       end = now−lookback
    ─────────────────┼───────────────────────────────────┼──▶ time (1s)
    already re-read ═]                                   │
    lastUpdatedAfter [═══════════════════════════════════╪══▶
    lastUpdatedBefore ═══════════════════════════════════]
    emitted ─────────[═══════════════════════════════════]
                     └────── checkpoint each window ─────┘
    ```

    Both bounds are inclusive, so windows share their edge second. Orders indexed up to lookback late are read;
    orders made searchable later may be missed. Rejected tokens halve each
    window down to one hour. Replays reduce by maximize on lastUpdatedTime.
    """
    assert isinstance(log_cursor, datetime)
    covered = log_cursor
    end = floor_to_tick(now() - lookback)
    if end - covered < DAY:
        return

    while covered < end:
        async for item in _orders_updated_window(
            log, client, marketplace_ids, covered,
            min(covered + window_size, end), timedelta(), Priority.BACKFILL,
        ):
            if isinstance(item, datetime):
                covered = item
                yield covered
            else:
                yield item


async def backfill_orders(
    client: SPAPIClient,
    marketplace_ids: list[str],
    start_date: datetime,
    window_size: timedelta,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[Order | PageCursor, None]:
    """
    Captures orders created up to the cutoff, as they are now, one window
    of creation time per invocation. The page cursor is the next window's
    start, current size and configured size, as
    `ISO8601|current_seconds|configured_seconds`. The first page is a plain
    ISO 8601 start, which uses window_size, as does a changed configured size.
    The window size adapts to the order volume between one hour and 30 days.

    ```
                window_start            window_end ≤ cutoff
    ──────────────────┼──────────────────────┼──────────────────▶ time (1s)
                      │                      │
    createdAfter ─────[══════════════════════╪══════════════════▶
    createdBefore ════╪══════════════════════]
    emitted ──────────[══════════════════════]
                      │                      └─ the next window, or
                      │                         incremental at the
                      │                         cutoff, starts here
                      └─ start_date, or the previous window's end
    ```

    Both bounds are inclusive, so windows share their edge second. Creation time never changes, so a window's
    membership is fixed and resuming from its start is safe. Nothing is
    checkpointed until a window is fully paged or exceeds the time budget;
    exceeding the budget saves a smaller size at the same start and returns.
    A restart mid-window re-requests it from its first page. Orders updated
    after the cutoff are captured again by the incremental task. A window can
    commit after the incremental task has committed a newer copy of one of its
    orders; the collection keeps the copy with the latest `lastUpdatedTime`,
    and on equal `lastUpdatedTime` deep-merges the copies, so a field
    missing from the later copy is kept.
    """
    assert isinstance(cutoff, datetime)
    current_size = window_size

    if page is None:
        window_start = ceil_to_tick(start_date)
    else:
        assert isinstance(page, str)
        start, *sizes = page.split("|")
        window_start = datetime.fromisoformat(start)
        if sizes and timedelta(seconds=float(sizes[1])) == window_size:
            current_size = timedelta(seconds=float(sizes[0]))

    if window_start >= cutoff:
        return

    window_end = min(window_start + current_size, cutoff)
    shrunk = False
    # A window at the one-hour floor can't shrink, so it gets twice the budget.
    budget = ORDERS_WINDOW_TIME_BUDGET.total_seconds()
    if window_end - window_start <= MIN_SHRUNK_WINDOW:
        budget = 2 * budget

    # A cutoff from the last few minutes is too recent for searchOrders' upper
    # bound. Wait it out instead of narrowing the window. The wait can't be
    # interrupted, so stopping a fresh capture may take up to SEARCH_LAG.
    wait = (window_end + SEARCH_LAG - now()).total_seconds()
    if wait > 0:
        await asyncio.sleep(wait)

    while True:
        started = client.clock()
        request_params = {
            Order.CREATED_SINCE_PARAM: to_iso(window_start),
            Order.CREATED_BEFORE_PARAM: to_iso(window_end),
        }

        count = 0
        try:
            async for item in _search_orders(
                log, client, marketplace_ids, request_params, Priority.BACKFILL
            ):
                if _more_pages(item) and client.clock() - started > budget:
                    raise OrdersWindowTimedOut
                if isinstance(item, Order):
                    count += 1
                    yield item
                elif item.createdBefore is not None and item.createdBefore < window_end:
                    # End the window where Amazon says it searched; the next one reads the rest.
                    searched = floor_to_tick(item.createdBefore)
                    if searched <= window_start:
                        raise RuntimeError(
                            f"Amazon searched orders created only up to {item.createdBefore}, "
                            f"not past the window start {window_start}."
                        )
                    log.warning(
                        "Amazon searched a shorter orders backfill window than requested",
                        {"requested_end": window_end, "searched_end": searched},
                    )
                    window_end = searched
        except (PaginationTokenRejected, OrdersWindowTimedOut) as err:
            if window_end - window_start <= MIN_SHRUNK_WINDOW:
                if isinstance(err, OrdersWindowTimedOut):
                    raise _hour_too_dense(timedelta(seconds=budget)) from err
                raise
            smaller_end = _shrunk_window_end(window_start, window_end)
            log.warning(
                (f"shrinking an orders window after exceeding the {ORDERS_WINDOW_TIME_BUDGET} budget"
                 if isinstance(err, OrdersWindowTimedOut) else
                 "shrinking an orders window after Amazon rejected its pagination token"),
                {"window_start": window_start, "window_end": window_end, "new_window_end": smaller_end},
            )
            # Re-emitting orders is safe: the collection reduces by lastUpdatedTime.
            window_end = smaller_end
            current_size = window_end - window_start
            if isinstance(err, OrdersWindowTimedOut):
                yield f"{to_iso(window_start)}|{current_size.total_seconds()}|{window_size.total_seconds()}"
                return
            shrunk = True
            continue
        break

    log.info(
        "backfilled orders window",
        {
            "window_start": window_start,
            "window_end": window_end,
            "count": count,
            "window_seconds": (window_end - window_start).total_seconds(),
            "elapsed_seconds": client.clock() - started,
        },
    )

    if window_end < cutoff:
        if not shrunk and count <= Order.PAGE_SIZE // 2:
            current_size = min(current_size * 2, max(MAX_ORDERS_BACKFILL_WINDOW, window_size))
        yield f"{to_iso(window_end)}|{current_size.total_seconds()}|{window_size.total_seconds()}"


async def _list_transactions(
    log: Logger,
    client: SPAPIClient,
    request_params: dict[str, str],
    priority: Priority,
) -> AsyncGenerator[FinancialTransaction, None]:
    """
    Yields every transaction matching `request_params` across all pages,
    including pages Amazon returns empty with a nextToken. Every region
    marketplace is included, since filtering by marketplaceId drops US
    merchant-fulfilled orders. Rejected page tokens raise PaginationTokenRejected.
    """
    params: dict[str, Any] = dict(request_params)

    while True:
        try:
            _, body = await client.get(
                log, Operation.LIST_TRANSACTIONS, FinancialTransaction.PATH, params, priority
            )
        except HTTPError as err:
            if (
                err.code == 400
                and "nextToken" in params
                and LWA_TOKEN_URL not in err.message
            ):
                raise PaginationTokenRejected(
                    "Amazon rejected a financial transactions page token. "
                    "The connector retries with smaller windows, and fails if a one-hour "
                    f"window is still rejected. Contact support if this continues.\n\n{err.message}"
                ) from err
            raise

        processor = IncrementalJsonProcessor(
            body(),
            FinancialTransaction.ITEMS_PREFIX,
            FinancialTransaction,
            ListTransactionsResponse,
            # Stamped once the response arrives, since the request may have
            # waited for a rate-limit token.
            validation_context=TransactionReadTime(now()),
        )
        async for transaction in processor:
            yield transaction

        next_token = processor.get_remainder().payload.nextToken
        if not next_token:
            return

        # A next page must repeat the arguments of the request that produced it.
        params = {**request_params, "nextToken": next_token}


async def _transactions_window(
    log: Logger,
    client: SPAPIClient,
    window_start: datetime,
    window_end: datetime,
    priority: Priority,
) -> AsyncGenerator[FinancialTransaction, None]:
    assert window_end - window_start <= MAX_TRANSACTIONS_WINDOW
    request_params = {
        FinancialTransaction.SINCE_PARAM: to_iso(window_start),
        FinancialTransaction.BEFORE_PARAM: to_iso(window_end),
    }

    count = 0
    async for transaction in _list_transactions(log, client, request_params, priority):
        count += 1
        yield transaction

    if priority == Priority.INCREMENTAL:
        log.debug(
            "fetched financial transactions window",
            {"window_start": window_start, "window_end": window_end, "count": count},
        )


async def fetch_financial_transactions(
    client: SPAPIClient,
    lag: timedelta,
    window_size: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[FinancialTransaction | LogCursor, None]:
    """
    Captures transactions posted since the cursor, one window per invocation,
    staying `lag` behind the present. The realtime subtask runs with
    TRANSACTIONS_REALTIME_LAG; the late subtask re-reads the same time with
    TRANSACTIONS_LATE_LAG, catching transactions Amazon posts late; the
    release subtasks (TRANSACTIONS_RELEASE_LAGS) and a final read at the
    configured lookback catch deferred transactions it has since released.
    Rejected page tokens halve the window, down to a one-hour floor.

    ```
                   cursor      window_end − ε  window_end ≤ horizon
    ─────────────────┼───────────────┼──────────┼──────▶ time
                     │               │          │
    postedAfter ─────[═══════════════╪══════════╪══════▶
    postedBefore ════╪═══════════════╪══════════)
    emitted ─────────[═══════════════]          │
                     │               │          └─ new cursor, excluded
                     │               │             here and read next poll
                     │               └─ last postedDate collected
                     └─ the previous window's excluded end
    ```

    postedAfter inclusive, postedBefore exclusive; windows meet at window_end.

    `horizon` is the last whole second at least `lag` before now, and ε is
    postedDate's precision. A window narrower than MIN_INCREMENTAL_WINDOW
    waits for the next poll.

    Unverified: whether releasing a deferred transaction keeps its
    postedDate. If it does, the next re-reading pass captures the release,
    and one after the lookback is missed. If it moves postedDate forward,
    the realtime pass captures it.

    Unverified: that leaving out transactionStatus returns DEFERRED,
    RELEASED and DEFERRED_RELEASED transactions alike. The model file lists
    the filter as optional and gives no default. If Amazon applies one,
    each status must be requested per window instead.
    """
    assert isinstance(log_cursor, datetime)
    cursor = log_cursor

    horizon = floor_to_tick(now() - max(lag, SEARCH_LAG))
    if horizon - cursor < MIN_INCREMENTAL_WINDOW:
        return

    window_end = min(cursor + min(window_size, MAX_TRANSACTIONS_WINDOW), horizon)
    while True:
        try:
            async for transaction in _transactions_window(
                log, client, cursor, window_end, Priority.INCREMENTAL
            ):
                yield transaction
        except PaginationTokenRejected:
            if window_end - cursor <= MIN_SHRUNK_WINDOW:
                raise
            smaller_end = _shrunk_window_end(cursor, window_end)
            log.warning(
                "shrinking a financial transactions window after Amazon rejected its page token",
                {"window_start": cursor, "window_end": window_end, "new_window_end": smaller_end},
            )
            # Re-emitting transactions is safe: the collection is keyed by transactionId.
            window_end = smaller_end
            continue
        break

    yield window_end


async def backfill_financial_transactions(
    client: SPAPIClient,
    start_date: datetime,
    window_size: timedelta,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[FinancialTransaction | PageCursor, None]:
    """
    Captures transactions posted before the cutoff, one window of posting
    time per invocation. The page cursor is the next window's start, as an
    ISO 8601 string. Rejected page tokens halve the window, down to a
    one-hour floor.

    ```
               window_start    window_end − ε  window_end ≤ cutoff
    ─────────────────┼───────────────┼──────────┼──────▶ time
                     │               │          │
    postedAfter ─────[═══════════════╪══════════╪══════▶
    postedBefore ════╪═══════════════╪══════════)
    emitted ─────────[═══════════════]          │
                     │               │          └─ the next window's start;
                     │               │             incremental starts at
                     │               │             the cutoff
                     │               └─ last postedDate collected
                     └─ start_date, or the previous window's end
    ```

    postedAfter inclusive, postedBefore exclusive; windows meet at window_end.

    ε is postedDate's precision. Nothing is checkpointed until a
    window is fully paged, so a restart mid-window re-requests it from its
    first page. Transactions posted late into the backfilled range are left
    to the re-reading subtasks, which start their passes their lag before
    the cutoff.
    """
    # Unlike backfill_orders, no time budget and no carried window size.
    assert isinstance(cutoff, datetime)

    if page is None:
        window_start = floor_to_tick(start_date)
    else:
        assert isinstance(page, str)
        window_start = datetime.fromisoformat(page)

    if window_start >= cutoff:
        return

    window_end = min(window_start + min(window_size, MAX_TRANSACTIONS_WINDOW), cutoff)

    # A window ending near the cutoff is read no sooner than the realtime pass
    # would read it, so transactions landing minutes after their postedDate
    # are not left to the late pass. This also keeps listTransactions' upper
    # bound far enough in the past. The wait can't be interrupted, so
    # stopping a fresh capture may take up to TRANSACTIONS_REALTIME_LAG.
    wait = (window_end + TRANSACTIONS_REALTIME_LAG - now()).total_seconds()
    if wait > 0:
        await asyncio.sleep(wait)

    while True:
        started = monotonic()
        count = 0
        try:
            async for transaction in _transactions_window(
                log, client, window_start, window_end, Priority.BACKFILL
            ):
                count += 1
                yield transaction
        except PaginationTokenRejected:
            if window_end - window_start <= MIN_SHRUNK_WINDOW:
                raise
            smaller_end = _shrunk_window_end(window_start, window_end)
            log.warning(
                "shrinking a financial transactions window after Amazon rejected its page token",
                {"window_start": window_start, "window_end": window_end, "new_window_end": smaller_end},
            )
            # Re-emitting transactions is safe: the collection is keyed by transactionId.
            window_end = smaller_end
            continue
        break

    log.info(
        "backfilled financial transactions window",
        {
            "window_start": window_start,
            "window_end": window_end,
            "count": count,
            "window_seconds": (window_end - window_start).total_seconds(),
            "elapsed_seconds": monotonic() - started,
        },
    )

    if window_end < cutoff:
        yield to_iso(window_end)


def _retention_floor() -> datetime:
    """The earliest createdSince that still lies inside Amazon's report retention."""
    return ceil_to_tick(now() - REPORT_RETENTION + RETENTION_MARGIN)


async def _done_reports(
    log: Logger,
    client: SPAPIClient,
    report_type: str,
    since: datetime,
    until: datetime,
    priority: Priority,
) -> list[Report]:
    """
    Returns the DONE reports of `report_type` created from `since` through
    `until`, both inclusive, oldest first, with reportId breaking ties.

    The bounds are also applied here, since the inclusivity of getReports'
    createdSince and createdUntil is unverified.
    """
    request_params = {
        "reportTypes": report_type,
        "processingStatuses": ProcessingStatus.DONE.value,
        Report.SINCE_PARAM: to_iso(since),
        Report.BEFORE_PARAM: to_iso(ceil_to_tick(until)),
    }
    reports = await list_reports(log, client, request_params, priority)
    return sorted(
        (r for r in reports if since <= r.createdTime <= until),
        key=lambda r: (r.createdTime, r.reportId),
    )


async def _report_rows(
    log: Logger,
    client: SPAPIClient,
    report: Report,
    own_fields: Iterable[str],
    priority: Priority,
    empty_is_routine: bool = False,
) -> AsyncGenerator[dict[str, Any], None]:
    """
    Yields each data row of a DONE report as its cells plus the report's
    metadata and the row's 1-based rowNumber. A file with a column named
    like one of `own_fields` fails rather than overwriting or being
    overwritten.
    """
    row_number = 0
    async for document, cells in read_report(
        log, client, report, priority, empty_is_routine=empty_is_routine
    ):
        row_number += 1
        if row_number == 1:
            clashing = set(cells) & set(own_fields)
            if clashing:
                raise RuntimeError(
                    f"report {report.reportId} ({report.reportType}) has columns named "
                    f"like the connector's own fields: {sorted(clashing)}"
                )

        yield {
            **cells,
            "reportId": report.reportId,
            "reportDocumentId": document.reportDocumentId,
            "reportCreatedTime": report.createdTime,
            "dataStartTime": report.dataStartTime,
            "dataEndTime": report.dataEndTime,
            "marketplaceIds": report.marketplaceIds,
            "rowNumber": row_number,
        }


async def _settlement_rows(
    log: Logger,
    client: SPAPIClient,
    report: Report,
    priority: Priority,
) -> AsyncGenerator[SettlementReportRow, None]:
    async for fields in _report_rows(
        log, client, report, SettlementReportRow.model_fields, priority
    ):
        yield SettlementReportRow.model_validate(
            {**fields, "summaryRow": fields["rowNumber"] == 1}
        )


async def fetch_settlement_reports(
    client: SPAPIClient,
    recent: RecentReports,
    start_date: datetime,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[SettlementReportRow | LogCursor, None]:
    """
    Captures the rows of settlement reports Amazon has created and finished
    since the cursor. Amazon generates these itself; they are never requested.

    ```
                   since            cursor+1s            horizon
    ─────────────────┼──────────────────┼───────────────────┼─▶ time (1s)
                     │                  │                   │
    createdSince ────[══════════════════╪═══════════════════╪══▶
    createdUntil ════╪══════════════════╪═══════════════════]
    emitted ─────────[══════════════════╪═══════════════════]
                     │                  │                   └─ new cursor
                     │                  └─ first second no earlier
                     │                     poll listed
                     └─ cursor+1s−overlap, raised to start_date, but
                        not past cursor+1s, and to 90 days ago; ones
                        this process read are skipped
    ```

    The overlap lists reports again that Amazon lists, or finishes, late.
    Both bounds are applied inclusively here, whatever Amazon's are; the
    overlap makes the seam between polls independent of them. start_date
    never skips reports created after the cursor: a blank start_date moves
    forward with each restart, and as with orders, reports created after
    the cutoff and before a later start_date are captured.

    The cursor asserts that every DONE report created up to it that was
    listed when it was saved has been read in full. createdTime never
    changes, so that holds across any restart gap; a restart re-reads the
    overlap, whose rows overwrite themselves by key. A report listed more
    than the overlap after its createdTime is missed here; backfilling the
    binding reads it while Amazon still keeps it. Whether Amazon ever lists
    a settlement report that late is unverified.
    createdSince never reaches past Amazon's 90-day retention.
    """
    assert isinstance(log_cursor, datetime)
    cursor = log_cursor

    horizon = floor_to_tick(now()) - TICK
    if horizon <= cursor:
        return

    since = max(
        cursor + TICK - REPORT_LISTING_OVERLAP,
        min(floor_to_tick(start_date), cursor + TICK),
    )
    if since < (floor := _retention_floor()):
        log.warning(
            "settlement reports before Amazon's 90-day retention are gone",
            {"cursor": cursor, "listed_from": floor},
        )
        since = floor

    reports = await _done_reports(
        log, client, SettlementReportRow.REPORT_TYPE, since, horizon, Priority.INCREMENTAL
    )
    recent.forget_before(since)

    for report in reports:
        if report in recent:
            continue
        async for row in _settlement_rows(log, client, report, Priority.INCREMENTAL):
            yield row
        recent.add(report)

    yield horizon


async def backfill_settlement_reports(
    client: SPAPIClient,
    recent: RecentReports,
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[SettlementReportRow | PageCursor, None]:
    """
    Captures the rows of settlement reports created before the cutoff and
    still kept by Amazon. The page cursor is the createdTime, as an ISO 8601
    string, through which every listed report has been read in full.

    ```
                   since   watermark  first unread  cutoff−1s  cutoff
    ─────────────────┼─────────┼──────────┼────────────┼────────┼──▶ time
                     │         │          │            │        │
    createdSince ────[═════════╪══════════╪════════════╪════════╪═▶
    createdUntil ════╪═════════╪══════════╪════════════]        │
    emitted ─────────┼─────────┼──────────[════════════]        │
                     │         │          │            │        └─ inc starts
                     │         │          └─ first report after watermark
                     │         └─ every report through here was read;
                     │            initially just before start_date
                     └─ the watermark (or start_date) floored to the
                        second, or the retention floor if later
    ```

    Listing bounds are inclusive here; a resume watermark is exclusive.

    Reports are read oldest first. A cursor is saved only once every
    report sharing a createdTime is read, so resuming after it, by an
    immutable value, skips nothing; createdTime's precision is unverified,
    so no tick arithmetic is applied to it. A restart mid-report reads that
    report again from its first row. The incremental task re-reads the
    overlap before the cutoff, so the seam is covered twice.
    """
    assert isinstance(cutoff, datetime)
    last_tick = cutoff - TICK

    watermark: datetime | None = None
    if page is None:
        since = floor_to_tick(start_date)
    else:
        assert isinstance(page, str)
        watermark = datetime.fromisoformat(page)
        since = floor_to_tick(watermark)

    since = max(since, _retention_floor())
    if since > last_tick:
        return

    reports = await _done_reports(
        log, client, SettlementReportRow.REPORT_TYPE, since, last_tick, Priority.BACKFILL
    )
    if watermark is not None:
        reports = [r for r in reports if r.createdTime > watermark]

    for i, report in enumerate(reports):
        if report not in recent:
            async for row in _settlement_rows(log, client, report, Priority.BACKFILL):
                yield row
            recent.add(report)

        following = reports[i + 1] if i + 1 < len(reports) else None
        if following is not None and following.createdTime != report.createdTime:
            yield report.createdTime.isoformat()

    log.debug(
        "backfilled settlement reports",
        {"window_start": since, "window_end": last_tick, "count": len(reports)},
    )


async def _all_orders_window(
    log: Logger,
    client: SPAPIClient,
    request: ReportRequest,
    report: Report | None,
    priority: Priority,
) -> AsyncGenerator[AllOrdersRow, None]:
    """
    Yields every row of `report`, the order report `request_report` gave
    for `request`, requested for all its marketplaces at once. A row's
    marketplaceIds are the ones requested, not where the order was placed:
    sellers report that Amazon also returns orders of the region's other
    marketplaces. Its `sales-channel` column names the real one. That Amazon
    returns every requested marketplace is unverified. A range Amazon
    cancelled twice, with no report, yields nothing.
    """
    count = 0
    if report is not None:
        async for fields in _report_rows(
            log, client, report, AllOrdersRow.model_fields, priority, empty_is_routine=True
        ):
            count += 1
            # Every column is kept, the buyer's ship-city, ship-state,
            # ship-postal-code, ship-country and cpf (Brazilian taxpayer
            # number) included. Users leave out fields they don't want with the
            # materialization's field selection.
            yield AllOrdersRow.model_validate(fields)

    log.debug(
        "fetched all orders window",
        {"window_start": request.data_start, "window_end": request.data_end, "count": count},
    )


async def fetch_all_orders(
    client: SPAPIClient,
    marketplace_ids: list[str],
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[AllOrdersRow | LogCursor, None]:
    """
    Captures every line of every order last updated since the cursor, from
    one requested order report per invocation.

    ```
               cursor−overlap  cursor          window_end ≤ horizon
    ──────────────────┼──────────────┼────────────────────┼──▶ time (1s)
                      │              │                    │
    dataStartTime ────[══════════════╪════════════════════╪═══▶
    dataEndTime ══════╪══════════════╪════════════════════]
    emitted ──────────[══════════════╪════════════════════]
                      │              │                    └─ new cursor
                      │              └─ the previous window's end
                      └─ re-read, so the seam is covered whichever
                         way Amazon treats each bound
    ```

    Bounds drawn inclusive; their inclusivity is unverified.

    `horizon` is the last whole second at least ALL_ORDERS_LAG before now.
    A window spans at most ALL_ORDERS_MAX_WINDOW, so after a long pause the
    cursor catches up over several invocations. A window narrower than
    MIN_INCREMENTAL_WINDOW waits for the next poll.

    Every row of the report is emitted, so an order updated in the overlap
    is emitted again from the newer report, under that report's keys. A
    restart before the new cursor is saved reuses the report requested
    before, if requested within REUSE_LOOKBACK: one of the same start that
    ends after the cursor, though the horizon has moved on. It is waited on
    or read again, under the same keys, and its end is the new cursor.
    """
    assert isinstance(log_cursor, datetime)
    cursor = log_cursor

    horizon = floor_to_tick(now() - ALL_ORDERS_LAG)
    if horizon - cursor < MIN_INCREMENTAL_WINDOW:
        return

    window_start = cursor - ALL_ORDERS_OVERLAP
    request = ReportRequest(
        AllOrdersRow.REPORT_TYPE,
        tuple(marketplace_ids),
        window_start,
        min(window_start + ALL_ORDERS_MAX_WINDOW, horizon),
        data_end_after=cursor,
    )
    report = await request_report(log, client, request, Priority.INCREMENTAL)
    async for row in _all_orders_window(log, client, request, report, Priority.INCREMENTAL):
        yield row

    # A reused report may end before the request does. Its end is the new
    # cursor; request_report checks reused bounds and fills missing created bounds.
    window_end = request.data_end if report is None else report.dataEndTime
    assert window_end is not None
    yield window_end


async def backfill_all_orders(
    client: SPAPIClient,
    marketplace_ids: list[str],
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[AllOrdersRow | PageCursor, None]:
    """
    Captures every line of every order last updated from start_date, or
    ALL_ORDERS_HISTORY_LIMIT before the request if later, to the cutoff, from
    one requested order report per invocation. The page cursor is the next
    window's start, as an ISO 8601 string.

    ```
                window_start                 window_end ≤ cutoff
    ──────────────────┼────────────────────────────┼──▶ time (1s)
                      │                            │
    dataStartTime ────[════════════════════════════╪═══▶
    dataEndTime ══════╪════════════════════════════]
    emitted ──────────[════════════════════════════]
                      │                            └─ the next window, and
                      │                               incremental, start
                      │                               the overlap before
                      └─ start_date, or the previous window's end
                         less the overlap
    ```

    Bounds drawn inclusive; their inclusivity is unverified.

    Windows span ALL_ORDERS_MAX_WINDOW and overlap by ALL_ORDERS_OVERLAP,
    so no seam depends on how Amazon treats the bounds. The cutoff is at
    least ALL_ORDERS_LAG in the past, so no window waits. A report reads
    orders as they are when it is made: one updated after its window
    appears again, as updated, in a later window or the incremental task's.
    A restart mid-window requests the same window again; the report
    requested before it is reused if it was requested within REUSE_LOOKBACK,
    so at most one window's rows are read again, under the same keys; after
    a longer gap the window is requested again and its rows come back under
    new report ids. The first window's start, when ALL_ORDERS_HISTORY_LIMIT
    moves it, changes at UTC midnight: a restart in that window across
    midnight requests it again, and its rows come back under new report ids.
    """
    assert isinstance(cutoff, datetime)

    if page is None:
        window_start = floor_to_tick(start_date)
    else:
        assert isinstance(page, str)
        window_start = datetime.fromisoformat(page)

    # Measured from now, not the cutoff: a restart may come long after it.
    # Snapped to a UTC midnight, so a restart the same day requests the same
    # first window and reuses its report.
    history_start = ceil_to_day(now() - ALL_ORDERS_HISTORY_LIMIT)
    if window_start < history_start:
        log.warning(
            "Amazon serves order reports for about two years only, so all orders starts later than requested",
            {"start_date": start_date, "window_start": history_start},
        )
        window_start = history_start

    if window_start >= cutoff:
        return

    request = ReportRequest(
        AllOrdersRow.REPORT_TYPE,
        tuple(marketplace_ids),
        window_start,
        min(window_start + ALL_ORDERS_MAX_WINDOW, cutoff),
    )
    report = await request_report(log, client, request, Priority.BACKFILL)
    async for row in _all_orders_window(log, client, request, report, Priority.BACKFILL):
        yield row

    if request.data_end < cutoff:
        yield to_iso(request.data_end - ALL_ORDERS_OVERLAP)


def _sales_and_traffic_history_start() -> datetime:
    """The earliest day Amazon serves Sales and Traffic for, with at least a day's margin."""
    return ceil_to_day(now() - SALES_AND_TRAFFIC_HISTORY_LIMIT)


class _ChunkReader:
    """The file-like reader ijson.parse_async takes, over a stream of byte chunks."""

    def __init__(self, chunks: AsyncGenerator[bytes, None]):
        self.chunks = chunks

    async def read(self, size: int) -> bytes:
        if size == 0:
            return b""
        async for chunk in self.chunks:
            if chunk:
                return chunk
        return b""


async def _sales_and_traffic_rows(
    log: Logger,
    client: SPAPIClient,
    request: ReportRequest,
    report: Report,
    priority: Priority,
) -> list[SalesAndTrafficByDate]:
    """
    The by-date entries of `report`, the Sales and Traffic report
    `request_report` gave for `request`. A report whose specification names
    other options, marketplaces or dates than `request`, as a report reused
    from getReports can, or that has a day twice, fails before any entry is
    returned, as does one without a salesAndTrafficByDate section.

    Memory use is independent of the by-ASIN section's size.
    """
    document = await read_json_report(log, client, report, priority)
    # ijson directly rather than IncrementalJsonProcessor, which keeps
    # everything outside its prefix, the by-ASIN section included, in memory
    # for get_remainder().
    spec_builder = ijson.ObjectBuilder()
    entry: ijson.ObjectBuilder | None = None
    has_dates = False
    rows: dict[str, SalesAndTrafficByDate] = {}
    # Only three parts of the document are kept: each by-date entry, built
    # one at a time; the reportSpecification; and the start of the by-date
    # array, which shows the section exists. Every other event is dropped.
    async for prefix, event, value in ijson.parse_async(_ChunkReader(document), use_float=True):
        if prefix == SalesAndTrafficByDate.ITEMS_PREFIX and event == "start_map":
            entry = ijson.ObjectBuilder()
        if entry is not None:
            entry.event(event, value)
            if prefix == SalesAndTrafficByDate.ITEMS_PREFIX and event == "end_map":
                # An entry names neither its marketplace nor its report.
                row = SalesAndTrafficByDate.model_validate(
                    {
                        **cast(dict[str, Any], entry.value),
                        "marketplaceId": request.marketplace_ids[0],
                        "reportId": report.reportId,
                        "reportCreatedTime": report.createdTime,
                    }
                )
                entry = None
                if row.date in rows:
                    raise RuntimeError(
                        f"Sales and Traffic report {report.reportId} has more than one entry for {row.date}."
                    )
                rows[row.date] = row
        elif prefix == "reportSpecification" or prefix.startswith("reportSpecification."):
            spec_builder.event(event, value)
        elif prefix == "salesAndTrafficByDate" and event == "start_array":
            has_dates = True

    if not has_dates:
        raise RuntimeError(
            f"Sales and Traffic report {report.reportId} has no salesAndTrafficByDate section."
        )
    spec = SalesAndTrafficSpecification.model_validate(spec_builder.value)
    if (
        spec.reportOptions != request.report_options
        or sorted(spec.marketplaceIds) != sorted(request.marketplace_ids)
        or spec.dataStartTime != request.data_start.date()
        or spec.dataEndTime != request.data_end.date()
    ):
        raise ReportMismatch(
            f"Sales and Traffic report {report.reportId} covers {spec.marketplaceIds} from "
            f"{spec.dataStartTime} to {spec.dataEndTime} with options {spec.reportOptions}, "
            f"not the requested {list(request.marketplace_ids)} from "
            f"{request.data_start.date()} to {request.data_end.date()} with options "
            f"{request.report_options}."
        )
    return list(rows.values())


async def _sales_and_traffic_window(
    log: Logger,
    client: SPAPIClient,
    marketplace_ids: list[str],
    start: datetime,
    end: datetime,
    priority: Priority,
) -> AsyncGenerator[SalesAndTrafficByDate, None]:
    """
    Yields every by-date entry of the UTC days from `start` up to `end`,
    from one requested report per marketplace, since a report of this type
    covers exactly one. A marketplace whose report Amazon cancels twice
    yields nothing.
    """
    for marketplace_id in marketplace_ids:
        request = ReportRequest(
            SalesAndTrafficByDate.REPORT_TYPE,
            (marketplace_id,),
            start,
            end - DAY,
            report_options=SalesAndTrafficByDate.REPORT_OPTIONS,
        )
        report = await request_report(log, client, request, priority)
        rows = (
            []
            if report is None
            else await _sales_and_traffic_rows(log, client, request, report, priority)
        )
        for row in rows:
            yield row

        log.debug(
            "fetched sales and traffic window",
            {
                "marketplace_id": marketplace_id,
                "window_start": start,
                "window_end": end,
                "count": len(rows),
            },
        )


async def fetch_sales_and_traffic_by_date(
    client: SPAPIClient,
    marketplace_ids: list[str],
    start_date: datetime,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[SalesAndTrafficByDate | LogCursor, None]:
    """
    Captures each marketplace's daily sales and traffic totals for the last
    SALES_AND_TRAFFIC_WINDOW of complete UTC days, from one requested report
    per marketplace, once a new day is complete. The cursor is the first day
    not yet read.

    ```
                 start       cursor    end − 1 day   end
    ───────────────┼────────────┼───────────┼─────────┼──▶ time (days)
                   │            │           │         │
    dataStartTime ─[════════════╪═══════════╪═════════╪══▶
    dataEndTime ═══╪════════════╪═══════════]         │
    emitted ───────[════════════╪═══════════]         │
                   │            │           │         └─ new cursor; this day
                   │            │           │            is not over
                   │            │           └─ the last complete day
                   │            └─ the days before it are read again,
                   │               in case Amazon revises them
                   └─ end − 30 days, or start_date's day, but not
                      past the cursor, or the two-year limit if later
    ```

    Bounds are dates, both inclusive: Amazon ignores the time of day.
    start_date never skips days from the cursor on: a blank start_date
    moves forward with each restart, and as with orders, days after the
    cutoff and before a later start_date are captured.

    Once caught up, each poll reads the last SALES_AND_TRAFFIC_WINDOW of
    complete days again, and the copy from the newest report is kept. A capture paused for
    longer than the window catches up a window per invocation. A range
    Amazon cancels twice is skipped, with a warning: the other polls that
    cover its days still read them, but a window skipped while catching up
    stays missing until the binding is backfilled again. A restart reads at
    most one window per marketplace again.
    """
    assert isinstance(log_cursor, datetime)
    cursor = log_cursor

    end = min(cursor + SALES_AND_TRAFFIC_WINDOW, floor_to_day(now()))
    if end <= cursor:
        return

    start = max(
        end - SALES_AND_TRAFFIC_WINDOW,
        min(floor_to_day(start_date), cursor),
        _sales_and_traffic_history_start(),
    )
    # Only a cursor more than two years old leaves no day to read.
    if start < end:
        async for row in _sales_and_traffic_window(
            log, client, marketplace_ids, start, end, Priority.INCREMENTAL
        ):
            yield row

    yield end


async def backfill_sales_and_traffic_by_date(
    client: SPAPIClient,
    marketplace_ids: list[str],
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[SalesAndTrafficByDate | PageCursor, None]:
    """
    Captures each marketplace's daily sales and traffic totals from
    start_date's UTC day, or SALES_AND_TRAFFIC_HISTORY_LIMIT before today if
    later, up to the cutoff, a UTC midnight, from one requested report per
    marketplace per invocation. The page cursor is the next window's start,
    as an ISO 8601 string.

    ```
             window_start    window_end − 1 day  window_end
    ───────────────┼──────────────────┼───────────────┼──▶ time (days)
                   │                  │               │
    dataStartTime ─[══════════════════╪═══════════════╪══▶
    dataEndTime ═══╪══════════════════]               │
    emitted ───────[══════════════════]               │
                   │                  │               └─ the next window, or
                   │                  │                  incremental at the
                   │                  │                  cutoff, starts here
                   │                  └─ the window's last day
                   └─ start_date's day or the two-year limit, if
                      later, or the previous window's end
    ```

    Bounds are dates, both inclusive: Amazon ignores the time of day.

    Windows span SALES_AND_TRAFFIC_WINDOW and end at the cutoff, the first
    day incremental reads; its first poll reads the 29 days before it
    again. A range Amazon cancels twice is skipped, with a warning: its days
    within the 29 days before the cutoff are read by that poll, and an
    earlier day, including the 30th before the cutoff, stays missing until
    the binding is backfilled again. A restart reads at most one window per
    marketplace again.
    """
    assert isinstance(cutoff, datetime)

    if page is None:
        window_start = floor_to_day(start_date)
    else:
        assert isinstance(page, str)
        window_start = datetime.fromisoformat(page)

    history_start = _sales_and_traffic_history_start()
    if window_start < history_start:
        log.warning(
            "Amazon serves Sales and Traffic for about two years only, so sales_and_traffic_by_date starts later than requested",
            {"start_date": start_date, "window_start": history_start},
        )
        window_start = history_start

    if window_start >= cutoff:
        return

    window_end = min(window_start + SALES_AND_TRAFFIC_WINDOW, cutoff)
    async for row in _sales_and_traffic_window(
        log, client, marketplace_ids, window_start, window_end, Priority.BACKFILL
    ):
        yield row

    if window_end < cutoff:
        yield to_iso(window_end)


# A listings report, read into each listed ASIN's seller SKUs and listing status.
Listings = dict[str, tuple[set[str], str | None]]

# What makes a backfill pass over an earlier listings report for an older one.
UNUSABLE_LISTINGS = (
    ReportColumnsMissing,
    ReportDocumentMissing,
    ReportEncodingError,
    ReportFailed,
    ReportTimedOut,
)


def _listings_request(
    marketplace_id: str, start: datetime, end: datetime, earliest_created: datetime | None = None
) -> ReportRequest:
    return ReportRequest(
        CatalogItem.REPORT_TYPE,
        (marketplace_id,),
        start,
        end,
        report_options={"preferredReportDocumentLocale": "en_US"},
        earliest_created=earliest_created,
    )


def _refresh_requests(
    marketplace_id: str, started: datetime, log_cursor: datetime, interval: timedelta
) -> list[ReportRequest]:
    """
    The listings report a refresh started at `started` requests, which is for
    its request bucket, then any other whose report it may reuse: the
    previous bucket's, if that is later than the last completed refresh's.
    """
    # Stable bucket times let restarts reuse reports already requested.
    report_time = (EPOCH + ((started - EPOCH) // interval) * interval).replace(
        microsecond=0
    )
    # A prior completed refresh must never supply the next refresh's snapshot.
    previous_time = report_time - interval
    completed_bucket = EPOCH + ((log_cursor - EPOCH) // interval) * interval
    times = [report_time]
    if previous_time > completed_bucket:
        times.append(previous_time)
    # Allow clock skew in Amazon's createdTime before the retention clamp.
    # Excluding the last completed refresh still relies on the dataStartTime
    # match and the previous_time > completed_bucket guard.
    earliest_created = times[-1] - RETENTION_MARGIN
    return [_listings_request(marketplace_id, time, time, earliest_created) for time in times]


def _backfill_request(marketplace_id: str, backfill_started: datetime) -> ReportRequest:
    """
    The listings report a backfill requests. Its range is the backfill's own,
    so a restart finds the report this backfill asked for and never one from
    before it. A refresh's range is empty, so this one, a second long, can't
    match a refresh's either. It ends CATALOG_BACKFILL_LAG early because Amazon
    rejects a range that ends in the future by its clock.
    """
    end = floor_to_tick(backfill_started) - CATALOG_BACKFILL_LAG
    return _listings_request(marketplace_id, end - TICK, end, now() - CATALOG_BACKFILL_REUSE)


async def _catalog_listings(
    log: Logger,
    client: SPAPIClient,
    marketplace_id: str,
    requests: list[ReportRequest],
    is_backfill: bool,
) -> tuple[Listings, datetime | None]:
    """
    One marketplace's listings, from a report one of `requests` already made,
    else from a new one the first makes. Empty if Amazon cancels that twice,
    which is taken to mean the marketplace has no listings.

    A backfill reads the newest other report instead, if there is one: Amazon
    also cancels a report requested too soon after another, and an empty
    backfill would look finished. That report's createdTime is returned too.
    """
    # Reuse relies on Amazon echoing the sent dataStartTime/dataEndTime
    # for this snapshot report, unverified until the first live run.
    report: Report | None = None
    for request in requests:
        report = await reuse_matching_report(log, client, request, Priority.INCREMENTAL)
        if report is not None:
            break
    request = requests[0]
    rejected: ReportColumnsMissing | None = None
    if report is not None and report.processingStatus == ProcessingStatus.DONE:
        try:
            return await _read_listings(log, client, report), None
        except ReportColumnsMissing as err:
            # Amazon can answer a request from its cache of the last few hours,
            # with another request's translated headers. Every restart would
            # find this report again, so reuse only one created after it. It is
            # the newest match, so that excludes any older copies too.
            log.warning(
                "requesting a new listings report, since a reused one lacks the expected columns",
                {"report_id": report.reportId, "marketplace_id": marketplace_id, "error": str(err)},
            )
            request = replace(request, earliest_created=report.createdTime + timedelta.resolution)
            rejected = err
    report = await request_report(log, client, request, Priority.INCREMENTAL)
    if report is None and is_backfill:
        older = await _older_listings(log, client, marketplace_id)
        if older is not None:
            return older
    if report is None and rejected is not None:
        # Amazon also cancels a report requested too soon after another, so
        # this doesn't show the marketplace has no listings.
        raise rejected
    return await _read_listings(log, client, report), None


async def _older_listings(
    log: Logger, client: SPAPIClient, marketplace_id: str
) -> tuple[Listings, datetime] | None:
    """
    The listings in the newest usable report Amazon still keeps for the
    marketplace, and when it was created, or None if it keeps none. A report
    Amazon is still making is waited for: it is a likely reason for a newer
    request to be cancelled as too soon. One that Amazon doesn't finish or
    aborts, or that UNUSABLE_LISTINGS otherwise covers, is passed over. Fails if
    there are only such reports, since that doesn't show the marketplace has no
    listings.
    """
    reports = await list_reports(
        log,
        client,
        {
            "reportTypes": CatalogItem.REPORT_TYPE,
            "processingStatuses": ",".join((*REUSABLE_STATUSES, ProcessingStatus.FATAL)),
            Report.SINCE_PARAM: to_iso(_retention_floor()),
        },
        Priority.INCREMENTAL,
    )
    # An aborted report fails this backfill's restarts too, but must not keep a
    # marketplace with no listings from finishing for as long as Amazon lists it.
    oldest_failure = now() - CATALOG_BACKFILL_REUSE
    unusable: Exception | None = None
    for report in sorted(reports, key=lambda r: (r.createdTime, r.reportId), reverse=True):
        if report.marketplaceIds != [marketplace_id]:
            continue
        if report.processingStatus == ProcessingStatus.FATAL and report.createdTime < oldest_failure:
            continue
        try:
            report = await finish_report(log, client, report, Priority.INCREMENTAL)
            if report.processingStatus == ProcessingStatus.CANCELLED:
                continue
            listings = await _read_listings(log, client, report)
        except UNUSABLE_LISTINGS as err:
            unusable = err
            continue
        log.warning(
            "Amazon cancelled the backfill's listings report, so an older one is used. "
            "A later refresh picks up what changed since",
            {
                "marketplace_id": marketplace_id,
                "report_id": report.reportId,
                "report_created": report.createdTime,
            },
        )
        return listings, report.createdTime
    if unusable is not None:
        raise unusable
    return None


async def _read_listings(
    log: Logger,
    client: SPAPIClient,
    report: Report | None,
) -> Listings:
    """Each listed ASIN's seller SKUs and listing status, from a listings report."""
    listings: Listings = {}
    # Amazon cancels reports with no data. Treat two cancellations as no listings
    # so empty marketplaces can finish without spending quota on every invocation.
    if report is not None:
        async for _, row in read_report(
            log,
            client,
            report,
            Priority.INCREMENTAL,
            required_columns=("asin1", "seller-sku", "status"),
        ):
            asin = row["asin1"].strip()
            if not asin:
                continue
            # SKUs may have different statuses. Prefer Active, otherwise
            # keep the first nonblank status in report order.
            skus, status = listings.setdefault(asin, (set(), None))
            if sku := row["seller-sku"].strip():
                skus.add(sku)
            row_status = row["status"].strip() or None
            listings[asin] = (
                skus,
                row_status if row_status == "Active" or status is None else status,
            )
    return listings


async def _catalog_summaries(
    log: Logger,
    client: SPAPIClient,
    marketplace_id: str,
    asins: list[str],
    listings: Listings,
    refreshed_at: datetime,
    returned: set[str],
) -> AsyncGenerator[CatalogItem, None]:
    """
    Pages searchCatalogItems over `asins`, CatalogItem.PAGE_SIZE at a time,
    and yields each ASIN's summary for `marketplace_id`. Each yielded ASIN is
    added to `returned`, so one Amazon returns twice is yielded once.
    """
    for offset in range(0, len(asins), CatalogItem.PAGE_SIZE):
        batch = asins[offset:offset + CatalogItem.PAGE_SIZE]
        params: dict[str, Any] = {
            "identifiers": ",".join(batch),
            "identifiersType": "ASIN",
            "marketplaceIds": marketplace_id,
            "includedData": "summaries",
            "pageSize": CatalogItem.PAGE_SIZE,
        }
        while True:
            try:
                _, body = await client.get(
                    log,
                    Operation.SEARCH_CATALOG_ITEMS,
                    CatalogItem.PATH,
                    params,
                    Priority.INCREMENTAL,
                )
            except HTTPError as err:
                if err.code != 403:
                    raise
                raise ReportRoleMissing(
                    "Amazon refused searchCatalogItems (HTTP 403): the likely cause is "
                    "that the application or selling account lacks the Product Listing role. "
                    "Grant the role, or disable the catalog_items binding.\n\n"
                    f"{err.message}"
                ) from err
            catalog_page = SearchCatalogItemsResponse.model_validate_json(
                b"".join([chunk async for chunk in body()])
            )
            for item in catalog_page.items:
                if item.asin not in batch or item.asin in returned:
                    continue
                summary = next(
                    (s for s in item.summaries if s.marketplaceId == marketplace_id),
                    None,
                )
                if summary is None:
                    continue
                returned.add(item.asin)
                skus, status = listings[item.asin]
                yield CatalogItem.model_validate({
                    **summary.model_dump(),
                    "asin": item.asin,
                    "marketplaceId": marketplace_id,
                    "listingStatus": status,
                    "sellerSkus": sorted(skus),
                    "refreshedAt": refreshed_at,
                })
            if not catalog_page.pagination or not catalog_page.pagination.nextToken:
                break
            params["pageToken"] = catalog_page.pagination.nextToken


async def fetch_catalog_items(
    client: SPAPIClient,
    marketplace_ids: list[str],
    interval: timedelta,
    backfill_started: datetime,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[CatalogItem | LogCursor, None]:
    """Re-emit all listed ASIN summaries after each binding interval.

    The cursor is the start of the last completed refresh. It advances only
    after all marketplaces finish, so an interrupted refresh is retried.
    A failure in any marketplace fails the refresh, and the next attempt redoes
    every marketplace. A report for the same or previous request bucket is
    reused within the retention-bounded lookback, only if its bucket is later
    than the last completed refresh's bucket. refreshedAt is the refresh start,
    not the snapshot time.

    From CATALOG_INITIAL_CURSOR, where a new binding and every backfill start,
    the refresh reads only listings reports requested since `backfill_started`,
    which is its refreshedAt however often it restarts. If Amazon cancels that
    request, it reads an older report, and refreshedAt is when that report was
    created.
    """
    assert isinstance(log_cursor, datetime)
    if interval <= timedelta():
        raise ValueError(CATALOG_INTERVAL_ERROR)
    started = now()
    if started - log_cursor < interval:
        return
    is_backfill = log_cursor == CATALOG_INITIAL_CURSOR
    # A restarted backfill reads a report as old as the backfill.
    refresh_start = backfill_started if is_backfill else started
    for marketplace_id in marketplace_ids:
        requests = (
            [_backfill_request(marketplace_id, backfill_started)]
            if is_backfill
            else _refresh_requests(marketplace_id, started, log_cursor, interval)
        )
        listings, older_report_created = await _catalog_listings(
            log, client, marketplace_id, requests, is_backfill
        )
        asins = sorted(listings)
        returned: set[str] = set()
        async for item in _catalog_summaries(
            log, client, marketplace_id, asins, listings, older_report_created or refresh_start, returned
        ):
            yield item
        missing = set(asins) - returned
        for asin in sorted(missing):
            log.debug(
                "catalog ASIN not returned",
                {"asin": asin, "marketplace_id": marketplace_id},
            )
        log.info(
            "refreshed catalog items",
            {
                "marketplace_id": marketplace_id,
                "listed_asins": len(asins),
                "emitted_asins": len(returned),
                "missing_asins": len(missing),
            },
        )
    yield started
