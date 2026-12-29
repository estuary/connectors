import functools
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import Any, cast

from estuary_cdk.capture import Task, request
from estuary_cdk.capture.common import (
    AssociatedDocument,
    Resource,
    ResourceState as GenericResourceState,
    open_binding,
)
from estuary_cdk.flow import CaptureBinding, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource

from .api import (
    ALL_ORDERS_LAG,
    ALL_ORDERS_MIN_INTERVAL,
    ALL_ORDERS_OVERLAP,
    CATALOG_INITIAL_CURSOR,
    CATALOG_INTERVAL_ERROR,
    CATALOG_MIN_INTERVAL,
    TICK,
    TRANSACTIONS_LATE_LAG,
    TRANSACTIONS_REALTIME_LAG,
    TRANSACTIONS_RELEASE_LAGS,
    backfill_all_orders,
    backfill_financial_transactions,
    backfill_orders,
    backfill_sales_and_traffic_by_date,
    backfill_settlement_reports,
    ceil_to_tick,
    fetch_all_orders,
    fetch_catalog_items,
    fetch_financial_transactions,
    fetch_orders,
    fetch_orders_sweep,
    fetch_sales_and_traffic_by_date,
    fetch_settlement_reports,
    floor_to_day,
    floor_to_tick,
)
from .client import SPAPIClient
from .models import (
    OAUTH2_SPEC,
    AllOrdersRow,
    AmazonResourceConfig,
    CatalogItem,
    ConnectorState,
    EndpointConfig,
    FinancialTransaction,
    Order,
    ResourceState,
    SalesAndTrafficByDate,
    SettlementReportRow,
    lwa_credentials,
)
from .order_tables import ORDER_TABLES, OrderTable
from .reports import REPORT_MARKETPLACE_LIMIT, RecentReports

ACCESS_TOKEN_HEADER = "x-amz-access-token"

RAW_ORDERS = "raw_orders"

# Subtasks of the financial transactions stream. The realtime pass reads
# transactions soon after they post; the late pass reads the same time again
# for transactions Amazon posts late (it says up to 48 hours); the release
# passes (TRANSACTIONS_RELEASE_LAGS) and the lookback pass, a final read a
# configured distance behind, find deferred transactions Amazon has released.
REALTIME = "realtime"
LATE = "late"
LOOKBACK = "lookback"

# Orders re-read recent updates independently of their realtime cursor.
SWEEP = "sweep"


def _client(http: HTTPMixin, config: EndpointConfig) -> SPAPIClient:
    http.token_source = TokenSource(
        oauth_spec=OAUTH2_SPEC,
        credentials=lwa_credentials(config.credentials),
        authorization_header=ACCESS_TOKEN_HEADER,
    )
    return SPAPIClient(
        http=http, base_url=config.region.host(config.advanced.sandbox)
    )


async def validate_credentials(log: Logger, http: HTTPMixin, config: EndpointConfig):
    client = _client(http, config)

    try:
        participating = await client.participating_marketplaces(log)
    except HTTPError as err:
        # Login with Amazon rejects bad client credentials or refresh tokens
        # with 400 or 401; SP-API rejects an unauthorized application with 403.
        if err.code not in (400, 401, 403):
            raise
        raise ValidationError(
            [
                "Invalid credentials. Please confirm the client ID, client secret and refresh token "
                "are correct, and that the selling account authorized this application in the "
                f"selected region.\n\n{err.message}"
            ]
        )

    if config.advanced.sandbox:
        log.warning("sandbox mode: skipping the marketplace participation check")
        return

    missing = [m for m in config.marketplace_ids if m not in participating]
    if missing:
        raise ValidationError(
            [
                f"The selling account does not participate in marketplace(s) {', '.join(missing)} in the {config.region} region. "
                f"Marketplaces it participates in: {', '.join(sorted(participating)) or 'none'}."
            ]
        )


def raw_orders(
    log: Logger, client: SPAPIClient, config: EndpointConfig
) -> Resource:
    # createdTime has whole seconds, so the first one counted is start_date's
    # second, rounded up.
    first_page = ceil_to_tick(config.start_date).isoformat()

    async def open(
        binding: CaptureBinding[AmazonResourceConfig],
        binding_index: int,
        state: GenericResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    ):
        await _extend_scheduled_backfill(task, binding, state, first_page)
        tables = {
            index: ORDER_TABLES[resource.name]
            for index, (_, resource) in enumerate(all_bindings)
            if resource.name in ORDER_TABLES
        }
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes={
                REALTIME: _filling_order_tables(tables, functools.partial(
                    fetch_orders,
                    client,
                    config.marketplace_ids,
                    config.advanced.window_size,
                    config.advanced.overlap,
                )),
                SWEEP: _filling_order_tables(tables, functools.partial(
                    fetch_orders_sweep,
                    client,
                    config.marketplace_ids,
                    config.advanced.orders_lookback,
                    config.advanced.window_size,
                )),
            },
            fetch_page=_filling_order_tables(tables, functools.partial(
                backfill_orders,
                client,
                config.marketplace_ids,
                config.start_date,
                config.advanced.window_size,
            )),
        )

    cutoff = datetime.now(tz=UTC).replace(microsecond=0)

    # Each backfill's first page is start_date, saved with the initial state
    # before any work: a blank start_date moves on every restart, so a restart
    # inside the first window would otherwise skip the days it moved past.
    #
    # The sweep starts its lookback before the cutoff, for orders updated just
    # before the capture started that Amazon made searchable after the backfill
    # had read them. Never before start_date.
    sweep_start = max(
        cutoff - config.advanced.orders_lookback,
        min(ceil_to_tick(config.start_date), cutoff),
    )
    return Resource(
        name=RAW_ORDERS,
        key=["/orderId"],
        model=Order,
        open=open,
        initial_state=ResourceState(
            marketplaces=sorted(config.marketplace_ids),
            inc={
                REALTIME: ResourceState.Incremental(cursor=cutoff - TICK),
                SWEEP: ResourceState.Incremental(cursor=sweep_start),
            },
            backfill=ResourceState.Backfill(
                next_page=first_page, cutoff=cutoff
            ),
        ),
        initial_config=AmazonResourceConfig(
            name=RAW_ORDERS, interval=timedelta(minutes=15)
        ),
        schema_inference=True,
    )


def _filling_order_tables(
    tables: dict[int, OrderTable],
    fetch: Callable[..., AsyncGenerator[Any, None]],
) -> Callable[..., AsyncGenerator[Any, None]]:
    """
    `fetch`, following each order it yields with that order's rows in every
    enabled order table. `tables` is keyed by binding index. The rows are
    checkpointed with the order, so the tables can't fall behind raw_orders.
    """
    if not tables:
        return fetch

    # The CDK tells kinds of fetch functions apart by their signature, which
    # wraps() carries over.
    @functools.wraps(fetch)
    async def fetch_and_fill(log: Logger, *cursors: Any) -> AsyncGenerator[Any, None]:
        async for item in fetch(log, *cursors):
            yield item
            if isinstance(item, Order):
                for binding_index, table in tables.items():
                    for row in table.rows(log, item):
                        yield AssociatedDocument(doc=row, binding=binding_index)

    return fetch_and_fill


def order_table(table: OrderTable) -> Resource:
    """A binding that reads nothing itself: raw_orders fills it."""

    async def open(
        binding: CaptureBinding[AmazonResourceConfig],
        binding_index: int,
        state: GenericResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    ):
        task.sourced_schema(binding_index, table.model.sourced_schema())
        await task.checkpoint(ConnectorState())
        open_binding(binding, binding_index, state, task)

    return Resource(
        name=table.name,
        key=table.key,
        model=table.model,
        open=open,
        initial_state=ResourceState(),
        initial_config=AmazonResourceConfig(
            name=table.name, interval=timedelta(minutes=15)
        ),
        schema_inference=True,
        # Discovered disabled: the rows repeat much of what raw_orders captures,
        # which adds to the data volume.
        disable=True,
    )


def restart_backfills(
    log: Logger,
    open: request.Open[EndpointConfig, AmazonResourceConfig, ConnectorState],
    resolved: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
) -> ConnectorState | None:
    """
    Backfills running streams again when a marketplace or an order table is
    added. Neither would get any history otherwise, with no sign of the gap.

    Updates `open.state`, and returns the same change to be checkpointed before
    any binding opens. Everything is saved together: a crash after a stream's
    new list of marketplaces, or a new table's state, was saved but before its
    backfill was would leave the history looking loaded.
    """
    changes: dict[str, ResourceState | None] = {}
    _backfill_added_marketplaces(log, open, resolved, changes)
    _fill_new_order_tables(log, open, resolved, changes)
    return ConnectorState(bindingStateV1=changes) if changes else None


def _backfill_added_marketplaces(
    log: Logger,
    open: request.Open[EndpointConfig, AmazonResourceConfig, ConnectorState],
    resolved: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    changes: dict[str, ResourceState | None],
) -> None:
    """
    Backfills each stream that has not read the history of every configured
    marketplace. Its incremental sync reads an added marketplace only from its
    cursor on. A raw_orders backfill fills the order tables too.
    """
    for binding, resource in resolved:
        initial = resource.initial_state
        state = open.state.bindingStateV1.get(binding.stateKey)
        # A new stream, or one being backfilled, starts from initial_state,
        # which reads every configured marketplace.
        if initial.marketplaces is None or state is None or binding.stateKey in open.state.backfillRequests:
            continue
        if state.marketplaces == initial.marketplaces:
            continue

        # State saved before the list was kept doesn't say what was loaded.
        added = [] if state.marketplaces is None else sorted(set(initial.marketplaces) - set(state.marketplaces))
        # A removed marketplace leaves the list, so adding it back backfills
        # the updates missed meanwhile.
        state.marketplaces = initial.marketplaces
        changes[binding.stateKey] = change = ResourceState(marketplaces=state.marketplaces)
        if not added:
            continue
        state.backfill = change.backfill = _restarted_backfill(state, initial)
        log.info(
            "backfilling a stream because marketplaces were added",
            {"stream": resource.name, "added": added, "backfill_start": state.backfill.next_page},
        )
        if "start_date" not in open.capture.config.model_fields_set:
            log.warning(
                "Start Date is blank, so only the last 30 days of the added marketplaces are loaded. "
                "To load more, set an earlier Start Date and backfill the stream.",
                {"stream": resource.name, "added": added},
            )


def _fill_new_order_tables(
    log: Logger,
    open: request.Open[EndpointConfig, AmazonResourceConfig, ConnectorState],
    resolved: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    changes: dict[str, ResourceState | None],
) -> None:
    """
    Starts a raw_orders backfill when an order table is new, enabled again or
    being backfilled. Only raw_orders reads orders, so a table added after its
    backfill gets no history otherwise.
    """
    states = open.state.bindingStateV1
    enabled = {resource.name: binding.stateKey for binding, resource in resolved}
    raw_orders_key = enabled.get(RAW_ORDERS)
    if raw_orders_key is None:
        # Nothing is reading orders, so no table can fall behind.
        return

    # raw_orders keeps reading while a table is disabled. Forget the disabled
    # table's state, so it counts as new when it is enabled again.
    changes.update({
        state_key: None
        for state_key, state in states.items()
        # A state key is the resource name, then `.v` and a count once backfilled.
        if state_key.partition(".")[0] in ORDER_TABLES
        and state is not None
        and state_key not in enabled.values()
    })

    requests = open.state.backfillRequests
    unfilled = sorted(
        name
        for name, state_key in enabled.items()
        if name in ORDER_TABLES and (states.get(state_key) is None or state_key in requests)
    )
    state = states.get(raw_orders_key)
    # When raw_orders is new or being backfilled itself, that fills the tables.
    if unfilled and state is not None and raw_orders_key not in requests:
        initial = next(resource.initial_state for _, resource in resolved if resource.name == RAW_ORDERS)
        state.backfill = _restarted_backfill(state, initial)
        # Marketplaces added at the same time have already changed this state.
        change = changes.get(raw_orders_key) or ResourceState()
        change.backfill = state.backfill
        changes[raw_orders_key] = change
        log.info(
            "backfilling raw_orders to fill order tables",
            {"tables": unfilled, "orders_created_since": state.backfill.next_page},
        )
        if "start_date" not in open.capture.config.model_fields_set:
            log.warning(
                "Start Date is blank, so these order tables are filled from the last 30 days. "
                "Older orders in raw_orders may be missing from them, or out of date if a table was "
                "disabled. To include them, set an earlier Start Date and backfill the tables.",
                {"tables": unfilled},
            )


def _restarted_backfill(state: ResourceState, initial: ResourceState) -> ResourceState.Backfill:
    """
    A backfill from where `initial`, the stream's initial state, starts one to
    where its incremental sync has reached. The incremental cursors stay where
    they are: starting them again from now would skip updates made while the
    capture was stopped.
    """
    assert isinstance(initial.backfill, ResourceState.Backfill)
    start = initial.backfill.next_page
    assert isinstance(start, str)
    if isinstance(state.backfill, ResourceState.Backfill) and isinstance(state.backfill.next_page, str):
        # A backfill still running may have more to read from before Start
        # Date, which moves on every restart when blank. Orders add their
        # window sizes to a page, after a `|`.
        reached = state.backfill.next_page.split("|")[0]
        start = min(start, reached, key=datetime.fromisoformat)

    incremental = state.inc[REALTIME] if isinstance(state.inc, dict) else state.inc
    assert incremental is not None
    return ResourceState.Backfill(next_page=start, cutoff=incremental.cursor)


def financial_transactions(
    log: Logger, client: SPAPIClient, config: EndpointConfig
) -> Resource:
    lookback = config.advanced.financial_transactions_lookback
    lags = {
        REALTIME: TRANSACTIONS_REALTIME_LAG,
        LATE: TRANSACTIONS_LATE_LAG,
        # The lookback is the final read, so no other pass reads after it.
        **{name: min(lag, lookback) for name, lag in TRANSACTIONS_RELEASE_LAGS.items()},
        LOOKBACK: lookback,
    }
    first_page = floor_to_tick(config.start_date).isoformat()

    async def open(
        binding: CaptureBinding[AmazonResourceConfig],
        binding_index: int,
        state: GenericResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    ):
        await _extend_scheduled_backfill(task, binding, state, first_page)
        await _rewind_raised_lags(log, task, binding, state, lags, config.start_date)
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes={
                name: functools.partial(
                    fetch_financial_transactions,
                    client,
                    lag,
                    config.advanced.window_size,
                )
                for name, lag in lags.items()
            },
            fetch_page=functools.partial(
                backfill_financial_transactions,
                client,
                config.start_date,
                config.advanced.window_size,
            ),
        )

    # The cursor is the next window's inclusive start, so incremental begins
    # exactly where the backfill's exclusive end leaves off.
    cutoff = datetime.now(tz=UTC).replace(microsecond=0)

    # A re-reading pass starts its lag before the cutoff, but never before
    # start_date. A start_date after the cutoff starts it at the cutoff,
    # where the realtime pass also starts; as with orders, transactions
    # posted between the cutoff and a later start_date are still captured.
    def rereading_cursor(lag: timedelta) -> datetime:
        return max(cutoff - lag, min(floor_to_tick(config.start_date), cutoff))

    return Resource(
        name="financial_transactions",
        key=["/transactionId"],
        model=FinancialTransaction,
        open=open,
        initial_state=ResourceState(
            inc={
                name: ResourceState.Incremental(
                    cursor=cutoff if name == REALTIME else rereading_cursor(lag)
                )
                for name, lag in lags.items()
            },
            backfill=ResourceState.Backfill(
                next_page=first_page, cutoff=cutoff
            ),
        ),
        initial_config=AmazonResourceConfig(
            name="financial_transactions", interval=timedelta(minutes=15)
        ),
        schema_inference=True,
    )


async def _rewind_raised_lags(
    log: Logger,
    task: Task,
    binding: CaptureBinding[AmazonResourceConfig],
    state: GenericResourceState,
    lags: dict[str, timedelta],
    start_date: datetime,
) -> None:
    # A lookback raised on a running capture leaves the stored cursors of the
    # passes that follow it ahead of their new horizons. Move each back so the
    # newly covered time is read again at its new lag, rather than skipped while
    # the horizon catches up. Never before start_date. The rewound cursors are
    # checkpointed before any pass runs: the first poll after a rewind
    # finds no full window and saves nothing, so a restart before the
    # next one would otherwise rewind again from a later now.
    assert isinstance(state.inc, dict)
    rewound: dict[str, ResourceState.Incremental | None] = {}
    for name in (*TRANSACTIONS_RELEASE_LAGS, LOOKBACK):
        inc = state.inc[name]
        assert inc is not None
        cursor = cast(datetime, inc.cursor)
        earliest = max(
            floor_to_tick(datetime.now(tz=UTC) - lags[name]),
            floor_to_tick(start_date),
        )
        if earliest < cursor:
            log.info(
                "financial transactions lookback raised, re-reading from earlier",
                {"pass": name, "cursor": cursor, "rewound_to": earliest},
            )
            inc.cursor = earliest
            rewound[name] = inc
    if rewound:
        await task.checkpoint(
            ConnectorState(bindingStateV1={binding.stateKey: ResourceState(inc=rewound)})
        )


async def _extend_scheduled_backfill(
    task: Task,
    binding: CaptureBinding[AmazonResourceConfig],
    state: GenericResourceState,
    first_page: str,
) -> None:
    """
    Ends a new scheduled backfill where the realtime pass has reached. The CDK
    ends it at the oldest incremental cursor, which here is a re-reading pass's,
    so it would skip the recent records it was scheduled to refresh, or read
    nothing at all. Must run before any cursor is moved. The new end is saved,
    so a backfill that takes many restarts doesn't chase the present.
    `first_page` is where a new backfill starts.
    """
    if not (state.is_connector_initiated and isinstance(state.backfill, ResourceState.Backfill)):
        return
    assert isinstance(state.inc, dict)
    cursors = {name: cast(datetime, inc.cursor) for name, inc in state.inc.items() if inc}
    # Later opens find the cutoff already moved past the oldest cursor. That
    # cursor can catch up with it before a long backfill ends, but by then the
    # backfill is past its first page.
    is_new = state.backfill.next_page == first_page and state.backfill.cutoff == min(cursors.values())
    if is_new and state.backfill.cutoff != cursors[REALTIME]:
        state.backfill.cutoff = cursors[REALTIME]
        await task.checkpoint(
            ConnectorState(bindingStateV1={binding.stateKey: ResourceState(backfill=state.backfill)})
        )


def settlement_reports(
    log: Logger, client: SPAPIClient, config: EndpointConfig
) -> Resource:
    def open(
        binding: CaptureBinding[AmazonResourceConfig],
        binding_index: int,
        state: GenericResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    ):
        # Shared by both tasks, so a report either has read is not
        # downloaded again by the other.
        recent = RecentReports()
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_settlement_reports,
                client,
                recent,
                config.start_date,
            ),
            fetch_page=functools.partial(
                backfill_settlement_reports,
                client,
                recent,
                config.start_date,
            ),
        )

    cutoff = datetime.now(tz=UTC).replace(microsecond=0)

    # Settlement reports aren't filtered by the configured marketplaces:
    # whether Amazon sets marketplaceIds on the reports it generates is
    # unverified, and filtering on it could drop them. Rows carry the
    # report's marketplaceIds instead.
    #
    # The binding has no backfill schedule. A scheduled backfill restarts
    # the capture and reads every report Amazon still keeps again, which is
    # 90 days of settlements each time it runs.
    return Resource(
        name="settlement_reports",
        key=["/reportId", "/rowNumber"],
        model=SettlementReportRow,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff - TICK),
            backfill=ResourceState.Backfill(
                # Saved as a watermark just before start_date, so a restart
                # before the first checkpoint keeps the original start even
                # when start_date is the default that moves forward daily.
                next_page=(
                    floor_to_tick(config.start_date) - timedelta(microseconds=1)
                ).isoformat(),
                cutoff=cutoff,
            ),
        ),
        initial_config=AmazonResourceConfig(
            name="settlement_reports", interval=timedelta(hours=1)
        ),
        schema_inference=True,
    )


def all_orders(log: Logger, client: SPAPIClient, config: EndpointConfig) -> Resource:
    def open(
        binding: CaptureBinding[AmazonResourceConfig],
        binding_index: int,
        state: GenericResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_all_orders,
                client,
                config.marketplace_ids,
            ),
            fetch_page=functools.partial(
                backfill_all_orders,
                client,
                config.marketplace_ids,
                config.start_date,
            ),
        )

    # The cutoff is ALL_ORDERS_LAG in the past, so no window, backfill or
    # incremental, ends where Amazon may still be recording updates.
    cutoff = datetime.now(tz=UTC).replace(microsecond=0) - ALL_ORDERS_LAG

    # Polled daily: each poll requests a report, and the raw_orders binding
    # already captures orders within minutes.
    return Resource(
        name="all_orders",
        key=["/reportId", "/rowNumber"],
        model=AllOrdersRow,
        open=open,
        initial_state=ResourceState(
            marketplaces=sorted(config.marketplace_ids),
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(
                next_page=floor_to_tick(config.start_date).isoformat(), cutoff=cutoff
            ),
        ),
        initial_config=AmazonResourceConfig(
            name="all_orders", interval=timedelta(days=1)
        ),
        schema_inference=True,
    )


def catalog_items(log: Logger, client: SPAPIClient, config: EndpointConfig) -> Resource:
    def open(
        binding: CaptureBinding[AmazonResourceConfig],
        binding_index: int,
        state: GenericResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    ):
        assert state.last_initialized is not None
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_catalog_items,
                client,
                config.marketplace_ids,
                binding.resourceConfig.interval,
                # When the CDK last set this state to initial_state, as it does
                # for each backfill. Saved with it, so a restart keeps it.
                state.last_initialized,
            ),
        )

    return Resource(
        name="catalog_items",
        key=["/asin", "/marketplaceId"],
        model=CatalogItem,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=CATALOG_INITIAL_CURSOR),
        ),
        initial_config=AmazonResourceConfig(
            name="catalog_items", interval=timedelta(days=1)
        ),
        schema_inference=True,
    )


def sales_and_traffic_by_date(
    log: Logger, client: SPAPIClient, config: EndpointConfig
) -> Resource:
    def open(
        binding: CaptureBinding[AmazonResourceConfig],
        binding_index: int,
        state: GenericResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[AmazonResourceConfig], Resource]],
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_sales_and_traffic_by_date,
                client,
                config.marketplace_ids,
                config.start_date,
            ),
            fetch_page=functools.partial(
                backfill_sales_and_traffic_by_date,
                client,
                config.marketplace_ids,
                config.start_date,
            ),
        )

    # Days are read whole, so the backfill ends with yesterday and
    # incremental's first new day is today, once it is over.
    cutoff = floor_to_day(datetime.now(tz=UTC))

    # Polled daily: a new day completes once a day.
    return Resource(
        name="sales_and_traffic_by_date",
        key=["/marketplaceId", "/date"],
        model=SalesAndTrafficByDate,
        open=open,
        initial_state=ResourceState(
            marketplaces=sorted(config.marketplace_ids),
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(
                next_page=floor_to_day(config.start_date).isoformat(), cutoff=cutoff
            ),
        ),
        initial_config=AmazonResourceConfig(
            name="sales_and_traffic_by_date", interval=timedelta(days=1)
        ),
        schema_inference=True,
        # Discovered disabled: the report needs the Brand Analytics role,
        # which most applications lack.
        disable=True,
    )


def validate_bindings(config: EndpointConfig, resolved: list[tuple[Any, Resource]]) -> None:
    """
    Rejects order tables that nothing would fill, catalog intervals that
    prevent report reuse, and all_orders bindings the capture could not run.
    Orders-only captures may still use up to 50 marketplaces.
    """
    errors: list[str] = []
    names = {resource.name for _, resource in resolved}
    for binding, resource in resolved:
        if resource.name in ORDER_TABLES:
            if RAW_ORDERS not in names:
                errors.append(
                    f"{resource.name} is filled from the orders {RAW_ORDERS} reads. "
                    f"Enable {RAW_ORDERS}, or disable {resource.name}."
                )
            if binding.resourceConfig.schedule:
                errors.append(
                    f"{resource.name} can't be backfilled on its own schedule. "
                    f"Set the schedule on {RAW_ORDERS}, which fills it."
                )
        if resource.name == "catalog_items" and binding.resourceConfig.interval < CATALOG_MIN_INTERVAL:
            errors.append(CATALOG_INTERVAL_ERROR)
        if resource.name != "all_orders":
            continue
        if len(config.marketplace_ids) > REPORT_MARKETPLACE_LIMIT:
            errors.append(
                f"all_orders: createReport accepts at most {REPORT_MARKETPLACE_LIMIT} marketplace IDs; "
                f"{len(config.marketplace_ids)} are configured. Disable the all_orders binding or capture fewer marketplaces."
            )
        if binding.resourceConfig.interval < ALL_ORDERS_MIN_INTERVAL:
            errors.append(
                f"all_orders needs an interval of at least {ALL_ORDERS_MIN_INTERVAL}: each poll reads "
                f"the last {ALL_ORDERS_OVERLAP} again under new keys, so every row is emitted about "
                f"1 + {ALL_ORDERS_OVERLAP} / interval times."
            )
        if binding.resourceConfig.schedule:
            errors.append(
                "all_orders cannot be re-backfilled on a schedule: each re-backfill adds new copies "
                "of every row (rows are keyed by reportId, rowNumber)."
            )
    if errors:
        raise ValidationError(errors)


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[Resource]:
    client = _client(http, config)
    return [
        raw_orders(log, client, config),
        *(order_table(table) for table in ORDER_TABLES.values()),
        financial_transactions(log, client, config),
        settlement_reports(log, client, config),
        all_orders(log, client, config),
        sales_and_traffic_by_date(log, client, config),
        catalog_items(log, client, config),
    ]
