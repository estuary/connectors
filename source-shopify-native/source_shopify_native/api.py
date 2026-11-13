import asyncio
import time
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import Any, AsyncGenerator

from estuary_cdk.capture.common import (
    LogCursor,
    PageCursor,
)
from estuary_cdk.http import HTTPMixin

from source_shopify_native.graphql.bulk_job_manager import BulkJobManager
from source_shopify_native.models import (
    BaseResponseData,
    QueryBuilder,
    ShopifyGraphQLResource,
    StoreCapabilities,
    StoreValidationContext,
    TShopifyGraphQLResource,
    create_response_data_model,
)

from .graphql.client import ShopifyGraphQLClient
from .graphql.nested_resolver import NESTED_CONNECTION_CONCURRENCY, resolve_document
from .graphql.payments.payouts import Payouts
from .graphql.price_lists import (
    PriceListPrices,
    PriceLists,
    PriceListValidationContext,
)
from .utils import dt_to_str, str_to_dt

CHECKPOINT_INTERVAL = 1_000
PAGE_SIZE = 250
TARGET_FETCH_PAGE_INVOCATION_RUN_TIME = 60 * 5  # 5 minutes


async def bulk_fetch_incremental(
    http: HTTPMixin,
    window_size: timedelta,
    bulk_job_manager: BulkJobManager,
    model: type[ShopifyGraphQLResource],
    store: str,
    capabilities: StoreCapabilities,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[ShopifyGraphQLResource | LogCursor, None]:
    assert isinstance(log_cursor, datetime)
    max_end = log_cursor + window_size
    end = min(max_end, datetime.now(tz=UTC))
    query = model.build_query(log_cursor, end, capabilities=capabilities)

    url = await bulk_job_manager.execute(model, query)

    if url is None:
        log.info(
            f"[{store}] Bulk query job found no results between {log_cursor} and {end}."
        )
        yield end
        return

    # The results URL is signed, so it doesn't need the access token.
    _, lines = await http.request_lines(log, url, with_token=False)
    ctx = StoreValidationContext(store=store)
    async for record in model.process_result(log, lines()):
        resource = model.model_validate(record, context=ctx)
        yield resource

    yield end


async def bulk_fetch_snapshot(
    http: HTTPMixin,
    bulk_job_manager: BulkJobManager,
    model: type[ShopifyGraphQLResource],
    store: str,
    capabilities: StoreCapabilities,
    log: Logger,
) -> AsyncGenerator[ShopifyGraphQLResource, None]:
    now = datetime.now(tz=UTC)
    query = model.build_query(now, now, capabilities=capabilities)

    url = await bulk_job_manager.execute(model, query)

    if url is None:
        log.info(
            f"[{store}] Bulk query job found no results for {model.__name__}."
        )
        return

    _, lines = await http.request_lines(log, url, with_token=False)
    ctx = StoreValidationContext(store=store)
    async for record in model.process_result(log, lines()):
        resource = model.model_validate(record, context=ctx)
        yield resource


async def _paginate_through_resources(
    client: ShopifyGraphQLClient,
    model: type[TShopifyGraphQLResource],
    data_model: type[BaseResponseData[TShopifyGraphQLResource]],
    start: datetime,
    end: datetime,
    store: str,
    capabilities: StoreCapabilities,
    log: Logger,
    build_query: QueryBuilder | None = None,
) -> AsyncGenerator[TShopifyGraphQLResource, None]:
    # A stream whose query depends on the config passes a `build_query` with those
    # arguments bound; every other stream builds its query with the model's own.
    if build_query is None:
        build_query = model.build_query
    after: str | None = None
    ctx = StoreValidationContext(store=store)
    # Shared across all pages of this fetch so total concurrent nested re-queries stay bounded.
    nested_sem = asyncio.Semaphore(NESTED_CONNECTION_CONCURRENCY)
    # Streams that inline nested connections use a smaller page to keep per-query cost in budget.
    page_size = model.OUTER_PAGE_SIZE or PAGE_SIZE

    while True:
        query = build_query(
            start=start,
            end=end,
            first=page_size,
            after=after,
            capabilities=capabilities,
        )

        data = await client.request(query, data_model, log, context=ctx)

        docs = data.nodes
        if model.NESTED_CONNECTIONS:
            await _stitch_nested_connections(client, model, docs, nested_sem, log)
        for doc in docs:
            yield doc

        page_info = data.page_info
        if not page_info.hasNextPage:
            return

        after = page_info.endCursor


async def _stitch_nested_connections(
    client: ShopifyGraphQLClient,
    model: type[TShopifyGraphQLResource],
    nodes: list[TShopifyGraphQLResource],
    sem: asyncio.Semaphore,
    log: Logger,
) -> None:
    """Resolve each node's nested connections in place, draining overflow under the passed-in semaphore.

    Per node, we pass the resolver a `document` view - the node's `id` plus the fields its
    connections' paths start from - referencing those fields rather than copying them. So when the
    resolver flattens a connection in place, the change lands on the node itself.
    """

    async def stitch(node: TShopifyGraphQLResource) -> None:
        # `document` carries the node's id plus the field each connection's path starts from.
        document: dict[str, Any] = {"id": getattr(node, "id", None)}
        for connection in model.NESTED_CONNECTIONS:
            key = connection.parent_path[0] if connection.parent_path else connection.field_name
            # A field the node lacks stays out of `document`, so the resolver raises on it
            # instead of reading it as null.
            if hasattr(node, key):
                document[key] = getattr(node, key)

        await resolve_document(client, document, model.NESTED_CONNECTIONS, log, sem)

        # Only root connections (an empty parent_path) need this reassignment with setattr.
        # The resolver reassigned them on `document` instead of mutating a shared object,
        # so the node still holds the pre-resolved value.
        for connection in model.NESTED_CONNECTIONS:
            if not connection.parent_path:
                setattr(node, connection.field_name, document[connection.field_name])

    await asyncio.gather(*[stitch(node) for node in nodes])


async def fetch_snapshot(
    client: ShopifyGraphQLClient,
    model: type[TShopifyGraphQLResource],
    data_model: type[BaseResponseData[TShopifyGraphQLResource]],
    store: str,
    capabilities: StoreCapabilities,
    log: Logger,
) -> AsyncGenerator[TShopifyGraphQLResource, None]:
    now = datetime.now(tz=UTC)
    async for doc in _paginate_through_resources(
        client=client,
        model=model,
        data_model=data_model,
        start=now,
        end=now,
        store=store,
        capabilities=capabilities,
        log=log,
    ):
        yield doc


async def fetch_incremental_unsorted(
    client: ShopifyGraphQLClient,
    model: type[TShopifyGraphQLResource],
    data_model: type[BaseResponseData[TShopifyGraphQLResource]],
    store: str,
    capabilities: StoreCapabilities,
    log: Logger,
    log_cursor: LogCursor,
    *,
    build_query: QueryBuilder | None = None,
) -> AsyncGenerator[TShopifyGraphQLResource | LogCursor, None]:
    assert isinstance(log_cursor, datetime)
    end = datetime.now(tz=UTC)

    last_dt = log_cursor

    async for doc in _paginate_through_resources(
        client=client,
        model=model,
        data_model=data_model,
        start=log_cursor,
        end=end,
        store=store,
        capabilities=capabilities,
        log=log,
        build_query=build_query,
    ):
        cursor_value = doc.get_cursor_value()
        if cursor_value > log_cursor:
            yield doc

            if cursor_value > last_dt:
                last_dt = cursor_value

    if last_dt != log_cursor:
        yield last_dt


async def fetch_payouts(
    client: ShopifyGraphQLClient,
    data_model: type[BaseResponseData[Payouts]],
    store: str,
    capabilities: StoreCapabilities,
    start_date: datetime | None,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[Payouts | LogCursor, None]:
    """Emit every payout issued since the last read. A day's first read starts
    Payouts.STATUS_CHANGE_WINDOW before the last read instead, so status changes after a payout
    is issued are captured without re-reading that window on every read.

                        cursor − 30 days    cursor       now
        ────────────────────────┼──────────────┼──────────┼──▶ issued_at
                                │              │          │
        issued_at:>=            │              │          │
          a day's first read ───[══════════════╪══════════╪══▶
          other reads ──────────┼──────────────[══════════╪══▶
        issued_at:<= ═══════════╪══════════════╪══════════]
                                │              │          │
                                │              │          └─ this read's start
                                │              └─ the last read's start
                                └─ a configured start_date
                                   instead, if it's later

    A read is a day's first when it starts on a later UTC day than the last read did. Both
    bounds are inclusive, and a read emits every payout they cover. The window starts from the
    cursor rather than from now, so a read after downtime still covers every payout issued
    since the last read. The cursor is yielded only after everything is read, so a read that
    fails partway is retried in full. `start_date` is None when the config leaves it blank.
    """
    assert isinstance(log_cursor, datetime)
    now = datetime.now(tz=UTC)
    start = log_cursor
    if now.date() != log_cursor.date():
        start -= Payouts.STATUS_CHANGE_WINDOW
    if start_date is not None:
        start = max(start, start_date)

    payout_count = 0
    async for payout in _paginate_through_resources(
        client=client,
        model=Payouts,
        data_model=data_model,
        start=start,
        end=now,
        store=store,
        capabilities=capabilities,
        log=log,
    ):
        yield payout
        payout_count += 1

    log.info(f"[{store}] Read {payout_count} payouts issued since {dt_to_str(start)}.")
    yield now


async def fetch_incremental(
    client: ShopifyGraphQLClient,
    model: type[TShopifyGraphQLResource],
    data_model: type[BaseResponseData[TShopifyGraphQLResource]],
    store: str,
    capabilities: StoreCapabilities,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[TShopifyGraphQLResource | LogCursor, None]:
    assert isinstance(log_cursor, datetime)
    end = datetime.now(tz=UTC)

    last_dt = log_cursor
    count = 0

    async for doc in _paginate_through_resources(
        client=client,
        model=model,
        data_model=data_model,
        start=log_cursor,
        end=end,
        store=store,
        capabilities=capabilities,
        log=log,
    ):
        cursor_value = doc.get_cursor_value()

        if cursor_value <= log_cursor:
            continue

        if count >= CHECKPOINT_INTERVAL and cursor_value > last_dt:
            yield last_dt
            count = 0

        last_dt = cursor_value
        count += 1
        yield doc

    if last_dt != log_cursor and count > 0:
        yield last_dt


async def backfill_incremental(
    client: ShopifyGraphQLClient,
    model: type[TShopifyGraphQLResource],
    data_model: type[BaseResponseData[TShopifyGraphQLResource]],
    store: str,
    capabilities: StoreCapabilities,
    start_date: datetime,
    log: Logger,
    page: PageCursor | None,
    cutoff: LogCursor,
) -> AsyncGenerator[TShopifyGraphQLResource | PageCursor, None]:
    assert isinstance(cutoff, datetime)

    if page is None:
        start = start_date
    else:
        assert isinstance(page, str)
        start = str_to_dt(page)

    last_seen_dt = start
    count = 0
    start_time = time.time()

    async for doc in _paginate_through_resources(
        client=client,
        model=model,
        data_model=data_model,
        start=start,
        end=cutoff,
        store=store,
        capabilities=capabilities,
        log=log,
    ):
        cursor_value = doc.get_cursor_value()

        if cursor_value < start:
            continue

        if cursor_value > cutoff:
            return

        if count >= CHECKPOINT_INTERVAL and cursor_value > last_seen_dt:
            yield dt_to_str(last_seen_dt)
            count = 0

            if time.time() - start_time >= TARGET_FETCH_PAGE_INVOCATION_RUN_TIME:
                return

        yield doc
        count += 1
        last_seen_dt = cursor_value


async def backfill_incremental_unsorted(
    client: ShopifyGraphQLClient,
    model: type[TShopifyGraphQLResource],
    data_model: type[BaseResponseData[TShopifyGraphQLResource]],
    store: str,
    capabilities: StoreCapabilities,
    start_date: datetime,
    log: Logger,
    page: PageCursor | None,
    cutoff: LogCursor,
    *,
    build_query: QueryBuilder | None = None,
) -> AsyncGenerator[TShopifyGraphQLResource | PageCursor, None]:
    """Reads the resources last updated between `start_date` and `cutoff`, one page per call.
    The page cursor is Shopify's `endCursor` for the page.

               start_date                      cutoff
    ────────────────┼─────────────────────────────┼───────▶ updated_at
                    │                             │
    updated_at:>= ──[═════════════════════════════╪═══════▶
    updated_at:<= ══╪═════════════════════════════]
    emitted ────────[═════════════════════════════]
                    │                             └─ later edits are the
                    │                                incremental task's
                    └─ a resource last updated before this is
                       never read

    The incremental task emits resources updated after `cutoff`, so the two meet without a gap.
    A stream whose query depends on the config passes a `build_query` with those arguments bound.
    It's keyword-only because the CDK treats a `fetch_page` that accepts a fourth positional
    argument as a recurring backfill and passes it a bool.
    """
    assert isinstance(cutoff, datetime)

    if page is not None:
        assert isinstance(page, str)

    if build_query is None:
        build_query = model.build_query
    query = build_query(
        start_date,
        cutoff,
        first=PAGE_SIZE,
        after=page,
        capabilities=capabilities,
    )
    data = await client.request(
        query, data_model, log, context=StoreValidationContext(store=store)
    )

    for doc in data.nodes:
        yield doc

    page_info = data.page_info
    if page_info.hasNextPage:
        yield page_info.endCursor


async def snapshot_price_list_prices(
    client: ShopifyGraphQLClient,
    data_model: type[BaseResponseData[PriceListPrices]],
    store: str,
    capabilities: StoreCapabilities,
    log: Logger,
) -> AsyncGenerator[PriceListPrices, None]:
    """Every price on every price list, one price list at a time in id order. Each price
    carries its price list's id. A price list deleted after it was listed reads as an empty
    page, so it is skipped."""
    price_list_ids = [
        price_list.id
        async for price_list in fetch_snapshot(
            client,
            PriceLists,
            create_response_data_model(PriceLists),
            store,
            capabilities,
            log,
        )
    ]

    for price_list_id in price_list_ids:
        ctx = PriceListValidationContext(store=store, price_list_id=price_list_id)
        after: str | None = None
        while True:
            data = await client.request(
                PriceListPrices.build_query_for_price_list(price_list_id, PAGE_SIZE, after),
                data_model,
                log,
                context=ctx,
            )
            for doc in data.nodes:
                yield doc

            page_info = data.page_info
            if not page_info.hasNextPage:
                break
            after = page_info.endCursor
