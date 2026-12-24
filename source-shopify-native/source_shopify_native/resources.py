import asyncio
import functools
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import cast

from estuary_cdk.capture import Task
from estuary_cdk.capture.common import (
    Resource,
    ResourceConfig,
    ResourceConfigWithSchedule,
    ResourceState,
    SnapshotResource,
    open_binding,
)
from estuary_cdk.flow import (
    AccessToken,
    CaptureBinding,
    OAuth2TokenFlowSpec,
    ValidationError,
)
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource
from estuary_cdk.logger import OBSERVABLE_FIELD
from estuary_cdk.rate_limiter import AdaptiveDelayRateLimiter
from pydantic import AwareDatetime

import source_shopify_native.graphql as gql
from .graphql.bulk_job_manager import BulkJobManager

from .api import (
    backfill_incremental,
    backfill_incremental_unsorted,
    bulk_fetch_incremental,
    bulk_fetch_snapshot,
    fetch_incremental,
    fetch_incremental_unsorted,
    fetch_payouts,
    fetch_snapshot,
    snapshot_price_list_prices,
)
from .models import (
    AccessScopes,
    BaseResponseData,
    ConnectorState,
    CountryCodes,
    EndpointConfig,
    PlanName,
    ShopDetails,
    ShopifyClientCredentials,
    ShopifyDocument,
    ShopifyGraphQLResource,
    StoreCapabilities,
    StoreConfig,
    create_response_data_model,
)


class StoreInitError(Exception):
    """Raised when store initialization can't proceed."""

    def __init__(
        self, failed_stores: dict[str, BaseException], initialized_stores: list[str]
    ):
        self.failed_stores = failed_stores
        self.initialized_stores = initialized_stores
        store_errors = "\n".join(
            f"  - {store}: {error}" for store, error in failed_stores.items()
        )
        super().__init__(
            f"Failed to initialize {len(failed_stores)} store(s):\n{store_errors}"
        )


# Statuses Shopify returns for a shop that exists but can't serve Admin API requests right
# now: 402 = frozen (unpaid), 423 = locked. A misspelled store name can't produce these, so
# validation tolerates them too.
FROZEN_OR_LOCKED_STORE_STATUS_CODES: frozenset[int] = frozenset({402, 423})
# 404 = closed or deleted, but also a misspelled store name. Skipped when initializing stores
# so a closed store doesn't stop the capture, but rejected by validation so a typo fails
# loudly; a closed store must be removed from the config before the next publish.
UNAVAILABLE_STORE_STATUS_CODES: frozenset[int] = FROZEN_OR_LOCKED_STORE_STATUS_CODES | {404}


def _is_store_unavailable(error: BaseException) -> bool:
    return isinstance(error, HTTPError) and error.code in UNAVAILABLE_STORE_STATUS_CODES


class StoreHTTP(HTTPMixin):
    """Per-store HTTP wrapper that shares a parent session with per-store auth and rate limiting.

    Sets the three attributes that HTTPMixin's methods depend on:
    - inner: shared aiohttp.ClientSession from the parent (for connection pooling)
    - rate_limiter: independent per-store rate limiter
    - token_source: per-store authentication credentials

    All HTTP methods (request, request_lines, etc.) are inherited via the class hierarchy.
    """

    def __init__(self, http: HTTPMixin, token_source: TokenSource):
        # super().__init__() is intentionally not called. HTTPMixin is a pure
        # attribute-based mixin whose initialization happens via _mixin_enter()
        # context manager hooks (estuary_cdk/http.py:481), not constructors.
        # We directly set the three attributes that HTTPMixin's methods depend on.
        self.inner = http.inner
        self.rate_limiter = AdaptiveDelayRateLimiter()
        self.token_source = token_source


@dataclass(frozen=True, slots=True)
class StoreContext:
    """Context for a single Shopify store containing HTTP client, GraphQL client, and available resources."""

    http: StoreHTTP
    client: gql.ShopifyGraphQLClient
    bulk_job_manager: BulkJobManager
    capabilities: StoreCapabilities
    available_resources: set[type[ShopifyGraphQLResource]]


AUTHORIZATION_HEADER = "X-Shopify-Access-Token"


def _build_token_source(store_config: StoreConfig) -> TokenSource:
    """Construct the appropriate TokenSource based on the credential type.

    Each store gets its own independent TokenSource to avoid race conditions.

    - AccessToken (legacy shpat_* tokens): Static token, no OAuth flow needed.
    - ShopifyClientCredentials: Uses the CDK's built-in client_credentials
      OAuth2 flow with a store-specific token endpoint URL. The CDK handles
      token exchange, caching, and refresh automatically.
    """
    if isinstance(store_config.credentials, ShopifyClientCredentials):
        spec = OAuth2TokenFlowSpec(
            accessTokenUrlTemplate=f"https://{store_config.store}.myshopify.com/admin/oauth/access_token",
            accessTokenResponseMap={"access_token": "/access_token"},
        )
        return TokenSource(
            oauth_spec=spec,
            credentials=store_config.credentials,
            authorization_header=AUTHORIZATION_HEADER,
        )
    else:  # AccessToken
        return TokenSource(
            oauth_spec=None,
            credentials=store_config.credentials,
            authorization_header=AUTHORIZATION_HEADER,
        )


INCREMENTAL_RESOURCES: list[type[ShopifyGraphQLResource]] = [
    gql.AbandonedCheckouts,
    gql.Customers,
    gql.CustomerMetafields,
    gql.Products,
    gql.ProductMedia,
    gql.ProductMetafields,
    gql.ProductVariants,
    gql.ProductVariantMetafields,
    gql.ProductVariantContextualPricing,
    gql.FulfillmentOrders,
    gql.Fulfillments,
    gql.Orders,
    gql.OrderAgreements,
    gql.OrderMetafields,
    gql.OrderTransactions,
    gql.OrderRefunds,
    gql.OrderReturns,
    gql.OrderRisks,
    gql.OrderShippingLines,
    gql.InventoryItems,
    gql.InventoryLevels,
    gql.CustomCollections,
    gql.SmartCollections,
    gql.CustomCollectionMetafields,
    gql.SmartCollectionMetafields,
    gql.Locations,
    gql.LocationMetafields,
    gql.SubscriptionContracts,
    gql.Disputes,
    gql.Payouts,
    gql.BalanceTransactions,
]

PII_RESOURCES: set[type[ShopifyGraphQLResource]] = {
    gql.Customers,
    gql.Orders,
    gql.FulfillmentOrders,
}

FULL_REFRESH_RESOURCES: list[type[ShopifyGraphQLResource]] = [
    gql.StaffMembers,
    gql.Markets,
    gql.PriceLists,
    gql.PriceListPrices,
]


async def _create_store_context(
    log: Logger,
    http: HTTPMixin,
    store_config: StoreConfig,
    should_cancel_ongoing_job: bool,
    max_concurrent_bulk_ops: int,
) -> StoreContext:
    """Create context for a single store."""
    token_source = _build_token_source(store_config)
    store_http = StoreHTTP(http, token_source)
    client = gql.ShopifyGraphQLClient(store_http, store_config.store)
    bulk_job_manager = BulkJobManager(client, log, max_concurrent_bulk_ops)

    if should_cancel_ongoing_job:
        await bulk_job_manager.cancel_current()

    granted_scopes = await _get_granted_scopes(
        store_http, client.url, log, store_config.store
    )

    # Both AccessToken and ShopifyClientCredentials are custom app tokens
    # subject to plan restrictions on PII access.
    uses_custom_app_token = isinstance(
        store_config.credentials, (AccessToken, ShopifyClientCredentials)
    )
    can_access_pii = True
    is_plus_or_advanced = False
    if uses_custom_app_token:
        plan = await _get_shop_plan(store_http, client.url, log)
        can_access_pii = _plan_allows_pii(plan, log)
        is_plus_or_advanced = _plan_is_plus_or_advanced(plan)

    available_resources = _get_available_resources(
        granted_scopes, uses_custom_app_token, can_access_pii, is_plus_or_advanced
    )

    capabilities = StoreCapabilities(
        scopes=frozenset(granted_scopes),
        is_plus_or_advanced=is_plus_or_advanced,
    )

    store_context = StoreContext(
        http=store_http,
        client=client,
        bulk_job_manager=bulk_job_manager,
        capabilities=capabilities,
        available_resources=available_resources,
    )

    return store_context


def _get_available_resources(
    granted_scopes: set[str],
    uses_custom_app_token: bool,
    can_access_pii: bool,
    is_plus_or_advanced: bool,
) -> set[type[ShopifyGraphQLResource]]:
    """Determine which resources are available based on scopes and plan."""
    available: set[type[ShopifyGraphQLResource]] = set()

    for resource in INCREMENTAL_RESOURCES + FULL_REFRESH_RESOURCES:
        # Skip unless at least one scope from each qualifying set is granted
        if not resource.QUALIFYING_SCOPES or any(
            scopes.isdisjoint(granted_scopes) for scopes in resource.QUALIFYING_SCOPES
        ):
            continue
        # Skip PII resources for custom app tokens when plan doesn't allow PII
        if uses_custom_app_token and resource in PII_RESOURCES and not can_access_pii:
            continue
        # Skip resources only queryable on Plus/Advanced plans when the store
        # isn't on one.
        if resource.REQUIRES_PLUS_OR_ADVANCED_PLAN and not is_plus_or_advanced:
            continue
        available.add(resource)

    return available


def _stores_with_access_to(
    model: type[ShopifyGraphQLResource],
    store_contexts: dict[str, StoreContext],
) -> list[str]:
    """IDs of the stores that can serve `model`: their granted scopes and plan tier allow it."""
    return [
        store_id
        for store_id, ctx in store_contexts.items()
        if model in ctx.available_resources
    ]


def _create_initial_state(
    store_ids: list[str],
    start_date: AwareDatetime,
    use_backfill: bool,
) -> ResourceState:
    """Create initial state for a resource.

    State format is always dictionary-based: {"inc": {"store_id": {"cursor": "..."}}}

    This ensures consistency across all captures (new and legacy) and allows
    seamless addition of stores without requiring backfill when only state format changes.

    Args:
        store_ids: List of store IDs to create state for.
        start_date: The start date for data replication.
        use_backfill: Whether to create backfill state (for non-bulk queries).
    """
    cutoff = datetime.now(tz=UTC)

    if use_backfill:
        return ResourceState(
            inc={sid: ResourceState.Incremental(cursor=cutoff) for sid in store_ids},
            backfill={
                sid: ResourceState.Backfill(next_page=None, cutoff=cutoff)
                for sid in store_ids
            },
        )
    return ResourceState(
        inc={sid: ResourceState.Incremental(cursor=start_date) for sid in store_ids},
    )


def _migrate_flat_to_dict_state(
    state: ResourceState,
    store_id: str,
    log: Logger,
) -> bool:
    """Migrate legacy flat state format to dict-based format.

    Converts:
    - Flat: {"inc": {"cursor": "..."}, "backfill": {...}}
    - Dict: {"inc": {"store_id": {"cursor": "..."}}, "backfill": {"store_id": {...}}}

    Args:
        state: The resource state to migrate (modified in place).
        store_id: The store ID to use as the key for migrated state.
        log: Logger for info messages.

    Returns:
        True if migration was performed, False if state was already dict-based.
    """
    if not isinstance(state.inc, ResourceState.Incremental):
        return False  # Already dict-based or None

    log.info(f"Migrating from flat to dict state using store: {store_id}")

    # Convert incremental state to dict format
    state.inc = {store_id: state.inc, "cursor": None}

    # Convert backfill state
    if isinstance(state.backfill, ResourceState.Backfill):
        state.backfill = {store_id: state.backfill, "cutoff": None, "next_page": None}
    elif state.backfill is None:
        # Completed backfill in flat mode → represent as dict with None entry
        state.backfill = {store_id: None}

    return True


async def _reconcile_connector_state(
    store_ids: list[str],
    binding: CaptureBinding[ResourceConfig],
    state: ResourceState,
    initial_state: ResourceState,
    task: Task,
    legacy_store_id: str,
) -> None:
    """Reconcile connector state: migrate format if needed and add missing stores.

    This handles two scenarios:
    1. Migration from flat to dict-based state (legacy single-store captures)
    2. Adding missing store entries for newly configured stores
    """
    prev_state = deepcopy(state)

    # Step 1: Migrate flat state to dict-based if needed.
    migrated = _migrate_flat_to_dict_state(state, legacy_store_id, task.log)

    # Step 2: Add missing store entries for newly configured stores.
    should_checkpoint = migrated

    if (
        isinstance(state.inc, dict) and
        isinstance(initial_state.inc, dict)
    ):
        for store_id in store_ids:
            # If the store is not in the incremental state dict, that means that this is
            # a new store that needs to be added to the resource state.
            if store_id not in state.inc:
                task.log.info(f"Initializing new subtask state for store {store_id}.")
                state.inc[store_id] = deepcopy(initial_state.inc[store_id])

                # Not all resources use backfills (ex: bulk query resources), so only add
                # backfill state for this store if this resource uses backfills.
                if (
                    isinstance(state.backfill, dict) and
                    isinstance(initial_state.backfill, dict)
                ):
                    state.backfill[store_id] = deepcopy(
                        initial_state.backfill[store_id]
                    )
                should_checkpoint = True

    if should_checkpoint:
        task.log.info(
            f"Checkpointing state to ensure any new state is persisted for {binding.stateKey}.",
            {
                "prevState": prev_state,
                "newState": state,
            },
        )
        await task.checkpoint(ConnectorState(bindingStateV1={binding.stateKey: state}))


async def _get_shop_plan(
    http: HTTPMixin, url: str, log: Logger
) -> ShopDetails.Data.Shop.Plan:
    """Fetch the store's Shopify plan details."""
    response = ShopDetails.model_validate_json(
        await http.request(log, url, method="POST", json={"query": ShopDetails.query()})
    )
    return response.data.shop.plan


def _plan_allows_pii(plan: ShopDetails.Data.Shop.Plan, log: Logger) -> bool:
    """Check if the Shopify plan allows access to PII data."""
    if plan.partnerDevelopment or plan.shopifyPlus:
        return True

    if plan.displayName in (PlanName.BASIC, PlanName.STARTER):
        return False

    if plan.displayName in PlanName:
        return True

    log.warning(
        f"Shopify plan '{plan.displayName}' is not recognized. "
        f"Assuming PII access is supported."
    )
    return True


def _plan_is_plus_or_advanced(plan: ShopDetails.Data.Shop.Plan) -> bool:
    """Whether the plan can query fields restricted to Plus/Advanced tiers.

    Partner development stores have the same access as Plus for testing purposes.
    """
    return (
        plan.shopifyPlus
        or plan.partnerDevelopment
        or plan.displayName == PlanName.ADVANCED
    )


async def _get_granted_scopes(
    http: HTTPMixin, url: str, log: Logger, store: str
) -> set[str]:
    """Query the currentAppInstallation to determine which scopes are granted."""
    response = AccessScopes.model_validate_json(
        await http.request(
            log, url, method="POST", json={"query": AccessScopes.query()}
        )
    )
    scopes = response.get_scope_handles()
    log.info(f"Access token has scopes: {scopes}")
    # Observable so we can find captures authenticating with a public app's
    # token, which will stop working once Shopify makes those expire hourly.
    log.info(
        "Shopify app public category",
        extra={
            OBSERVABLE_FIELD: True,
            "store": store,
            "public_category": response.data.currentAppInstallation.app.publicCategory,
        },
    )
    return scopes


async def _get_country_codes(http: HTTPMixin, url: str, log: Logger) -> set[str]:
    """The country codes the API version accepts, from its `CountryCode` enum."""
    response = CountryCodes.model_validate_json(
        await http.request(log, url, method="POST", json={"query": CountryCodes.query()})
    )
    return response.get_names()


async def _validate_contextual_pricing_countries(
    log: Logger,
    store_contexts: dict[str, StoreContext],
    countries: list[str],
) -> None:
    """Reject configured countries Shopify doesn't accept, such as `UK` for `GB`. One invalid
    country fails every query that prices the variants, so it has to be caught before a poll."""
    ctx = next(iter(store_contexts.values()))
    accepted = await _get_country_codes(ctx.http, ctx.client.url, log)
    invalid = sorted(set(countries) - accepted)
    if invalid:
        raise ValidationError(
            [
                f"Contextual Pricing Countries: {', '.join(invalid)} "
                f"{'is not a country code' if len(invalid) == 1 else 'are not country codes'} "
                "Shopify accepts. Use two-letter ISO 3166-1 codes, such as GB for the United Kingdom."
            ]
        )


async def _validate_store(
    log: Logger,
    http: HTTPMixin,
    store_config: StoreConfig,
) -> str | None:
    """Validate credentials for a single store. Returns an error message or None."""
    token_source = _build_token_source(store_config)
    store_http = StoreHTTP(http, token_source)
    client = gql.ShopifyGraphQLClient(store_http, store_config.store)
    bulk_job_manager = BulkJobManager(client, log)

    try:
        await bulk_job_manager.check_connectivity()
    except HTTPError as err:
        if err.code in FROZEN_OR_LOCKED_STORE_STATUS_CODES:
            log.warning(
                f"Store '{store_config.store}' is unavailable (HTTP {err.code}) and will be skipped until it is reachable again.",
                {"error": err.message},
            )
            return None
        if err.code == 401:
            return (
                f"Store '{store_config.store}': Invalid credentials. "
                f"Please confirm the provided credentials are correct.\n\n{err.message}"
            )
        if err.code == 404:
            return (
                f"Store '{store_config.store}': Store not found. "
                f"Please confirm the store name is the prefix of your admin URL "
                f"(e.g., 'mystore' for mystore.myshopify.com), or remove the store "
                f"if it has been closed.\n\n{err.message}"
            )
        return f"Store '{store_config.store}': Encountered error validating access token.\n\n{err.message}"

    return None


async def validate_credentials(log: Logger, http: HTTPMixin, config: EndpointConfig):
    """Validate credentials for all configured stores in parallel."""
    results = await asyncio.gather(
        *[_validate_store(log, http, store_config) for store_config in config.stores],
        return_exceptions=True,
    )

    errors: list[str] = []
    for store_config, result in zip(config.stores, results):
        if isinstance(result, BaseException):
            raise RuntimeError(f"Store '{store_config.store}': {result}") from result
        if result is not None:
            errors.append(result)

    if errors:
        raise ValidationError(errors)


def _build_incremental_resource(
    model: type[ShopifyGraphQLResource],
    stores_with_access: list[str],
    store_contexts: dict[str, StoreContext],
    config: EndpointConfig,
) -> Resource:
    """Build the incremental resource for `model`, with one subtask per store in `stores_with_access`.

    State format is always dictionary-based: {"inc": {"store_id": {...}}}

    Collection key format depends on config.advanced.should_use_composite_key:
    - True: ["/_meta/store", "/id"]
    - False: ["/id"]
    product_variant_contextual_pricing appends "/country" to either.
    """
    key = (
        ["/_meta/store", "/id"]
        if config.advanced.should_use_composite_key
        else ["/id"]
    )
    document_model: type[ShopifyGraphQLResource] = ShopifyGraphQLResource
    if model is gql.ProductVariantContextualPricing:
        # One document per variant per configured country, so the key needs the country, and the
        # discovered schema has to require it.
        key = [*key, "/country"]
        document_model = model
    use_backfill = not model.SHOULD_USE_BULK_QUERIES
    initial_state = _create_initial_state(
        stores_with_access, config.start_date, use_backfill
    )
    legacy_store_id = config._legacy_store or config.stores[0].store
    # A blank start_date defaults to 30 days before each start, which can cut into the window a
    # payouts read looks back over. So those reads only honor a start_date the config sets.
    configured_start_date = (
        config.start_date if "start_date" in config.model_fields_set else None
    )

    async def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[ResourceConfig], Resource]],
    ):
        await _reconcile_connector_state(
            stores_with_access,
            binding,
            state,
            initial_state,
            task,
            legacy_store_id=legacy_store_id,
        )

        # Warn if FulfillmentOrders has partial scope coverage
        if model == gql.FulfillmentOrders:
            fo_scopes = gql.FulfillmentOrders.QUALIFYING_SCOPES[0]
            for store_id in stores_with_access:
                granted = store_contexts[store_id].capabilities.scopes
                if fo_scopes & granted and not fo_scopes <= granted:
                    missing = fo_scopes - granted
                    task.log.warning(
                        f"Store '{store_id}': FulfillmentOrders has partial scopes. "
                        f"Missing: {missing}. Only matching fulfillment orders will be captured."
                    )

        if not model.SHOULD_USE_BULK_QUERIES and "edges" in model.QUERY.lower():
            raise RuntimeError(
                "Non-bulk queries cannot contain nested connections."
            )

        data_model = create_response_data_model(model)

        # Subtask creation is driven by fetch_changes/fetch_page dict keys
        # (from stores_with_access), NOT by state keys. Orphaned state for
        # removed stores is inert and intentionally preserved.
        fetch_changes: dict[str, functools.partial] = {}
        fetch_page: dict[str, functools.partial] = {}

        balance_transactions_binding = (
            next(
                (
                    index
                    for index, (_, resource) in enumerate(all_bindings)
                    if resource.name == gql.BalanceTransactions.NAME
                ),
                None,
            )
            if model is gql.Payouts
            else None
        )

        for store_id in stores_with_access:
            ctx = store_contexts[store_id]

            if model is gql.ProductVariantContextualPricing:
                build_query = functools.partial(
                    gql.ProductVariantContextualPricing.build_query,
                    countries=config.advanced.contextual_pricing_countries,
                )
                fetch_changes[store_id] = functools.partial(
                    fetch_incremental_unsorted,
                    ctx.client,
                    model,
                    gql.ProductVariantContextualPricingPage,
                    store_id,
                    ctx.capabilities,
                    build_query=build_query,
                )
                # The backfill reads from the epoch, not the start date: a price is current
                # state, so a variant unchanged for years still has one.
                fetch_page[store_id] = functools.partial(
                    backfill_incremental_unsorted,
                    ctx.client,
                    model,
                    gql.ProductVariantContextualPricingPage,
                    store_id,
                    ctx.capabilities,
                    datetime.fromtimestamp(0, tz=UTC),
                    build_query=build_query,
                )
            elif model is gql.Payouts:
                fetch_changes[store_id] = functools.partial(
                    fetch_payouts,
                    ctx.client,
                    create_response_data_model(gql.Payouts),
                    create_response_data_model(gql.BalanceTransactions),
                    store_id,
                    ctx.capabilities,
                    configured_start_date,
                    balance_transactions_binding,
                )
                fetch_page[store_id] = functools.partial(
                    backfill_incremental_unsorted,
                    ctx.client,
                    model,
                    data_model,
                    store_id,
                    ctx.capabilities,
                    config.start_date,
                )
            elif model.SHOULD_USE_BULK_QUERIES:
                fetch_changes[store_id] = functools.partial(
                    bulk_fetch_incremental,
                    ctx.http,
                    config.advanced.window_size,
                    ctx.bulk_job_manager,
                    model,
                    store_id,
                    ctx.capabilities,
                )
            elif model.SORT_KEY is None:
                fetch_changes[store_id] = functools.partial(
                    fetch_incremental_unsorted,
                    ctx.client,
                    model,
                    data_model,
                    store_id,
                    ctx.capabilities,
                )
                fetch_page[store_id] = functools.partial(
                    backfill_incremental_unsorted,
                    ctx.client,
                    model,
                    data_model,
                    store_id,
                    ctx.capabilities,
                    config.start_date,
                )
            else:
                fetch_changes[store_id] = functools.partial(
                    fetch_incremental,
                    ctx.client,
                    model,
                    data_model,
                    store_id,
                    ctx.capabilities,
                )
                fetch_page[store_id] = functools.partial(
                    backfill_incremental,
                    ctx.client,
                    model,
                    data_model,
                    store_id,
                    ctx.capabilities,
                    config.start_date,
                )

        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=fetch_changes,
            fetch_page=fetch_page if fetch_page else None,
        )


    return Resource(
        name=model.NAME,
        key=key,
        model=document_model,
        open=open,
        initial_state=initial_state,
        schema_inference=True,
        initial_config=ResourceConfigWithSchedule(
            name=model.NAME,
            interval=timedelta(minutes=5),
            schedule=model.BACKFILL_SCHEDULE,
        ),
    )


def _build_snapshot_resource(
    model: type[ShopifyGraphQLResource],
    stores_with_access: list[str],
    store_contexts: dict[str, StoreContext],
) -> SnapshotResource:
    """Build the snapshot resource for `model`, with one subtask per store in `stores_with_access`.

    Each is a single binding keyed on [/_meta/store, /_meta/row_id] whose snapshot
    fans out into one per-store subtask.
    """
    snapshot_key = ["/_meta/store", "/_meta/row_id"]

    async def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        _all_bindings,
    ):
        data_model = create_response_data_model(model)

        fetch_snapshot_fns: dict[str, functools.partial] = {}
        tombstones: dict[str, ShopifyDocument] = {}
        for store_id in stores_with_access:
            ctx = store_contexts[store_id]
            if model is gql.PriceListPrices:
                fetch_snapshot_fns[store_id] = functools.partial(
                    snapshot_price_list_prices,
                    ctx.client,
                    cast(type[BaseResponseData[gql.PriceListPrices]], data_model),
                    store_id,
                    ctx.capabilities,
                )
            elif model.SHOULD_USE_BULK_QUERIES:
                fetch_snapshot_fns[store_id] = functools.partial(
                    bulk_fetch_snapshot,
                    ctx.http,
                    ctx.bulk_job_manager,
                    model,
                    store_id,
                    ctx.capabilities,
                )
            else:
                fetch_snapshot_fns[store_id] = functools.partial(
                    fetch_snapshot,
                    ctx.client,
                    model,
                    data_model,
                    store_id,
                    ctx.capabilities,
                )
            # The tombstone must carry the /_meta/store discriminator so
            # deletes target the correct [store, row_id] key. The CDK only
            # fills in op/row_id.
            tombstones[store_id] = ShopifyDocument(
                _meta=ShopifyDocument.Meta(op="d", store=store_id),
            )

        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=fetch_snapshot_fns,
            tombstone=tombstones,
        )


    return SnapshotResource(
        name=model.NAME,
        key=snapshot_key,
        # ShopifyDocument's discovered schema include /_meta/store, which is
        # a necessary key component that the CDK's BaseDocument couldn't know about.
        model=ShopifyDocument,
        open=open,
        initial_config=ResourceConfigWithSchedule(
            name=model.NAME,
            interval=model.SNAPSHOT_INTERVAL,
        ),
    )


async def _initialize_store_contexts(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
    should_cancel_ongoing_job: bool,
) -> dict[str, StoreContext]:
    """Initialize every configured store in parallel, keyed by store name.

    Unavailable stores (see UNAVAILABLE_STORE_STATUS_CODES) are skipped with a warning.
    Raises StoreInitError if a store fails for any other reason, or if every store is
    unavailable.
    """
    store_contexts: dict[str, StoreContext] = {}

    # Initialize all store contexts in parallel
    results = await asyncio.gather(
        *[
            _create_store_context(
                log,
                http,
                store_config,
                should_cancel_ongoing_job,
                config.advanced.max_concurrent_bulk_ops,
            )
            for store_config in config.stores
        ],
        return_exceptions=True,
    )

    failed_stores: dict[str, BaseException] = {}
    unavailable_stores: dict[str, BaseException] = {}
    for store_config, result in zip(config.stores, results):
        if isinstance(result, BaseException) and _is_store_unavailable(result):
            log.warning(
                f"Store '{store_config.store}' is unavailable and will be skipped until it is reachable again.",
                {"error": str(result)},
            )
            unavailable_stores[store_config.store] = result
        elif isinstance(result, BaseException):
            log.error(f"Failed to initialize store '{store_config.store}': {result}")
            failed_stores[store_config.store] = result
        else:
            excluded = [
                m.NAME
                for m in INCREMENTAL_RESOURCES + FULL_REFRESH_RESOURCES
                if m not in result.available_resources
            ]
            if excluded:
                log.info(
                    f"Store '{store_config.store}' excluding {len(excluded)} stream(s) due to missing scopes or plan restrictions"
                )
            store_contexts[store_config.store] = result

    if failed_stores:
        raise StoreInitError(failed_stores, list(store_contexts.keys()))

    if not store_contexts:
        raise StoreInitError(unavailable_stores, [])

    return store_contexts


def _build_resource(
    model: type[ShopifyGraphQLResource],
    stores_with_access: list[str],
    store_contexts: dict[str, StoreContext],
    config: EndpointConfig,
) -> Resource:
    if model in FULL_REFRESH_RESOURCES:
        return _build_snapshot_resource(model, stores_with_access, store_contexts)
    elif model in INCREMENTAL_RESOURCES:
        return _build_incremental_resource(model, stores_with_access, store_contexts, config)
    raise RuntimeError(
        f"Implementation error: {model.__name__} is in neither INCREMENTAL_RESOURCES nor FULL_REFRESH_RESOURCES."
    )


async def discovered_resources(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
) -> list[Resource]:
    store_contexts = await _initialize_store_contexts(
        log, http, config, should_cancel_ongoing_job=False
    )

    countries = config.advanced.contextual_pricing_countries
    if countries:
        await _validate_contextual_pricing_countries(log, store_contexts, countries)

    resources: list[Resource] = []
    for model in INCREMENTAL_RESOURCES + FULL_REFRESH_RESOURCES:
        # The stream prices variants in the configured countries, so it needs at least one.
        if model is gql.ProductVariantContextualPricing and not countries:
            continue

        stores_with_access = _stores_with_access_to(model, store_contexts)
        if stores_with_access:
            resources.append(
                _build_resource(model, stores_with_access, store_contexts, config)
            )

    log.info(
        f"Discovered {len(resources)} stream(s) across {len(store_contexts)} store(s)"
    )

    return resources


async def bound_resources(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
    bound_stream_names: set[str],
    should_cancel_ongoing_job: bool = False,
) -> list[Resource]:
    store_contexts = await _initialize_store_contexts(
        log, http, config, should_cancel_ongoing_job
    )

    resources: list[Resource] = []
    for model in INCREMENTAL_RESOURCES + FULL_REFRESH_RESOURCES:
        if model.NAME not in bound_stream_names:
            continue

        stores_with_access = _stores_with_access_to(model, store_contexts)
        if not stores_with_access:
            # Build the resource anyway so the binding resolves and opens idle instead of
            # failing validation and the whole capture.
            log.warning(
                f"No initialized store can serve bound stream '{model.NAME}'. Its binding will be idle."
            )
        elif model is gql.ProductVariantContextualPricing:
            countries = config.advanced.contextual_pricing_countries
            if countries:
                await _validate_contextual_pricing_countries(log, store_contexts, countries)
            else:
                log.warning(
                    f"Bound stream '{model.NAME}' has no Contextual Pricing Countries to price "
                    "variants in. Its binding will be idle."
                )
                stores_with_access = []

        resources.append(
            _build_resource(model, stores_with_access, store_contexts, config)
        )

    return resources
