import functools
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture.common import (
    FetchSnapshotFn,
    Resource,
    ResourceConfig,
    ResourceState,
    SnapshotResource,
    Task,
    open_binding,
)
from estuary_cdk.flow import CaptureBinding, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource

from .api import (
    API,
    InsightsSettings,
    backfill_conversions,
    backfill_insights,
    fetch_conversions,
    fetch_insights,
    snapshot_ad_account,
    snapshot_ad_groups,
    snapshot_ads,
    snapshot_campaigns,
    snapshot_conversion_event_settings,
    snapshot_conversion_pixels,
    snapshot_custom_audiences,
    snapshot_feeds,
    snapshot_spend_limit_windows,
)
from .models import (
    CONVERSION_MODELS,
    INSIGHT_MODELS,
    Ad,
    AdAccount,
    AdGroup,
    Campaign,
    ConversionEventSetting,
    ConversionPixel,
    ConversionRow,
    CustomAudience,
    EndpointConfig,
    Feed,
    InsightRow,
    InventoryType,
    OpenAIAdsEntity,
    ProviderDenial,
    SpendLimitWindows,
)

# Snapshot every entity stream hourly: ad_groups and ads list once per parent,
# which can reach about 5k requests per run at the documented account caps.
SNAPSHOT_INTERVAL = timedelta(hours=1)
# Each insights sweep re-reads its lookback, about five requests per daily
# stream and four per hourly stream.
INSIGHTS_INTERVAL = timedelta(hours=1)
# Each conversions sweep re-emits every entity's row for every lookback day,
# and conversions finalize through daily processing.
CONVERSIONS_INTERVAL = timedelta(hours=6)


# Spend limits are readable only by postpaid-billing accounts; others get the
# generic no-access 403. Bruno: Spend Limit Windows / bare.
SPEND_LIMITS_UNAVAILABLE = ProviderDenial(
    status=403,
    message="403: User does not have access to the Ad Account.",
    type="server_error",
)
# Hotel feeds need Hotel feed API access; without it the hotel listing is a
# 404 with a misleading message. Bruno: Feeds / hotel inventory.
HOTEL_FEEDS_UNAVAILABLE = ProviderDenial(
    status=404,
    message="Invalid URL (GET /v1/feeds)",
    type="invalid_request_error",
)
# Accounts without pixel management are assumed to get 404, as Airbyte's
# connector handles them; this response has not been observed.
# Bruno: Conversion Pixels / bare.
CONVERSION_PIXELS_DISABLED_STATUS = 404


async def validate_credentials(log: Logger, http: HTTPMixin, config: EndpointConfig):
    """Confirm the configured credentials authenticate against the provider."""
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)

    try:
        await http.request(log, f"{API}/ad_account")
    except HTTPError as err:
        if err.code == 401:
            msg = f"Invalid API key. Please confirm the provided OpenAI Ads API key is correct.\n\n{err.message}"
        else:
            msg = f"Encountered error validating API key.\n\n{err.message}"

        raise ValidationError([msg])


async def _spend_limits_available(http: HTTPMixin, log: Logger) -> bool:
    try:
        await http.request(log, f"{API}{SpendLimitWindows.path}")
    except HTTPError as err:
        if not SPEND_LIMITS_UNAVAILABLE.matches(err):
            raise
        log.info(
            "spend limits are unavailable to this account (not on postpaid billing); not offering spend_limit_windows"
        )
        return False
    return True


async def _conversion_pixels_available(http: HTTPMixin, log: Logger) -> bool:
    try:
        await http.request(log, f"{API}{ConversionPixel.path}", params={"limit": 1})
    except HTTPError as err:
        if err.code != CONVERSION_PIXELS_DISABLED_STATUS:
            raise
        log.warning(
            "conversion pixels returned 404, taken to mean pixel management is not enabled for this account; not offering conversion_pixels",
            {"error": err.message},
        )
        return False
    return True


async def _readable_inventory_types(
    http: HTTPMixin, log: Logger
) -> list[InventoryType]:
    readable: list[InventoryType] = []
    for inventory_type in Feed.inventory_types:
        if inventory_type not in Feed.probed_inventory_types:
            readable.append(inventory_type)
            continue
        try:
            await http.request(
                log,
                f"{API}{Feed.path}",
                params={"inventory_type": inventory_type, "limit": 1},
            )
        except HTTPError as err:
            if not HOTEL_FEEDS_UNAVAILABLE.matches(err):
                raise
            log.info(
                "hotel feeds are unavailable to this account (no Hotel feed API access); feeds captures product feeds only"
            )
            continue
        readable.append(inventory_type)
    return readable


def _snapshot_resource(
    model: type[OpenAIAdsEntity], fetch_snapshot: FetchSnapshotFn
) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: object,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=fetch_snapshot,
        )

    return SnapshotResource(
        name=model.name,
        open=open,
        initial_config=ResourceConfig(name=model.name, interval=SNAPSHOT_INTERVAL),
    )


def _insights_resource(
    http: HTTPMixin, model: type[InsightRow], settings: InsightsSettings
) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: object,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_insights, http, model, settings),
            fetch_page=functools.partial(backfill_insights, http, model, settings),
        )

    # Report days are account-local, so the fetchers floor the cutoff to the
    # account's day: the backfill owns every day before the cutoff's, and the
    # incremental task owns that day onwards.
    cutoff = datetime.now(tz=UTC)
    return Resource(
        name=model.name,
        key=model.collection_key(),
        model=model,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
        ),
        initial_config=ResourceConfig(name=model.name, interval=INSIGHTS_INTERVAL),
        schema_inference=True,
    )


def _insights_settings(config: EndpointConfig) -> InsightsSettings:
    advanced = config.advanced
    return InsightsSettings(
        start_date=config.start_date,
        start_date_configured="start_date" in config.model_fields_set,
        lookback_days=advanced.insights_lookback_days,
        hourly_lookback_days=advanced.hourly_insights_lookback_days,
        attribution_window_days=advanced.attribution_window_days,
        view_through_attribution_window_days=advanced.view_through_attribution_window_days,
        attribution_time_basis=advanced.attribution_time_basis,
    )


def insights_resources(http: HTTPMixin, config: EndpointConfig) -> list[Resource]:
    """One stream per insights report. Offered unconditionally: a segment the
    account isn't enabled for captures nothing."""
    settings = _insights_settings(config)
    return [_insights_resource(http, model, settings) for model in INSIGHT_MODELS]


def _conversions_resource(
    http: HTTPMixin, model: type[ConversionRow], settings: InsightsSettings
) -> Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: object,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_conversions, http, model, settings),
            fetch_page=functools.partial(backfill_conversions, http, model, settings),
        )

    # Not floored: report days are account-local, so the fetchers floor the
    # cutoff to the account's day.
    cutoff = datetime.now(tz=UTC)
    return Resource(
        name=model.name,
        key=model.collection_key(),
        model=model,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
        ),
        initial_config=ResourceConfig(name=model.name, interval=CONVERSIONS_INTERVAL),
        schema_inference=True,
    )


def conversions_resources(http: HTTPMixin, config: EndpointConfig) -> list[Resource]:
    """One stream per conversions aggregation level, with the same attribution
    settings as the insights streams."""
    settings = _insights_settings(config)
    return [_conversions_resource(http, model, settings) for model in CONVERSION_MODELS]


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[Resource]:
    """Enumerate every stream the connector exposes.

    Streams a feature the account lacks would back are not offered: a snapshot
    that read nothing would delete every row it captured before.
    """
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)

    resources = [
        _snapshot_resource(AdAccount, functools.partial(snapshot_ad_account, http)),
        _snapshot_resource(Campaign, functools.partial(snapshot_campaigns, http)),
        _snapshot_resource(AdGroup, functools.partial(snapshot_ad_groups, http)),
        _snapshot_resource(Ad, functools.partial(snapshot_ads, http)),
        _snapshot_resource(
            CustomAudience, functools.partial(snapshot_custom_audiences, http)
        ),
    ]
    if await _conversion_pixels_available(http, log):
        resources.append(
            _snapshot_resource(
                ConversionPixel, functools.partial(snapshot_conversion_pixels, http)
            )
        )
    resources.append(
        _snapshot_resource(
            ConversionEventSetting,
            functools.partial(snapshot_conversion_event_settings, http),
        )
    )
    if await _spend_limits_available(http, log):
        resources.append(
            _snapshot_resource(
                SpendLimitWindows,
                functools.partial(snapshot_spend_limit_windows, http),
            )
        )
    resources.append(
        _snapshot_resource(
            Feed,
            functools.partial(
                snapshot_feeds, http, await _readable_inventory_types(http, log)
            ),
        )
    )
    resources.extend(insights_resources(http, config))
    resources.extend(conversions_resources(http, config))
    return resources
