from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Annotated, Any, ClassVar, Literal

from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceConfig,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import AccessToken
from estuary_cdk.http import HTTPError
from pydantic import (
    AwareDatetime,
    BaseModel,
    Field,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic import ValidationError as PydanticValidationError

AttributionTimeBasis = Literal["ad_event_time", "conversion_time"]


class ApiKey(AccessToken):
    credentials_title: Literal["API Key"] = Field(  # type: ignore[assignment]
        default="API Key", json_schema_extra={"type": "string", "order": 0}
    )
    access_token: str = Field(
        title="API Key",
        description="An OpenAI Ads Advertiser API key, created in Ads Manager under Settings. Each key is scoped to a single ad account.",
        json_schema_extra={"secret": True, "order": 1},
    )


def default_start_date():
    dt = datetime.now(tz=UTC) - timedelta(days=30)
    return dt


class EndpointConfig(BaseModel):
    start_date: AwareDatetime = Field(
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Any data generated before this date will not be replicated. If left blank, the start date will be set to 30 days before the present. Daily reports serve the most recent 365 days, hourly and product reports about 30 days; earlier dates are skipped.",
        title="Start Date",
        default_factory=default_start_date,
    )
    credentials: ApiKey = Field(
        discriminator="credentials_title",
        title="Authentication",
    )

    class Advanced(BaseModel):
        insights_lookback_days: Annotated[
            int,
            Field(
                default=32,
                ge=1,
                le=365,
                title="Insights Lookback (Days)",
                description="Number of days re-read on every sweep for daily and segmented insights reports and for conversions reports, which restate as conversions attribute and spend finalizes. Values below the click attribution window + 2 days can miss late conversions.",
            ),
        ]
        hourly_insights_lookback_days: Annotated[
            int,
            Field(
                default=3,
                ge=1,
                le=30,
                title="Hourly Insights Lookback (Days)",
                description="Number of days re-read on every sweep for hourly insights reports. Hourly reports carry delivery metrics only, whose spend finalizes within days.",
            ),
        ]
        attribution_window_days: Annotated[
            Literal[7, 14, 30],
            Field(
                default=30,
                title="Attribution Window (Days)",
                description="Click attribution window for conversion metrics. Changing it restates conversions; re-backfill the daily insights and conversions collections afterwards.",
            ),
        ]
        view_through_attribution_window_days: Annotated[
            Literal[0, 1],
            Field(
                default=1,
                title="View-Through Attribution Window (Days)",
                description="View attribution window for conversion metrics. Changing it restates conversions; re-backfill the daily insights and conversions collections afterwards.",
            ),
        ]
        attribution_time_basis: Annotated[
            AttributionTimeBasis,
            Field(
                default="ad_event_time",
                title="Attribution Time Basis",
                description="Whether conversions are dated by the ad interaction (ad_event_time) or by the conversion itself (conversion_time). Changing it restates conversions; re-backfill the daily insights and conversions collections afterwards.",
            ),
        ]

    advanced: Advanced = Field(
        default_factory=Advanced,  # type: ignore
        title="Advanced Config",
        description="Advanced settings for the connector.",
        json_schema_extra={"advanced": True},
    )


ConnectorState = GenericConnectorState[ResourceState]


@dataclass(frozen=True)
class Stamp:
    """Fields a document carries that its API item lacks, set at validation."""

    fields: dict[str, str | None]


class OpenAIAdsEntity(BaseDocument, extra="allow"):
    name: ClassVar[str]
    path: ClassVar[str]
    page_size: ClassVar[int] = 500
    # Ascending creation order appends new rows at the end of a snapshot.
    request_params: ClassVar[dict[str, str]] = {"order": "asc"}

    @model_validator(mode="before")
    @classmethod
    def _stamp(cls, data: Any, info: ValidationInfo) -> Any:
        if isinstance(data, dict) and isinstance(info.context, Stamp):
            data.update(info.context.fields)
        return data

    @classmethod
    def list_params(cls) -> dict[str, str | int]:
        return {"limit": cls.page_size, **cls.request_params}


class AdAccount(OpenAIAdsEntity):
    name: ClassVar[str] = "ad_account"
    path: ClassVar[str] = "/ad_account"
    id: str


class Campaign(OpenAIAdsEntity):
    """Every non-archived campaign.

    Archived campaigns are not listed, so archiving a campaign removes it from
    the next snapshot and destinations see it deleted.
    """

    name: ClassVar[str] = "campaigns"
    path: ClassVar[str] = "/campaigns"
    id: str


class ChildEntity(OpenAIAdsEntity):
    """An entity listed per parent whose API items don't name that parent."""

    parent_entity: ClassVar[type[OpenAIAdsEntity]]
    # Query param that narrows a listing to one parent.
    parent_filter_param: ClassVar[str]
    # Stamped document field holding the parent id; also the audit-log entry
    # field naming it.
    parent_field: ClassVar[str]
    # Query param that narrows the audit log to this child.
    audit_filter_param: ClassVar[str]
    id: str

    @classmethod
    def parent_in(cls, entry: "AuditLogEntry") -> str | None:
        """The parent id an audit-log entry about this child names, if any."""
        raise NotImplementedError


class AdGroup(ChildEntity):
    """Every non-archived ad group, with its `campaign_id` when resolvable.

    `campaign_id` is null only when the ad group's campaign could not be
    determined. Archived ad groups are not listed, so archiving one removes it
    from the next snapshot and destinations see it deleted.
    """

    name: ClassVar[str] = "ad_groups"
    path: ClassVar[str] = "/ad_groups"
    parent_entity: ClassVar[type[OpenAIAdsEntity]] = Campaign
    parent_filter_param: ClassVar[str] = "campaign_id"
    parent_field: ClassVar[str] = "campaign_id"
    audit_filter_param: ClassVar[str] = "ad_group_id"
    campaign_id: str | None

    @classmethod
    def parent_in(cls, entry: "AuditLogEntry") -> str | None:
        return entry.campaign_id


class Ad(ChildEntity):
    """Every listed ad, with its `ad_group_id` when resolvable.

    `ad_group_id` is null only when the ad's ad group could not be determined.
    """

    name: ClassVar[str] = "ads"
    path: ClassVar[str] = "/ads"
    parent_entity: ClassVar[type[OpenAIAdsEntity]] = AdGroup
    parent_filter_param: ClassVar[str] = "ad_group_id"
    parent_field: ClassVar[str] = "ad_group_id"
    audit_filter_param: ClassVar[str] = "ad_id"
    ad_group_id: str | None

    @classmethod
    def parent_in(cls, entry: "AuditLogEntry") -> str | None:
        return entry.ad_group_id


class CustomAudience(OpenAIAdsEntity):
    name: ClassVar[str] = "custom_audiences"
    path: ClassVar[str] = "/custom_audiences"
    id: str


class ConversionPixel(OpenAIAdsEntity):
    name: ClassVar[str] = "conversion_pixels"
    path: ClassVar[str] = "/conversions/pixels"
    id: str


class ConversionEventSetting(OpenAIAdsEntity):
    name: ClassVar[str] = "conversion_event_settings"
    path: ClassVar[str] = "/conversions/event_settings"
    id: str


class SpendLimitWindows(OpenAIAdsEntity):
    """The account's spend limit configuration as one document: its date-range
    windows and its daily limit rules."""

    name: ClassVar[str] = "spend_limit_windows"
    path: ClassVar[str] = "/ad_account/spend_limit_windows"


type InventoryType = Literal["product", "hotel"]


class Feed(OpenAIAdsEntity):
    """Every feed of each inventory type the account can read, stamped with its
    `inventory_type`."""

    name: ClassVar[str] = "feeds"
    path: ClassVar[str] = "/feeds"
    # /feeds takes no `order` param.
    request_params: ClassVar[dict[str, str]] = {}
    inventory_types: ClassVar[tuple[InventoryType, ...]] = ("product", "hotel")
    # Inventory types an account may lack access to, so discovery checks them.
    probed_inventory_types: ClassVar[tuple[InventoryType, ...]] = ("hotel",)
    feed_id: str
    inventory_type: InventoryType


class ListRemainder(BaseModel, extra="allow"):
    """A list response's envelope, minus `data`."""

    has_more: bool
    # Null on an empty page.
    last_id: str | None


class EntityRef(BaseModel, extra="ignore"):
    """A listed entity's id alone."""

    id: str


class ListedItem(BaseModel, extra="allow"):
    """A listed entity in full, before its stamped fields are known."""

    id: str


class AuditLogEntry(BaseModel, extra="allow"):
    campaign_id: str | None
    ad_group_id: str | None


class AuditLogPage(BaseModel, extra="allow"):
    path: ClassVar[str] = "/audit_logs"
    # The audit log's page size cap is 100, below the entity lists' 500.
    page_size: ClassVar[int] = 100
    data: list[AuditLogEntry]


class ProviderErrorDetail(BaseModel, extra="allow"):
    message: str
    type: str


class ProviderError(BaseModel, extra="allow"):
    error: ProviderErrorDetail


@dataclass(frozen=True)
class ProviderDenial:
    """An error response the provider gives when an account lacks a feature.

    `message` must equal the provider's message, or only appear in it when
    `substring` is set; `type` is checked when given.
    """

    status: int
    message: str
    type: str | None = None
    substring: bool = False

    def matches(self, err: HTTPError) -> bool:
        if err.code != self.status or err.body is None:
            return False
        try:
            detail = ProviderError.model_validate_json(err.body).error
        except PydanticValidationError:
            return False
        if self.type is not None and detail.type != self.type:
            return False
        if self.substring:
            return self.message in detail.message
        return detail.message == self.message


class AccountTimezone(BaseModel, extra="ignore"):
    """The ad account's reporting timezone, an IANA name."""

    timezone: str


type AggregationLevel = Literal["ad_account", "campaign", "ad_group", "ad"]
type TimeGranularity = Literal["daily", "hourly"]
type Segment = Literal["country", "device", "platform", "product"]

# Each level's ancestors, outermost first, ending with the level itself.
_LEVEL_LINEAGE: dict[AggregationLevel, tuple[AggregationLevel, ...]] = {
    "ad_account": ("ad_account",),
    "campaign": ("ad_account", "campaign"),
    "ad_group": ("ad_account", "campaign", "ad_group"),
    "ad": ("ad_account", "campaign", "ad_group", "ad"),
}
_LEVEL_METADATA: dict[AggregationLevel, tuple[str, ...]] = {
    "ad_account": ("name", "url", "budget.daily", "budget.lifetime"),
    "campaign": (
        "name",
        "description",
        "status",
        "start_time",
        "end_time",
        "budget.daily",
        "budget.lifetime",
    ),
    "ad_group": ("name", "description", "status"),
    "ad": ("name", "title", "copy", "link", "status", "review_status"),
}
_DELIVERY_METRICS = (
    "impressions",
    "clicks",
    "spend",
    "spend_micros",
    "ctr",
    "cpc",
    "cpm",
)
# Viewer-time fields are never requested: they fail the whole request on
# accounts without viewer-time reporting (Bruno: Insights / view time fields
# gated). Neither are click/view-through conversion splits, which the endpoint
# can't project (Bruno: Insights / click_through_conversions not projectable).
_CONVERSION_METRICS = ("conversions",)
# Metrics served only from SALES_METRICS_FIRST_DAY: a range starting earlier
# is rejected with 400 "Sales performance fields support account-local dates
# from 2026-04-15 through <today>.", while `conversions` alone is served
# earlier (Bruno: Insights / range over 365 days). UNOBSERVABLE: which of
# `cpa` and `post_click_cvr` the bound covers, so both are held to it.
_SALES_METRICS = (
    "cpa",
    "post_click_cvr",
    "order_created_attributed_sales",
    "order_created_attributed_sales_currency",
    "order_created_roas",
)
# UNOBSERVABLE: whether this day is fixed or moves forward; if it moves,
# earlier days fail loudly.
SALES_METRICS_FIRST_DAY = date(2026, 4, 15)
# Segments accept only some conversion metrics, and hourly reports none.
_SEGMENT_CONVERSION_METRICS: dict[Segment, tuple[str, ...]] = {
    "country": ("conversions",),
    "device": ("conversions",),
    "platform": (),
    "product": (),
}
_SEGMENT_METADATA: dict[Segment, tuple[str, ...]] = {
    "country": ("country.name",),
    "device": ("device.type",),
    "platform": ("platform",),
    "product": (
        "product.feed_id",
        "product.item_id",
        "product.title",
        "product.description",
        "product.body",
        "product.brand",
        "product.seller_name",
        "product.price",
        "product.availability",
        "product.target_url",
        "product.image_url",
    ),
}


class InsightRow(BaseDocument, extra="allow"):
    """One insights row: an entity's metrics over one account-local day or
    hour, optionally broken down by a segment.

    `start_time` / `end_time` (unix seconds) bound the bucket. `readable_time`
    is the account-local day (`YYYY-MM-DD`) or hour (`YYYY-MM-DDTHH`).
    """

    name: ClassVar[str]
    path: ClassVar[str] = "/ad_account/insights"
    page_size: ClassVar[int] = 2000
    aggregation_level: ClassVar[AggregationLevel]
    time_granularity: ClassVar[TimeGranularity] = "daily"
    segment: ClassVar[Segment | None] = None
    # Row fields that, with the entity id and the bucket, identify a segment row.
    segment_key: ClassVar[tuple[str, ...]] = ()
    # Days of history the provider serves, counting today.
    retention_days: ClassVar[int] = 365
    # Days requested per call.
    window_days: ClassVar[int] = 7

    start_time: int
    end_time: int
    readable_time: str

    @classmethod
    def is_hourly(cls) -> bool:
        return cls.time_granularity == "hourly"

    @classmethod
    def collection_key(cls) -> list[str]:
        # An hourly readable_time repeats in a DST fall-back hour; start_time
        # doesn't.
        bucket = "start_time" if cls.is_hourly() else "readable_time"
        return [
            f"/{cls.aggregation_level}_id",
            f"/{bucket}",
            *(f"/{field}" for field in cls.segment_key),
        ]

    @classmethod
    def has_sales_metrics(cls) -> bool:
        return cls.segment is None and not cls.is_hourly()

    @classmethod
    def request_fields(cls, with_sales: bool) -> list[str]:
        """The `fields[]` this report requests, with its sales metrics only if
        `with_sales`."""
        lineage = _LEVEL_LINEAGE[cls.aggregation_level]
        fields = ["metadata.readable_time", "metadata.timezone"]
        fields += [f"{level}.id" for level in lineage]
        fields += [
            f"{cls.aggregation_level}.{field}"
            for field in _LEVEL_METADATA[cls.aggregation_level]
        ]

        if cls.segment is None:
            fields += [f"{cls.aggregation_level}.{m}" for m in _DELIVERY_METRICS]
            if not cls.is_hourly():
                fields += _CONVERSION_METRICS
            if with_sales and cls.has_sales_metrics():
                fields += _SALES_METRICS
        else:
            fields += _SEGMENT_METADATA[cls.segment]
            fields += [f"{cls.segment}.{m}" for m in _DELIVERY_METRICS]
            fields += _SEGMENT_CONVERSION_METRICS[cls.segment]
        return fields


def _unknown_if_null(value: Any) -> Any:
    # The provider types segment values as nullable; a null would otherwise
    # leave the row without a key.
    return "unknown" if value is None else value


class _AdAccountLevel(InsightRow):
    aggregation_level: ClassVar[AggregationLevel] = "ad_account"
    ad_account_id: str


class _CampaignLevel(_AdAccountLevel):
    aggregation_level: ClassVar[AggregationLevel] = "campaign"
    campaign_id: str


class _AdGroupLevel(_CampaignLevel):
    aggregation_level: ClassVar[AggregationLevel] = "ad_group"
    ad_group_id: str


class _AdLevel(_AdGroupLevel):
    aggregation_level: ClassVar[AggregationLevel] = "ad"
    ad_id: str


class _Hourly(InsightRow):
    time_granularity: ClassVar[TimeGranularity] = "hourly"
    retention_days: ClassVar[int] = 30
    window_days: ClassVar[int] = 1


class AdAccountInsightsDaily(_AdAccountLevel):
    name: ClassVar[str] = "ad_account_insights_daily"


class CampaignInsightsDaily(_CampaignLevel):
    name: ClassVar[str] = "campaign_insights_daily"


class AdGroupInsightsDaily(_AdGroupLevel):
    name: ClassVar[str] = "ad_group_insights_daily"


class AdInsightsDaily(_AdLevel):
    name: ClassVar[str] = "ad_insights_daily"


class AdAccountInsightsHourly(_Hourly, _AdAccountLevel):
    name: ClassVar[str] = "ad_account_insights_hourly"


class CampaignInsightsHourly(_Hourly, _CampaignLevel):
    name: ClassVar[str] = "campaign_insights_hourly"


class AdGroupInsightsHourly(_Hourly, _AdGroupLevel):
    name: ClassVar[str] = "ad_group_insights_hourly"


class AdInsightsHourly(_Hourly, _AdLevel):
    name: ClassVar[str] = "ad_insights_hourly"


class AdInsightsByCountry(_AdLevel):
    name: ClassVar[str] = "ad_insights_by_country"
    segment: ClassVar[Segment | None] = "country"
    segment_key: ClassVar[tuple[str, ...]] = ("country_name",)
    country_name: str

    _country_name = field_validator("country_name", mode="before")(_unknown_if_null)


class AdInsightsByDevice(_AdLevel):
    name: ClassVar[str] = "ad_insights_by_device"
    segment: ClassVar[Segment | None] = "device"
    segment_key: ClassVar[tuple[str, ...]] = ("device_type",)
    device_type: str

    _device_type = field_validator("device_type", mode="before")(_unknown_if_null)


class AdInsightsByPlatform(_AdLevel):
    name: ClassVar[str] = "ad_insights_by_platform"
    segment: ClassVar[Segment | None] = "platform"
    segment_key: ClassVar[tuple[str, ...]] = ("platform",)
    platform: str

    _platform = field_validator("platform", mode="before")(_unknown_if_null)


class AdInsightsByProduct(_AdLevel):
    name: ClassVar[str] = "ad_insights_by_product"
    segment: ClassVar[Segment | None] = "product"
    segment_key: ClassVar[tuple[str, ...]] = ("product_feed_id", "item_id")
    retention_days: ClassVar[int] = 30
    product_feed_id: str
    item_id: str


# Every insights stream, in registration order.
INSIGHT_MODELS: tuple[type[InsightRow], ...] = (
    AdAccountInsightsDaily,
    CampaignInsightsDaily,
    AdGroupInsightsDaily,
    AdInsightsDaily,
    AdAccountInsightsHourly,
    CampaignInsightsHourly,
    AdGroupInsightsHourly,
    AdInsightsHourly,
    AdInsightsByCountry,
    AdInsightsByDevice,
    AdInsightsByPlatform,
    AdInsightsByProduct,
)


class ConversionRow(BaseDocument, extra="allow"):
    """One entity's attributed conversions over one account-local day.

    Days without conversions are included as zero rows, so a day revised down
    to zero overwrites its earlier count.
    """

    name: ClassVar[str]
    path: ClassVar[str] = "/conversions/insights"
    aggregation_level: ClassVar[AggregationLevel]
    # Days back the provider serves; conversion entities come from the daily
    # insights report, which keeps 365 days.
    retention_days: ClassVar[int] = 365
    # Rows one response may hold; a request for more is rejected.
    row_limit: ClassVar[int] = 2000
    # Entity ids sent per request. The provider documents no cap on
    # `entity_ids`; this keeps requests to the size a full window needs.
    max_batch_ids: ClassVar[int] = 58
    # Days requested per call: the lookback plus today and a day of slack, so
    # a sweep crossing local midnight stays one window.
    window_days: ClassVar[int] = 34

    entity_id: str
    # Account-local day, `YYYY-MM-DD`.
    date: str

    @classmethod
    def collection_key(cls) -> list[str]:
        return ["/entity_id", "/date"]

    @classmethod
    def id_field(cls) -> str:
        """The insights field selecting this level's entity id."""
        return f"{cls.aggregation_level}.id"

    @classmethod
    def id_key(cls) -> str:
        """The insights row key holding this level's entity id."""
        return f"{cls.aggregation_level}_id"


class CampaignConversions(ConversionRow):
    name: ClassVar[str] = "campaign_conversions"
    aggregation_level: ClassVar[AggregationLevel] = "campaign"


class AdGroupConversions(ConversionRow):
    name: ClassVar[str] = "ad_group_conversions"
    aggregation_level: ClassVar[AggregationLevel] = "ad_group"


class AdConversions(ConversionRow):
    name: ClassVar[str] = "ad_conversions"
    aggregation_level: ClassVar[AggregationLevel] = "ad"


# Every conversions stream, in registration order.
CONVERSION_MODELS: tuple[type[ConversionRow], ...] = (
    CampaignConversions,
    AdGroupConversions,
    AdConversions,
)


class ConversionInsightsBody(BaseModel):
    aggregation_level: AggregationLevel
    time_granularity: Literal["daily"] = "daily"
    # Each item is a JSON-encoded time range object.
    time_ranges: list[str]
    entity_ids: list[str]
    attribution_time_basis: AttributionTimeBasis
    attribution_window_days: int
    view_through_attribution_window_days: int
    # Rows per request are counted against entities x days, which holds only
    # while zero rows are included.
    include_zero_rows: bool = True


class ReportedEntity(BaseModel, extra="allow"):
    """An insights row naming one entity; its id key depends on the level."""

    path: ClassVar[str] = "/ad_account/insights"
    page_size: ClassVar[int] = 2000
    # One row per entity over the whole range, including entities that
    # served nothing in it (archived or never delivered).
    request_params: ClassVar[dict[str, str]] = {
        "time_granularity": "none",
        "includes[]": "zero_impression_items",
    }

    def entity_id(self, key: str) -> str:
        value = (self.model_extra or {}).get(key)
        if not isinstance(value, str):
            raise RuntimeError(f"insights row lacks a string {key}: {self!r}")
        return value
