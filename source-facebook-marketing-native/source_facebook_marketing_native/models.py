import builtins
import json
from enum import StrEnum
from logging import Logger, getLogger
from datetime import timedelta, datetime, UTC
from dateutil.relativedelta import relativedelta
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    AsyncGenerator,
    Callable,
    Set,
)

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    AwareDatetime,
    PositiveInt,
    RootModel,
    model_validator,
    field_serializer,
    field_validator,
    create_model,
)
from pydantic import ValidationError as PydanticValidationError


from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceState,
    ConnectorState as GenericConnectorState,
    PageCursor,
    LogCursor,
)
from estuary_cdk.flow import (
    OAuth2Spec,
    LongLivedClientCredentialsOAuth2Credentials,
    ValidationError,
)
from .constants import (
    API_VERSION,
    AD_ACCOUNT_SOURCED_SCHEMA,
    AD_CREATIVE_SOURCED_SCHEMA,
)
from .enums import (
    ActionBreakdown,
    ApiLevel,
    AsyncJobStatus,
    AttributionWindow,
    Breakdown,
    CursorField,
    Field as F,
    ResourceName,
)
from .fields import (
    AD_INSIGHTS_VALID_FIELDS,
    AD_INSIGHTS_VALID_BREAKDOWNS,
    AD_INSIGHTS_VALID_ACTION_BREAKDOWNS,
    get_field_type,
)
from .utils import str_to_list

logger: Logger = getLogger(__name__)
ConnectorState = GenericConnectorState[ResourceState]


class FeatureFlag(StrEnum):
    """Available feature flags for the connector."""

    SOURCED_SCHEMAS = "sourced_schemas"


# Facebook store metrics maximum of 37 months old. Any time range that
# older that 37 months from current date would result in 400 Bad request
# HTTP response.
# https://developers.facebook.com/docs/marketing-api/reference/ad-account/insights/#overview
DATA_RETENTION_PERIOD = 37
ACCOUNT_IDS_PATTERN = r"^\d[\d,]+\d$"

# Default lookback window for insights data. Facebook freezes insight data
# after this many days, so we retrieve refreshed insights from this period.
DEFAULT_LOOKBACK_WINDOW = 28

# Type mapping for Facebook API fields (similar to Sage Intacct's DATATYPE_MAP)
# Maps field names to Python types for proper schema generation and validation
# Based on ads_insights.json schema from Airbyte source-facebook-marketing
FACEBOOK_INSIGHTS_TYPE_MAP: dict[str, type] = {
    F.ACCOUNT_CURRENCY: str,
    F.ACCOUNT_ID: str,
    F.ACCOUNT_NAME: str,
    F.AD_ID: str,
    F.AD_NAME: str,
    F.ADSET_ID: str,
    F.ADSET_NAME: str,
    F.ATTRIBUTION_SETTING: str,
    F.BUYING_TYPE: str,
    F.CAMPAIGN_ID: str,
    F.CAMPAIGN_NAME: str,
    F.CONVERSION_RATE_RANKING: str,
    F.CREATED_TIME: str,
    F.DATE_START: str,
    F.DATE_STOP: str,
    F.ENGAGEMENT_RATE_RANKING: str,
    F.OBJECTIVE: str,
    F.OPTIMIZATION_GOAL: str,
    F.QUALITY_RANKING: str,
    F.UPDATED_TIME: str,
    F.CLICKS: int,
    F.IMPRESSIONS: int,
    F.INLINE_LINK_CLICKS: int,
    F.INLINE_POST_ENGAGEMENT: int,
    F.REACH: int,
    F.UNIQUE_CLICKS: int,
    F.UNIQUE_INLINE_LINK_CLICKS: int,
    F.AUCTION_BID: float,
    F.AUCTION_COMPETITIVENESS: float,
    F.AUCTION_MAX_COMPETITOR_BID: float,
    F.CANVAS_AVG_VIEW_PERCENT: float,
    F.CANVAS_AVG_VIEW_TIME: float,
    F.COST_PER_ESTIMATED_AD_RECALLERS: float,
    F.COST_PER_INLINE_LINK_CLICK: float,
    F.COST_PER_INLINE_POST_ENGAGEMENT: float,
    F.COST_PER_UNIQUE_CLICK: float,
    F.COST_PER_UNIQUE_INLINE_LINK_CLICK: float,
    F.CPC: float,
    F.CPM: float,
    F.CPP: float,
    F.CTR: float,
    F.ESTIMATED_AD_RECALL_RATE: float,
    F.ESTIMATED_AD_RECALLERS: float,
    F.FREQUENCY: float,
    F.FULL_VIEW_IMPRESSIONS: float,
    F.FULL_VIEW_REACH: float,
    F.INLINE_LINK_CLICK_CTR: float,
    F.INSTANT_EXPERIENCE_CLICKS_TO_OPEN: float,
    F.INSTANT_EXPERIENCE_CLICKS_TO_START: float,
    F.QUALIFYING_QUESTION_QUALIFY_ANSWER_RATE: float,
    F.SOCIAL_SPEND: float,
    F.SPEND: float,
    F.UNIQUE_CTR: float,
    F.UNIQUE_INLINE_LINK_CLICK_CTR: float,
    F.UNIQUE_LINK_CLICKS_CTR: float,
    F.ACTION_VALUES: list,
    F.ACTIONS: list,
    F.AD_CLICK_ACTIONS: list,
    F.AD_IMPRESSION_ACTIONS: list,
    F.CATALOG_SEGMENT_ACTIONS: list,
    F.CATALOG_SEGMENT_VALUE: list,
    F.CATALOG_SEGMENT_VALUE_MOBILE_PURCHASE_ROAS: list,
    F.CATALOG_SEGMENT_VALUE_OMNI_PURCHASE_ROAS: list,
    F.CATALOG_SEGMENT_VALUE_WEBSITE_PURCHASE_ROAS: list,
    F.CONVERSION_VALUES: list,
    F.CONVERSIONS: list,
    F.CONVERTED_PRODUCT_QUANTITY: list,
    F.CONVERTED_PRODUCT_VALUE: list,
    F.COST_PER_15_SEC_VIDEO_VIEW: list,
    F.COST_PER_2_SEC_CONTINUOUS_VIDEO_VIEW: list,
    F.COST_PER_ACTION_TYPE: list,
    F.COST_PER_AD_CLICK: list,
    F.COST_PER_CONVERSION: list,
    F.COST_PER_OUTBOUND_CLICK: list,
    F.COST_PER_THRUPLAY: list,
    F.COST_PER_UNIQUE_ACTION_TYPE: list,
    F.COST_PER_UNIQUE_OUTBOUND_CLICK: list,
    F.INSTANT_EXPERIENCE_OUTBOUND_CLICKS: list,
    F.MOBILE_APP_PURCHASE_ROAS: list,
    F.OUTBOUND_CLICKS: list,
    F.OUTBOUND_CLICKS_CTR: list,
    F.PURCHASE_ROAS: list,
    F.UNIQUE_ACTIONS: list,
    F.UNIQUE_OUTBOUND_CLICKS: list,
    F.UNIQUE_OUTBOUND_CLICKS_CTR: list,
    F.VIDEO_15_SEC_WATCHED_ACTIONS: list,
    F.VIDEO_30_SEC_WATCHED_ACTIONS: list,
    F.VIDEO_AVG_TIME_WATCHED_ACTIONS: list,
    F.VIDEO_CONTINUOUS_2_SEC_WATCHED_ACTIONS: list,
    F.VIDEO_P100_WATCHED_ACTIONS: list,
    F.VIDEO_P25_WATCHED_ACTIONS: list,
    F.VIDEO_P50_WATCHED_ACTIONS: list,
    F.VIDEO_P75_WATCHED_ACTIONS: list,
    F.VIDEO_P95_WATCHED_ACTIONS: list,
    F.VIDEO_PLAY_ACTIONS: list,
    F.VIDEO_PLAY_CURVE_ACTIONS: list,
    F.VIDEO_PLAY_RETENTION_0_TO_15S_ACTIONS: list,
    F.VIDEO_PLAY_RETENTION_20_TO_60S_ACTIONS: list,
    F.VIDEO_PLAY_RETENTION_GRAPH_ACTIONS: list,
    F.VIDEO_TIME_WATCHED_ACTIONS: list,
    F.WEBSITE_CTR: list,
    F.WEBSITE_PURCHASE_ROAS: list,
    F.AGE: str,
    F.GENDER: str,
    F.COUNTRY: str,
    F.REGION: str,
    F.PUBLISHER_PLATFORM: str,
    F.PLATFORM_POSITION: str,
    F.DEVICE_PLATFORM: str,
    F.IMPRESSION_DEVICE: str,
    F.PRODUCT_ID: str,
    F.HOURLY_STATS_AGGREGATED_BY_ADVERTISER_TIME_ZONE: str,
    F.HOURLY_STATS_AGGREGATED_BY_AUDIENCE_TIME_ZONE: str,
    F.ACTION_TYPE: str,
    F.ACTION_TARGET_ID: str,
    F.ACTION_DESTINATION: str,
}


OAUTH2_SPEC = OAuth2Spec(
    provider="facebook",
    authUrlTemplate=(
        f"https://www.facebook.com/{API_VERSION}/dialog/oauth"
        "?client_id={{#urlencode}}{{{ client_id }}}{{/urlencode}}"
        "&redirect_uri={{#urlencode}}{{{ redirect_uri }}}{{/urlencode}}"
        "&scope=ads_management,ads_read,read_insights,business_management"
        "&state={{#urlencode}}{{{  state }}}{{/urlencode}}"
    ),
    accessTokenResponseMap={"access_token": "/access_token"},
    accessTokenUrlTemplate=(
        f"https://graph.facebook.com/{API_VERSION}/oauth/access_token"
        "?client_id={{#urlencode}}{{{ client_id }}}{{/urlencode}}"
        "&client_secret={{#urlencode}}{{{ client_secret }}}{{/urlencode}}"
        "&code={{#urlencode}}{{{ code }}}{{/urlencode}}"
        "&redirect_uri={{#urlencode}}{{{ redirect_uri }}}{{/urlencode}}"
    ),
    accessTokenHeaders={},
    accessTokenBody="",  # Use query arguments
)

if TYPE_CHECKING:
    from .client import FacebookAPIClient
    from .job_manager import FacebookInsightsJobManager

    OAuth2Credentials = LongLivedClientCredentialsOAuth2Credentials
else:
    OAuth2Credentials = LongLivedClientCredentialsOAuth2Credentials.for_provider(
        OAUTH2_SPEC.provider
    )


def default_start_date() -> datetime:
    # returns now minus DATA_RETENTION_PERIOD months
    now = datetime.now(tz=UTC)
    retention_date = now - relativedelta(months=DATA_RETENTION_PERIOD)
    return retention_date


class CommonConfigMixin(BaseModel, extra="allow"):
    start_date: AwareDatetime = Field(
        title="Start Date",
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Any data before this date will not be replicated.",
        examples=["2017-01-25T00:00:00Z"],
        default_factory=default_start_date,
    )
    insights_lookback_window: PositiveInt = Field(
        title="Insights Lookback Window",
        description=(
            "The attribution window. Facebook freezes insight data 28 days after it was generated, "
            "which means that all data from the past 28 days may have changed since we last emitted it, "
            "so you can retrieve refreshed insights from the past by setting this parameter. "
            "If you set a custom lookback window value in Facebook account, please provide the same value here."
        ),
        default=DEFAULT_LOOKBACK_WINDOW,
    )

    @field_validator("start_date")
    @classmethod
    def _validate_start_date(cls, start_date: datetime) -> datetime:
        now = datetime.now(tz=start_date.tzinfo)
        today = now.replace(microsecond=0, second=0, minute=0, hour=0)
        retention_date = today - relativedelta(months=DATA_RETENTION_PERIOD)

        if retention_date.day != today.day:
            # Month subtraction can be erroneous, for instance:
            # 2023-03-31 - 37 months = 2020-02-29 which is incorrect, should be 2020-03-01
            # that's why we're adjusting the date to the 1st day of the next month
            retention_date = retention_date.replace(day=1) + relativedelta(months=1)
        else:
            # Facebook does not use UTC for the insights API and instead uses the
            # user's timezone. To avoid timezone related issues when a user has a
            # positive timezone offset, we add a day to the retention date so we're
            # always within the retention period.
            retention_date = retention_date + timedelta(days=1)

        if start_date > now:
            message = f"The start date cannot be in the future. Set start date to today's date - {today}."
            logger.warning(message)
            return today
        elif start_date < retention_date:
            message = f"The start date cannot be beyond {DATA_RETENTION_PERIOD} months from the current date. Set start date to {retention_date}."
            logger.warning(message)
            return retention_date
        return start_date


class InsightsConfig(CommonConfigMixin):
    model_config = ConfigDict(
        use_enum_values=True,
    )

    name: str = Field(
        title="Name",
        description="The name value of insight",
        json_schema_extra={"order": 0},
    )
    level: ApiLevel = Field(
        title="Level",
        description="Chosen level for API",
        default=ApiLevel.AD,
        json_schema_extra={"order": 1},
    )
    fields: str = Field(
        title="Fields",
        description="A comma-separated list of chosen fields",
        examples=["account_id,ad_id,impressions,clicks,spend"],
        json_schema_extra={"order": 2},
    )
    breakdowns: str = Field(
        title="Breakdowns",
        description="A comma-separated list of chosen breakdowns",
        examples=["age,gender,region"],
        json_schema_extra={"order": 3},
    )
    action_breakdowns: str | None = Field(
        title="Action Breakdowns",
        description="A comma-separated list of chosen action breakdowns",
        examples=["action_type"],
        json_schema_extra={"order": 4},
        default=None,
    )

    @field_validator("fields")
    @classmethod
    def validate_fields(cls, v: str) -> str:
        fields = str_to_list(v)
        invalid = [f for f in fields if f not in AD_INSIGHTS_VALID_FIELDS]
        if invalid:
            raise ValueError(
                f"Invalid fields: {', '.join(invalid)}. "
                f"See https://developers.facebook.com/docs/marketing-api/insights/parameters for valid fields."
            )

        return v

    @field_validator("breakdowns")
    @classmethod
    def validate_breakdowns(cls, v: str) -> str:
        fields = str_to_list(v)
        invalid = [b for b in fields if b not in AD_INSIGHTS_VALID_BREAKDOWNS]
        if invalid:
            raise ValueError(
                f"Invalid breakdowns: {', '.join(invalid)}. Must be one of: {', '.join(sorted(AD_INSIGHTS_VALID_BREAKDOWNS))}"
            )

        return v

    @field_validator("action_breakdowns")
    @classmethod
    def validate_action_breakdowns(cls, v: str | None) -> str | None:
        if v is None:
            return v

        fields = str_to_list(v)
        invalid = [ab for ab in fields if ab not in AD_INSIGHTS_VALID_ACTION_BREAKDOWNS]
        if invalid:
            raise ValueError(
                f"Invalid action_breakdowns: {', '.join(invalid)}. Must be one of: {', '.join(sorted(AD_INSIGHTS_VALID_ACTION_BREAKDOWNS))}"
            )

        return v


class EndpointConfig(CommonConfigMixin):
    account_ids: str = Field(
        title="Account IDs",
        description="Comma-separated list of Facebook Ad Account IDs (e.g., 123456789,987654321)",
        json_schema_extra={"order": 0},
        pattern=ACCOUNT_IDS_PATTERN,
    )
    credentials: OAuth2Credentials = Field(
        title="Authentication",
        discriminator="credentials_title",
    )
    custom_insights: list[InsightsConfig] = Field(
        title="Custom Insights",
        description=(
            "A list which contains ad statistics entries, each entry must have a name and can contains fields, "
            'breakdowns or action_breakdowns. Click on "add" to fill this field.'
        ),
        default=[],
    )

    class Advanced(BaseModel):
        include_deleted: bool = Field(
            title="Include Deleted Records",
            description="Set to active if you want to include data from deleted entities for resources that support it.",
            default=False,
        )
        fetch_thumbnail_images: bool = Field(
            title="Fetch Thumbnail Images from Ad Creative",
            description="Set to active if you want to fetch the thumbnail_url and store the result in thumbnail_data_url for each Ad Creative.",
            default=False,
        )
        feature_flags: str = Field(
            title="Feature Flags",
            description="Comma-separated list of experimental feature flags to enable.",
            default="",
        )

        def has_feature_flag(self, flag: FeatureFlag) -> bool:
            """Check if a feature flag is enabled."""
            flags = [f.strip() for f in self.feature_flags.split(",") if f.strip()]
            return flag.value in flags

    advanced: Advanced = Field(
        default_factory=Advanced,  # type: ignore
        title="Advanced Config",
        description="Advanced settings for the connector.",
        json_schema_extra={"advanced": True},
    )

    @property
    def accounts(self) -> list[str]:
        """Parse account IDs from comma-separated string."""
        return [
            account_id.strip()
            for account_id in self.account_ids.split(",")
            if account_id.strip()
        ]


class FacebookErrorCode(BaseModel):
    """Just the code of an error object, enough to tell a rate limit apart."""

    code: int

    model_config = ConfigDict(extra="ignore")


class FacebookErrorEnvelope(BaseModel):
    """A response body that may carry an `error` object, whatever else it holds."""

    error: FacebookErrorCode | None = None

    model_config = ConfigDict(extra="ignore")


class FacebookError(BaseModel):
    message: str
    type: str
    code: int
    error_subcode: int | None = None
    fbtrace_id: str | None = None


class FacebookErrorResponse(BaseModel):
    """An error response body, with the whole `error` object."""

    error: FacebookError | None = None


class FacebookPaging(BaseModel):
    """Facebook pagination information."""

    class Cursors(BaseModel):
        after: str | None = None

        model_config = ConfigDict(extra="allow")

    cursors: Cursors | None = None
    next: str | None = None  # Full URL for next page

    model_config = ConfigDict(extra="allow")


class FacebookCursor(BaseModel):
    cursor: str | None


DEFAULT_PAGE_SIZE = 25
UNSUPPORTED_FIELDS = {
    F.UNIQUE_CONVERSIONS,
    F.UNIQUE_CTR,
    F.UNIQUE_CLICKS,
    F.AGE_TARGETING,
    F.GENDER_TARGETING,
    F.LABELS,
    F.LOCATION,
    F.ESTIMATED_AD_RECALL_RATE_LOWER_BOUND,
    F.ESTIMATED_AD_RECALL_RATE_UPPER_BOUND,
    F.ESTIMATED_AD_RECALLERS_LOWER_BOUND,
    F.ESTIMATED_AD_RECALLERS_UPPER_BOUND,
}


class FacebookRequestParams(BaseModel):
    fields: list[str] = []
    limit: int = DEFAULT_PAGE_SIZE
    after_cursor: str | None = None
    since: int | None = None  # Used for Activities stream (Unix timestamp)
    filtering: list[dict] | None = None  # Used for standard incremental streams

    model_config = ConfigDict(
        extra="forbid",
        validate_assignment=True,
    )

    @field_serializer("fields", mode="plain")
    def serialize_fields(self, fields: list[str]) -> str | None:
        request_fields = set(fields or [])
        if unsupported := request_fields.intersection(UNSUPPORTED_FIELDS):
            raise PydanticValidationError(
                f"The following fields are unsupported and will possibly lead to errors on Facebook side: {unsupported}"
            )

        return ",".join(fields) if fields else None

    @field_serializer("filtering", mode="plain")
    def serialize_filtering(self, filtering: list[dict] | None) -> str | None:
        if not filtering:
            return None

        return json.dumps(filtering)

    def model_dump(self, **kwargs) -> dict:
        data = super().model_dump(**kwargs)
        if "after_cursor" in data:
            # API request uses "after" instead of the easier to understand "after_cursor"
            data["after"] = data.pop("after_cursor")

        # Remove None values to avoid sending them to the API
        return {k: v for k, v in data.items() if v is not None}


class BusinessUser(BaseModel):
    class Business(BaseModel):
        id: str
        name: str

    id: str
    business: Business


class BusinessUsersResponse(BaseModel):
    data: list[BusinessUser] = []


class AssignedUser(BaseModel):
    id: str
    tasks: list[str] = []


class AssignedUsersResponse(BaseModel):
    data: list[AssignedUser] = []


class ResourcePermissionRequirement(BaseModel):
    field_name: str
    required_permissions: Set[str]
    description: str | None = None


class AsyncJobSubmissionResponse(BaseModel):
    """Response from submitting an async insights job."""

    report_run_id: str
    error: FacebookError | None = None

    model_config = ConfigDict(extra="allow")


class AsyncJobStatusResponse(BaseModel):
    """Response from checking async insights job status."""

    id: str
    async_status: AsyncJobStatus
    async_percent_completion: int
    error: FacebookError | None = None
    error_code: int | None = None
    error_message: str | None = None
    error_subcode: int | None = None
    error_user_title: str | None = None
    error_user_msg: str | None = None

    model_config = ConfigDict(extra="allow")


class FacebookPaginatedInsightsResponse(BaseModel):
    """Paginated response for insights data from async jobs."""

    data: list[dict[str, Any]]
    paging: FacebookPaging | None = None
    error: FacebookError | None = None

    model_config = ConfigDict(extra="allow")


class FacebookResource(BaseDocument, extra="allow"):
    name: ClassVar[str]
    primary_keys: ClassVar[list[str]]
    endpoint: ClassVar[str]
    cursor_field: ClassVar[str] = "updated_time"
    enable_deleted_filter: ClassVar[bool] = False
    entity_prefix: ClassVar[str] = ""  # Used for API filtering (e.g., "campaign", "ad")
    # Edges without an entity_prefix do not support `filtering`. Time-paginated
    # edges accept a `since` Unix timestamp.
    supports_since_param: ClassVar[bool] = False
    fields: ClassVar[list[str]] = []

    @classmethod
    def resource_name(cls) -> str:
        return cls.name if hasattr(cls, "name") else cls.__name__

    @staticmethod
    def _coerce_to_type(value: Any, target_type: type) -> Any:
        logger.debug(
            f"Coercing value '{value}' ({type(value).__name__}) to {target_type.__name__}"
        )

        if value is None:
            return None

        match target_type:
            case builtins.bool:
                if isinstance(value, str):
                    lower = value.lower().strip()
                    if lower in ("true", "1", "yes", "on"):
                        logger.debug(f"Coercing string '{value}' to bool True")
                        return True
                    if lower in ("false", "0", "no", "off", ""):
                        logger.debug(f"Coercing string '{value}' to bool False")
                        return False
                    logger.debug(
                        f"String '{value}' not recognized as boolean, using default bool coercion"
                    )
                return bool(value)

            case builtins.int:
                if isinstance(value, str):
                    try:
                        result = int(float(value))  # Handle "123.0" -> 123
                        if value != str(result):
                            logger.debug(f"Coerced string '{value}' to int {result}")
                        return result
                    except (ValueError, TypeError) as e:
                        logger.debug(
                            f"Failed to coerce string '{value}' to int: {e}, returning 0"
                        )
                        return 0
                return int(value)

            case builtins.float:
                if isinstance(value, str):
                    try:
                        float_result = float(value)
                        logger.debug(
                            f"Coerced string '{value}' to float {float_result}"
                        )
                        return float_result
                    except (ValueError, TypeError) as e:
                        logger.debug(
                            f"Failed to coerce string '{value}' to float: {e}, returning 0.0"
                        )
                        return 0.0
                return float(value)

            case builtins.str:
                return str(value)

            case builtins.list:
                if not isinstance(value, list):
                    logger.debug(
                        f"Coercing non-list value {type(value).__name__} to list"
                    )
                    return [value] if value else []
                return value

            case builtins.dict:
                if not isinstance(value, dict):
                    logger.debug(
                        f"Coercing non-dict value {type(value).__name__} to empty dict"
                    )
                    return {}
                return value

            case _:
                logger.debug(
                    f"Unknown target type {target_type}, returning value as-is"
                )
                return value

    @staticmethod
    def _coerce_field_value(
        field_name: str,
        value: Any,
        expected_type: type | dict[str, type | dict],
    ) -> Any:
        """
        Coerce a single field value to its expected type.

        Handles type discrimination and recursive coercion for nested objects.

        Type discrimination:
            - dict (the type) = untyped dict, just ensure it's a dict
            - dict instance = typed nested schema, recursively coerce fields
            - simple type = coerce to that type
        """
        if value is None:
            return None

        # Type discrimination for dict fields
        if expected_type is dict:
            # Untyped dict - just ensure it's a dict
            if not isinstance(value, dict):
                logger.debug(
                    f"Field '{field_name}' expected dict but got {type(value).__name__}, converting to empty dict"
                )
                return {}
            logger.debug(f"Field '{field_name}' is untyped dict, keeping as-is")
            return value

        if isinstance(expected_type, dict):
            if not isinstance(value, dict):
                logger.debug(
                    f"Field '{field_name}' expected nested object but got {type(value).__name__}, converting to empty dict"
                )
                return {}

            logger.debug(f"Recursively coercing nested object field '{field_name}'")
            return FacebookResource._coerce_nested_object(value, expected_type)

        if isinstance(value, expected_type):
            return value

        try:
            logger.debug(
                f"Coercing field '{field_name}' from {type(value).__name__} to {expected_type.__name__}"
            )
            return FacebookResource._coerce_to_type(value, expected_type)
        except Exception as e:
            logger.debug(
                f"Failed to coerce field '{field_name}': {e}, keeping original value"
            )
            return value

    @staticmethod
    def _coerce_nested_object(obj: dict, schema: dict[str, type | dict]) -> dict:
        """Recursively coerce nested object fields according to schema.

        Supports unlimited nesting depth where schema values can be:
        - A type (str, int, float, bool, list, dict) for simple fields
        - A dict instance for nested typed objects (recursive coercion)

        Args:
            obj: The object to coerce
            schema: The nested field schema

        Returns:
            Coerced object with fields typed according to schema
        """
        if not isinstance(obj, dict):
            logger.debug(
                f"Expected dict for nested object coercion, got {type(obj).__name__}, returning empty dict"
            )
            return {}

        coerced: dict[str, Any] = {}
        for field_name, value in obj.items():
            expected_type = schema.get(field_name)
            if expected_type is None:
                logger.debug(
                    f"Nested field '{field_name}' not in schema, keeping as-is"
                )
                coerced[field_name] = value
                continue

            coerced[field_name] = FacebookResource._coerce_field_value(
                field_name, value, expected_type
            )

        return coerced

    @model_validator(mode="before")
    @classmethod
    def _normalize_values(cls, data: dict) -> dict:
        """
        Normalize ALL field values to their expected types based on prior connector implementations.

        This transformation ensures compatibility with documents output by the imported Airbyte
        `source-facebook-marketing` connector by matching its type coercion behavior.

        Facebook API may return numbers as strings, booleans as strings, etc.
        This ensures serialized output has correct types for schema inference.

        Type discrimination:
        - dict (the type) = untyped dict, just ensure it's a dict
        - dict instance = typed nested schema, recursively coerce fields
        """
        if not isinstance(data, dict):
            logger.debug(
                f"Expected dict for validation, got {type(data).__name__}, returning as-is"
            )
            return data

        resource_name = cls.resource_name()
        logger.debug(
            f"Normalizing values for resource: {resource_name or 'FacebookResource (base)'}"
        )

        # Coerce each field to its expected type
        for field_name, value in list(data.items()):
            expected_type = get_field_type(field_name, resource_name)
            if expected_type is None:
                logger.debug(
                    f"Unknown field '{field_name}' (type: {type(value).__name__}), no type mapping available"
                )
                continue

            data[field_name] = cls._coerce_field_value(field_name, value, expected_type)

        return data


class FacebookPaginatedResponse[TFacebookResource: FacebookResource](BaseModel):
    data: list[TFacebookResource]
    paging: FacebookPaging | None = None
    error: FacebookError | None = None

    @property
    def next_cursor(self) -> str | None:
        if (
            self.paging is not None
            and self.paging.cursors is not None
            and self.paging.cursors.after is not None
        ):
            return self.paging.cursors.after

        return None


# This model handles non-paginated responses. Facebook's API will return a single resource object
# as the root of the JSON response or an "error" object in case of an error.
class FacebookSingleResponse[TFacebookResource: FacebookResource](
    RootModel[TFacebookResource | FacebookError]
):
    @property
    def error(self) -> FacebookError | None:
        return self.root if isinstance(self.root, FacebookError) else None

    @property
    def resource(self) -> TFacebookResource | None:
        return self.root if not isinstance(self.root, FacebookError) else None


FullRefreshFetchFn = Callable[
    ["FacebookAPIClient", type[FacebookResource], list[str], Logger],
    AsyncGenerator[FacebookResource, None],
]

IncrementalFetchPageFn = Callable[
    [
        "FacebookAPIClient",
        type[FacebookResource],
        str,
        datetime,
        bool,
        Logger,
        PageCursor,
        LogCursor,
    ],
    AsyncGenerator[FacebookResource | PageCursor, None],
]

IncrementalFetchChangesFn = Callable[
    ["FacebookAPIClient", type[FacebookResource], str, bool, Logger, LogCursor],
    AsyncGenerator[FacebookResource | LogCursor, None],
]

InsightsFetchPageFn = Callable[
    [
        "FacebookInsightsJobManager",
        type[FacebookResource],
        list[str],
        datetime,
        datetime | None,
        Logger,
        PageCursor,
    ],
    AsyncGenerator[FacebookResource | PageCursor, None],
]

InsightsFetchChangesFn = Callable[
    [
        "FacebookInsightsJobManager",
        type[FacebookResource],
        list[str],
        datetime,
        datetime | None,
        Logger,
        LogCursor,
    ],
    AsyncGenerator[FacebookResource | LogCursor, None],
]


class AdAccount(FacebookResource):
    name: ClassVar[str] = ResourceName.AD_ACCOUNT
    endpoint: ClassVar[str] = ""
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.ACCOUNT_STATUS,
        F.AGE,
        F.AMOUNT_SPENT,
        F.BALANCE,
        F.BUSINESS,
        F.BUSINESS_CITY,
        F.BUSINESS_COUNTRY_CODE,
        F.BUSINESS_NAME,
        F.BUSINESS_STATE,
        F.BUSINESS_STREET,
        F.BUSINESS_STREET2,
        F.BUSINESS_ZIP,
        F.CAN_CREATE_BRAND_LIFT_STUDY,
        F.CAPABILITIES,
        F.CREATED_TIME,
        F.CURRENCY,
        F.DISABLE_REASON,
        F.END_ADVERTISER,
        F.END_ADVERTISER_NAME,
        F.EXTENDED_CREDIT_INVOICE_GROUP,
        F.FB_ENTITY,
        F.FUNDING_SOURCE,
        F.FUNDING_SOURCE_DETAILS,
        F.HAS_MIGRATED_PERMISSIONS,
        F.IO_NUMBER,
        F.IS_ATTRIBUTION_SPEC_SYSTEM_DEFAULT,
        F.IS_DIRECT_DEALS_ENABLED,
        F.IS_IN_3DS_AUTHORIZATION_ENABLED_MARKET,
        F.IS_NOTIFICATIONS_ENABLED,
        F.IS_PERSONAL,
        F.IS_PREPAY_ACCOUNT,
        F.IS_TAX_ID_REQUIRED,
        F.LINE_NUMBERS,
        F.MEDIA_AGENCY,
        F.MIN_CAMPAIGN_GROUP_SPEND_CAP,
        F.MIN_DAILY_BUDGET,
        F.NAME,
        F.OFFSITE_PIXELS_TOS_ACCEPTED,
        F.OWNER,
        F.PARTNER,
        F.RF_SPEC,
        F.SPEND_CAP,
        F.TAX_ID,
        F.TAX_ID_STATUS,
        F.TAX_ID_TYPE,
        F.TIMEZONE_ID,
        F.TIMEZONE_NAME,
        F.TIMEZONE_OFFSET_HOURS_UTC,
        F.TOS_ACCEPTED,
        F.USER_TASKS,
        F.USER_TOS_ACCEPTED,
    ]

    @classmethod
    def sourced_schema(cls) -> dict[str, Any]:
        """Return explicit sourced schema matching legacy connector format."""
        return AD_ACCOUNT_SOURCED_SCHEMA


class AdCreative(FacebookResource):
    name: ClassVar[str] = ResourceName.AD_CREATIVES
    endpoint: ClassVar[str] = "adcreatives"
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.ACTOR_ID,
        F.ADLABELS,
        F.APPLINK_TREATMENT,
        F.ASSET_FEED_SPEC,
        F.BODY,
        F.CALL_TO_ACTION_TYPE,
        F.EFFECTIVE_INSTAGRAM_STORY_ID,
        F.EFFECTIVE_OBJECT_STORY_ID,
        F.IMAGE_CROPS,
        F.IMAGE_HASH,
        F.IMAGE_URL,
        F.INSTAGRAM_ACTOR_ID,
        F.INSTAGRAM_PERMALINK_URL,
        F.INSTAGRAM_STORY_ID,
        F.LINK_OG_ID,
        F.LINK_URL,
        F.NAME,
        F.OBJECT_ID,
        F.OBJECT_STORY_ID,
        F.OBJECT_STORY_SPEC,
        F.OBJECT_TYPE,
        F.OBJECT_URL,
        F.PRODUCT_SET_ID,
        F.STATUS,
        F.TEMPLATE_URL,
        F.TEMPLATE_URL_SPEC,
        F.THUMBNAIL_DATA_URL,
        F.THUMBNAIL_URL,
        F.TITLE,
        F.URL_TAGS,
        F.VIDEO_ID,
    ]

    @classmethod
    def sourced_schema(cls) -> dict[str, Any]:
        """Return explicit sourced schema matching legacy connector format."""
        return AD_CREATIVE_SOURCED_SCHEMA


class CustomConversions(FacebookResource):
    name: ClassVar[str] = ResourceName.CUSTOM_CONVERSIONS
    endpoint: ClassVar[str] = "customconversions"
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.BUSINESS,
        F.CREATION_TIME,
        F.CUSTOM_EVENT_TYPE,
        F.DATA_SOURCES,
        F.DEFAULT_CONVERSION_VALUE,
        F.DESCRIPTION,
        F.EVENT_SOURCE_TYPE,
        F.FIRST_FIRED_TIME,
        F.IS_ARCHIVED,
        F.IS_UNAVAILABLE,
        F.LAST_FIRED_TIME,
        F.NAME,
        F.OFFLINE_CONVERSION_DATA_SET,
        F.RETENTION_DAYS,
        F.RULE,
    ]


class Campaigns(FacebookResource):
    name: ClassVar[str] = ResourceName.CAMPAIGNS
    primary_keys: ClassVar[list[str]] = ["/id"]
    endpoint: ClassVar[str] = "campaigns"
    cursor_field: ClassVar[str] = CursorField.UPDATED_TIME
    entity_prefix: ClassVar[str] = ApiLevel.CAMPAIGN
    enable_deleted_filter: ClassVar[bool] = True
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.ADLABELS,
        F.BID_STRATEGY,
        F.BUDGET_REBALANCE_FLAG,
        F.BUDGET_REMAINING,
        F.BUYING_TYPE,
        F.CREATED_TIME,
        F.DAILY_BUDGET,
        F.EFFECTIVE_STATUS,
        F.ISSUES_INFO,
        F.LIFETIME_BUDGET,
        F.NAME,
        F.OBJECTIVE,
        F.SMART_PROMOTION_TYPE,
        F.SOURCE_CAMPAIGN_ID,
        F.SPECIAL_AD_CATEGORY,
        F.SPECIAL_AD_CATEGORY_COUNTRY,
        F.SPEND_CAP,
        F.START_TIME,
        F.STOP_TIME,
        F.UPDATED_TIME,
    ]

    id: str


class AdSets(FacebookResource):
    """Facebook Ad Sets resource.

    Ad Sets define the targeting, budget, and schedule for a group of ads.
    Schema matches Airbyte source-facebook-marketing/schemas/ad_sets.json
    """

    name: ClassVar[str] = ResourceName.AD_SETS
    primary_keys: ClassVar[list[str]] = ["/id"]
    endpoint: ClassVar[str] = "adsets"
    cursor_field: ClassVar[str] = CursorField.UPDATED_TIME
    entity_prefix: ClassVar[str] = ApiLevel.ADSET
    enable_deleted_filter: ClassVar[bool] = True
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.ADLABELS,
        F.BID_AMOUNT,
        F.BID_CONSTRAINTS,
        F.BID_INFO,
        F.BID_STRATEGY,
        F.BUDGET_REMAINING,
        F.CAMPAIGN_ID,
        F.CREATED_TIME,
        F.DAILY_BUDGET,
        F.EFFECTIVE_STATUS,
        F.END_TIME,
        F.LIFETIME_BUDGET,
        F.NAME,
        F.PROMOTED_OBJECT,
        F.START_TIME,
        F.TARGETING,
        F.UPDATED_TIME,
    ]

    id: str


class Ads(FacebookResource):
    """Facebook Ads resource.

    Ads are the individual ad units within an ad set.
    Schema matches Airbyte source-facebook-marketing/schemas/ads.json
    """

    name: ClassVar[str] = ResourceName.ADS
    primary_keys: ClassVar[list[str]] = ["/id"]
    endpoint: ClassVar[str] = "ads"
    cursor_field: ClassVar[str] = CursorField.UPDATED_TIME
    entity_prefix: ClassVar[str] = ApiLevel.AD
    enable_deleted_filter: ClassVar[bool] = True
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.ADLABELS,
        F.ADSET_ID,
        F.BID_AMOUNT,
        F.BID_INFO,
        F.BID_TYPE,
        F.CAMPAIGN_ID,
        F.CONVERSION_SPECS,
        F.CREATED_TIME,
        F.CREATIVE,
        F.EFFECTIVE_STATUS,
        F.LAST_UPDATED_BY_APP_ID,
        F.NAME,
        F.RECOMMENDATIONS,
        F.SOURCE_AD_ID,
        F.STATUS,
        F.TARGETING,
        F.TRACKING_SPECS,
        F.UPDATED_TIME,
    ]

    id: str


class Activities(FacebookResource):
    """Facebook Activities resource.

    Activity log for account, showing changes made to campaigns, ad sets, and ads.
    Schema matches Airbyte source-facebook-marketing/schemas/activities.json

    Note: Activities do not have an 'id' field, so we use a composite primary key.
    """

    name: ClassVar[str] = ResourceName.ACTIVITIES
    endpoint: ClassVar[str] = "activities"
    cursor_field: ClassVar[str] = CursorField.EVENT_TIME
    supports_since_param: ClassVar[bool] = True
    primary_keys: ClassVar[list[str]] = [
        "/object_id",
        "/actor_id",
        "/application_id",
        "/event_time",
        "/event_type",
    ]
    fields: ClassVar[list[str]] = [
        F.ACCOUNT_ID,
        F.ACTOR_ID,
        F.ACTOR_NAME,
        F.APPLICATION_ID,
        F.APPLICATION_NAME,
        F.DATE_TIME_IN_TIMEZONE,
        F.EVENT_TIME,
        F.EVENT_TYPE,
        F.EXTRA_DATA,
        F.OBJECT_ID,
        F.OBJECT_NAME,
        F.OBJECT_TYPE,
        F.TRANSLATED_EVENT_TYPE,
    ]

    object_id: str
    actor_id: str
    application_id: str
    event_time: str
    event_type: str


class Images(FacebookResource):
    """Facebook Ad Images resource.

    Images used in ad creatives.
    Schema matches Airbyte source-facebook-marketing/schemas/images.json
    """

    name: ClassVar[str] = ResourceName.IMAGES
    primary_keys: ClassVar[list[str]] = ["/id"]
    endpoint: ClassVar[str] = "adimages"
    cursor_field: ClassVar[str] = CursorField.UPDATED_TIME
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.CREATED_TIME,
        F.CREATIVES,
        F.FILENAME,
        F.HASH,
        F.HEIGHT,
        F.IS_ASSOCIATED_CREATIVES_IN_ADGROUPS,
        F.NAME,
        F.ORIGINAL_HEIGHT,
        F.ORIGINAL_WIDTH,
        F.PERMALINK_URL,
        F.STATUS,
        F.UPDATED_TIME,
        F.URL,
        F.URL_128,
        F.WIDTH,
    ]

    id: str


class Videos(FacebookResource):
    """Facebook Ad Videos resource.

    Videos used in ad creatives.
    Schema matches Airbyte source-facebook-marketing/schemas/videos.json
    """

    name: ClassVar[str] = ResourceName.VIDEOS
    primary_keys: ClassVar[list[str]] = ["/id"]
    endpoint: ClassVar[str] = "advideos"
    cursor_field: ClassVar[str] = CursorField.UPDATED_TIME
    fields: ClassVar[list[str]] = [
        F.ID,
        F.ACCOUNT_ID,
        F.AD_BREAKS,
        F.BACKDATED_TIME,
        F.BACKDATED_TIME_GRANULARITY,
        F.CONTENT_CATEGORY,
        F.CONTENT_TAGS,
        F.CREATED_TIME,
        F.CUSTOM_LABELS,
        F.DESCRIPTION,
        F.EMBED_HTML,
        F.EMBEDDABLE,
        F.FORMAT,
        F.ICON,
        F.IS_CROSSPOST_VIDEO,
        F.IS_CROSSPOSTING_ELIGIBLE,
        F.IS_EPISODE,
        F.IS_INSTAGRAM_ELIGIBLE,
        F.LENGTH,
        F.LIVE_STATUS,
        F.PERMALINK_URL,
        F.POST_VIEWS,
        F.PREMIERE_LIVING_ROOM_STATUS,
        F.PUBLISHED,
        F.SCHEDULED_PUBLISH_TIME,
        F.SOURCE,
        F.TITLE,
        F.UNIVERSAL_VIDEO_ID,
        F.UPDATED_TIME,
        F.VIEWS,
    ]

    id: str


class FacebookInsightsResource(FacebookResource):
    """
    Base class for all Ads Insights streams.

    Contains universal fields, helper methods, and level hierarchy logic.
    Subclasses define specific levels (AD, ADSET, CAMPAIGN, ACCOUNT) with
    appropriate primary keys and required instance fields.
    """

    endpoint: ClassVar[str] = "insights"
    level: ClassVar[ApiLevel] = ApiLevel.ACCOUNT
    breakdowns: ClassVar[list[Breakdown]] = []
    action_breakdowns: ClassVar[list[ActionBreakdown]] = []
    cursor_field: ClassVar[str] = CursorField.DATE_START

    # Level field constants for hierarchy logic
    LEVEL_ACCOUNT_FIELDS: ClassVar[list[str]] = [F.ACCOUNT_ID, F.ACCOUNT_NAME]
    LEVEL_CAMPAIGN_FIELDS: ClassVar[list[str]] = [F.CAMPAIGN_ID, F.CAMPAIGN_NAME]
    LEVEL_ADSET_FIELDS: ClassVar[list[str]] = [F.ADSET_ID, F.ADSET_NAME]
    LEVEL_AD_FIELDS: ClassVar[list[str]] = [F.AD_ID, F.AD_NAME]

    action_attribution_windows: ClassVar[list[AttributionWindow]] = [
        AttributionWindow.ONE_DAY_CLICK,
        AttributionWindow.SEVEN_DAY_CLICK,
        AttributionWindow.TWENTY_EIGHT_DAY_CLICK,
        AttributionWindow.ONE_DAY_VIEW,
        AttributionWindow.SEVEN_DAY_VIEW,
        AttributionWindow.TWENTY_EIGHT_DAY_VIEW,
    ]
    # Facebook store metrics maximum of 37 months old. Any time range that
    # older that 37 months from current date would result in 400 Bad request
    # HTTP response.
    # https://developers.facebook.com/docs/marketing-api/reference/ad-account/insights/#overview
    insights_retention_period: ClassVar[relativedelta] = relativedelta(months=37)

    # Universal instance fields required at all levels
    account_id: str
    date_start: str

    @classmethod
    def resource_name(cls) -> str:
        return "ads_insights"

    @classmethod
    def get_excluded_fields_for_level(cls, level: ApiLevel) -> set[str]:
        """
        Get the set of fields that are NOT available for the configured level.

        Facebook API hierarchy is: Account → Campaign → Ad Set → Ad
        You can look UP the hierarchy (to parents), but cannot look DOWN (to children).

        - At 'account' level: only account fields available
        - At 'campaign' level: account + campaign fields available
        - At 'adset' level: account + campaign + adset fields available
        - At 'ad' level: all fields available
        """
        excluded_fields: set[str] = set()

        if level != ApiLevel.AD:
            excluded_fields.update(cls.LEVEL_AD_FIELDS)
        if level not in [ApiLevel.AD, ApiLevel.ADSET]:
            excluded_fields.update(cls.LEVEL_ADSET_FIELDS)
        if level not in [ApiLevel.AD, ApiLevel.ADSET, ApiLevel.CAMPAIGN]:
            excluded_fields.update(cls.LEVEL_CAMPAIGN_FIELDS)

        return excluded_fields

    @classmethod
    def level_specific_fields(cls) -> list[str]:
        fields = list(cls.LEVEL_ACCOUNT_FIELDS)

        if cls.level in [ApiLevel.CAMPAIGN, ApiLevel.ADSET, ApiLevel.AD]:
            fields.extend(cls.LEVEL_CAMPAIGN_FIELDS)

        if cls.level in [ApiLevel.ADSET, ApiLevel.AD]:
            fields.extend(cls.LEVEL_ADSET_FIELDS)

        if cls.level == ApiLevel.AD:
            fields.extend(cls.LEVEL_AD_FIELDS)

        return fields

    @property
    def minimum_date_start(self) -> datetime:
        """Calculate the minimum allowed start date based on the retention period."""
        now = datetime.now(tz=UTC)
        return now - self.insights_retention_period


class AdsInsights(FacebookInsightsResource):
    name: ClassVar[str] = ResourceName.ADS_INSIGHTS
    level: ClassVar[ApiLevel] = ApiLevel.AD

    fields: ClassVar[list[str]] = [
        # Required fields
        F.ACCOUNT_ID,
        F.ACCOUNT_NAME,
        F.DATE_START,
        F.DATE_STOP,
        # Level-specific ID fields - full hierarchy for ad level
        F.CAMPAIGN_ID,
        F.CAMPAIGN_NAME,
        F.ADSET_ID,
        F.ADSET_NAME,
        F.AD_ID,
        F.AD_NAME,
        # Core performance metrics
        F.IMPRESSIONS,
        F.CLICKS,
        F.SPEND,
        F.REACH,
        F.FREQUENCY,
        # Cost metrics
        F.CPM,
        F.CPP,
        F.CPC,
        F.CTR,
        F.COST_PER_UNIQUE_CLICK,
        F.COST_PER_INLINE_LINK_CLICK,
        F.COST_PER_INLINE_POST_ENGAGEMENT,
        # Engagement metrics
        F.UNIQUE_CLICKS,
        F.UNIQUE_CTR,
        F.INLINE_LINK_CLICKS,
        F.INLINE_LINK_CLICK_CTR,
        F.INLINE_POST_ENGAGEMENT,
        F.UNIQUE_INLINE_LINK_CLICKS,
        F.UNIQUE_INLINE_LINK_CLICK_CTR,
        # Conversion and action metrics (arrays)
        F.ACTIONS,
        F.CONVERSIONS,
        F.ACTION_VALUES,
        F.CONVERSION_VALUES,
        F.COST_PER_ACTION_TYPE,
        F.COST_PER_CONVERSION,
        # Video metrics (arrays)
        F.VIDEO_30_SEC_WATCHED_ACTIONS,
        F.VIDEO_P25_WATCHED_ACTIONS,
        F.VIDEO_P50_WATCHED_ACTIONS,
        F.VIDEO_P75_WATCHED_ACTIONS,
        F.VIDEO_P95_WATCHED_ACTIONS,
        F.VIDEO_P100_WATCHED_ACTIONS,
        # Additional useful metrics
        F.OBJECTIVE,
        F.OPTIMIZATION_GOAL,
        F.BUYING_TYPE,
        F.ATTRIBUTION_SETTING,
        # Quality/ranking metrics
        F.QUALITY_RANKING,
        F.ENGAGEMENT_RATE_RANKING,
        F.CONVERSION_RATE_RANKING,
    ]

    primary_keys: ClassVar[list[str]] = sorted(
        [
            "/account_id",
            "/date_start",
            "/ad_id",
        ]
    )

    breakdowns: ClassVar[list[Breakdown]] = []
    action_breakdowns: ClassVar[list[ActionBreakdown]] = [
        ActionBreakdown.ACTION_TYPE,
        ActionBreakdown.ACTION_TARGET_ID,
        ActionBreakdown.ACTION_DESTINATION,
    ]

    ad_id: str


class AdsInsightsAgeAndGender(AdsInsights):
    name: ClassVar[str] = ResourceName.ADS_INSIGHTS_AGE_AND_GENDER
    breakdowns: ClassVar[list[Breakdown]] = [Breakdown.AGE, Breakdown.GENDER]
    primary_keys: ClassVar[list[str]] = sorted(
        AdsInsights.primary_keys + ["/age", "/gender"]
    )
    age: str
    gender: str


class AdsInsightsCountry(AdsInsights):
    name: ClassVar[str] = ResourceName.ADS_INSIGHTS_COUNTRY
    breakdowns: ClassVar[list[Breakdown]] = [Breakdown.COUNTRY]
    primary_keys: ClassVar[list[str]] = sorted(AdsInsights.primary_keys + ["/country"])
    country: str


class AdsInsightsRegion(AdsInsights):
    name: ClassVar[str] = ResourceName.ADS_INSIGHTS_REGION
    breakdowns: ClassVar[list[Breakdown]] = [Breakdown.REGION]
    primary_keys: ClassVar[list[str]] = sorted(AdsInsights.primary_keys + ["/region"])
    region: str


class AdsInsightsComscoreMarket(AdsInsights):
    name: ClassVar[str] = ResourceName.ADS_INSIGHTS_COMSCORE_MARKET
    breakdowns: ClassVar[list[Breakdown]] = [Breakdown.COMSCORE_MARKET]
    primary_keys: ClassVar[list[str]] = sorted(
        AdsInsights.primary_keys + ["/comscore_market"]
    )
    comscore_market: str


class AdsInsightsPlatformAndDevice(AdsInsights):
    name: ClassVar[str] = ResourceName.ADS_INSIGHTS_PLATFORM_AND_DEVICE
    breakdowns: ClassVar[list[Breakdown]] = [
        Breakdown.PUBLISHER_PLATFORM,
        Breakdown.PLATFORM_POSITION,
        Breakdown.IMPRESSION_DEVICE,
    ]
    action_breakdowns: ClassVar[list[ActionBreakdown]] = [ActionBreakdown.ACTION_TYPE]
    primary_keys: ClassVar[list[str]] = sorted(
        AdsInsights.primary_keys
        + ["/publisher_platform", "/platform_position", "/impression_device"]
    )
    publisher_platform: str
    platform_position: str
    impression_device: str


class AdsInsightsActionType(AdsInsights):
    name: ClassVar[str] = ResourceName.ADS_INSIGHTS_ACTION_TYPE
    breakdowns: ClassVar[list[Breakdown]] = []
    action_breakdowns: ClassVar[list[ActionBreakdown]] = [ActionBreakdown.ACTION_TYPE]


def build_custom_ads_insights_model(
    config: InsightsConfig,
) -> type[FacebookInsightsResource]:
    """Build a dynamic model for custom insights.

    Inherits from FacebookInsightsResource and dynamically adds the appropriate
    level-specific ID field as a required instance field.

    Key considerations:
    - Breakdown fields are optional (Facebook may not return them if no data exists)
    - Only base required fields (account_id, date_start, level-specific ID) are mandatory
    - Primary keys include breakdowns, but the fields themselves can be None
    - This matches Airbyte's behavior where breakdowns are part of the composite key
    - Fields are validated based on level hierarchy:
      - Account level: only account fields
      - Campaign level: account + campaign fields
      - Adset level: account + campaign + adset fields
      - Ad level: all fields
    """
    fields = str_to_list(config.fields) if config.fields else []
    breakdowns = str_to_list(config.breakdowns) if config.breakdowns else []
    action_breakdowns = (
        str_to_list(config.action_breakdowns) if config.action_breakdowns else []
    )

    # Check if user specified any fields that aren't available at this level
    # and raise a validation error if so (do this early before building model)
    excluded_fields = FacebookInsightsResource.get_excluded_fields_for_level(config.level)
    user_excluded_fields = [f for f in fields if f in excluded_fields]

    if user_excluded_fields:
        errors = [
            f"Field '{field}' is not available at the '{config.level}' level. "
            f"Facebook's API hierarchy is Account → Campaign → Ad Set → Ad. "
            f"You can only access fields from your configured level and its parents (levels above), "
            f"not from child levels (levels below)."
            for field in user_excluded_fields
        ]
        raise ValidationError(errors)

    level_id_field: str | None = None
    if config.level == ApiLevel.AD:
        level_id_field = F.AD_ID
    elif config.level == ApiLevel.ADSET:
        level_id_field = F.ADSET_ID
    elif config.level == ApiLevel.CAMPAIGN:
        level_id_field = F.CAMPAIGN_ID

    # Base required fields that must always be present
    base_required_fields: set[str] = {F.ACCOUNT_ID, F.DATE_START}
    if level_id_field:
        base_required_fields.add(level_id_field)

    # Build primary keys: base fields + level ID + breakdown fields
    primary_keys = ["/account_id", "/date_start"]
    if level_id_field:
        primary_keys.append(f"/{level_id_field}")
    primary_keys.extend([f"/{b}" for b in breakdowns])
    primary_keys = sorted(set(primary_keys))

    # Build field definitions for the dynamic model
    field_defs: dict[str, Any] = {}

    for pk in primary_keys:
        field_name_str = pk.lstrip("/")

        try:
            field = F(field_name_str)
        except ValueError:
            raise ValidationError(
                [f"Field '{field_name_str}' is not a valid Ads Insights field."]
            )

        field_type = get_field_type(field, "ads_insights")
        if field_type is None:
            field_type = str

        # Only base required fields are mandatory, breakdowns are optional
        if field_name_str in base_required_fields:
            field_defs[field_name_str] = (field_type, ...)
        else:
            # Breakdown fields are optional - Facebook may not return them
            # For nested schemas (dict instances), we can't use | None directly,
            # so we handle it separately
            if isinstance(field_type, dict):
                # For nested typed schemas, the field can be the nested dict or None
                field_defs[field_name_str] = (dict | None, None)
            elif field_type is dict:
                # For untyped dicts, the field can be dict or None
                field_defs[field_name_str] = (dict | None, None)
            else:
                # For simple types, use | None
                field_defs[field_name_str] = (field_type | None, None)

    camel_case_name = "".join(word.capitalize() for word in config.name.split("_"))
    model = create_model(
        camel_case_name,
        __base__=(FacebookInsightsResource,),
        **field_defs,
    )

    # Set ClassVars for the model - set level first so level_specific_fields() works
    model.level = config.level
    model.primary_keys = primary_keys
    model.name = "custom" + config.name
    model.breakdowns = breakdowns
    model.action_breakdowns = action_breakdowns

    # Combine user fields with level-specific required fields
    level_fields = model.level_specific_fields()
    final_fields = list(dict.fromkeys(fields + level_fields))

    model.fields = final_fields

    return model
