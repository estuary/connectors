from dataclasses import dataclass
from enum import StrEnum
from datetime import datetime, timedelta, UTC
from typing import TYPE_CHECKING, Annotated, Any, ClassVar
from urllib import parse

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationInfo,
    model_validator,
)

from estuary_cdk.capture.common import (
    BaseDocument,
    RotatingOAuth2Credentials,
    ResourceState,
    OAuth2Spec,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)

from estuary_cdk.incremental_csv_processor import BaseCSVRow

from .errors import FaultError


EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Always the multi-tenant `common` endpoint: on a multi-tenant app it accepts every
# work, school and personal Microsoft account that a specific tenant would.
# https://learn.microsoft.com/en-us/advertising/guides/authentication-oauth-identity-platform?view=bingads-13
MICROSOFT_IDENTITY_URL = "https://login.microsoftonline.com/common/oauth2/v2.0"

# `offline_access` is what makes Microsoft return a refresh token.
# https://learn.microsoft.com/en-us/advertising/guides/authentication-oauth-consent?view=bingads-13
SCOPE = "https://ads.microsoft.com/msads.manage offline_access"

# The sandbox rejects tokens for SCOPE with code 105 and only accepts tokens for
# its own resource. Microsoft's sandbox guide doesn't say so; Microsoft's Python
# SDK requests this scope for the sandbox (`MSA_PROD`).
# https://github.com/BingAds/BingAds-Python-SDK/blob/main/bingads/authorization.py
SANDBOX_SCOPE = "https://si.ads.microsoft.com/msads.manage offline_access"


def urlencode_field(field: str):
    return "{{#urlencode}}{{{ " + field + " }}}{{/urlencode}}"


OAUTH2_SPEC = OAuth2Spec(
    provider="microsoft",
    authUrlTemplate=(
        f"{MICROSOFT_IDENTITY_URL}/authorize?"
        f"client_id={urlencode_field('client_id')}&"
        f"response_type=code&"
        f"response_mode=query&"
        f"redirect_uri={urlencode_field('redirect_uri')}&"
        f"scope={parse.quote(SCOPE)}&"
        f"state={urlencode_field('state')}"
    ),
    accessTokenUrlTemplate=f"{MICROSOFT_IDENTITY_URL}/token",
    accessTokenHeaders={
        "content-type": "application/x-www-form-urlencoded",
    },
    accessTokenBody=(
        "grant_type=authorization_code"
        f"&client_id={urlencode_field('client_id')}"
        f"&client_secret={urlencode_field('client_secret')}"
        f"&redirect_uri={urlencode_field('redirect_uri')}"
        f"&code={urlencode_field('code')}"
        f"&scope={parse.quote(SCOPE)}"
    ),
    accessTokenResponseMap={
        "refresh_token": "/refresh_token",
        "access_token": "/access_token",
        "access_token_expires_at": r"{{#now_plus}}{{ expires_in }}{{/now_plus}}",
    },
    # Sent on the connector's own refresh-token exchanges, so a refreshed
    # access token keeps the Microsoft Advertising scope.
    additionalTokenExchangeBody={"scope": SCOPE},
)


# Microsoft returns a new refresh token with every access token, and users of
# the Airbyte-based connector have had to sign in again about every 90 days.
# Rotating credentials save each new refresh token back to the config, so
# the stored one never gets that old. The CDK does that only at startup; between
# restarts, `BingAdsTokenSource` refreshes the access token in memory.
def _secret_without_default(schema: dict[str, Any]) -> None:
    schema.pop("default", None)
    schema["secret"] = True


class BingAdsOAuth2Credentials(RotatingOAuth2Credentials):
    # Estuary's developer token, like the OAuth app's client ID and secret,
    # is Estuary's rather than the user's, so Flow adds it to the credentials
    # from the connector's `oauth2_injected_values` instead of asking for it.
    #
    # Flow adds it only when the config is encrypted, after the sign-in. The
    # web app counts a sign-in as finished only once every required
    # credentials field has a value, so a required developer token would
    # never let the sign-in finish. The schema leaves it optional, with no
    # default the form could fill in, and `_configure_http` refuses an empty
    # one.
    developer_token: str = Field(
        default="",
        title="Developer Token",
        description="Injected by Flow.",
        json_schema_extra=_secret_without_default,
    )


if TYPE_CHECKING:
    OAuth2Credentials = BingAdsOAuth2Credentials
else:
    OAuth2Credentials = BingAdsOAuth2Credentials.for_provider(OAUTH2_SPEC.provider)


DEFAULT_START_DATE_DAYS_AGO = 30
DEFAULT_LOOKBACK_WINDOW_DAYS = 30
MAX_LOOKBACK_WINDOW_DAYS = 90


def utc_now() -> datetime:
    """The current time. Tests patch it to pin "now"."""
    return datetime.now(tz=UTC)


# An RFC 3339 date-time: a date, a time and a UTC offset.
START_DATE_PATTERN = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})$"
)


def default_start_date():
    return utc_now() - timedelta(days=DEFAULT_START_DATE_DAYS_AGO)


# The numeric Account ID the API takes, not the 8-character account number the UI
# shows most prominently. The API types AccountId as a long integer.
AccountId = Annotated[str, Field(pattern=r"^[0-9]+$")]


# The report types a custom report can use: every `<name>ReportRequest` that
# takes an `Aggregation` and has a `TimePeriod` column. Their rows fit the
# windows and keys of the report pipeline. The types left out have another
# time column or no time bucket, such as `BudgetSummary` (a built-in report),
# `CallDetail` and `SearchCampaignChangeHistory`.
# https://learn.microsoft.com/en-us/advertising/guides/report-types?view=bingads-13
class ReportType(StrEnum):
    ACCOUNT_PERFORMANCE = "AccountPerformance"
    AD_DYNAMIC_TEXT_PERFORMANCE = "AdDynamicTextPerformance"
    AD_EXTENSION_BY_AD = "AdExtensionByAd"
    AD_EXTENSION_BY_KEYWORD = "AdExtensionByKeyword"
    AD_EXTENSION_DETAIL = "AdExtensionDetail"
    AD_GROUP_PERFORMANCE = "AdGroupPerformance"
    AD_PERFORMANCE = "AdPerformance"
    AGE_GENDER_AUDIENCE = "AgeGenderAudience"
    APPS_PERFORMANCE = "AppsPerformance"
    ASSET_GROUP_PERFORMANCE = "AssetGroupPerformance"
    ASSET_PERFORMANCE = "AssetPerformance"
    AUDIENCE_PERFORMANCE = "AudiencePerformance"
    BID_STRATEGY = "BidStrategy"
    CAMPAIGN_PERFORMANCE = "CampaignPerformance"
    COMBINATION_PERFORMANCE = "CombinationPerformance"
    CONVERSION_PERFORMANCE = "ConversionPerformance"
    DESTINATION_URL_PERFORMANCE = "DestinationUrlPerformance"
    DSA_AUTO_TARGET_PERFORMANCE = "DSAAutoTargetPerformance"
    DSA_CATEGORY_PERFORMANCE = "DSACategoryPerformance"
    DSA_SEARCH_QUERY_PERFORMANCE = "DSASearchQueryPerformance"
    FEED_ITEM_PERFORMANCE = "FeedItemPerformance"
    GEOGRAPHIC_PERFORMANCE = "GeographicPerformance"
    GOALS_AND_FUNNELS = "GoalsAndFunnels"
    HOTEL_DIMENSION_PERFORMANCE = "HotelDimensionPerformance"
    HOTEL_GROUP_PERFORMANCE = "HotelGroupPerformance"
    KEYWORD_PERFORMANCE = "KeywordPerformance"
    PRODUCT_DIMENSION_PERFORMANCE = "ProductDimensionPerformance"
    PRODUCT_PARTITION_PERFORMANCE = "ProductPartitionPerformance"
    PRODUCT_PARTITION_UNIT_PERFORMANCE = "ProductPartitionUnitPerformance"
    PRODUCT_SEARCH_QUERY_PERFORMANCE = "ProductSearchQueryPerformance"
    PROFESSIONAL_DEMOGRAPHICS_AUDIENCE = "ProfessionalDemographicsAudience"
    PUBLISHER_USAGE_PERFORMANCE = "PublisherUsagePerformance"
    SEARCH_INSIGHT_PERFORMANCE = "SearchInsightPerformance"
    SEARCH_QUERY_PERFORMANCE = "SearchQueryPerformance"
    SEARCH_TERM_LANDING_PAGE = "SearchTermLandingPage"
    SHARE_OF_VOICE = "ShareOfVoice"
    USER_LOCATION_PERFORMANCE = "UserLocationPerformance"


# The aggregations whose rows each cover one time period, which the key
# needs. `Summary`, `Yearly`, `DayOfWeek` and `HourOfDay` are left out: a
# summary row has no time period, and the others cut across the date windows
# the connector requests.
# https://learn.microsoft.com/en-us/advertising/reporting-service/reportaggregation?view=bingads-13
class ReportAggregation(StrEnum):
    HOURLY = "Hourly"
    DAILY = "Daily"
    WEEKLY = "Weekly"
    WEEKLY_STARTING_MONDAY = "WeeklyStartingMonday"
    MONTHLY = "Monthly"


# A custom report's stream is named with this prefix, so a report name can
# never be the same as a built-in stream.
CUSTOM_REPORT_NAME_PREFIX = "custom_report_"

ReportColumn = Annotated[str, Field(pattern=r"^[A-Za-z][A-Za-z0-9]*$")]


class CustomReport(BaseModel):
    model_config = ConfigDict(
        title="Custom Report",
        json_schema_extra={"description": "A report with the report type, aggregation and columns you choose."},
    )

    name: str = Field(
        title="Report Name",
        description="Lowercase letters, digits and underscores, starting with a letter. The report is captured into a collection named custom_report_ followed by this name.",
        pattern=r"^[a-z][a-z0-9_]*$",
        json_schema_extra={"order": 0},
    )
    report_type: ReportType = Field(
        title="Report Type",
        description="The Microsoft Advertising report to request. The name is the report request type without the ReportRequest suffix.",
        json_schema_extra={"order": 1},
    )
    aggregation: ReportAggregation = Field(
        default=ReportAggregation.DAILY,
        title="Aggregation",
        description="The time period that each row covers. Weekly rows start on Sunday. If you change the aggregation, reset the collection and backfill the binding.",
        json_schema_extra={"order": 2},
    )
    columns: list[ReportColumn] = Field(
        title="Columns",
        description="The report columns to request, as Microsoft names them, such as CampaignId or Clicks. TimePeriod is always requested. The attribute columns become part of the collection key. A name or status is not part of the key. The ID column of what it describes is added to the report and used in its place, where the report type has one (CampaignId for CampaignName). If you change the attribute columns, the key changes, so you must reset the collection and backfill the binding.",
        min_length=1,
        json_schema_extra={"order": 3},
    )

    @property
    def stream_name(self) -> str:
        return CUSTOM_REPORT_NAME_PREFIX + self.name


class EndpointConfig(BaseModel):
    credentials: OAuth2Credentials = Field(
        discriminator="credentials_title",
        title="Authentication",
    )
    start_date: AwareDatetime = Field(
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Any data generated before this date will not be replicated. If left blank, the start date will be set to 30 days before the present. Reports start no earlier than Microsoft keeps them: 36 months, or 24 for the budget summary report. Some custom reports are kept for less, as little as 14 days for hourly rows. A weekly or monthly report starts with the whole week or month that holds this date.",
        title="Start Date",
        default_factory=default_start_date,
        ge=EPOCH,
        # The web app's form doesn't check `format`, but it does check
        # `pattern`. Without one, a date with no time gets past the form
        # and fails at save with an error that doesn't name the field.
        json_schema_extra={"pattern": START_DATE_PATTERN},
    )
    account_ids: list[AccountId] = Field(
        default=[],
        title="Account IDs",
        description="The numeric Account IDs to capture, not the 8-character account numbers. If left blank, every account the authenticated user can access is captured.",
    )

    reports: list[CustomReport] = Field(
        default=[],
        title="Custom Reports",
        description="Reports to capture in addition to the built-in reports. Each one becomes its own collection.",
    )

    class Advanced(BaseModel):
        lookback_window_days: int = Field(
            default=DEFAULT_LOOKBACK_WINDOW_DAYS,
            title="Lookback Window Days",
            description="Number of days of report data to re-fetch once a day, to pick up late conversions and invalid-traffic credits. 0 turns re-fetching off, so later changes to past days are never captured.",
            ge=0,
            le=MAX_LOOKBACK_WINDOW_DAYS,
        )
        is_sandbox: bool = Field(
            default=False,
            title="Use Sandbox Environment",
            description="Capture from the Microsoft Advertising sandbox instead of production. Requires sandbox credentials.",
        )

    advanced: Advanced = Field(
        default_factory=Advanced,  # type: ignore
        title="Advanced Config",
        description="Advanced settings for the connector.",
        json_schema_extra={"advanced": True},
    )


ConnectorState = GenericConnectorState[ResourceState]


@dataclass(frozen=True)
class ParentIds:
    """IDs of a document's parent entities, which Microsoft's response omits.

    For example, `Ads/QueryByAdGroupId` returns ads without their account,
    campaign or ad group IDs. Passing `ParentIds({"AdGroupId": ...})` as the
    pydantic validation context adds those IDs to each ad as top-level
    fields, so every ad records which account, campaign and ad group it
    belongs to."""

    ids: dict[str, str]


class StampedDocument(BaseDocument, extra="allow"):
    @model_validator(mode="before")
    @classmethod
    def _stamp_parent_ids(cls, data: Any, info: ValidationInfo) -> Any:
        if isinstance(info.context, ParentIds) and isinstance(data, dict):
            return {**data, **info.context.ids}
        return data


# Entity IDs are longs, which the REST API sends as JSON strings.
class Account(BaseDocument, extra="allow"):
    Id: str
    Name: str
    ParentCustomerId: str


class Campaign(StampedDocument):
    Id: str
    AccountId: str
    CampaignType: str


class AdGroup(StampedDocument):
    Id: str
    AccountId: str
    CampaignId: str


class Ad(StampedDocument):
    Id: str
    AccountId: str
    CampaignId: str
    AdGroupId: str


# Performance Max campaigns have asset groups instead of ad groups and ads.
class AssetGroup(StampedDocument):
    Id: str
    AccountId: str
    CampaignId: str


class ReportRow(BaseCSVRow):
    """A row of a downloaded report. Values are passed through as Microsoft
    writes them, as strings; only an empty value becomes null."""

    AccountId: str


class CustomReportRow(ReportRow):
    """A row of a custom report.

    A blank cell in a key column stays an empty string. A custom report can
    key on columns that are often blank, such as `City` in a geographic
    report, and a null key value is not allowed in a collection.

    Some report types have no `AccountId` column. Their rows get the ID of
    the account the report was requested for, since a report covers one
    account. The ID arrives as the validation context, so one model serves
    every account."""

    KEY_COLUMNS: ClassVar[frozenset[str]] = frozenset()
    ADD_ACCOUNT_ID: ClassVar[bool] = False

    @model_validator(mode="before")
    @classmethod
    def handle_null_values(cls, data: Any, info: ValidationInfo) -> Any:
        if not isinstance(data, dict):
            return data
        row = {
            key: None
            if isinstance(value, str) and value in cls.NULL_VALUES and key not in cls.KEY_COLUMNS
            else value
            for key, value in data.items()
        }
        if cls.ADD_ACCOUNT_ID and isinstance(info.context, str):
            row.setdefault("AccountId", info.context)
        return row


# API response shapes.


class User(BaseModel, extra="allow"):
    Id: str


class CustomerRole(BaseModel, extra="allow"):
    CustomerId: str
    # Null for a role that covers every account of the customer.
    AccountIds: list[str] | None
    LinkedAccountIds: list[str] | None


class UserQueryResponse(BaseModel, extra="allow"):
    User: User
    CustomerRoles: list[CustomerRole]


class AccountsSearchResponse(BaseModel, extra="allow"):
    Accounts: list[Account]


class CampaignsResponse(BaseModel, extra="allow"):
    Campaigns: list[Campaign]


class AdGroupsResponse(BaseModel, extra="allow"):
    AdGroups: list[AdGroup]


class AdsResponse(BaseModel, extra="allow"):
    Ads: list[Ad]


class AssetGroupsResponse(BaseModel, extra="allow"):
    AssetGroups: list[AssetGroup]
    # Errors for campaigns that couldn't be read, while the rest succeed.
    PartialErrors: list[FaultError]


class SubmitResponse(BaseModel, extra="allow"):
    ReportRequestId: str


class ReportRequestStatus(BaseModel, extra="allow"):
    Status: str
    ReportDownloadUrl: str | None = None


class PollResponse(BaseModel, extra="allow"):
    ReportRequestStatus: ReportRequestStatus
