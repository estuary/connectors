from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, ClassVar, Literal

from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import BasicAuth
from pydantic import (
    AwareDatetime,
    BaseModel,
    Field,
    TypeAdapter,
    ValidationInfo,
    model_validator,
)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# `region` starts the API's hostname. Allowing only hostname characters
# keeps requests on gong.io, because a character such as "/" or ":" would
# end the hostname before ".api.gong.io".
HOST_LABEL_PATTERN = r"^[A-Za-z0-9.-]+$"


def default_start_date() -> datetime:
    return datetime.now(tz=UTC) - timedelta(days=30)


class GongCredentials(BasicAuth):
    credentials_title: Literal["API Key"] = Field(  # type: ignore[assignment]
        default="API Key",
        json_schema_extra={"type": "string"},
    )
    username: str = Field(
        title="Access Key",
        description="The Gong API Access Key.",
        json_schema_extra={"secret": True},
        alias="access_key",
    )
    password: str = Field(
        title="Access Key Secret",
        description="The Gong API Access Key Secret.",
        json_schema_extra={"secret": True},
        alias="access_key_secret",
    )


class EndpointConfig(BaseModel):
    credentials: GongCredentials = Field(
        discriminator="credentials_title",
        title="Authentication",
    )
    region: str = Field(
        default="us-55616",
        description="The API region for your Gong account. Check your Gong API settings for the correct region.",
        title="API Region",
        pattern=HOST_LABEL_PATTERN,
    )
    start_date: AwareDatetime = Field(
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Any data before this date will not be replicated. If left blank, defaults to 30 days before current time.",
        title="Start Date",
        default_factory=default_start_date,
        le=datetime.now(tz=UTC),
        ge=EPOCH,
    )
    calls_lookback_window: int = Field(
        default=7,
        ge=1,
        le=30,
        title="Calls Lookback Window (Days)",
        description="Number of days to look back when fetching `calls`, `extensive_calls`, and `call_transcripts` to capture post-call enrichment. Applied once per day.",
        json_schema_extra={"nonsensitive": True},
    )

    @property
    def base_url(self) -> str:
        return f"https://{self.region}.api.gong.io"


ConnectorState = GenericConnectorState[ResourceState]


class HttpMethod(StrEnum):
    GET = "GET"
    POST = "POST"


class DateFormat(StrEnum):
    ISO = "iso"
    DATE = "date"


@dataclass(frozen=True, slots=True)
class ResponseContext:
    """Typed validation context for GongResponseEnvelope.model_validate_json."""

    item_cls: type
    items_key: str


class RecordsMeta(BaseModel, extra="ignore"):
    """Pagination metadata from Gong API responses."""

    cursor: str | None = None
    totalRecords: int | None = None
    currentPageSize: int | None = None
    currentPageNumber: int | None = None


class GongResource(BaseDocument, extra="allow"):
    NAME: ClassVar[str]
    URL_PATH: ClassVar[str]
    ITEMS_KEY: ClassVar[str]
    KEY: ClassVar[list[str]]


class GongResponseEnvelope[T: GongResource](BaseModel, extra="allow"):
    """
    Gong API response envelope — single-pass JSON parsing.

    Call via model_validate_json(response, context=ResponseContext(item_cls=Call, items_key="calls")).
    The wrap validator extracts items from the dynamic key and validates them via TypeAdapter,
    while Pydantic handles the records/pagination fields normally.
    """

    records: RecordsMeta | None = None
    items: list[T] = Field(default_factory=list)

    @model_validator(mode="wrap")
    @classmethod
    def extract_items(
        cls, data: Any, handler: Any, info: ValidationInfo
    ) -> "GongResponseEnvelope":
        if isinstance(data, dict) and isinstance(info.context, ResponseContext):
            ctx = info.context
            if ctx.items_key in data:
                raw_items = data.pop(ctx.items_key)
                data["items"] = TypeAdapter(list[ctx.item_cls]).validate_python(  # type: ignore[name-defined]
                    raw_items
                )
        return handler(data)

    @property
    def next_cursor(self) -> str | None:
        return self.records.cursor if self.records else None


class FilteredGongResource(GongResource):
    """Gong resource listed through a date-filtered query."""

    ABSTRACT: ClassVar[bool] = False
    REQUIRED_CLASSVARS: ClassVar[tuple[str, ...]] = (
        "URL_PATH",
        "ITEMS_KEY",
        "FROM_PARAM",
        "TO_PARAM",
    )
    ID_FIELD: ClassVar[str] = "id"
    METHOD: ClassVar[HttpMethod] = HttpMethod.GET
    DATE_FORMAT: ClassVar[DateFormat] = DateFormat.ISO
    FROM_PARAM: ClassVar[str]
    TO_PARAM: ClassVar[str]
    FILTER_WRAPPER: ClassVar[bool] = False
    # Merged into the filter of POST bodies, beside the date bounds.
    FILTER_EXTRA: ClassVar[dict[str, object]] = {}
    # Merged into POST bodies alongside the filter.
    BODY_EXTRA: ClassVar[dict[str, object]] = {}

    @classmethod
    def get_key_json_path(cls) -> str:
        return f"/{cls.ID_FIELD}"

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        # Intermediate bases set ABSTRACT in their own body to skip the check.
        if cls.__dict__.get("ABSTRACT"):
            return
        for attr in cls.REQUIRED_CLASSVARS:
            if not hasattr(cls, attr) or getattr(cls, attr) == "":
                raise TypeError(
                    f"Class {cls.__name__} must define class attribute '{attr}'"
                )


class IncrementalGongResource(FilteredGongResource):
    """Filtered resource whose documents carry their own cursor timestamp."""

    ABSTRACT = True
    REQUIRED_CLASSVARS = FilteredGongResource.REQUIRED_CLASSVARS + ("CURSOR_FIELD",)
    CURSOR_FIELD: ClassVar[str]

    # Synthetic field populated by the `extract_cursor` before-validator from
    # the resource's CURSOR_FIELD. Excluded from serialized output (exclude=True)
    # so it does not appear in captured documents.
    cursor_value: int = Field(exclude=True)

    @model_validator(mode="before")
    @classmethod
    def extract_cursor(cls, data: dict[str, object]) -> dict[str, object]:
        if isinstance(data, dict):
            raw = data.get(cls.CURSOR_FIELD)
            if isinstance(raw, str):
                dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                data["cursor_value"] = int(dt.timestamp())
            elif isinstance(raw, int):
                data["cursor_value"] = raw
            else:
                data["cursor_value"] = 0
        return data


class Call(IncrementalGongResource):
    """
    Gong Call resource.

    Incremental by started timestamp with a lookback window to capture
    post-call enrichment.
    """

    NAME = "calls"
    KEY = ["/id"]
    CURSOR_FIELD = "started"
    ID_FIELD = "id"
    URL_PATH = "/v2/calls"
    ITEMS_KEY = "calls"
    FROM_PARAM = "fromDateTime"
    TO_PARAM = "toDateTime"

    id: int


# Gong omits fields the account can't access, so the full set is safe to
# request. `media` stays off because its `audioUrl` is re-signed on every
# request. Mirrors the body in bruno/Calls/extensive.yml.
EXTENSIVE_CONTENT_SELECTOR: dict[str, object] = {
    "context": "Extended",
    "contextTiming": ["Now", "TimeOfCall"],
    "exposedFields": {
        "parties": True,
        "content": {
            "structure": True,
            "topics": True,
            "trackers": True,
            "trackerOccurrences": True,
            "pointsOfInterest": True,
            "brief": True,
            "outline": True,
            "highlights": True,
            "callOutcome": True,
            "keyPoints": True,
        },
        "interaction": {
            "speakers": True,
            "video": True,
            "personInteractionStats": True,
            "questions": True,
        },
        "collaboration": {"publicComments": True},
        "media": False,
    },
}


class ExtensiveCallMetaData(BaseModel, extra="allow"):
    """The Call document, nested under `metaData` in extensive responses."""

    id: int


class ExtensiveCall(FilteredGongResource):
    """
    Gong Call resource with parties, content, and interaction data.

    Windowed by call date with the same lookback window as Call.
    """

    NAME = "extensive_calls"
    KEY = ["/metaData/id"]
    ID_FIELD = "metaData/id"
    URL_PATH = "/v2/calls/extensive"
    METHOD = HttpMethod.POST
    ITEMS_KEY = "calls"
    FROM_PARAM = "fromDateTime"
    TO_PARAM = "toDateTime"
    FILTER_WRAPPER = True
    BODY_EXTRA = {"contentSelector": EXTENSIVE_CONTENT_SELECTOR}

    metaData: ExtensiveCallMetaData


class CallTranscript(FilteredGongResource):
    """
    Gong Call Transcript resource.

    Transcripts carry no timestamp, so the checkpoint is the window end.
    `callId` is an int to match Call.id.
    """

    NAME = "call_transcripts"
    KEY = ["/callId"]
    ID_FIELD = "callId"
    URL_PATH = "/v2/calls/transcript"
    METHOD = HttpMethod.POST
    ITEMS_KEY = "callTranscripts"
    FROM_PARAM = "fromDateTime"
    TO_PARAM = "toDateTime"
    FILTER_WRAPPER = True

    callId: int


class User(IncrementalGongResource):
    """
    Gong User resource.

    Incremental by created timestamp via the /v2/users/extensive endpoint,
    with scheduled backfill to capture updates.
    """

    NAME = "users"
    KEY = ["/id"]
    CURSOR_FIELD = "created"
    ID_FIELD = "id"
    URL_PATH = "/v2/users/extensive"
    METHOD = HttpMethod.POST
    ITEMS_KEY = "users"
    FROM_PARAM = "createdFromDateTime"
    TO_PARAM = "createdToDateTime"
    FILTER_WRAPPER = True

    id: int


class AnsweredScorecard(IncrementalGongResource):
    """
    Gong answered scorecard: one review of one call against a scorecard,
    whether a person or Gong AI filled it in.

    Incremental by reviewTime. Keyed on `answeredScorecardId`, because
    `scorecardId` names the scorecard definition and is shared by every
    review of it.
    """

    NAME = "answered_scorecards"
    KEY = ["/answeredScorecardId"]
    CURSOR_FIELD = "reviewTime"
    ID_FIELD = "answeredScorecardId"
    URL_PATH = "/v2/stats/activity/scorecards"
    METHOD = HttpMethod.POST
    ITEMS_KEY = "answeredScorecards"
    DATE_FORMAT = DateFormat.DATE
    FROM_PARAM = "reviewFromDate"
    TO_PARAM = "reviewToDate"
    FILTER_WRAPPER = True
    # Without it Gong returns only the reviews a person filled in.
    FILTER_EXTRA = {"reviewMethod": "BOTH"}

    answeredScorecardId: int


class ScorecardDefinition(GongResource):
    """Gong Scorecard Definition resource - full refresh."""

    NAME = "scorecard_definitions"
    URL_PATH = "/v2/settings/scorecards"
    ITEMS_KEY = "scorecards"
    KEY = ["/_meta/row_id"]
