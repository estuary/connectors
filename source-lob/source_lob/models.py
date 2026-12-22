from datetime import UTC, datetime, timedelta
from typing import ClassVar, Literal
from urllib.parse import SplitResult, unquote, urlsplit

from estuary_cdk.capture.common import ConnectorState as GenericConnectorState
from estuary_cdk.capture.common import ResourceConfig as GenericResourceConfig
from estuary_cdk.capture.common import ResourceState
from estuary_cdk.capture.document import BaseDocument
from estuary_cdk.flow import AccessToken
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    RootModel,
    field_validator,
)


class ApiKey(AccessToken):
    credentials_title: Literal["API Key"] = Field(  # type: ignore[assignment]
        default="API Key", json_schema_extra={"type": "string", "order": 0}
    )
    access_token: str = Field(
        alias="api_key",
        title="API Key",
        description="Your Lob API key. Test keys begin with test_ and live keys begin with live_.",
        min_length=1,
        strict=True,
        json_schema_extra={"secret": True, "order": 1},
    )


class EndpointConfig(BaseModel):
    credentials: ApiKey = Field(
        title="Authentication",
        description="Your Lob API credentials.",
    )
    start_date: AwareDatetime = Field(
        default=datetime(2010, 1, 1, tzinfo=UTC),
        title="Start Date",
        description="Date and time in RFC3339 format. Mail created before this date is not captured.",
    )
    lookback_days: int = Field(
        default=30,
        gt=0,
        strict=True,
        title="Lookback Days",
        description="Number of days of recent mail to read each poll to capture status changes.",
    )
    api_base_url: str = Field(
        default="https://api.lob.com/v1",
        title="API Base URL",
        description="Base URL of the Lob API.",
        json_schema_extra={"advanced": True},
    )

    @field_validator("api_base_url")
    @classmethod
    def validate_api_base_url(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            parsed.scheme not in ("http", "https")
            or not parsed.hostname
            or parsed.query
            or has_unsafe_url_parts(value, parsed)
        ):
            raise ValueError(
                "API Base URL must be an HTTP(S) URL without credentials, query parameters, or a fragment."
            )
        # Reading .port raises ValueError for a port that is not a number.
        _ = parsed.port
        return value.rstrip("/")


MAIL_INTERVAL = timedelta(minutes=30)
SNAPSHOT_INTERVAL = timedelta(hours=1)


class ResourceConfig(GenericResourceConfig):
    name: str = Field(title="Name", description="The Lob resource you want to capture.")
    interval: timedelta = Field(
        default_factory=lambda data: (
            MAIL_INTERVAL if data["name"] in INCREMENTAL_STREAMS else SNAPSHOT_INTERVAL
        ),
        gt=timedelta(),
        title="Interval",
        description="How often you want to poll Lob. Defaults to 30 minutes for mail and one hour for other resources.",
        json_schema_extra={"advanced": True, "nonsensitive": True},
    )


ConnectorState = GenericConnectorState[ResourceState]


class MailPiece(BaseDocument, extra="allow"):
    PATH: ClassVar[str] = "{name}"
    CURSOR_PARAM: ClassVar[str] = "date_created"
    SORT_PARAM: ClassVar[str] = "sort_by"

    id: str
    # Kept as Lob's string so captured documents carry the value unchanged.
    date_created: str

    def get_cursor(self) -> datetime:
        try:
            return datetime.fromisoformat(self.date_created)
        except ValueError:
            raise ValueError(
                "Invalid date_created timestamp in Lob mail piece."
            ) from None


# Only error.code is read, to spot a 422 code ending in _not_allowed.
class ErrorResponse(BaseModel):
    class Error(BaseModel):
        code: str

    error: Error


class ListResponse[Document: BaseDocument](BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)

    object: Literal["list"]
    data: list[Document]
    count: int
    next_url: str | None
    previous_url: str | None


class UploadsResponse(RootModel[list[BaseDocument]]):
    model_config = ConfigDict(hide_input_in_errors=True)


# Mail pieces: backfilled, then re-read over a rolling date_created lookback.
INCREMENTAL_STREAMS = (
    "letters",
    "postcards",
    "checks",
    "self_mailers",
    "snap_packs",
    "booklets",
)
# Read whole on every interval, with no date filter.
SNAPSHOT_STREAMS = (
    "addresses",
    "templates",
    "campaigns",
    "buckslips",
    "cards",
    "uploads",
    "billing_groups",
)


def has_unsafe_url_parts(url: str, parts: SplitResult) -> bool:
    """Checks shared by the base URL and every next_url: credentials, fragment,
    whitespace, backslash, percent-encoded path, or a "." or ".." segment."""
    return (
        parts.username is not None
        or parts.password is not None
        or bool(parts.fragment)
        or any(char.isspace() for char in url)
        or "\\" in url
        or unquote(parts.path) != parts.path
        or any(part in (".", "..") for part in parts.path.split("/"))
    )
