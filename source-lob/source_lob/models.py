from datetime import UTC, datetime
from typing import Literal
from urllib.parse import unquote, urlsplit

from estuary_cdk.capture.common import ConnectorState as GenericConnectorState
from estuary_cdk.capture.common import ResourceState
from estuary_cdk.capture.document import BaseDocument
from estuary_cdk.flow import AccessToken
from pydantic import AwareDatetime, BaseModel, Field, RootModel, field_validator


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
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or any(char.isspace() for char in value)
            or "\\" in value
            or unquote(parsed.path) != parsed.path
            or any(part in (".", "..") for part in parsed.path.split("/"))
        ):
            raise ValueError(
                "API Base URL must be an HTTP(S) URL without credentials, query parameters, or a fragment."
            )
        _ = parsed.port
        return value.rstrip("/")


ConnectorState = GenericConnectorState[ResourceState]


class MailPiece(BaseDocument, extra="allow"):
    id: str
    date_created: str


class ErrorResponse(BaseModel):
    class Error(BaseModel):
        code: str

    error: Error


class ListResponse[Document: BaseDocument](BaseModel):
    object: Literal["list"]
    data: list[Document]
    count: int
    next_url: str | None
    previous_url: str | None


class UploadsResponse(RootModel[list[BaseDocument]]):
    pass


INCREMENTAL_STREAMS = (
    "letters",
    "postcards",
    "checks",
    "self_mailers",
    "snap_packs",
    "booklets",
)
SNAPSHOT_STREAMS = (
    "addresses",
    "templates",
    "campaigns",
    "buckslips",
    "cards",
    "uploads",
    "billing_groups",
)
