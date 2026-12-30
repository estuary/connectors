import re
from datetime import UTC, date, datetime
from typing import ClassVar, Literal, assert_never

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
    JsonValue,
    StrictFloat,
    StrictInt,
    field_validator,
    model_validator,
)

# Amplitude groups events from before this date by day instead of by hour,
# and its docs don't say what an hourly export returns for them.
EARLIEST_START_DATE = datetime(2014, 11, 12, tzinfo=UTC)

# Amplitude's docs: "The maximum period you can query at once is 365 days."
MAX_WINDOW_SIZE_HOURS = 365 * 24


def default_start_date():
    return EARLIEST_START_DATE


class ApiKey(BasicAuth):
    credentials_title: Literal["API Key"] = Field(  # type: ignore[assignment]
        default="API Key",
        json_schema_extra={"type": "string"},
    )
    username: str = Field(
        title="API Key",
        description="The API key of the Amplitude project.",
        json_schema_extra={"secret": True},
        alias="api_key",
    )
    password: str = Field(
        title="Secret Key",
        description="The secret key of the Amplitude project.",
        json_schema_extra={"secret": True},
        alias="secret_key",
    )


class EndpointConfig(BaseModel):
    credentials: ApiKey = Field(
        discriminator="credentials_title",
        title="Authentication",
    )
    data_region: Literal["US", "EU"] = Field(
        default="US",
        description="The data center that hosts the Amplitude project.",
        title="Data Region",
    )
    start_date: AwareDatetime = Field(
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Any data generated before this date will not be replicated. If left blank, the start date will be set to 2014-11-12T00:00:00Z, which is when Amplitude's hourly exports start. Earlier dates aren't accepted.",
        title="Start Date",
        default_factory=default_start_date,
    )

    class Advanced(BaseModel):
        window_size: int = Field(
            description="Window size in hours for requests to Amplitude's Export API.",
            title="Window Size",
            default=1,
            ge=1,
            le=MAX_WINDOW_SIZE_HOURS,
        )

    advanced: Advanced = Field(
        default_factory=Advanced,
        title="Advanced Config",
        description="Advanced settings for the connector.",
        json_schema_extra={"advanced": True},
    )

    @field_validator("start_date")
    @classmethod
    def _validate_start_date(cls, start_date: datetime) -> datetime:
        if start_date < EARLIEST_START_DATE:
            raise ValueError(
                f"Start date must be on or after {EARLIEST_START_DATE:%Y-%m-%dT%H:%M:%SZ}."
            )
        return start_date

    @property
    def base_url(self) -> str:
        match self.data_region:
            case "US":
                return "https://amplitude.com"
            case "EU":
                return "https://analytics.eu.amplitude.com"
            case _ as unreachable:
                assert_never(unreachable)


ConnectorState = GenericConnectorState[ResourceState]


# The Export API writes these fields like `2026-12-29 21:45:13.678000`, and
# Amplitude's docs say they're in UTC. Flow's schema inference only detects a
# date-time in RFC 3339 form, so the connector emits them like
# `2026-12-29T21:45:13.678000Z`.
EVENT_TIMESTAMP_FIELDS = (
    "client_event_time",
    "client_upload_time",
    "event_time",
    "processed_time",
    "server_received_time",
    "server_upload_time",
)
EVENT_TIMESTAMP_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6}")


class Event(BaseDocument, extra="allow"):
    NAME: ClassVar[str] = "events"
    PATH: ClassVar[str] = "/api/2/export"
    START_PARAM: ClassVar[str] = "start"
    END_PARAM: ClassVar[str] = "end"

    uuid: str

    @model_validator(mode="before")
    @classmethod
    def _format_timestamps(cls, event: dict[str, JsonValue]) -> dict[str, JsonValue]:
        for field in EVENT_TIMESTAMP_FIELDS:
            timestamp = event.get(field)
            if not isinstance(timestamp, str):
                continue
            if not EVENT_TIMESTAMP_PATTERN.fullmatch(timestamp):
                raise ValueError(
                    f"{field} isn't written like 2026-12-29 21:45:13.678000: {timestamp!r}"
                )
            event[field] = f"{timestamp[:10]}T{timestamp[11:]}Z"
        return event


class DailyMetric(BaseDocument, extra="allow"):
    """One day's value of a Dashboard REST series. Amplitude returns the days
    and their values as two parallel lists, so `date` and `value` are the
    connector's names for one pair."""

    NAME: ClassVar[str]
    PATH: ClassVar[str]
    START_PARAM: ClassVar[str] = "start"
    END_PARAM: ClassVar[str] = "end"
    REQUEST_PARAMS: ClassVar[dict[str, str]] = {}

    date: str
    value: StrictInt | StrictFloat


class ActiveUsers(DailyMetric):
    NAME: ClassVar[str] = "active_users"
    PATH: ClassVar[str] = "/api/2/users"
    REQUEST_PARAMS: ClassVar[dict[str, str]] = {"m": "active", "i": "1"}


class AverageSessionLength(DailyMetric):
    NAME: ClassVar[str] = "average_session_length"
    PATH: ClassVar[str] = "/api/2/sessions/average"


class DashboardSeries(BaseModel):
    # One list per segment. The connector asks for no segment or group-by, so
    # Amplitude returns one list, with a value for every day of the range. The
    # strict types keep a string or boolean from being coerced into a number.
    series: list[list[StrictInt | StrictFloat]] = Field(min_length=1, max_length=1)
    xValues: list[str]


class DashboardResponse(BaseModel):
    data: DashboardSeries


class DateRestrictedError(BaseModel):
    """The body of the error Amplitude returns for a date range that starts
    before `cutoff_date`, the oldest day it answers for."""

    class Error(BaseModel):
        class Metadata(BaseModel):
            cutoff_date: date

        metadata: Metadata

    error: Error


class Cohort(BaseDocument, extra="allow"):
    NAME: ClassVar[str] = "cohorts"
    PATH: ClassVar[str] = "/api/3/cohorts"
    REQUEST_PARAMS: ClassVar[dict[str, str]] = {"includeSyncInfo": "true"}


class Annotation(BaseDocument, extra="allow"):
    NAME: ClassVar[str] = "annotations"
    PATH: ClassVar[str] = "/api/3/annotations"


# Amplitude documents no pagination for the cohort and annotation lists, and
# we haven't confirmed that one response holds a whole list.
class CohortsResponse(BaseModel, extra="forbid"):
    cohorts: list[Cohort]


class AnnotationsResponse(BaseModel, extra="forbid"):
    data: list[Annotation]
