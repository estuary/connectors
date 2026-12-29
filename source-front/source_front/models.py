from datetime import datetime, UTC
from pydantic import AwareDatetime, BaseModel, Field, field_validator

from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceConfig,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import AccessToken


# Front's conversation search rejects timestamps below 1000000000.
EARLIEST_START_DATE = datetime.fromtimestamp(1_000_000_000, tz=UTC)  # 2001-09-09T01:46:40Z


def default_start_date():
    return EARLIEST_START_DATE


class EndpointConfig(BaseModel):
    start_date: AwareDatetime = Field(
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Any event data generated before this date will not be replicated. If left blank, all available data will be captured. Must be on or after 2001-09-09T01:46:40Z because Front's conversation search doesn't accept earlier dates.",
        title="Start Date",
        default_factory=default_start_date,
    )
    credentials: AccessToken = Field(
        title="Authentication",
    )

    @field_validator("start_date")
    @classmethod
    def _validate_start_date(cls, start_date: datetime) -> datetime:
        if start_date < EARLIEST_START_DATE:
            raise ValueError("Front's conversation search doesn't accept dates before 2001-09-09T01:46:40Z.")
        return start_date


ConnectorState = GenericConnectorState[ResourceState]


class FrontResource(BaseDocument, extra="allow"):
    pass


class Contact(FrontResource):
    id: str
    updated_at: float


class Event(FrontResource):
    id: str
    emitted_at: float


class Conversation(FrontResource):
    id: str


class Pagination(BaseModel, extra="forbid"):
    next: str | None


class Links(BaseModel, extra="forbid"):
    self: str


class Response(BaseModel, extra="forbid"):
    # The top level fields in each response have leading underscores. Pydantic treats
    # attributes with leading underscores as private & doesn't include them in the model.
    # We have to use aliases in the Pydantic model so these fields are included in
    # model without underscores & we can access them.
    links: Links = Field(..., alias='_links')
    results: list[FrontResource] = Field(..., alias='_results')
    pagination: Pagination = Field(..., alias='_pagination')
    total: int | None = Field(None, alias='_total')


# Resources that only support full refresh & do not support pagination.
FULL_REFRESH_RESOURCES: list[str] = [
    'channels',
    'inboxes',
    "tags",
    "teammates",
    "teams",
]

# Resources that contain cursor fields in their records. Each tuple contains:
# - resource name
# - q filter query param
# - sort_by query param
# - document model
# - cursor field within each record
INCREMENTAL_RESOURCES_WITH_CURSOR_FIELDS: list[tuple[str, str, str, type[FrontResource], str]] = [
    ("events", "after", "created_at", Event, "emitted_at"),
    ("contacts", "updated_after", "updated_at", Contact, "updated_at"),
]
