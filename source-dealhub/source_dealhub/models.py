from datetime import timedelta
from typing import Literal
from urllib.parse import urlsplit

from estuary_cdk.capture import common
from estuary_cdk.capture.common import BaseDocument, ResourceState
from estuary_cdk.flow import AccessToken
from pydantic import AwareDatetime, BaseModel, Field, field_validator

DEFAULT_BASE_URL = "https://api.dealhub.io"
DEFAULT_INTERVAL = timedelta(hours=1)
# quotes and line_items read every quote at a limited rate (see
# api.DETAILS_INTERVAL_SECONDS), which takes hours for a large account.
PER_QUOTE_DEFAULT_INTERVAL = timedelta(days=1)


class ApiKey(AccessToken):
    credentials_title: Literal["API Key"] = Field(  # type: ignore[assignment]
        default="API Key", json_schema_extra={"type": "string", "order": 0}
    )
    access_token: str = Field(
        title="API Token",
        description="Your DealHub API token. A DealHub CPQ administrator can generate one under System Settings > API Settings.",
        json_schema_extra={"secret": True, "order": 1},
    )


class EndpointConfig(BaseModel):
    class Advanced(BaseModel):
        base_url: str = Field(
            default=DEFAULT_BASE_URL,
            title="Base URL",
            description="DealHub API host. Leave as is unless DealHub support says otherwise.",
        )

        @field_validator("base_url")
        @classmethod
        def _https_without_trailing_slash(cls, v: str) -> str:
            url = urlsplit(v)
            if url.scheme != "https" or not url.hostname:
                raise ValueError("Base URL must be an https:// URL with a host.")
            # Paths are appended with a leading slash.
            return v.rstrip("/")

    credentials: ApiKey = Field(
        title="Authentication",
        description="Your DealHub API credentials.",
        discriminator="credentials_title",
    )
    advanced: Advanced = Field(
        default_factory=Advanced,  # pyright: ignore[reportUnknownArgumentType]
        title="Advanced Config",
        description="Advanced settings. Most users can leave these as they are.",
        json_schema_extra={"advanced": True},
    )


class ResourceConfig(common.ResourceConfig):
    interval: timedelta = Field(
        default=DEFAULT_INTERVAL,
        gt=timedelta(),
        description="Interval between updates for this resource",
        json_schema_extra={"nonsensitive": True},
    )


class SyncHistory(BaseModel, extra="forbid"):
    """How a binding's last syncs went. It is kept apart from the CDK's snapshot
    state, whose `updated_at` only moves when a sync succeeds.

    Checkpoints are merge patches, where a null deletes the field. So every write
    has to set all of these, and every optional one needs a default to load."""

    # None for bindings that don't read quotes.
    refused: int | None = Field(
        default=None, description="Refused quotes in the last good sync"
    )
    unexplained: int | None = Field(
        default=None,
        description="Of those, the ones not marked as needing an upgrade",
    )
    listed: int = Field(default=0, description="Listed quotes in the last good sync")
    failures: int = Field(
        default=0, description="Failed syncs in a row since the last good one"
    )
    failed_at: AwareDatetime | None = Field(
        default=None, description="Time of the last failure"
    )


class DealHubResourceState(ResourceState):
    sync_history: SyncHistory | None = None


ConnectorState = common.ConnectorState[DealHubResourceState]


# Response envelopes. List endpoints wrap their rows in an object, and the
# paged ones put their paging flags under `info`.
class PageInfo(BaseModel, extra="allow"):
    more_results_matching_the_request: bool


class QuotesPage(BaseModel, extra="allow"):
    info: PageInfo
    quotes: list["QuoteListItem"]


class ProductsPage(BaseModel, extra="allow"):
    info: PageInfo
    products: list["Product"]


class QuoteLineItemsResponse(BaseModel, extra="allow"):
    # Left out for some drafts that need an upgrade (see api._fetch_line_items).
    line_items: list["LineItem"] | None = None
    quote_upgrade_required: bool = False


class UsersResponse(BaseModel, extra="allow"):
    users: list["User"]


class VersionsResponse(BaseModel, extra="allow"):
    versions: list["Version"]


class ErrorResponse(BaseModel, extra="allow"):
    errorCode: int


# Documents. Only keys and fields the code reads are declared; schema
# inference covers the rest.
class QuoteListItem(BaseModel, extra="allow"):
    dealhub_quote_id: str
    status: str


# The details response holds the parts asked for with `feature`; nothing in it
# is required, since the list row already carries the quote's id and status.
class QuoteDetails(BaseModel, extra="allow"):
    pass


class Quote(BaseDocument, extra="allow"):
    dealhub_quote_id: str
    status: str
    # False when DealHub refuses the details request for this quote or answers
    # it without details (see api._fetch_quote_details); the document then has
    # only the list fields.
    details_available: bool


class LineItem(BaseDocument, extra="allow"):
    # Not in DealHub's line item: the connector adds it, since line items are
    # read per quote.
    dealhub_quote_id: str | None = None


class User(BaseDocument, extra="allow"):
    pass


class Version(BaseDocument, extra="allow"):
    version_id: str | int
    status: Literal["ACTIVE", "DRAFT", "DEACTIVATED"] | str


class Product(BaseDocument, extra="allow"):
    # Not in DealHub's response: the connector adds it, since products are
    # listed per price-book version.
    version_id: str | int | None = None


QuotesPage.model_rebuild()
ProductsPage.model_rebuild()
QuoteLineItemsResponse.model_rebuild()
UsersResponse.model_rebuild()
VersionsResponse.model_rebuild()
