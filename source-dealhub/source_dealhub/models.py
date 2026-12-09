from datetime import timedelta
from typing import Literal

from estuary_cdk.capture import common
from estuary_cdk.capture.common import BaseDocument, ResourceState
from estuary_cdk.flow import AccessToken
from pydantic import BaseModel, Field, field_validator

DEFAULT_BASE_URL = "https://api.dealhub.io"
DEFAULT_INTERVAL = timedelta(hours=1)


class EndpointConfig(BaseModel):
    class Advanced(BaseModel):
        base_url: str = Field(
            default=DEFAULT_BASE_URL,
            title="Base URL",
            description="DealHub API host. Leave as is unless DealHub support says otherwise.",
        )

        @field_validator("base_url")
        @classmethod
        def _strip_trailing_slash(cls, v: str) -> str:
            # Paths are appended with a leading slash.
            return v.rstrip("/")

    credentials: AccessToken = Field(
        title="Authentication",
        discriminator="credentials_title",
    )
    advanced: Advanced = Field(
        default_factory=Advanced,  # pyright: ignore[reportUnknownArgumentType]
        title="Advanced Config",
        json_schema_extra={"advanced": True},
    )


class ResourceConfig(common.ResourceConfig):
    interval: timedelta = Field(
        default=DEFAULT_INTERVAL,
        gt=timedelta(),
        description="Interval between updates for this resource",
        json_schema_extra={"nonsensitive": True},
    )


ConnectorState = common.ConnectorState[ResourceState]


# Response envelopes. List endpoints wrap their rows in an object, and the
# paged ones put their paging flags under `info`.
class PageInfo(BaseModel, extra="allow"):
    offset: int
    limit: int
    more_results_matching_the_request: bool


class QuotesPage(BaseModel, extra="allow"):
    info: PageInfo
    quotes: list["QuoteListItem"]


class ProductsPage(BaseModel, extra="allow"):
    info: PageInfo
    products: list["Product"]


class QuoteLineItemsResponse(BaseModel, extra="allow"):
    line_items: list["LineItem"]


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
    # False when DealHub refuses the details request for this quote (see
    # api.snapshot_quotes); the document then has only the list fields.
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
