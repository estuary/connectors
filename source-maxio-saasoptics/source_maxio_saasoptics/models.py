from datetime import UTC, datetime
from typing import ClassVar, Literal, Self

from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import AccessToken
from pydantic import AwareDatetime, BaseModel, Field, model_validator

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# An account's own address: one server host, under either of Maxio's domains,
# then the account's namespace.
ACCOUNT_URL_PATTERN = (
    r"^https://[A-Za-z0-9-]+\.(saasoptics\.com|platform\.maxio\.com)/[A-Za-z0-9_-]+/?$"
)


class ApiToken(AccessToken):
    """A Maxio Core API token, sent as `Authorization: Token <token>`.

    Created per user under Admin > API Tokens, on the Core API tab, in accounts
    with the API add-on.
    """

    credentials_title: Literal["API Token"] = Field(
        default="API Token",
        json_schema_extra={"type": "string", "order": 0},
    )
    access_token: str = Field(
        title="API Token",
        description=(
            "Maxio Core API token, created under Admin > API Tokens on the "
            "Core API tab."
        ),
        json_schema_extra={"secret": True, "order": 1},
    )


class EndpointConfig(BaseModel):
    account_url: str = Field(
        title="Account URL",
        description=(
            "The address you open your Maxio Core account at, up to and including "
            "its namespace: https://<server>.saasoptics.com/<namespace>/."
        ),
        pattern=ACCOUNT_URL_PATTERN,
        json_schema_extra={"order": 0},
    )
    credentials: ApiToken = Field(
        discriminator="credentials_title",
        title="Authentication",
        json_schema_extra={"order": 1},
    )
    start_date: AwareDatetime = Field(
        title="Start Date",
        description=(
            "UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Records last "
            "changed before this date are not backfilled. If left blank, all "
            "records are backfilled."
        ),
        default=_EPOCH,
        json_schema_extra={"order": 2},
    )


ConnectorState = GenericConnectorState[ResourceState]


class PageMetadata(BaseModel, extra="allow"):
    """Every list's envelope, less its `results`."""

    count: int
    next: str | None


class MaxioRecord(BaseDocument, extra="allow"):
    """A record from one of Maxio Core's lists, passed through as returned.

    PATH is the list's path under the API root.
    """

    PATH: ClassVar[str]

    id: int


class ChangeTrackedRecord(MaxioRecord):
    """A record whose list filters on a change timestamp and lists hard deletes
    under `{PATH}/deleted/`.

    CHANGED_AT is the timestamp's Django filter name. Its `__gte` and `__lte`
    filters are both inclusive, to the microsecond.
    """

    CHANGED_AT: ClassVar[str]


class Deletion(BaseDocument, extra="allow"):
    """An entry of a `{PATH}/deleted/` list, emitted into the deleted record's
    own collection as a delete. It holds the record's `id`, when it was deleted
    (`deleted`, server time) and by whom (`deleted_by`).

    CHANGED_AT names `deleted` as the list's filter, as on ChangeTrackedRecord.
    """

    CHANGED_AT: ClassVar[str] = "deleted"

    id: int

    @model_validator(mode="after")
    def _mark_as_delete(self) -> Self:
        # Assigned, not a field default: documents are serialized without
        # their unset fields, which would drop a defaulted `_meta`.
        self.meta_ = BaseDocument.Meta(op="d")
        return self


class Customer(ChangeTrackedRecord):
    PATH: ClassVar[str] = "customers"
    CHANGED_AT: ClassVar[str] = "modified"


class Contract(ChangeTrackedRecord):
    PATH: ClassVar[str] = "contracts"
    CHANGED_AT: ClassVar[str] = "modified"


class Transaction(ChangeTrackedRecord):
    PATH: ClassVar[str] = "transactions"
    # Transactions ignore filters on their top-level `modified`.
    CHANGED_AT: ClassVar[str] = "auditentry__modified"


class InvoiceAuditEntry(BaseModel, extra="allow"):
    modified: str | None


class Invoice(ChangeTrackedRecord):
    PATH: ClassVar[str] = "invoices"
    # Invoices ignore filters on their top-level `modified`.
    CHANGED_AT: ClassVar[str] = "auditentry__modified"

    # A few invoices have no audit entry, and so no change timestamp: no change
    # filter ever returns them.
    # The default is only for deletes, which carry nothing but an `id` and
    # must still fit the collection's schema.
    auditentry: InvoiceAuditEntry | None = None

    def has_change_timestamp(self) -> bool:
        if "auditentry" not in self.model_fields_set:
            raise ValueError(f"invoice {self.id} came without an `auditentry` field")
        return self.auditentry is not None and self.auditentry.modified is not None


class Item(ChangeTrackedRecord):
    PATH: ClassVar[str] = "items"
    CHANGED_AT: ClassVar[str] = "modified"


class Payment(ChangeTrackedRecord):
    PATH: ClassVar[str] = "payments"
    CHANGED_AT: ClassVar[str] = "modified"


class RevenueEntry(ChangeTrackedRecord):
    PATH: ClassVar[str] = "revenue_entries"
    CHANGED_AT: ClassVar[str] = "modified"


class Account(MaxioRecord):
    PATH: ClassVar[str] = "accounts"
