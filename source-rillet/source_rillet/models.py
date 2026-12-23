from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, ClassVar, Literal, Self

from estuary_cdk.capture.backfill_signals import backfill_signal_flag_defaults
from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceState,
    make_cursor_dict,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.feature_flags import FeatureFlagsConfig, FlagDefault
from estuary_cdk.flow import AccessToken
from pydantic import AwareDatetime, BaseModel, Field

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class ApiKey(AccessToken):
    credentials_title: Literal["API Key"] = Field(  # type: ignore[assignment]
        default="API Key", json_schema_extra={"type": "string", "order": 0}
    )
    access_token: str = Field(
        title="API Key",
        json_schema_extra={"secret": True, "order": 1},
    )


class EndpointConfig(BaseModel):
    class Advanced(FeatureFlagsConfig):
        FEATURE_FLAG_DEFAULTS: ClassVar[dict[str, FlagDefault]] = {
            # The connector supports backfill signals from its first release,
            # so it's fine for the cutoff to be before the connector is
            # published.
            **backfill_signal_flag_defaults(
                enabled_for_tasks_created_after=date(2026, 12, 18)
            ),
        }

    credentials: ApiKey = Field(
        discriminator="credentials_title",
        title="Authentication",
        json_schema_extra={"order": 0},
    )
    start_date: AwareDatetime = Field(
        description=(
            "UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Incremental streams "
            "only capture records last updated after this date. Streams that re-read "
            "their whole list on an interval ignore it. If left blank, all history is captured."
        ),
        title="Start Date",
        default_factory=lambda: EPOCH,
        json_schema_extra={"order": 1},
    )
    advanced: Advanced = Field(
        default_factory=Advanced,
        title="Advanced Config",
        description="Advanced settings for the connector.",
        json_schema_extra={"advanced": True, "order": 2},
    )


ConnectorState = GenericConnectorState[ResourceState]


class Pagination(BaseModel, extra="allow"):
    next_cursor: str | None = None


class PagedListRemainder(BaseModel, extra="allow"):
    pagination: Pagination


@dataclass(frozen=True)
class BackfillPosition:
    """
    A backfill's saved position in a paged Rillet list, persisted as the
    binding's PageCursor. Rillet's page cursors expire after 2 hours, and an
    expired one doesn't fail: Rillet silently starts the list over at page 1.
    So the position also records when the cursor was received. It's a dict
    with exactly two keys:

    - `cursor`: the `pagination.next_cursor` Rillet returned on the last page
      the backfill finished. Sending it as the `cursor` query param returns the
      first page the backfill hasn't read.
    - `received_at`: when the connector received the response that carried
      `cursor`, as an ISO 8601 timestamp.

    Both keys are written on every checkpoint, so each one replaces the whole
    position.
    """

    cursor: str
    received_at: datetime

    TTL: ClassVar[timedelta] = timedelta(hours=2)

    @classmethod
    def from_cursor_dict(cls, page_cursor: dict[str, Any]) -> Self:
        return cls(
            cursor=str(page_cursor["cursor"]),
            received_at=datetime.fromisoformat(str(page_cursor["received_at"])),
        )

    def to_cursor_dict(self) -> dict[str, Any]:
        return make_cursor_dict(
            {"cursor": self.cursor, "received_at": self.received_at.isoformat()}
        )

    def age(self, now: datetime) -> timedelta:
        return now - self.received_at

    def is_expired(self, now: datetime) -> bool:
        return self.age(now) >= self.TTL


class RilletDocument(BaseDocument, extra="allow"):
    name: ClassVar[str]
    path: ClassVar[str]
    list_key: ClassVar[str]


class RilletResource(RilletDocument):
    id: str


class UpdatedRilletResource(RilletResource):
    updated_at: AwareDatetime

    def get_cursor(self) -> datetime:
        return self.updated_at


class Customer(UpdatedRilletResource):
    name: ClassVar[str] = "customers"
    path: ClassVar[str] = "/customers"
    list_key: ClassVar[str] = "customers"


class Invoice(UpdatedRilletResource):
    name: ClassVar[str] = "invoices"
    path: ClassVar[str] = "/invoices"
    list_key: ClassVar[str] = "invoices"


class InvoicePayment(UpdatedRilletResource):
    name: ClassVar[str] = "invoice_payments"
    path: ClassVar[str] = "/invoice-payments"
    list_key: ClassVar[str] = "payments"


class CreditMemo(UpdatedRilletResource):
    name: ClassVar[str] = "credit_memos"
    path: ClassVar[str] = "/credit-memos"
    list_key: ClassVar[str] = "credit_memos"


class Vendor(UpdatedRilletResource):
    name: ClassVar[str] = "vendors"
    path: ClassVar[str] = "/vendors"
    list_key: ClassVar[str] = "vendors"


class VendorCredit(UpdatedRilletResource):
    name: ClassVar[str] = "vendor_credits"
    path: ClassVar[str] = "/vendor-credits"
    list_key: ClassVar[str] = "vendor_credits"


class Bill(UpdatedRilletResource):
    name: ClassVar[str] = "bills"
    path: ClassVar[str] = "/bills"
    list_key: ClassVar[str] = "bills"


class Charge(UpdatedRilletResource):
    name: ClassVar[str] = "charges"
    path: ClassVar[str] = "/charges"
    list_key: ClassVar[str] = "charges"


class Reimbursement(UpdatedRilletResource):
    name: ClassVar[str] = "reimbursements"
    path: ClassVar[str] = "/reimbursements"
    list_key: ClassVar[str] = "reimbursements"


class JournalEntry(UpdatedRilletResource):
    name: ClassVar[str] = "journal_entries"
    path: ClassVar[str] = "/journal-entries"
    list_key: ClassVar[str] = "journal_entries"


UPDATED_RESOURCES: list[type[UpdatedRilletResource]] = [
    Customer,
    Invoice,
    InvoicePayment,
    CreditMemo,
    Vendor,
    VendorCredit,
    Bill,
    Charge,
    Reimbursement,
    JournalEntry,
]


class BankTransaction(RilletResource):
    name: ClassVar[str] = "bank_transactions"
    path: ClassVar[str] = "/bank-transactions"
    list_key: ClassVar[str] = "bank_transactions"


class RilletSnapshot(RilletDocument):
    is_paged: ClassVar[bool]


class Account(RilletSnapshot):
    name: ClassVar[str] = "accounts"
    path: ClassVar[str] = "/accounts"
    list_key: ClassVar[str] = "accounts"
    is_paged: ClassVar[bool] = False


class Subsidiary(RilletSnapshot):
    name: ClassVar[str] = "subsidiaries"
    path: ClassVar[str] = "/subsidiaries"
    list_key: ClassVar[str] = "subsidiaries"
    is_paged: ClassVar[bool] = False


class Product(RilletSnapshot):
    name: ClassVar[str] = "products"
    path: ClassVar[str] = "/products"
    list_key: ClassVar[str] = "products"
    is_paged: ClassVar[bool] = True


class Contract(RilletSnapshot):
    name: ClassVar[str] = "contracts"
    path: ClassVar[str] = "/contracts"
    list_key: ClassVar[str] = "contracts"
    is_paged: ClassVar[bool] = True


class BankAccount(RilletSnapshot):
    name: ClassVar[str] = "bank_accounts"
    path: ClassVar[str] = "/bank-accounts"
    list_key: ClassVar[str] = "accounts"
    is_paged: ClassVar[bool] = False


class TaxRate(RilletSnapshot):
    name: ClassVar[str] = "tax_rates"
    path: ClassVar[str] = "/tax-rates"
    list_key: ClassVar[str] = "tax_rates"
    is_paged: ClassVar[bool] = False


class CustomField(RilletSnapshot):
    name: ClassVar[str] = "fields"
    path: ClassVar[str] = "/fields"
    list_key: ClassVar[str] = "fields"
    is_paged: ClassVar[bool] = False


SNAPSHOTS: list[type[RilletSnapshot]] = [
    Account,
    Subsidiary,
    Product,
    Contract,
    BankAccount,
    TaxRate,
    CustomField,
]
