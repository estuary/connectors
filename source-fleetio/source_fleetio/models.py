from datetime import UTC, datetime, timedelta
from typing import ClassVar

from pydantic import AwareDatetime, BaseModel, Field

from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceConfig as CommonResourceConfig,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import AccessToken

from .shared import API

DEFAULT_INTERVAL = timedelta(minutes=5)


class EndpointConfig(BaseModel):
    account_token: str = Field(
        title="Account Token",
        description="The Account Token (also called Account ID) from the API Keys page in Fleetio's settings.",
        json_schema_extra={"secret": True},
    )
    credentials: AccessToken = Field(
        title="API Key",
        description="A Fleetio API key, created on the API Keys page in Fleetio's settings.",
    )
    start_date: AwareDatetime = Field(
        description="For incremental streams, capture records last updated on or after the date and time you specify. Include a time zone.",
        title="Start Date",
        default=datetime(2010, 1, 1, tzinfo=UTC),
    )
    api_base_url: str = Field(
        default=API,
        title="API Base URL",
        description="The base URL for your Fleetio API requests. Include the /api path without a version number.",
        json_schema_extra={"advanced": True},
    )


class ResourceConfig(CommonResourceConfig):
    name: str = Field(
        title="Name", description="The Fleetio resource you want to capture."
    )
    interval: timedelta = Field(
        default=DEFAULT_INTERVAL,
        title="Interval",
        description="How often you want to check this resource for updates.",
        json_schema_extra={"nonsensitive": True, "advanced": True},
    )


ConnectorState = GenericConnectorState[ResourceState]


class FleetioResource(BaseDocument, extra="allow"):
    """A Fleetio record, preserving fields beyond its primary key."""

    # NAME is the stream's binding name; PATH is its URL segment under the base.
    NAME: ClassVar[str]
    PATH: ClassVar[str]

    id: int


class IncrementalResource(FleetioResource):
    # Submitted inspection forms support updated_at filters but omit the
    # field from responses, so only the request bounds determine progress.
    # SINCE (gt) and THROUGH (lte) bound incremental windows; START (gte) and
    # BEFORE (lt) bound the backfill. The fetch docstrings in api.py draw both.
    SINCE_PARAM: ClassVar[str] = "filter[updated_at][gt]"
    THROUGH_PARAM: ClassVar[str] = "filter[updated_at][lte]"
    START_PARAM: ClassVar[str] = "filter[updated_at][gte]"
    BEFORE_PARAM: ClassVar[str] = "filter[updated_at][lt]"
    SORT_PARAM: ClassVar[str] = "sort[updated_at]"


class Accident(IncrementalResource):
    NAME: ClassVar[str] = "accidents"
    PATH: ClassVar[str] = "accidents"


class FuelEntry(IncrementalResource):
    NAME: ClassVar[str] = "fuel_entries"
    PATH: ClassVar[str] = "fuel_entries"


class Issue(IncrementalResource):
    NAME: ClassVar[str] = "issues"
    PATH: ClassVar[str] = "issues"


class ServiceEntry(IncrementalResource):
    NAME: ClassVar[str] = "service_entries"
    PATH: ClassVar[str] = "service_entries"


class ExpenseEntry(IncrementalResource):
    NAME: ClassVar[str] = "expense_entries"
    PATH: ClassVar[str] = "expense_entries"


class PurchaseOrder(IncrementalResource):
    NAME: ClassVar[str] = "purchase_orders"
    PATH: ClassVar[str] = "purchase_orders"


class VehicleAssignment(IncrementalResource):
    NAME: ClassVar[str] = "vehicle_assignments"
    PATH: ClassVar[str] = "vehicle_assignments"


class SubmittedInspectionForm(IncrementalResource):
    NAME: ClassVar[str] = "submitted_inspection_forms"
    PATH: ClassVar[str] = "submitted_inspection_forms"


class Vehicle(FleetioResource):
    NAME: ClassVar[str] = "vehicles"
    PATH: ClassVar[str] = "vehicles"


class Contact(FleetioResource):
    NAME: ClassVar[str] = "contacts"
    PATH: ClassVar[str] = "contacts"


class Part(FleetioResource):
    NAME: ClassVar[str] = "parts"
    PATH: ClassVar[str] = "parts"


INCREMENTAL_MODELS = (
    Accident,
    FuelEntry,
    Issue,
    ServiceEntry,
    ExpenseEntry,
    PurchaseOrder,
    VehicleAssignment,
    SubmittedInspectionForm,
)
# These lists omit archived records. Full snapshots remove records that have
# been archived or deleted since the previous sync.
SNAPSHOT_MODELS = (Vehicle, Contact, Part)
RESOURCE_MODELS = (*INCREMENTAL_MODELS, *SNAPSHOT_MODELS)


class ListResponse[Resource: FleetioResource](BaseModel, extra="allow"):
    """A bounded page; other envelope metadata is not used for pagination."""

    records: list[Resource]
    next_cursor: str | None
