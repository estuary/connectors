from dataclasses import dataclass
from datetime import datetime, timedelta, UTC
from enum import StrEnum
from typing import ClassVar, assert_never, override

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    Json,
    JsonValue,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic.config import JsonDict
from pydantic.json_schema import SkipJsonSchema

from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceConfig,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import ClientCredentialsOAuth2Credentials
from estuary_cdk.incremental_csv_processor import BaseCSVRow

# `munchkin_id` starts the API's hostname. Allowing only hostname characters
# keeps requests on mktorest.com, because a character such as "/" or ":" would
# end the hostname before ".mktorest.com".
HOST_LABEL_PATTERN = r"^[A-Za-z0-9.-]+$"

# Adobe's examples of Asset API records end their timestamps with both "Z"
# and "+0000", as in "2016-09-10T23:16:19Z+0000". Without the "+0000" the
# value is RFC 3339. No live response has confirmed the form.
REDUNDANT_UTC_OFFSET = "+0000"

# These convert the text of a lead export's cells. The number adapter rejects
# `NaN` and the infinities, which pydantic would write to a document as null.
INTEGER_ADAPTER = TypeAdapter(int)
NUMBER_ADAPTER = TypeAdapter(float, config=ConfigDict(allow_inf_nan=False))
BOOLEAN_ADAPTER = TypeAdapter(bool)


def default_start_date():
    dt = datetime.now(tz=UTC) - timedelta(days=30)
    return dt


class EndpointConfig(BaseModel):
    munchkin_id: str = Field(
        description="The Munchkin Account ID of your Marketo instance, such as 123-ABC-456. It's the first part of the REST API endpoint shown in Marketo under Admin > Integration > Web Services.",
        title="Munchkin Account ID",
        pattern=HOST_LABEL_PATTERN,
    )
    start_date: AwareDatetime = Field(
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Leads and activities created before this date are not backfilled. If left blank, the start date will be set to 30 days before the present.",
        title="Start Date",
        default_factory=default_start_date,
    )
    credentials: ClientCredentialsOAuth2Credentials = Field(
        description="The Client ID and Client Secret of a Marketo custom service. Find them in Marketo under Admin > Integration > LaunchPoint by selecting View Details on the service.",
        discriminator="credentials_title",
        title="Authentication",
    )


def _without_default(schema: JsonDict) -> None:
    schema.pop("default", None)


class MarketoResourceConfig(ResourceConfig):
    """Identifies a binding. Every activity binding has the name `activities`,
    and `activityTypeId` tells them apart."""

    PATH_POINTERS: ClassVar[list[str]] = ["/name", "/activityTypeId"]

    activityTypeId: str | SkipJsonSchema[None] = Field(
        default=None,
        title="Activity Type ID",
        description="The ID of the Marketo activity type this binding captures. Only activity bindings set it.",
        # The schema's type is string, which a null default wouldn't match.
        json_schema_extra=_without_default,
    )

    @override
    def path(self) -> list[str]:
        if self.activityTypeId is None:
            return [self.name]
        return [self.name, self.activityTypeId]


ConnectorState = GenericConnectorState[ResourceState]


class ResponseError(BaseModel, extra="allow"):
    code: str
    message: str


class MarketoResponse[ResultT](BaseModel, extra="allow"):
    """The wrapper around every JSON response from Marketo's REST and bulk APIs.

    Only `requestId` and `success` are in every response. A failed response has
    `errors` and no `result`. A successful one can also come without `result`
    when nothing matched, and only some endpoints send `moreResult`.
    """

    requestId: str
    success: bool
    errors: list[ResponseError] = []
    result: list[ResultT] | None = None
    nextPageToken: str | None = None
    moreResult: bool | None = None


class ExportStatus(StrEnum):
    CREATED = "Created"
    QUEUED = "Queued"
    PROCESSING = "Processing"
    COMPLETED = "Completed"
    FAILED = "Failed"
    # Adobe's docs spell this status both ways.
    CANCELED = "Canceled"
    CANCELLED = "Cancelled"


class ExportJob(BaseModel):
    """An export job, as the create, enqueue, and status endpoints return
    it. Marketo sets `numberOfRecords` and `fileSize` once the job is
    `Completed`, and `errorMsg` when it's `Failed`."""

    exportId: str
    status: ExportStatus
    numberOfRecords: int | None = None
    fileSize: int | None = None
    errorMsg: str | None = None


class ExportRow(BaseCSVRow):
    """A row of a Bulk Extract file. Marketo writes the text `null` in a cell
    whose field has no data."""

    NULL_VALUES: ClassVar[set[str]] = {"null"}
    EXPORT_PATH: ClassVar[str]


class LeadField(BaseModel):
    name: str
    dataType: str


class LeadDescription(BaseModel):
    """The result of Marketo's Describe Lead endpoint."""

    PATH: ClassVar[str] = "/rest/v1/leads/describe2.json"

    fields: list[LeadField]


class CellType(StrEnum):
    INTEGER = "integer"
    NUMBER = "number"
    BOOLEAN = "boolean"


# The type each lead field `dataType` is converted to. A column of any other
# `dataType` is emitted as Marketo wrote it. Adobe's examples show only
# `integer`, `currency`, and `boolean`, and we assume the rest are its field
# type names in lower case.
CELL_TYPE_BY_DATA_TYPE: dict[str, CellType] = {
    "integer": CellType.INTEGER,
    "score": CellType.INTEGER,
    "percent": CellType.INTEGER,
    "float": CellType.NUMBER,
    "currency": CellType.NUMBER,
    "boolean": CellType.BOOLEAN,
}


@dataclass(frozen=True)
class LeadCellTypes:
    """The type to convert each column's cells to, by column name. A column
    that's left out keeps its text."""

    by_column: dict[str, CellType]


class LeadRow(ExportRow):
    EXPORT_PATH: ClassVar[str] = "/bulk/v1/leads/export"
    # A lead's `createdAt` never changes, so a lead can't move from one of the
    # backfill's ranges to another while the backfill runs.
    BACKFILL_FILTER: ClassVar[str] = "createdAt"
    INCREMENTAL_FILTER: ClassVar[str] = "updatedAt"

    id: int

    @model_validator(mode="before")
    @classmethod
    def convert_cells(
        cls, cells: dict[str, str], info: ValidationInfo
    ) -> dict[str, str | int | float | bool]:
        """Converts the cells of the columns named by the validation context,
        which must be a `LeadCellTypes`. A cell that doesn't convert fails the
        row."""
        if not isinstance(info.context, LeadCellTypes):
            raise RuntimeError(
                f"{cls.__name__} was validated without a LeadCellTypes context, so none of its cells would be converted."
            )

        converted: dict[str, str | int | float | bool] = {}
        for column, text in cells.items():
            cell_type = info.context.by_column.get(column)
            # pydantic runs this validator before `BaseCSVRow`'s, so a cell
            # with no data still holds its `NULL_VALUES` text here.
            if cell_type is None or text in cls.NULL_VALUES:
                converted[column] = text
                continue

            try:
                match cell_type:
                    case CellType.INTEGER:
                        converted[column] = INTEGER_ADAPTER.validate_python(text)
                    case CellType.NUMBER:
                        converted[column] = NUMBER_ADAPTER.validate_python(text)
                    case CellType.BOOLEAN:
                        converted[column] = BOOLEAN_ADAPTER.validate_python(text)
                    case _ as unreachable:
                        assert_never(unreachable)
            except ValidationError:
                # pydantic's error quotes the cell. If this raised a
                # ValueError, pydantic would wrap it in an error that quotes
                # the start of the row. Both would put a lead's data in the
                # logs.
                raise RuntimeError(
                    f"A cell in the lead export's {column} column isn't a valid {cell_type} value."
                ) from None

        return converted


class Lead(BaseDocument, extra="allow"):
    """The discovered schema of the `leads` binding. It declares only the key,
    and schema inference supplies the rest."""

    id: int


class AssetRecord(BaseDocument, extra="allow"):
    """A record from one of the Asset API's list endpoints."""

    NAME: ClassVar[str]
    PATH: ClassVar[str]

    id: int
    updatedAt: AwareDatetime
    createdAt: AwareDatetime | None = None

    @field_validator("createdAt", "updatedAt", mode="before")
    @classmethod
    def _to_rfc3339(cls, value: object) -> object:
        if isinstance(value, str) and value.endswith(f"Z{REDUNDANT_UTC_OFFSET}"):
            return value.removesuffix(REDUNDANT_UTC_OFFSET)
        return value


class Program(AssetRecord):
    NAME: ClassVar[str] = "programs"
    PATH: ClassVar[str] = "/rest/asset/v1/programs.json"


class SmartCampaign(AssetRecord):
    NAME: ClassVar[str] = "campaigns"
    PATH: ClassVar[str] = "/rest/asset/v1/smartCampaigns.json"


class StaticList(AssetRecord):
    NAME: ClassVar[str] = "lists"
    PATH: ClassVar[str] = "/rest/asset/v1/staticLists.json"


ASSET_MODELS: list[type[AssetRecord]] = [SmartCampaign, StaticList, Program]


class Asset(BaseDocument, extra="allow"):
    """The discovered schema of an asset binding. It declares only the key,
    and schema inference supplies the rest."""

    id: int


class ActivityType(BaseDocument, extra="allow"):
    PATH: ClassVar[str] = "/rest/v1/activities/types.json"

    id: int
    name: str


class ActivityRow(ExportRow):
    EXPORT_PATH: ClassVar[str] = "/bulk/v1/activities/export"
    RANGE_FILTER: ClassVar[str] = "createdAt"
    # Marketo's default columns. They're requested by name so a change to the
    # default can't change the documents.
    FIELDS: ClassVar[list[str]] = [
        "marketoGUID",
        "leadId",
        "activityDate",
        "activityTypeId",
        "campaignId",
        "primaryAttributeValueId",
        "primaryAttributeValue",
        "attributes",
    ]

    marketoGUID: str
    leadId: int
    activityTypeId: int
    campaignId: int | None
    primaryAttributeValueId: int | None
    attributes: Json[dict[str, JsonValue]] | None


class Activity(BaseDocument, extra="allow"):
    """The discovered schema of an activity binding. It declares only the key,
    and schema inference supplies the rest."""

    marketoGUID: str
