from datetime import timedelta
from typing import Any, ClassVar, Self
from urllib.parse import urlsplit

from pydantic import (
    AliasChoices,
    AliasPath,
    BaseModel,
    Field,
    RootModel,
    field_validator,
    model_validator,
)

from estuary_cdk.capture.common import (
    BaseDocument,
    ConnectorState as GenericConnectorState,
    ResourceConfig as GenericResourceConfig,
    ResourceState as GenericResourceState,
)


class EndpointConfig(BaseModel):
    url: str = Field(
        title="URL",
        description="HTTPS URL of your OpenSearch cluster.",
        pattern=r"^https://",
    )
    username: str = Field(
        title="Username",
        description="Username for HTTP Basic authentication.",
        min_length=1,
    )
    password: str = Field(
        title="Password",
        description="Password for HTTP Basic authentication.",
        repr=False,
        json_schema_extra={"secret": True},
    )
    insecure_skip_verify: bool = Field(
        default=False,
        title="Skip Certificate Verification",
        description="Disable certificate verification for a demo cluster's self-signed certificate.",
    )

    class Advanced(BaseModel):
        page_size: int = Field(
            default=1000,
            ge=1,
            le=10000,
            title="Page Size",
            description="Maximum number of documents returned by each search request.",
        )
        lookback: timedelta = Field(
            default=timedelta(minutes=5),
            ge=timedelta(),
            title="Look-back Window",
            description=(
                "Each sweep re-reads documents whose cursor is within this window below the saved "
                "cursor, so documents that become searchable late are not missed. Re-read documents "
                "are emitted again with the same key."
            ),
        )

    advanced: Advanced = Field(
        default_factory=Advanced,
        title="Advanced",
        description="Advanced settings for the connector.",
        json_schema_extra={"advanced": True},
    )

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        url = urlsplit(value)
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
        ):
            raise ValueError("URL must use HTTPS and have no credentials, query, or fragment.")
        return value.rstrip("/")

    @field_validator("username")
    @classmethod
    def validate_username(cls, value: str) -> str:
        if ":" in value:
            raise ValueError("A Basic authentication username cannot contain a colon.")
        return value


class ResourceConfig(GenericResourceConfig):
    PATH_POINTERS: ClassVar[list[str]] = ["/index"]

    name: str = Field(
        title="Name",
        description="Name of the resource, equal to its index name.",
        min_length=1,
    )
    index: str = Field(
        title="Index",
        description="Concrete OpenSearch index to capture.",
        min_length=1,
    )
    cursor_field: str = Field(
        default="updated_at",
        title="Cursor Field",
        description="Single-valued date field with doc values that advances on every update.",
        min_length=1,
    )
    interval: timedelta = Field(
        default=timedelta(minutes=5),
        gt=timedelta(),
        title="Interval",
        description="Time between capture sweeps of this index.",
        json_schema_extra={"nonsensitive": True},
    )

    @model_validator(mode="after")
    def validate_name(self) -> Self:
        if self.name != self.index:
            raise ValueError("Resource name must equal its index.")
        return self

    def path(self) -> list[str]:
        return [self.index]


class ResourceState(GenericResourceState):
    cursor_field: str | None = None
    cursor: int | None = Field(
        default=None,
        strict=True,
        description="Maximum date cursor in epoch milliseconds from the last complete sweep.",
    )


ConnectorState = GenericConnectorState[ResourceState]


class Document(BaseDocument, extra="allow"):
    class Meta(BaseDocument.Meta):
        id: str
        index: str

    meta_: Meta = Field(alias="_meta")


class MappingProperty(BaseModel, extra="allow"):
    type: str | None = None
    properties: dict[str, "MappingProperty"] = Field(default_factory=dict)
    doc_values: bool = True
    enabled: bool = True
    ignore_malformed: bool | None = None


class SourceSettings(BaseModel):
    enabled: bool = True


class IndexMappings(BaseModel):
    properties: dict[str, MappingProperty] = Field(default_factory=dict)
    source: SourceSettings = Field(default_factory=SourceSettings, alias="_source")
    routing_required: bool = Field(default=False, validation_alias=AliasPath("_routing", "required"))


class IndexSettings(BaseModel):
    hidden: bool = Field(
        default=False,
        validation_alias=AliasChoices(AliasPath("index", "hidden"), "index.hidden"),
    )
    ignore_malformed: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            AliasPath("index", "mapping", "ignore_malformed"), "index.mapping.ignore_malformed",
        ),
    )


class IndexMetadata(BaseModel):
    mappings: IndexMappings
    settings: IndexSettings


class IndexResponse(RootModel[dict[str, IndexMetadata]]):
    pass


class Shards(BaseModel):
    total: int
    successful: int
    skipped: int = 0
    failed: int
    failures: list[dict[str, Any]] = Field(default_factory=list)


class PointInTime(BaseModel):
    pit_id: str
    shards: Shards = Field(alias="_shards")


class DeletedPointInTime(BaseModel):
    pit_id: str
    successful: bool


class DeletePointInTimeResponse(BaseModel):
    pits: list[DeletedPointInTime]


class SearchHit(BaseModel):
    id: str = Field(alias="_id")
    index: str = Field(alias="_index")
    source: dict[str, Any] = Field(alias="_source")
    sort: list[Any] = Field(min_length=2)
    # OpenSearch omits fields when a document has no requested doc values.
    fields: dict[str, list[Any]] = Field(default_factory=dict)

    def get_cursor(self, cursor_field: str) -> int:
        value: Any = self.source
        remaining = cursor_field
        while isinstance(value, dict):
            if remaining in value:
                value = value[remaining]
                break
            part, separator, remaining = remaining.partition(".")
            value = value.get(part)
            if not separator:
                break

        values = self.fields.get(cursor_field, [])
        if (
            type(value) not in (str, int, float)
            or value == ""
            or len(values) != 1
            or type(self.sort[0]) is not int
            or str(values[0]) != str(self.sort[0])
        ):
            raise ValueError(
                f"Index '{self.index}' document '{self.id}' cursor '{cursor_field}' "
                "must be a non-null, single-valued date with doc values."
            )
        if self.sort[1] != self.id:
            raise ValueError(f"Index '{self.index}' search must sort by cursor and _id.")
        return self.sort[0]


class SearchHits(BaseModel):
    hits: list[SearchHit]


class SearchResponse(BaseModel):
    timed_out: bool
    shards: Shards = Field(alias="_shards")
    hits: SearchHits
