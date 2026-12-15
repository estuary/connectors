"""
Pydantic models for PostHog connector configuration and data types.
"""

import functools
from abc import ABCMeta, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, ClassVar, override
from urllib.parse import urljoin

from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceConfig,
    ResourceState,
)
from estuary_cdk.capture.common import (
    ConnectorState as GenericConnectorState,
)
from estuary_cdk.flow import AccessToken
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    RootModel,
    ValidationInfo,
    model_validator,
)

# Use CDK's generic ConnectorState with ResourceState
ConnectorState = GenericConnectorState[ResourceState]

# Primary key type constraint
type PostHogPrimaryKey = int | str


@dataclass(frozen=True, slots=True)
class ProjectIdValidationContext:
    """Validation context carrying the project_id for document construction."""

    project_id: int


# Re-exported from estuary_cdk for convenience
__all__ = [
    "Annotation",
    "BasePostHogEntity",
    "Cohort",
    "ConnectorState",
    "EndpointConfig",
    "Event",
    "FeatureFlag",
    "HogQLEntity",
    "Organization",
    "Person",
    "PersonalApiKeyInfo",
    "PostHogEntity",
    "Project",
    "ProjectScopedMixin",
    "ProjectEntity",
    "ProjectIdValidationContext",
    "ResourceConfig",
    "ResourceState",
    "RestResponseMeta",
    "Session",
    "default_start_date",
]


EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def default_start_date():
    dt = datetime.now(tz=UTC) - timedelta(days=30)
    return dt


class EndpointConfig(BaseModel):
    credentials: AccessToken = Field(
        discriminator="credentials_title",
        title="Personal API Key",
        description="PostHog Personal API Key (starts with phx_). ",
        json_schema_extra={"order": 0},
    )
    organization_id: str = Field(
        title="Organization ID",
        description="PostHog Organization UUID. "
        + "The connector captures data from all projects in this organization.",
        json_schema_extra={"order": 1},
    )
    start_date: AwareDatetime = Field(
        title="Start Date",
        description="UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. "
        + "Any data generated before this date will not be replicated. If left blank, the start date will be set to 30 days before the present.",
        default_factory=default_start_date,
        ge=EPOCH,
        json_schema_extra={"order": 2},
    )

    class Advanced(BaseModel):
        base_url: str = Field(
            title="Base URL",
            description="PostHog API base URL. Use https://eu.posthog.com for EU cloud.",
            default="https://app.posthog.com",
        )

    advanced: Annotated[
        Advanced,
        Field(
            title="Advanced Config",
            description="Advanced settings for the connector.",
            default_factory=Advanced,
            json_schema_extra={"advanced": True, "order": 3},
        ),
    ]


# =============================================================================
# Entity Base Classes
# =============================================================================


class BasePostHogEntity[T: PostHogPrimaryKey](
    BaseDocument, extra="allow", metaclass=ABCMeta
):
    """Base class for all PostHog entities."""

    resource_name: ClassVar[str]

    id: T


class PostHogEntity[T: PostHogPrimaryKey](BasePostHogEntity[T], metaclass=ABCMeta):
    """Entity fetched from plain REST API endpoint."""

    api_path: ClassVar[str]

    @classmethod
    @abstractmethod
    def get_api_endpoint_url(cls, config: EndpointConfig) -> str: ...


class ProjectEntity[T: PostHogPrimaryKey](BasePostHogEntity[T], metaclass=ABCMeta):
    """Entity fetched from project-scoped REST API endpoint."""

    api_path: ClassVar[str]
    list_query: ClassVar[str] = "order=-updated_at"

    @classmethod
    def get_api_endpoint_url(cls, base_url: str, project_id: int) -> str:
        return functools.reduce(
            urljoin,
            [
                base_url,
                "api/",
                "projects/",
                f"{project_id}/",
                f"{cls.api_path}/",
                f"?{cls.list_query}",
            ],
        )


class ProjectScopedMixin(BaseDocument):
    """Mixin for entities scoped to a PostHog project.

    Extends _meta with project_id and injects it from validation context.
    """

    class Meta(BaseDocument.Meta):
        model_config = ConfigDict(  # pyright: ignore[reportUnannotatedClassAttribute]
            validate_assignment=True
        )
        project_id: int = Field(
            default=-1,
            description="The PostHog project this document belongs to",
        )

    meta_: Meta = Field(  # pyright: ignore[reportIncompatibleVariableOverride]
        default_factory=Meta,
        alias="_meta",
        description="Document metadata",
    )

    @model_validator(mode="before")
    @classmethod
    def _inject_project_id_from_context(cls, data: Any, info: ValidationInfo) -> Any:
        if not isinstance(data, dict):
            return data
        if info.context and isinstance(info.context, ProjectIdValidationContext):
            meta = data.get("_meta") or {}
            meta["project_id"] = info.context.project_id
            data["_meta"] = meta
        return data


class HogQLEntity[T: PostHogPrimaryKey](
    ProjectScopedMixin, BasePostHogEntity[T], metaclass=ABCMeta
):
    """Entity fetched via HogQL Query API."""

    table_name: ClassVar[str]
    cursor_columns: ClassVar[list[str]]
    # Breaks ties between rows that share a cursor value, so a query can page
    # through them in a total order. Unique per row within a project.
    tiebreak_column: ClassVar[str]
    # Columns `page_query` selects after the table's own, in order.
    joined_columns: ClassVar[list[str]] = []

    @classmethod
    def get_api_endpoint_url(cls, base_url: str, project_id: int) -> str:
        return functools.reduce(
            urljoin, [base_url, "api/", "projects/", f"{project_id}/", "query"]
        )

    @classmethod
    def page_query(cls, columns: str, page_clause: str) -> str:
        """HogQL for one page; `page_clause` is its WHERE, ORDER BY and LIMIT."""
        return f"SELECT {columns} FROM {cls.table_name} {page_clause}"

    @abstractmethod
    def get_cursor(self) -> AwareDatetime: ...


# =============================================================================
# REST API Entities
# =============================================================================


class Organization(PostHogEntity[str]):
    """PostHog organization."""

    resource_name: ClassVar[str] = "Organizations"
    api_path: ClassVar[str] = "organizations"

    name: str

    @classmethod
    @override
    def get_api_endpoint_url(cls, config: EndpointConfig) -> str:
        return functools.reduce(
            urljoin, [config.advanced.base_url, "api/", cls.api_path + "/"]
        )

    @property
    def display_name(self) -> str:
        return f"{self.name} ({self.id})"


class Project(PostHogEntity[int]):
    """PostHog project."""

    resource_name: ClassVar[str] = "Projects"
    api_path: ClassVar[str] = "projects"

    @classmethod
    @override
    def get_api_endpoint_url(cls, config: EndpointConfig) -> str:
        """Build API endpoint URL for this entity type."""
        return functools.reduce(
            urljoin,
            [
                config.advanced.base_url,
                "api/",
                "organizations/",
                f"{config.organization_id}/",
                f"{cls.api_path}/",
            ],
        )

    # The project settings endpoint returns these credentials alongside the
    # settings. They are not settings, so they never reach the collection.
    credential_fields: ClassVar[tuple[str, ...]] = (
        "heatmaps_screenshot_secret",
        "live_events_token",
    )

    @model_validator(mode="before")
    @classmethod
    def _drop_credential_fields(cls, data: Any) -> Any:
        if isinstance(data, dict):
            for field in cls.credential_fields:
                data.pop(field, None)
        return data


# =============================================================================
# Project-Scoped REST API Entities
# =============================================================================


class Cohort(ProjectEntity[int]):
    """PostHog cohort."""

    resource_name: ClassVar[str] = "Cohorts"
    api_path: ClassVar[str] = "cohorts"


class FeatureFlag(ProjectScopedMixin, ProjectEntity[int]):
    """PostHog feature flag."""

    resource_name: ClassVar[str] = "FeatureFlags"
    api_path: ClassVar[str] = "feature_flags"

    updated_at: AwareDatetime

    def get_cursor(self) -> AwareDatetime:
        return self.updated_at


class Annotation(ProjectEntity[int]):
    """PostHog annotation."""

    resource_name: ClassVar[str] = "Annotations"
    api_path: ClassVar[str] = "annotations"


class Insight(ProjectScopedMixin, ProjectEntity[int]):
    """PostHog insight that is saved or on a dashboard, with its cached results.

    Listing never starts a calculation: the list's `refresh` defaults to
    `force_cache`, so `result` is whatever PostHog last computed, or null.
    Results change without `last_modified_at` or `updated_at` changing, so
    Insights is captured as a snapshot.
    """

    resource_name: ClassVar[str] = "Insights"
    api_path: ClassVar[str] = "insights"
    # The insights list rejects `-updated_at` with a 400. `id` never changes,
    # so editing an insight mid-read does not move it to another page.
    # `saved=true` also returns insights with `saved: false` that are on a
    # dashboard PostHog lists, like the ones it creates from templates.
    list_query: ClassVar[str] = "order=id&saved=true"


class PropertyDefinition(ProjectScopedMixin, ProjectEntity[str], metaclass=ABCMeta):
    """A property PostHog has seen, with its data type and any description.

    PostHog lists event, person and session properties separately, and its
    built-in virtual properties carry no `type`, so each kind has its own
    binding rather than one binding with a type column.
    """

    # ProjectEntity's builder appends "/" and "?order=...". That would
    # replace the query string on the event and person paths and double the
    # session path's trailing slash, so build the URL from `api_path` as written.
    @classmethod
    @override
    def get_api_endpoint_url(cls, base_url: str, project_id: int) -> str:
        return functools.reduce(
            urljoin, [base_url, "api/", "projects/", f"{project_id}/", cls.api_path]
        )


# `limit` is the page size; paging follows the `next` link PostHog returns.
class EventPropertyDefinition(PropertyDefinition):
    resource_name: ClassVar[str] = "EventPropertyDefinitions"
    api_path: ClassVar[str] = "property_definitions/?type=event&limit=1000"


class PersonPropertyDefinition(PropertyDefinition):
    resource_name: ClassVar[str] = "PersonPropertyDefinitions"
    api_path: ClassVar[str] = "property_definitions/?type=person&limit=1000"


class SessionPropertyDefinition(PropertyDefinition):
    """Session properties come from their own endpoint, in one unpaged list.

    `property_definitions/?type=session` returns none of them.
    """

    resource_name: ClassVar[str] = "SessionPropertyDefinitions"
    api_path: ClassVar[str] = "sessions/property_definitions/"


# =============================================================================
# HogQL Entities
# =============================================================================


class Event(HogQLEntity[str]):
    """PostHog event."""

    resource_name: ClassVar[str] = "Events"
    table_name: ClassVar[str] = "events"
    cursor_columns: ClassVar[list[str]] = ["timestamp"]
    tiebreak_column: ClassVar[str] = "uuid"

    id: str = Field(alias="uuid")
    timestamp: AwareDatetime

    @override
    def get_cursor(self) -> AwareDatetime:
        return self.timestamp


class Person(HogQLEntity[str]):
    """PostHog person."""

    resource_name: ClassVar[str] = "Persons"
    table_name: ClassVar[str] = "persons"
    cursor_columns: ClassVar[list[str]] = ["last_seen_at", "created_at"]
    tiebreak_column: ClassVar[str] = "id"
    joined_columns: ClassVar[list[str]] = ["distinct_ids"]
    # The events through which PostHog merges distinct ids into a person
    # (https://posthog.com/docs/product-analytics/identify). A merge does not
    # change the person's `last_seen_at`.
    merge_events: ClassVar[tuple[str, ...]] = (
        "$identify",
        "$create_alias",
        "$merge_dangerously",
    )

    created_at: AwareDatetime
    last_seen_at: AwareDatetime | None

    @override
    @classmethod
    def page_query(cls, columns: str, page_clause: str) -> str:
        """Add each person's distinct ids, the ids its events carry.

        HogQL has no correlated subqueries, so the ids are grouped in a join.
        The join repeats the page's clause so only this page's persons get an
        id list. That limits the rows grouped, not the rows read: PostHog
        builds `person_id` by deduplicating every distinct id in the project,
        so each page reads the project's whole id table, as `persons` already
        reads the whole persons table. The ids are sorted because groupArray
        returns them in no fixed order, which would make an unchanged person
        look changed.
        """
        return (
            f"SELECT {columns}, ids.distinct_ids AS distinct_ids FROM persons "
            + "LEFT JOIN (SELECT person_id, "
            + "arraySort(groupArray(distinct_id)) AS distinct_ids "
            + "FROM person_distinct_ids "
            + f"WHERE person_id IN (SELECT id FROM persons {page_clause}) "
            + "GROUP BY person_id) AS ids ON ids.person_id = persons.id "
            + page_clause
        )

    @override
    def get_cursor(self) -> AwareDatetime:
        return self.last_seen_at or self.created_at


class Session(HogQLEntity[str]):
    """One visit to your site or app, aggregated from the events that carry its id.

    PostHog recalculates a session as more events arrive for it, so the same
    `session_id` is captured several times and converges on its final values.
    `session_id` joins to `$session_id` on Events, and `distinct_id` to
    `distinct_id` on Events.
    """

    resource_name: ClassVar[str] = "Sessions"
    table_name: ClassVar[str] = "sessions"
    # Unused: Sessions builds its own WHERE clause from `cursor_expression()`
    # below, because COALESCE would pick max_inserted_at's epoch-zero over a
    # real $end_timestamp.
    cursor_columns: ClassVar[list[str]] = ["max_inserted_at", "$end_timestamp"]

    # A stored column the query can bound the scan by. The cursor is computed
    # from two columns, so PostHog's backend cannot use it to skip old data;
    # this one it can. See SESSIONS_ALLOWED_LATENESS in api.py.
    scan_column: ClassVar[str] = "`$end_timestamp`"
    # Breaks ties between rows sharing a cursor instant, so a sweep can page
    # through them in a total order. Unique per session within a project.
    tiebreak_column: ClassVar[str] = "session_id"
    # Addressable but absent from `SELECT *`, so column discovery misses them.
    # Keyed by the name the document carries, valued by the HogQL expression
    # that produces it, so the SELECT list and the names the row is zipped
    # against cannot drift apart.
    extra_columns: ClassVar[dict[str, str]] = {
        "session_id_v7": "toString(session_id_v7)",
        "team_id": "team_id",
        "duration": "duration",
    }

    id: str = Field(alias="session_id")
    end_timestamp: AwareDatetime
    max_inserted_at: AwareDatetime | None = None

    @classmethod
    def cursor_expression(cls, discovered_columns: list[str]) -> str:
        """Build the HogQL expression this stream sweeps on, at 1s resolution.

        `max_inserted_at` is ingestion time, which advances whenever any event
        lands for the session, including a late one carrying an old timestamp.
        It is the unix epoch on rows written before it existed and absent
        entirely on instances older than late 2025, so `greatest()` falls back
        to `$end_timestamp`. That fallback is UNVERIFIED: we have no such
        instance to probe.

        `toStartOfSecond` matches `get_cursor()`'s resolution, so the server
        pages in the order the client reconstructs. The tie-break in
        `_query_sessions` depends on the two agreeing exactly.
        """
        latest = (
            "greatest(max_inserted_at, `$end_timestamp`)"
            if "max_inserted_at" in discovered_columns
            else "`$end_timestamp`"
        )
        return f"toStartOfSecond({latest})"

    @override
    def get_cursor(self) -> AwareDatetime:
        latest = self.end_timestamp
        if self.max_inserted_at is not None:
            latest = max(latest, self.max_inserted_at)
        return latest.replace(microsecond=0)


# =============================================================================
# API Response Metadata
# =============================================================================


class PersonalApiKeyInfo(BaseModel):
    scopes: set[str]


class RestResponseMeta(BaseModel):
    next: str | None = None


class HogQLResponseMeta(BaseModel):
    columns: list[str]


# ijson yields Decimal for every JSON float, which `JsonValue` rejects. Keeping
# Decimal in the union preserves the exact value the API sent; the CDK
# serializes it as a string on the way out.
HogQLRow = RootModel[list[JsonValue | Decimal]]
