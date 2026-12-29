"""Type definitions for Facebook Insights jobs."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from typing import Any, Literal, TypeAlias, TypedDict


class TimeRange(TypedDict):
    """Date range for insights queries. Format: YYYY-MM-DD."""

    since: str
    until: str


InsightRecord: TypeAlias = dict[str, Any]


class JobScope(StrEnum):
    """
    Hierarchy level of an insights job.

    Jobs can query at four levels, each with different filter behavior:
    - ACCOUNT: No filtering, queries entire ad account
    - CAMPAIGNS: Filters by campaign.id IN [list]
    - ADSETS: Filters by adset.id IN [list]
    - ADS: Filters by ad.id IN [list] (atomic level, cannot split further by entity)
    """

    ACCOUNT = "account"
    CAMPAIGNS = "campaigns"
    ADSETS = "adsets"
    ADS = "ads"


class InternalJobErrorType(StrEnum):
    """
    Error types for internally-generated job failures.

    These are used when the job client creates FacebookAPIError
    exceptions for job status failures (not from Facebook's API directly).
    """

    JOB_FAILURE = "JobFailure"
    JOB_SKIPPED = "JobSkipped"
    JOB_TIMEOUT = "JobTimeout"
    JOB_RETRY_EXHAUSTED = "JobRetryExhausted"


class FilterField(StrEnum):
    """Filter field names for Facebook insights queries."""

    CAMPAIGN = "campaign.id"
    ADSET = "adset.id"
    AD = "ad.id"


# Errors that should propagate up (not retried at status-check level)
PROPAGATING_JOB_ERRORS: frozenset[str] = frozenset({
    InternalJobErrorType.JOB_FAILURE,
    InternalJobErrorType.JOB_SKIPPED,
    InternalJobErrorType.JOB_TIMEOUT,
})


@dataclass
class InsightsFilter:
    """
    Encapsulates Facebook's filtering parameter for insights queries.

    Used to narrow job scope by filtering to specific entity IDs using
    the IN operator. This enables efficient logarithmic splitting by
    batching multiple IDs in a single filter rather than creating
    individual jobs per entity.
    """

    field: FilterField
    value: list[str]
    operator: Literal["IN"] = "IN"

    def to_dict(self) -> dict[str, str | list[str]]:
        """Return the filter in the format expected by Facebook's API."""
        return {
            "field": self.field,
            "operator": self.operator,
            "value": self.value,
        }


@dataclass
class InsightsJob:
    """
    Represents a single insights job in the processing queue.

    Jobs are defined by their scope (hierarchy level), their date range,
    and optionally a list of entity IDs to filter. When a job fails, it can
    be split into smaller jobs through binary splitting or hierarchy descent.
    A job for a single ad splits its date range in half instead.

    Attributes:
        scope: Hierarchy level (ACCOUNT, CAMPAIGNS, ADSETS, ADS).
        time_range: The dates the job requests.
        entity_ids: Optional list of entity IDs to filter by.
        depth: Number of splits from root ACCOUNT job (0 = root).
        parent_scope: Scope of the parent job that created this one.
    """

    scope: JobScope
    time_range: TimeRange
    entity_ids: list[str] | None = None
    depth: int = 0
    parent_scope: JobScope | None = None

    def can_split_by_entity(self) -> bool:
        """
        Determine if this job can be subdivided into jobs for fewer entities.

        Split logic:
        - ACCOUNT scope: Can always split (discover campaigns)
        - Multiple entity_ids: Can binary split the list in half
        - Single entity at CAMPAIGNS/ADSETS: Can descend to children
        - Single entity at ADS: Cannot split (atomic level)

        Returns:
            True if the job can be split by entity, False otherwise.
        """
        if self.scope == JobScope.ACCOUNT:
            return True

        if self.entity_ids and len(self.entity_ids) > 1:
            return True

        if self.scope in (JobScope.CAMPAIGNS, JobScope.ADSETS):
            return True

        return False

    def days(self) -> int:
        """
        The number of days the job's range covers. Facebook reads `until` as
        the end of that day, so a range whose `since` and `until` are the
        same date covers one day. Facebook's Ad Account Insights reference
        (https://developers.facebook.com/docs/marketing-api/reference/ad-account/insights/)
        defines `until` as "to the beginning midnight of the following day".
        """
        since = date.fromisoformat(self.time_range["since"])
        until = date.fromisoformat(self.time_range["until"])
        return (until - since).days + 1

    def describe(self) -> str:
        """
        Create human-readable job description for logging.

        Format: "SCOPE job (N entities) for SINCE to UNTIL [depth=D, from PARENT]"
        Examples:
            - "ACCOUNT job for 2024-01-01 to 2024-01-31 [depth=0]"
            - "campaigns job (2 entities) for 2024-01-01 to 2024-01-31 [depth=1, from ACCOUNT]"
            - "ads job (1 entities, ids=[123]) for 2024-01-01 to 2024-01-15 [depth=5, from ads]"

        Small jobs name their entities, since those are the ones that fail
        unsplittably and a bare count doesn't say which entity to go look at.
        """
        dates = f"for {self.time_range['since']} to {self.time_range['until']}"
        if self.scope == JobScope.ACCOUNT:
            return f"ACCOUNT job {dates} [depth={self.depth}]"

        count = len(self.entity_ids) if self.entity_ids else 0
        ids_info = (
            f", ids={self.entity_ids}" if self.entity_ids and count <= 3 else ""
        )
        parent_info = f", from {self.parent_scope.value}" if self.parent_scope else ""
        return (
            f"{self.scope.value} job ({count} entities{ids_info}) {dates} "
            f"[depth={self.depth}{parent_info}]"
        )

    def filter(self) -> InsightsFilter | None:
        """Build InsightsFilter from job scope and entity IDs."""
        if self.scope == JobScope.ACCOUNT or not self.entity_ids:
            return None

        field_map: dict[JobScope, FilterField] = {
            JobScope.CAMPAIGNS: FilterField.CAMPAIGN,
            JobScope.ADSETS: FilterField.ADSET,
            JobScope.ADS: FilterField.AD,
        }

        return InsightsFilter(
            field=field_map[self.scope],
            value=self.entity_ids,
        )


@dataclass
class FieldSplitPart:
    """
    One chunk of a field-split job: what it asked for and what came back.

    The requested fields have to travel with the rows, because an empty chunk
    is only interpretable next to its field set - without it there is no way to
    say which fields a chunk that returned nothing failed to produce.
    """

    fields: list[str]
    records: list[InsightRecord]


@dataclass
class JobSuccess:
    """Job completed successfully. Records were streamed to queue."""

    records_count: int = 0


@dataclass
class JobSplit:
    """Job was split into child jobs."""

    children: list[InsightsJob]


# A union instead of a base class, so pyright can check that a match on an
# outcome covers every kind.
JobOutcome: TypeAlias = JobSuccess | JobSplit


@dataclass
class JobFinished:
    """Put on a `fetch_insights` call's results queue after the job's last row."""

    job: InsightsJob
    outcome: JobOutcome


@dataclass
class JobFailed:
    """Put on a `fetch_insights` call's results queue when the job raises."""

    job: InsightsJob
    error: Exception
