"""Runs one insights job until it succeeds or splits into smaller jobs."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import date, timedelta
from logging import Logger

from estuary_cdk.http import HTTPError

from ..enums import ApiLevel
from ..graph_api_client import FacebookAPIError
from ..models import FacebookInsightsResource

from .errors import (
    CannotSplitFurtherError,
    DataLimitExceededError,
    try_parse_facebook_api_error,
)
from .field_split import FieldSplitter
from .job_client import InsightsJobClient
from .metrics import JobMetrics
from .types import (
    FilterField,
    InsightRecord,
    InsightsFilter,
    InsightsJob,
    JobOutcome,
    JobScope,
    JobSplit,
    JobSuccess,
    TimeRange,
)


# Job retry configuration - each split job gets a fresh retry budget
MAX_RETRIES: int = 3


class JobRunner:
    """
    Runs one insights job and retries it when Facebook fails it. A job that
    keeps failing splits into smaller jobs by entity. A job for a single ad
    can't split that way, so it splits its date range in half instead, and a
    job for a single ad and a single day falls back to splitting its fields.
    """

    def __init__(self, job_client: InsightsJobClient, download_slots: asyncio.Semaphore):
        self._job_client = job_client
        self._download_slots = download_slots
        self._field_splitter = FieldSplitter(job_client, download_slots)

    async def run(
        self,
        log: Logger,
        job: InsightsJob,
        model: type[FacebookInsightsResource],
        account_id: str,
        put_row: Callable[[InsightRecord], Awaitable[None]],
        metrics: JobMetrics,
    ) -> JobOutcome:
        """
        Execute a single insights job with retry logic.

        Returns JobSuccess if records were passed to `put_row`, or JobSplit
        if the job was split into child jobs. A job that cannot be split by
        entity splits its date range instead, and only a one-day job falls
        back to splitting its field set.
        """
        job_desc = job.describe()
        last_error: Exception | None = None

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                log.info(f"Executing {job_desc} (attempt {attempt}/{MAX_RETRIES})")

                filtering = job.filter()
                job_id = await self._job_client.submit_job(
                    log=log,
                    account_id=account_id,
                    level=model.level,
                    fields=model.fields,
                    time_range=job.time_range,
                    breakdowns=model.breakdowns,
                    action_breakdowns=model.action_breakdowns,
                    action_attribution_windows=model.action_attribution_windows,
                    filtering=filtering,
                    job_desc=job_desc,
                )

                await self._job_client.wait_for_completion(log, job_id, job_desc)

                # A job takes a download slot only to download, because polling
                # can take minutes. The puts happen inside the slot, so a job
                # waiting for room in the results queue keeps its slot, and
                # downloads go no faster than rows are emitted. The except
                # clauses run after the slot is released, so splitting a job
                # never waits for a slot while holding one.
                records_count = 0
                async with self._download_slots:
                    async for record in self._job_client.fetch_results(log, job_id, account_id, model.level):
                        await put_row(record)
                        records_count += 1

                log.info(f"Completed {job_desc}: {records_count} records")
                return JobSuccess(records_count=records_count)

            except HTTPError as e:
                converted = try_parse_facebook_api_error(e)
                if converted is None:
                    raise
                if isinstance(converted, DataLimitExceededError):
                    log.info(f"{job_desc} hit data limits, splitting immediately")
                    return await self._split_or_degrade(
                        log, job, model, account_id, job_desc,
                        put_row, metrics, converted,
                    )
                last_error = converted
                log.warning(f"{job_desc} failed (attempt {attempt}/{MAX_RETRIES}): {converted}")

            except DataLimitExceededError as e:
                log.info(f"{job_desc} hit data limits, splitting immediately")
                return await self._split_or_degrade(
                    log, job, model, account_id, job_desc,
                    put_row, metrics, e,
                )

            except FacebookAPIError as e:
                last_error = e
                log.warning(f"{job_desc} failed (attempt {attempt}/{MAX_RETRIES}): {e}")

        # All retries exhausted
        log.warning(f"{job_desc} failed after {MAX_RETRIES} attempts: {last_error}")
        return await self._split_or_degrade(
            log, job, model, account_id, job_desc,
            put_row, metrics, last_error,
        )

    async def _split_or_degrade(
        self,
        log: Logger,
        job: InsightsJob,
        model: type[FacebookInsightsResource],
        account_id: str,
        job_desc: str,
        put_row: Callable[[InsightRecord], Awaitable[None]],
        metrics: JobMetrics,
        error: Exception | None = None,
    ) -> JobOutcome:
        """
        Split a job into children by entity, or by date once it's down to one
        ad, or split it by field once it's down to one ad and one day.

        A single-ad job cannot be narrowed any further by entity, but the failure
        may live inside one field rather than in the breadth of the request - a
        single ad whose `actions` array explodes across the action breakdowns
        will fail no matter how few ads are asked for. Splitting the field set
        recovers everything except the offending field.

        Splitting by date comes first because a field split keeps every part's
        rows in memory until its last part finishes, and a field it drops is
        missing from every day of its range. A job split by date downloads one
        page at a time like any other job. Once the job covers one day, a field
        split holds that day's rows at most and drops a field from that day only.
        """
        if job.can_split_by_entity():
            children = await self._split_job(log, job, account_id)
            return JobSplit(children=children)

        if job.days() > 1:
            children = date_split(job)
            log.info(
                f"Date split {job_desc}: {job.days()} days -> "
                f"{children[0].days()} + {children[1].days()} "
                f"(child_depth={job.depth + 1})"
            )
            return JobSplit(children=children)

        return await self._field_splitter.run(
            log, job, model, account_id, job_desc,
            put_row, metrics, error,
        )

    async def _split_job(
        self,
        log: Logger,
        failed_job: InsightsJob,
        account_id: str,
    ) -> list[InsightsJob]:
        """
        Split a failed job into smaller jobs using logarithmic bisection.

        Strategy:
        1. Prefer binary splitting at the current level (fewer API calls)
        2. Only descend the hierarchy when we have a single entity that fails
        3. Stop at single-ad level (atomic, cannot split further)

        Decision tree:
        - ACCOUNT scope: Discover campaigns -> binary split into CAMPAIGNS jobs
        - Multiple entity_ids: Binary split at current scope level
        - Single CAMPAIGN: Discover adsets -> binary split into ADSETS jobs
        - Single ADSET: Discover ads -> binary split into ADS jobs
        - Single AD: Raise CannotSplitFurtherError (atomic level)

        Args:
            log: Logger for debugging.
            failed_job: The job that failed and needs splitting.
            account_id: Facebook ad account ID.

        Returns:
            List of child jobs to execute. May be empty if no data exists.

        Raises:
            CannotSplitFurtherError: If job is at atomic level (single ad).
        """
        child_depth = failed_job.depth + 1
        job_desc = failed_job.describe()
        time_range = failed_job.time_range

        # Case 1: Account scope - discover campaigns
        if failed_job.scope == JobScope.ACCOUNT:
            campaign_ids = await self._job_client.discover_entity_ids(
                log, account_id, ApiLevel.CAMPAIGN, "campaign_id", time_range
            )
            children = binary_split(
                campaign_ids, JobScope.CAMPAIGNS, child_depth, JobScope.ACCOUNT,
                time_range,
            )
            log.info(
                f"Split {job_desc} -> {len(children)} CAMPAIGNS jobs "
                f"({len(campaign_ids)} campaigns discovered, child_depth={child_depth})"
            )
            return children

        # Case 2: Multiple entities - binary split at current level
        if failed_job.entity_ids and len(failed_job.entity_ids) > 1:
            children = binary_split(
                failed_job.entity_ids, failed_job.scope, child_depth, failed_job.scope,
                time_range,
            )
            # children always have entity_ids set since we created them from binary_split
            first_count = len(children[0].entity_ids) if children[0].entity_ids else 0
            second_count = len(children[1].entity_ids) if children[1].entity_ids else 0
            log.info(
                f"Binary split {job_desc}: "
                f"{len(failed_job.entity_ids)} entities -> {first_count} + {second_count} "
                f"(child_depth={child_depth})"
            )
            return children

        # Case 3: Single campaign - descend to adsets
        if failed_job.scope == JobScope.CAMPAIGNS:
            parent_filter = InsightsFilter(
                field=FilterField.CAMPAIGN, value=failed_job.entity_ids or []
            )
            adset_ids = await self._job_client.discover_entity_ids(
                log, account_id, ApiLevel.ADSET, "adset_id", time_range, parent_filter
            )
            children = binary_split(
                adset_ids, JobScope.ADSETS, child_depth, JobScope.CAMPAIGNS,
                time_range,
            )
            log.info(
                f"Split {job_desc} -> {len(children)} ADSETS jobs "
                f"({len(adset_ids)} adsets discovered, child_depth={child_depth})"
            )
            return children

        # Case 4: Single adset - descend to ads
        if failed_job.scope == JobScope.ADSETS:
            parent_filter = InsightsFilter(
                field=FilterField.ADSET, value=failed_job.entity_ids or []
            )
            ad_ids = await self._job_client.discover_entity_ids(
                log, account_id, ApiLevel.AD, "ad_id", time_range, parent_filter
            )
            children = binary_split(
                ad_ids, JobScope.ADS, child_depth, JobScope.ADSETS,
                time_range,
            )
            log.info(
                f"Split {job_desc} -> {len(children)} ADS jobs "
                f"({len(ad_ids)} ads discovered, child_depth={child_depth})"
            )
            return children

        # Case 5: Single ad - cannot split further
        raise CannotSplitFurtherError(
            f"Cannot split job further: {failed_job.scope} with "
            f"entity_ids={failed_job.entity_ids}"
        )


def binary_split(
    entity_ids: list[str],
    scope: JobScope,
    depth: int,
    parent_scope: JobScope,
    time_range: TimeRange,
) -> list[InsightsJob]:
    """
    Split a list of entity IDs into at most 2 jobs.

    Handles edge cases:
    - Empty list: Returns empty list (no data exists)
    - Single ID: Returns single job
    - 2+ IDs: Splits in half (first half gets smaller portion on odd counts)

    Args:
        entity_ids: List of entity IDs to split.
        scope: The JobScope for the resulting jobs.
        depth: Split depth for the child jobs.
        parent_scope: Parent job's scope for logging context.
        time_range: The parent job's dates, which each child requests too.

    Returns:
        List of InsightsJob instances (0, 1, or 2 jobs).
    """
    if not entity_ids:
        return []

    if len(entity_ids) == 1:
        return [InsightsJob(
            scope=scope,
            time_range=time_range,
            entity_ids=entity_ids,
            depth=depth,
            parent_scope=parent_scope,
        )]

    mid = len(entity_ids) // 2
    return [
        InsightsJob(
            scope=scope,
            time_range=time_range,
            entity_ids=entity_ids[:mid],
            depth=depth,
            parent_scope=parent_scope,
        ),
        InsightsJob(
            scope=scope,
            time_range=time_range,
            entity_ids=entity_ids[mid:],
            depth=depth,
            parent_scope=parent_scope,
        ),
    ]


def date_split(job: InsightsJob) -> list[InsightsJob]:
    """
    Split a job that covers more than one day into two jobs for the same
    entities. Every day of the job's range is in exactly one of them, and the
    first gets the smaller half when the number of days is odd.
    """
    days = job.days()
    assert days > 1, f"{job.describe()} covers one day, so its dates can't be split"

    first_until = date.fromisoformat(job.time_range["since"]) + timedelta(days=days // 2 - 1)
    halves: list[TimeRange] = [
        {"since": job.time_range["since"], "until": first_until.isoformat()},
        {
            "since": (first_until + timedelta(days=1)).isoformat(),
            "until": job.time_range["until"],
        },
    ]
    return [
        InsightsJob(
            scope=job.scope,
            time_range=half,
            entity_ids=job.entity_ids,
            depth=job.depth + 1,
            parent_scope=job.scope,
        )
        for half in halves
    ]
