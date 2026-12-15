"""Facebook Insights Job Manager for async job processing with automatic splitting."""

import asyncio
from collections import deque
from logging import Logger
from typing import AsyncGenerator, Any

from estuary_cdk.http import HTTPError

from ..models import FacebookInsightsResource
from ..enums import ApiLevel
from ..fields import OPT_IN_REQUIRED_BREAKDOWNS
from ..graph_api_client import FacebookAPIError, GraphAPIClient

from .errors import (
    CannotSplitFurtherError,
    DataLimitExceededError,
    try_parse_facebook_api_error,
)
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
from .field_split import FieldSplitter
from .job_client import InsightsJobClient
from .metrics import JobMetrics


# Job retry configuration - each split job gets a fresh retry budget
MAX_RETRIES: int = 3

# Per-account concurrency limit for actually-executing jobs (via semaphore)
# Facebook rate limits are per ad account
MAX_CONCURRENT_JOBS: int = 100

# Maximum jobs queued per fetch_insights invocation (may be waiting on semaphore)
MAX_PENDING_PER_FETCH: int = 100



class FacebookInsightsJobManager:

    def __init__(
        self,
        graph_api: GraphAPIClient,
        # Tests set max_concurrent_jobs to run with a smaller limit.
        max_concurrent_jobs: int = MAX_CONCURRENT_JOBS,
    ):
        self._job_client = InsightsJobClient(graph_api)
        self._field_splitter = FieldSplitter(self._job_client)
        self._max_concurrent_jobs = max_concurrent_jobs
        self._semaphores: dict[str, asyncio.Semaphore] = {}

    def _account_semaphore(self, account_id: str) -> asyncio.Semaphore:
        if account_id not in self._semaphores:
            self._semaphores[account_id] = asyncio.Semaphore(self._max_concurrent_jobs)
        return self._semaphores[account_id]

    async def _execute_job(
        self,
        log: Logger,
        job: InsightsJob,
        model: type[FacebookInsightsResource],
        account_id: str,
        time_range: TimeRange,
        result_queue: asyncio.Queue[InsightRecord],
        metrics: JobMetrics,
    ) -> JobOutcome:
        """
        Execute a single insights job with retry logic.

        Returns JobSuccess if records were streamed to the queue, or JobSplit
        if the job was split into child jobs. A job that cannot be split by
        entity falls back to splitting its field set.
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
                    time_range=time_range,
                    breakdowns=model.breakdowns,
                    action_breakdowns=model.action_breakdowns,
                    action_attribution_windows=model.action_attribution_windows,
                    filtering=filtering,
                    job_desc=job_desc,
                )

                await self._job_client.wait_for_completion(log, job_id, job_desc)

                records_count = 0
                async for record in self._job_client.fetch_results(log, job_id, account_id, model.level):
                    await result_queue.put(record)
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
                        log, job, model, account_id, time_range, job_desc,
                        result_queue, metrics, converted,
                    )
                last_error = converted
                log.warning(f"{job_desc} failed (attempt {attempt}/{MAX_RETRIES}): {converted}")

            except DataLimitExceededError as e:
                log.info(f"{job_desc} hit data limits, splitting immediately")
                return await self._split_or_degrade(
                    log, job, model, account_id, time_range, job_desc,
                    result_queue, metrics, e,
                )

            except FacebookAPIError as e:
                last_error = e
                log.warning(f"{job_desc} failed (attempt {attempt}/{MAX_RETRIES}): {e}")

        # All retries exhausted
        log.warning(f"{job_desc} failed after {MAX_RETRIES} attempts: {last_error}")
        return await self._split_or_degrade(
            log, job, model, account_id, time_range, job_desc,
            result_queue, metrics, last_error,
        )

    async def _split_or_degrade(
        self,
        log: Logger,
        job: InsightsJob,
        model: type[FacebookInsightsResource],
        account_id: str,
        time_range: TimeRange,
        job_desc: str,
        result_queue: asyncio.Queue[InsightRecord],
        metrics: JobMetrics,
        error: Exception | None = None,
    ) -> JobOutcome:
        """
        Split a job into children, or split it by field if it is already atomic.

        A single-ad job cannot be narrowed any further by entity, but the failure
        may live inside one field rather than in the breadth of the request - a
        single ad whose `actions` array explodes across the action breakdowns
        will fail no matter how few ads are asked for. Splitting the field set
        recovers everything except the offending field.
        """
        if not job.can_split():
            return await self._field_splitter.run(
                log, job, model, account_id, time_range, job_desc,
                result_queue, metrics, error,
            )
        children = await self._split_job(log, job, account_id, time_range)
        return JobSplit(children=children)

    def _binary_split(
        self,
        entity_ids: list[str],
        scope: JobScope,
        depth: int,
        parent_scope: JobScope,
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

        Returns:
            List of InsightsJob instances (0, 1, or 2 jobs).
        """
        if not entity_ids:
            return []

        if len(entity_ids) == 1:
            return [InsightsJob(
                scope=scope,
                entity_ids=entity_ids,
                depth=depth,
                parent_scope=parent_scope,
            )]

        mid = len(entity_ids) // 2
        return [
            InsightsJob(
                scope=scope,
                entity_ids=entity_ids[:mid],
                depth=depth,
                parent_scope=parent_scope,
            ),
            InsightsJob(
                scope=scope,
                entity_ids=entity_ids[mid:],
                depth=depth,
                parent_scope=parent_scope,
            ),
        ]

    async def _split_job(
        self,
        log: Logger,
        failed_job: InsightsJob,
        account_id: str,
        time_range: TimeRange,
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
            time_range: Original time range for the insights query.

        Returns:
            List of child jobs to execute. May be empty if no data exists.

        Raises:
            CannotSplitFurtherError: If job is at atomic level (single ad).
        """
        child_depth = failed_job.depth + 1
        job_desc = failed_job.describe()

        # Case 1: Account scope - discover campaigns
        if failed_job.scope == JobScope.ACCOUNT:
            campaign_ids = await self._job_client.discover_entity_ids(
                log, account_id, ApiLevel.CAMPAIGN, "campaign_id", time_range
            )
            children = self._binary_split(
                campaign_ids, JobScope.CAMPAIGNS, child_depth, JobScope.ACCOUNT
            )
            log.info(
                f"Split {job_desc} -> {len(children)} CAMPAIGNS jobs "
                f"({len(campaign_ids)} campaigns discovered, child_depth={child_depth})"
            )
            return children

        # Case 2: Multiple entities - binary split at current level
        if failed_job.entity_ids and len(failed_job.entity_ids) > 1:
            children = self._binary_split(
                failed_job.entity_ids, failed_job.scope, child_depth, failed_job.scope
            )
            # children always have entity_ids set since we created them from _binary_split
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
            children = self._binary_split(
                adset_ids, JobScope.ADSETS, child_depth, JobScope.CAMPAIGNS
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
            children = self._binary_split(
                ad_ids, JobScope.ADS, child_depth, JobScope.ADSETS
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

    async def _cancel_pending(
        self, pending: dict[asyncio.Task[Any], InsightsJob]
    ) -> None:
        """Cancel all pending tasks and wait for them to complete."""
        for task in pending.keys():
            task.cancel()

        if pending:
            await asyncio.gather(*pending.keys(), return_exceptions=True)

    async def fetch_insights(
        self,
        log: Logger,
        model: type[FacebookInsightsResource],
        account_id: str,
        time_range: TimeRange,
    ) -> AsyncGenerator[InsightRecord, None]:
        """
        Fetch insights with automatic job splitting on failure.

        Manages a job queue and executes jobs concurrently. Results are
        yielded as soon as each job completes, not batched.
        """
        queue: deque[InsightsJob] = deque([InsightsJob(scope=JobScope.ACCOUNT, depth=0)])
        pending: dict[asyncio.Task[JobOutcome], InsightsJob] = {}
        result_queue: asyncio.Queue[InsightRecord] = asyncio.Queue()
        metrics = JobMetrics()
        last_progress_log = 0
        semaphore = self._account_semaphore(account_id)

        async def execute_with_semaphore(job: InsightsJob) -> JobOutcome:
            """Wrapper to acquire semaphore before execution."""
            async with semaphore:
                return await self._execute_job(
                    log, job, model, account_id, time_range, result_queue, metrics
                )

        try:
            log.info(
                f"Starting job processing for {time_range['since']} to {time_range['until']} "
                f"(account={account_id})"
            )

            while queue or pending:
                while queue and len(pending) < MAX_PENDING_PER_FETCH:
                    job = queue.popleft()
                    task = asyncio.create_task(execute_with_semaphore(job))
                    pending[task] = job
                    metrics.track_submit(job)
                    log.info(
                        f"Launched {job.describe()}, "
                        f"queue={len(queue)}, pending={len(pending)}"
                    )

                # Drain result_queue while waiting for tasks
                while not result_queue.empty():
                    record = result_queue.get_nowait()
                    metrics.records += 1
                    yield record

                if not pending:
                    break

                # Wait with short timeout to periodically drain the queue
                done, _ = await asyncio.wait(
                    pending.keys(),
                    return_when=asyncio.FIRST_COMPLETED,
                    timeout=0.1,
                )

                for task in done:
                    job = pending.pop(task)
                    job_desc = job.describe()

                    try:
                        outcome = task.result()

                        match outcome:
                            case JobSuccess(records_count=count):
                                metrics.track_complete(job)
                                log.debug(f"{job_desc} completed with {count} records")
                            case JobSplit(children=children) if children:
                                metrics.track_split(job)
                                for child in reversed(children):
                                    queue.appendleft(child)
                                log.debug(
                                    f"{job_desc} split into {len(children)} children, "
                                    f"queue={len(queue)}"
                                )
                            case JobSplit():
                                # Empty children = no data for this scope
                                metrics.track_complete(job)
                                log.debug(f"{job_desc} split found no entities")

                    except CannotSplitFurtherError as e:
                        metrics.failed += 1
                        log.error(f"Unrecoverable job failure: {e}")
                        await self._cancel_pending(pending)
                        raise

                    except Exception as e:
                        metrics.failed += 1
                        log.error(f"Unexpected error in {job_desc}: {e}")
                        await self._cancel_pending(pending)
                        raise

                # Log tree progress periodically (every 10 completed/split jobs)
                total_processed = metrics.completed + metrics.split
                if total_processed >= last_progress_log + 10:
                    last_progress_log = total_processed
                    log.info(
                        f"Tree progress: {metrics.tree_progress_summary()}, "
                        f"queue={len(queue)}, pending={len(pending)}, "
                        f"records={metrics.records}"
                    )

            # Final drain of any remaining records
            while not result_queue.empty():
                record = result_queue.get_nowait()
                metrics.records += 1
                yield record

        finally:
            log.info(
                f"Job processing complete for {time_range['since']} to {time_range['until']}: "
                f"submitted={metrics.submitted}, completed={metrics.completed}, "
                f"split={metrics.split}, failed={metrics.failed}, records={metrics.records}, "
                f"max_depth={metrics.max_depth}"
            )
            log.info(f"Final tree breakdown: {metrics.tree_progress_summary()}")

            if metrics.degraded:
                # Records carry no marker, so this line is the only record that
                # documents for this window are missing data they should have had.
                log.warning(
                    f"Incomplete data for {time_range['since']} to "
                    f"{time_range['until']}: {metrics.degradation_summary()}",
                    extra={
                        "account_id": account_id,
                        "degraded_jobs": metrics.degraded,
                        "unfetched_fields": sorted(metrics.unfetched_fields),
                        "since": time_range["since"],
                        "until": time_range["until"],
                    },
                )

            gated = [b for b in model.breakdowns if b in OPT_IN_REQUIRED_BREAKDOWNS]
            if gated and metrics.records == 0:
                log.warning(
                    f'Stream "{model.name}" returned no records. Meta requires each ad '
                    f"account to enable these breakdowns in Ads Manager before it will "
                    f"return data for them: {', '.join(gated)}. See "
                    f"https://developers.facebook.com/documentation/ads-commerce"
                    f"/marketing-api/out-of-cycle-changes/occ-2026"
                )
