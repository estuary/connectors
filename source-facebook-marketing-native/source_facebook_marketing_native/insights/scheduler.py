"""Schedules each `fetch_insights` call's insights jobs and delivers their rows."""

import asyncio
from collections import deque
from logging import Logger
from typing import AsyncGenerator, assert_never

from .. import diagnostics
from ..models import FacebookInsightsResource
from ..fields import OPT_IN_REQUIRED_BREAKDOWNS
from ..graph_api_client import GraphAPIClient

from .errors import CannotSplitFurtherError
from .types import (
    InsightRecord,
    InsightsJob,
    JobFailed,
    JobFinished,
    JobScope,
    JobSplit,
    JobSuccess,
    TimeRange,
)
from .job_client import INSIGHTS_PAGE_SIZE, InsightsJobClient
from .metrics import JobMetrics
from .runner import JobRunner


# Per-account concurrency limit for actually-executing jobs (via semaphore)
# Facebook rate limits are per ad account
MAX_CONCURRENT_JOBS: int = 100

# Maximum jobs queued per fetch_insights invocation (may be waiting on semaphore)
MAX_PENDING_PER_FETCH: int = 100

# A downloading job holds a page of parsed rows, about 1.7 MiB in a local
# benchmark, so 60 downloads hold about 100 MiB. A field-split part holds every
# page it downloads until the part finishes. The limit covers the whole capture
# because the memory limit is per process, not per account.
MAX_CONCURRENT_DOWNLOADS: int = 60

# One page, so a job can put a whole page on an empty queue without waiting. A
# smaller queue would save memory, but the generator would run out of rows
# sooner when downloads are slow.
RESULT_QUEUE_MAX_SIZE: int = INSIGHTS_PAGE_SIZE


class InsightsScheduler:
    """
    One per capture. It limits how many insights jobs run at once for each ad
    account and how many jobs download results at once across the capture,
    runs each `fetch_insights` call's jobs, and delivers their rows.
    """

    def __init__(
        self,
        graph_api: GraphAPIClient,
        # Tests set max_concurrent_jobs and max_concurrent_downloads to run with
        # smaller limits.
        max_concurrent_jobs: int = MAX_CONCURRENT_JOBS,
        max_concurrent_downloads: int = MAX_CONCURRENT_DOWNLOADS,
    ):
        download_slots = asyncio.Semaphore(max_concurrent_downloads)
        self._runner = JobRunner(InsightsJobClient(graph_api), download_slots)
        self._max_concurrent_jobs = max_concurrent_jobs
        self._semaphores: dict[str, asyncio.Semaphore] = {}

        diagnostics.INSIGHTS.download_slots = download_slots
        diagnostics.INSIGHTS.download_slots_limit = max_concurrent_downloads
        diagnostics.INSIGHTS.account_slots = self._semaphores
        diagnostics.INSIGHTS.account_slots_limit = max_concurrent_jobs

    def _account_semaphore(self, account_id: str) -> asyncio.Semaphore:
        if account_id not in self._semaphores:
            self._semaphores[account_id] = asyncio.Semaphore(self._max_concurrent_jobs)
        return self._semaphores[account_id]

    async def _cancel_pending(self, tasks: set[asyncio.Task[None]]) -> None:
        """Cancel all pending tasks and wait for them to complete."""
        pending = list(tasks)
        for task in pending:
            task.cancel()

        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    async def fetch_insights(
        self,
        log: Logger,
        model: type[FacebookInsightsResource],
        account_id: str,
        time_range: TimeRange,
    ) -> AsyncGenerator[InsightRecord, None]:
        """
        Fetch insights with automatic job splitting on failure.

        Manages a job queue and executes jobs concurrently. Rows are yielded
        as jobs download them, not when a job finishes.
        """
        queue: deque[InsightsJob] = deque([InsightsJob(scope=JobScope.ACCOUNT, depth=0)])
        # Jobs put their rows here and then a message saying how they ended, so
        # the loop below only has to wait on this queue.
        results: asyncio.Queue[InsightRecord | JobFinished | JobFailed] = asyncio.Queue(
            maxsize=RESULT_QUEUE_MAX_SIZE
        )
        tasks: set[asyncio.Task[None]] = set()
        # Jobs whose JobFinished or JobFailed hasn't been taken off `results`
        # yet. A task is done once it puts that message, but its rows and the
        # message may still be waiting in `results`, so the loop can't stop just
        # because `tasks` is empty.
        running = 0
        metrics = JobMetrics()
        last_progress_log = 0
        semaphore = self._account_semaphore(account_id)

        async def run_job(job: InsightsJob) -> None:
            try:
                async with semaphore:
                    outcome = await self._runner.run(
                        log, job, model, account_id, time_range, results.put, metrics
                    )
            except Exception as e:
                await results.put(JobFailed(job, e))
            except asyncio.CancelledError as e:
                # fetch_insights only cancels this task after it stops reading
                # `results`, so a cancelled task sends nothing. Any other
                # CancelledError came from inside the job, and the loop is still
                # waiting for this job's message. A RuntimeError fails the
                # capture, where a CancelledError would quietly stop the binding.
                task = asyncio.current_task()
                if task is None or task.cancelling():
                    raise
                error = RuntimeError(f"{job.describe()} was cancelled unexpectedly")
                error.__cause__ = e
                await results.put(JobFailed(job, error))
            else:
                await results.put(JobFinished(job, outcome))

        call = diagnostics.CallRecord(queued_jobs=queue, results=results)

        try:
            diagnostics.INSIGHTS.calls.add(call)
            log.info(
                f"Starting job processing for {time_range['since']} to {time_range['until']} "
                f"(account={account_id})"
            )

            while queue or running:
                while queue and running < MAX_PENDING_PER_FETCH:
                    job = queue.popleft()
                    task = asyncio.create_task(run_job(job))
                    tasks.add(task)
                    task.add_done_callback(tasks.discard)
                    running += 1
                    call.running = running
                    metrics.track_submit(job)
                    log.info(
                        f"Launched {job.describe()}, "
                        f"queue={len(queue)}, pending={running}"
                    )

                item = await results.get()
                match item:
                    case JobFailed(job=job, error=error):
                        running -= 1
                        call.running = running
                        metrics.failed += 1
                        if isinstance(error, CannotSplitFurtherError):
                            log.error(f"Unrecoverable job failure: {error}")
                        else:
                            log.error(f"Unexpected error in {job.describe()}: {error}")
                        raise error

                    case JobFinished(job=job, outcome=outcome):
                        running -= 1
                        call.running = running
                        job_desc = job.describe()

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
                            case _ as unreachable:
                                assert_never(unreachable)

                        # Log tree progress periodically (every 10 completed/split jobs)
                        total_processed = metrics.completed + metrics.split
                        if total_processed >= last_progress_log + 10:
                            last_progress_log = total_processed
                            log.info(
                                f"Tree progress: {metrics.tree_progress_summary()}, "
                                f"queue={len(queue)}, pending={running}, "
                                f"records={metrics.records}"
                            )

                    case dict():
                        metrics.records += 1
                        yield item

                    case _ as unreachable:
                        assert_never(unreachable)

        finally:
            diagnostics.INSIGHTS.calls.discard(call)

            # This runs however the generator stops, including when its caller
            # closes it early or is cancelled, so no job keeps running and
            # holding its slots for a caller that's gone.
            await self._cancel_pending(tasks)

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
