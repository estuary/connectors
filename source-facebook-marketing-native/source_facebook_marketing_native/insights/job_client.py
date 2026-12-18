"""Makes the Graph API calls for Facebook's async insights jobs."""

import asyncio
import json
from datetime import datetime, timedelta, UTC
from dateutil.relativedelta import relativedelta
from logging import Logger
from typing import AsyncGenerator, Any

from estuary_cdk.http import Headers, ShouldRetryProtocol
from pydantic import ValidationError

from ..enums import ActionBreakdown, ApiLevel, AsyncJobStatus, AttributionWindow, Breakdown
from ..graph_api_client import FacebookAPIError, GraphAPIClient
from ..models import (
    DATA_RETENTION_PERIOD,
    AsyncJobStatusResponse,
    AsyncJobSubmissionResponse,
    FacebookError,
    FacebookErrorResponse,
    FacebookPaginatedInsightsResponse,
)

from .errors import is_reduce_data_error
from .types import (
    InsightRecord,
    InsightsFilter,
    InternalJobErrorType,
    PROPAGATING_JOB_ERRORS,
    TimeRange,
)


# Maximum time to wait for a single job before timing out
MAX_JOB_WAIT_TIME: timedelta = timedelta(hours=1)

# Polling interval for checking async job status
POLL_INTERVAL_SECONDS: int = 30

# Lookback window for entity ID discovery (28-day attribution + 1 day buffer)
ENTITY_ID_LOOKBACK_DAYS: int = 29

# Page sizes for API requests
INSIGHTS_PAGE_SIZE: int = 100
DISCOVERY_PAGE_SIZE: int = 500


class InsightsJobClient:
    """
    Submits Facebook's async insights jobs, polls them until they finish,
    and downloads their rows. Also looks up the IDs of the entities a job
    splits into.
    """

    def __init__(self, graph_api: GraphAPIClient):
        self._graph_api = graph_api

    async def submit_job(
        self,
        log: Logger,
        account_id: str,
        level: ApiLevel,
        fields: list[str],
        time_range: TimeRange,
        breakdowns: list[Breakdown] | None = None,
        action_breakdowns: list[ActionBreakdown] | None = None,
        action_attribution_windows: list[AttributionWindow] | None = None,
        filtering: InsightsFilter | None = None,
        job_desc: str | None = None,
    ) -> str:
        url = f"{self._graph_api.base_url}/act_{account_id}/insights"

        params = {
            "level": level,
            "fields": ",".join(fields),
            "time_range": json.dumps(time_range),
            "time_increment": 1,
            "limit": INSIGHTS_PAGE_SIZE,
        }

        if breakdowns:
            params["breakdowns"] = ",".join(breakdowns)
        if action_breakdowns:
            params["action_breakdowns"] = ",".join(action_breakdowns)
        if action_attribution_windows:
            params["action_attribution_windows"] = ",".join(action_attribution_windows)
        if filtering:
            params["filtering"] = json.dumps([filtering.to_dict()])

        filter_desc = f" with {filtering.field} filter ({len(filtering.value)} entities)" if filtering else ""
        log.debug(f"Submitting async insights job{filter_desc}", {"params": params})

        response = AsyncJobSubmissionResponse.model_validate_json(
            await self._graph_api.request(log, url, method="POST", params=params)
        )

        if response.error:
            raise FacebookAPIError(error=response.error)

        # Name the job alongside its id: with MAX_CONCURRENT_JOBS in flight,
        # a bare id can't be tied back to the scope that produced it.
        log.info(
            f"Submitted async insights job for {job_desc or 'job'}: "
            f"{response.report_run_id}"
        )
        return response.report_run_id

    async def wait_for_completion(
        self,
        log: Logger,
        job_id: str,
        job_desc: str | None = None,
    ) -> None:
        """Wait for an async job to complete, polling at regular intervals."""
        start_time = datetime.now(UTC)
        desc = job_desc or f"job {job_id}"
        last_logged_milestone = 0  # Track last logged 25% milestone to avoid duplicates

        while datetime.now(UTC) - start_time < MAX_JOB_WAIT_TIME:
            try:
                status = await self._check_job_status(log, job_id)

                log.debug(
                    f"{desc}: status={status.async_status}, "
                    f"progress={status.async_percent_completion}%, job_id={job_id}"
                )

                if status.async_status == AsyncJobStatus.JOB_COMPLETED:
                    log.info(f"{desc}: completed successfully (job_id={job_id})")
                    return

                elif status.async_status == AsyncJobStatus.JOB_FAILED:
                    # No "%" in this message: it becomes the FacebookError message,
                    # which is interpolated into log calls that carry structured
                    # fields, where logging would read it as a format placeholder.
                    parts = [
                        f"{desc}: job failed at {status.async_percent_completion} percent "
                        f"(job_id={job_id})"
                    ]
                    if status.error_code is not None:
                        code_desc = f"code={status.error_code}"
                        if status.error_subcode is not None:
                            code_desc += f", subcode={status.error_subcode}"
                        parts.append(code_desc)
                    if status.error_message:
                        parts.append(status.error_message)
                    if status.error_user_title:
                        parts.append(f"reason: {status.error_user_title}")
                    if status.error_user_msg:
                        parts.append(status.error_user_msg)
                    error_msg = " — ".join(parts)
                    log.error(
                        error_msg,
                        extra={
                            "job_id": job_id,
                            "error_code": status.error_code,
                            "error_subcode": status.error_subcode,
                            "async_percent_completion": status.async_percent_completion,
                        },
                    )

                    raise FacebookAPIError(
                        error=FacebookError(
                            message=error_msg,
                            type=InternalJobErrorType.JOB_FAILURE,
                            code=status.error_code if status.error_code is not None else 100,
                            error_subcode=status.error_subcode,
                        )
                    )

                elif status.async_status == AsyncJobStatus.JOB_SKIPPED:
                    error_msg = f"{desc}: job was skipped (job_id={job_id})"
                    log.warning(error_msg)

                    raise FacebookAPIError(
                        error=FacebookError(
                            message=error_msg,
                            type=InternalJobErrorType.JOB_SKIPPED,
                            code=100,
                        )
                    )

                # Log progress at INFO level at 25% milestones (25%, 50%, 75%)
                # Skip 0% (not started) and 100% (handled by completion check above)
                current_milestone = (status.async_percent_completion // 25) * 25
                if current_milestone > last_logged_milestone and current_milestone < 100:
                    log.info(
                        f"{desc}: {status.async_percent_completion}% complete (job_id={job_id})"
                    )
                    last_logged_milestone = current_milestone

                await asyncio.sleep(POLL_INTERVAL_SECONDS)

            except FacebookAPIError as e:
                # Re-raise job failure/skip/timeout errors - these should propagate
                if e.error and e.error.type in PROPAGATING_JOB_ERRORS:
                    raise
                # Re-raise if job no longer exists
                if "does not exist" in str(e).lower():
                    error_msg = f"{desc}: job no longer exists (job_id={job_id})"
                    log.error(error_msg)
                    raise
                # Transient status check errors - retry
                log.warning(
                    f"{desc}: error checking status: {e}. Retrying in {POLL_INTERVAL_SECONDS}s (job_id={job_id})"
                )
                await asyncio.sleep(POLL_INTERVAL_SECONDS)

        error_msg = f"{desc}: timed out after {MAX_JOB_WAIT_TIME} (job_id={job_id})"
        log.error(error_msg)

        raise FacebookAPIError(
            error=FacebookError(
                message=error_msg,
                type=InternalJobErrorType.JOB_TIMEOUT,
                code=100,
            )
        )

    async def _check_job_status(
        self, log: Logger, job_id: str
    ) -> AsyncJobStatusResponse:
        url = f"{self._graph_api.base_url}/{job_id}"

        log.debug(f"Checking status for job: {job_id}")

        response = AsyncJobStatusResponse.model_validate_json(
            await self._graph_api.request(log, url)
        )

        if response.error:
            raise FacebookAPIError(error=response.error)

        return response

    async def fetch_results(
        self,
        log: Logger,
        job_id: str,
        account_id: str,
        level: ApiLevel,
    ) -> AsyncGenerator[InsightRecord, None]:
        url = f"{self._graph_api.base_url}/{job_id}/insights"
        params = {"limit": INSIGHTS_PAGE_SIZE}

        try:
            log.debug(f"Fetching results for job: {job_id}")
            async for item in self._fetch_rows(
                log, url, params, f"job {job_id}", should_retry=_should_retry_download
            ):
                if isinstance(item, dict):
                    item["account_id"] = account_id
                    item["level"] = level
                    yield item

        except FacebookAPIError as e:
            error_msg = f"Failed to fetch results for job {job_id}: {e}"
            log.error(error_msg)
            raise

    async def discover_entity_ids(
        self,
        log: Logger,
        account_id: str,
        level: ApiLevel,
        id_field: str,
        time_range: TimeRange,
        parent_filter: InsightsFilter | None = None,
    ) -> list[str]:
        """
        Discover entity IDs that have insights data within the lookback window.

        Used when splitting jobs by hierarchy descent to find child entities
        (e.g., campaigns for an account, adsets for a campaign). Uses a
        synchronous insights query with minimal fields for efficiency.
        """
        original_since = datetime.strptime(time_range["since"], "%Y-%m-%d")
        lookback_start = original_since - timedelta(days=ENTITY_ID_LOOKBACK_DAYS)

        # Respect 37-month data retention limit
        oldest_allowed = datetime.now(UTC) - relativedelta(months=DATA_RETENTION_PERIOD)
        if lookback_start < oldest_allowed.replace(tzinfo=None):
            lookback_start = oldest_allowed.replace(tzinfo=None)

        lookback_range = {
            "since": lookback_start.strftime("%Y-%m-%d"),
            "until": time_range["until"],
        }

        url = f"{self._graph_api.base_url}/act_{account_id}/insights"
        params: dict[str, Any] = {
            "level": level.value,
            "fields": id_field,
            "time_range": json.dumps(lookback_range),
            "limit": DISCOVERY_PAGE_SIZE,
        }

        if parent_filter:
            params["filtering"] = json.dumps([parent_filter.to_dict()])

        entity_ids: set[str] = set()

        async for item in self._fetch_rows(log, url, params, f"{level.value} lookup"):
            # The job is only split into the entities found here, so we fail
            # instead of silently skipping a row without an ID.
            entity_id = item.get(id_field)
            if not entity_id:
                raise RuntimeError(
                    f"{level.value} lookup returned a row without {id_field} "
                    f"(account_id={account_id})"
                )
            entity_ids.add(entity_id)

        log.info(
            f"Discovered {len(entity_ids)} {level.value}s via insights lookback",
            {
                "account_id": account_id,
                "level": level.value,
                "lookback_since": lookback_range["since"],
                "parent_filter": parent_filter.field if parent_filter else None,
            },
        )

        if len(entity_ids) > 5000:
            log.warning(
                f"Large account: {len(entity_ids)} {level.value}s discovered",
                {"account_id": account_id},
            )

        return list(entity_ids)

    async def _fetch_rows(
        self,
        log: Logger,
        url: str,
        params: dict[str, Any],
        desc: str,
        should_retry: ShouldRetryProtocol | None = None,
    ) -> AsyncGenerator[InsightRecord, None]:
        """
        Read every page of an insights response by following `paging.next`.
        `desc` names what's being read in debug logs, such as "job 123".
        `should_retry` is passed to every page's request.
        """
        while True:
            response = FacebookPaginatedInsightsResponse.model_validate_json(
                await self._graph_api.request(
                    log, url, params=params, should_retry=should_retry
                )
            )

            if response.error:
                raise FacebookAPIError(error=response.error)

            log.debug(f"Got {len(response.data)} results from {desc}")

            # Drop this page before requesting the next one, so a job holds at
            # most one page of parsed rows.
            rows = response.data
            next_url = response.paging.next if response.paging else None
            del response

            for item in rows:
                yield item
            del rows

            if not next_url:
                log.debug(f"No more pages for {desc}")
                break

            url = next_url
            params = {}


def _should_retry_download(
    status: int, headers: Headers, body: bytes, attempt: int
) -> bool:
    """
    A `should_retry` callback for results pages. It stops retrying once
    Facebook refuses a page as too much data, so the job splits instead of
    sending the same request again. It retries any other server error, as the
    CDK does when a request has no callback.
    """
    try:
        response = FacebookErrorResponse.model_validate_json(body)
    except ValidationError:
        return True

    return response.error is None or not is_reduce_data_error(response.error)
