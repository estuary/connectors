import asyncio
import time
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import assert_never

from pydantic import JsonValue

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPMixin
from estuary_cdk.incremental_csv_processor import CSVConfig, IncrementalCSVProcessor

from ..models import (
    CELL_TYPE_BY_DATA_TYPE,
    ActivityRow,
    CellType,
    ExportJob,
    ExportRow,
    ExportStatus,
    LeadCellTypes,
    LeadDescription,
    LeadField,
    LeadRow,
    MarketoResponse,
)
from .client import request, request_file

# Adobe: "Maximum concurrent export jobs: 2". A binding holds one of the two
# slots from before it creates a job until it has read the job's file. Holding
# the slot through the download also keeps finished jobs' downloads from
# piling up.
MAX_CONCURRENT_EXPORT_JOBS = 2

# Adobe: "A job status does not update more frequently than once every 60
# seconds" and "polling once every 5 minutes is sufficient". We assume each
# status request counts toward the daily API quota, so the wait between
# requests doubles from 60 seconds up to 5 minutes.
INITIAL_STATUS_POLL_INTERVAL = timedelta(seconds=60)
MAX_STATUS_POLL_INTERVAL = timedelta(minutes=5)

# An export job reads one date range. Adobe: "The range must be 31 days or
# fewer". A day's margin keeps a range inside that limit however Marketo
# counts its two bounds.
MAX_EXPORT_RANGE = timedelta(days=30)

# How far behind the present a range has to end. Adobe says an activity can be
# saved some time after it happens, and one saved after its range was exported
# is never read. The hour is a guess, and lead exports use it too.
SETTLE_LAG = timedelta(hours=1)


async def export_rows[RowT: ExportRow](
    log: Logger,
    http: HTTPMixin,
    base_url: str,
    row_model: type[RowT],
    request_filter: dict[str, JsonValue],
    fields: list[str],
    validation_context: object | None = None,
) -> AsyncGenerator[RowT, None]:
    """Runs one export job and yields its rows.

    The caller must hold an export job slot until this generator is exhausted.
    Raises if Marketo rejects the job or the job ends as anything but
    `Completed`.
    """
    export_url = f"{base_url}{row_model.EXPORT_PATH}"
    started_at = time.monotonic()

    create_url = f"{export_url}/create.json"
    body: dict[str, JsonValue] = {
        "format": "CSV",
        "fields": list(fields),
        "filter": request_filter,
    }
    created = await request(log, http, ExportJob, create_url, method="POST", json=body)
    job = _only_job(created, create_url)
    export_id = job.exportId

    await request(
        log, http, ExportJob, f"{export_url}/{export_id}/enqueue.json", method="POST"
    )

    status_url = f"{export_url}/{export_id}/status.json"
    wait = INITIAL_STATUS_POLL_INTERVAL
    while True:
        await asyncio.sleep(wait.total_seconds())
        previous_status = job.status
        job = _only_job(await request(log, http, ExportJob, status_url), status_url)
        if job.status != previous_status:
            log.info(
                "export job status changed",
                {
                    "export_path": row_model.EXPORT_PATH,
                    "export_id": export_id,
                    "status": job.status,
                },
            )

        match job.status:
            case ExportStatus.COMPLETED:
                break
            case ExportStatus.FAILED | ExportStatus.CANCELED | ExportStatus.CANCELLED:
                message = (
                    f"Marketo export job {export_id} ended with status {job.status}"
                )
                if job.errorMsg is not None:
                    message += f": {job.errorMsg}"
                raise RuntimeError(f"{message}\nURL: {status_url}")
            case ExportStatus.CREATED | ExportStatus.QUEUED | ExportStatus.PROCESSING:
                wait = min(wait * 2, MAX_STATUS_POLL_INTERVAL)
            case _ as unreachable:
                assert_never(unreachable)

    row_count = 0
    # Adobe doesn't document what the file endpoint returns for a job with no
    # records, so no file is requested for one.
    if job.numberOfRecords != 0:
        file = request_file(log, http, f"{export_url}/{export_id}/file.json")
        async for row in IncrementalCSVProcessor(
            file,
            row_model,
            # `utf-8-sig` decodes UTF-8 with or without a byte order mark.
            # Under plain `utf-8`, a byte order mark would become part of the
            # first column's name.
            CSVConfig(encoding="utf-8-sig"),
            validation_context=validation_context,
        ):
            row_count += 1
            yield row

    log.info(
        "export job finished",
        {
            "export_path": row_model.EXPORT_PATH,
            "export_id": export_id,
            "filter": request_filter,
            "rows": row_count,
            "number_of_records": job.numberOfRecords,
            "file_size": job.fileSize,
            "duration_seconds": round(time.monotonic() - started_at),
        },
    )


async def fetch_leads(
    http: HTTPMixin,
    base_url: str,
    export_slots: asyncio.Semaphore,
    stopping: asyncio.Event,
    interval: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[LeadRow | LogCursor, None]:
    """Exports the leads updated since `log_cursor`, then yields the end of the
    exported range as the next cursor.

    The range starts at `log_cursor` and ends `SETTLE_LAG` before the present,
    or `MAX_EXPORT_RANGE` after its start if that's sooner. Both bounds go in
    the job's `updatedAt` filter and no row is filtered here.

    Yields nothing when the range would be shorter than half of `interval`,
    or when the task is stopping.
    """
    assert isinstance(log_cursor, datetime)
    if not _is_range_long_enough(log_cursor, interval):
        return

    async with export_slots:
        if stopping.is_set():
            return
        end = min(log_cursor + MAX_EXPORT_RANGE, _horizon())
        request_filter: dict[str, JsonValue] = {
            LeadRow.INCREMENTAL_FILTER: _date_range(log_cursor, end),
        }
        async for row in _export_leads(log, http, base_url, request_filter):
            yield row

    yield end


async def backfill_leads(
    http: HTTPMixin,
    base_url: str,
    export_slots: asyncio.Semaphore,
    stopping: asyncio.Event,
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[LeadRow | PageCursor, None]:
    """Exports one range of the leads created between `start_date` and
    `cutoff`, then yields the start of the next range.

    `page` is the start of this range as an RFC 3339 timestamp, or None for the
    first range, which starts at `start_date`. The range ends
    `MAX_EXPORT_RANGE` later, or at `cutoff` if that's sooner. The last range
    yields no page cursor.

    When the task is stopping, yields this range's start again so the backfill
    isn't marked complete.
    """
    assert isinstance(cutoff, datetime)
    if page is None:
        start = start_date
    else:
        assert isinstance(page, str)
        start = datetime.fromisoformat(page)
    if start >= cutoff:
        return
    end = min(start + MAX_EXPORT_RANGE, cutoff)

    async with export_slots:
        if stopping.is_set():
            yield start.isoformat()
            return
        request_filter: dict[str, JsonValue] = {
            LeadRow.BACKFILL_FILTER: _date_range(start, end),
        }
        async for row in _export_leads(log, http, base_url, request_filter):
            yield row

    if end < cutoff:
        yield end.isoformat()


async def fetch_activities(
    http: HTTPMixin,
    base_url: str,
    export_slots: asyncio.Semaphore,
    stopping: asyncio.Event,
    interval: timedelta,
    activity_type_id: int,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[ActivityRow | LogCursor, None]:
    """Exports the activities of one type created since `log_cursor`, then
    yields the end of the exported range as the next cursor.

    The range starts at `log_cursor` and ends `SETTLE_LAG` before the present,
    or `MAX_EXPORT_RANGE` after its start if that's sooner. Both bounds go in
    the job's `createdAt` filter and no row is filtered here.

    Yields nothing when the range would be shorter than half of `interval`,
    or when the task is stopping.
    """
    assert isinstance(log_cursor, datetime)
    if not _is_range_long_enough(log_cursor, interval):
        return

    async with export_slots:
        if stopping.is_set():
            return
        end = min(log_cursor + MAX_EXPORT_RANGE, _horizon())
        request_filter: dict[str, JsonValue] = {
            ActivityRow.RANGE_FILTER: _date_range(log_cursor, end),
            "activityTypeIds": [activity_type_id],
        }
        async for row in export_rows(
            log, http, base_url, ActivityRow, request_filter, ActivityRow.FIELDS
        ):
            yield row

    yield end


async def backfill_activities(
    http: HTTPMixin,
    base_url: str,
    export_slots: asyncio.Semaphore,
    stopping: asyncio.Event,
    start_date: datetime,
    activity_type_id: int,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ActivityRow | PageCursor, None]:
    """Exports one range of the activities of one type created between
    `start_date` and `cutoff`, then yields the start of the next range.

    `page` is the start of this range as an RFC 3339 timestamp, or None for the
    first range, which starts at `start_date`. The range ends
    `MAX_EXPORT_RANGE` later, or at `cutoff` if that's sooner. The last range
    yields no page cursor.

    When the task is stopping, yields this range's start again so the backfill
    isn't marked complete.
    """
    assert isinstance(cutoff, datetime)
    if page is None:
        start = start_date
    else:
        assert isinstance(page, str)
        start = datetime.fromisoformat(page)
    if start >= cutoff:
        return
    end = min(start + MAX_EXPORT_RANGE, cutoff)

    async with export_slots:
        if stopping.is_set():
            yield start.isoformat()
            return
        request_filter: dict[str, JsonValue] = {
            ActivityRow.RANGE_FILTER: _date_range(start, end),
            "activityTypeIds": [activity_type_id],
        }
        async for row in export_rows(
            log, http, base_url, ActivityRow, request_filter, ActivityRow.FIELDS
        ):
            yield row

    if end < cutoff:
        yield end.isoformat()


async def list_lead_fields(
    log: Logger,
    http: HTTPMixin,
    base_url: str,
) -> list[LeadField]:
    """Returns every lead field Marketo's Describe Lead endpoint lists. Fails
    unless the response holds exactly one result with at least one field."""
    url = f"{base_url}{LeadDescription.PATH}"
    response = await request(log, http, LeadDescription, url)
    if (
        response.result is None
        or len(response.result) != 1
        or not response.result[0].fields
    ):
        raise RuntimeError(
            f"Marketo's Describe Lead response didn't hold exactly one result with at least one field.\nURL: {url}"
        )
    return response.result[0].fields


async def _export_leads(
    log: Logger,
    http: HTTPMixin,
    base_url: str,
    request_filter: dict[str, JsonValue],
) -> AsyncGenerator[LeadRow, None]:
    """Exports the leads `request_filter` selects, with every field Marketo
    describes. The caller must hold an export job slot."""
    # The lead fields are listed again for every job so that a job's field
    # list and its cell types come from the same response.
    lead_fields = await list_lead_fields(log, http, base_url)

    field_names: list[str] = []
    cell_type_by_column: dict[str, CellType] = {}
    for lead_field in lead_fields:
        field_names.append(lead_field.name)
        cell_type = CELL_TYPE_BY_DATA_TYPE.get(lead_field.dataType)
        if cell_type is not None:
            cell_type_by_column[lead_field.name] = cell_type

    async for row in export_rows(
        log,
        http,
        base_url,
        LeadRow,
        request_filter,
        field_names,
        LeadCellTypes(cell_type_by_column),
    ):
        yield row


def _only_job(response: MarketoResponse[ExportJob], url: str) -> ExportJob:
    if response.result is None or len(response.result) != 1:
        raise RuntimeError(
            f"Marketo's response didn't describe exactly one export job.\nURL: {url}"
        )
    return response.result[0]


def _horizon() -> datetime:
    """The latest time a range may end."""
    return datetime.now(tz=UTC).replace(microsecond=0) - SETTLE_LAG


def _is_range_long_enough(cursor: datetime, interval: timedelta) -> bool:
    """Whether the range since `cursor` is at least half of `interval` long.

    The CDK calls a fetch function again right away while its cursor is more
    than `interval` old, and a cursor here is always at least `SETTLE_LAG`
    old. Without a minimum length, a binding whose interval is shorter than
    `SETTLE_LAG` would run one export job after another, each over a range of
    a few minutes.

    The minimum is half of `interval` and not all of it. The CDK's next call
    comes when the cursor is `interval` old, and the range is `SETTLE_LAG`
    shorter than that. A fetch function that returned then would wait another
    whole `interval`.
    """
    horizon = _horizon()
    return horizon > cursor and horizon - cursor >= interval / 2


def _rfc3339(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _date_range(start: datetime, end: datetime) -> dict[str, JsonValue]:
    """A filter's date range. Every caller starts a range at the second the
    previous one ended because Adobe's docs don't say for every filter whether
    a range includes its bounds. A row in that second can be emitted twice."""
    return {"startAt": _rfc3339(start), "endAt": _rfc3339(end)}
