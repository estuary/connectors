import asyncio
import gzip
import tempfile
import time
import zipfile
from collections.abc import AsyncGenerator
from datetime import UTC, date, datetime, timedelta
from logging import Logger

import aiohttp
from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import Headers, HTTPError, HTTPSession
from pydantic import ValidationError

from .models import (
    ActiveUsers,
    Annotation,
    AnnotationsResponse,
    AverageSessionLength,
    Cohort,
    CohortsResponse,
    DailyMetric,
    DashboardResponse,
    DateRestrictedError,
    Event,
)

# The Export API answers 404 when it has no export files for the requested
# hours. https://amplitude.com/docs/apis/analytics/export#status-codes
NO_EXPORT_FILES_CODE = 404

# The Export API names an hour like 20261229T21.
EXPORT_HOUR_FORMAT = "%Y%m%dT%H"
HOUR = timedelta(hours=1)

# Amplitude takes 2 hours after an hour ends to make its events exportable:
# "data sent between 8 and 9 PM begins loading at 9 PM and becomes available
# through the Export API at 11 PM." The connector waits that long before it
# reads an hour. Amplitude's docs say to allow for the delay "before treating
# an hour as complete", so an hour without export files after the wait is
# read as having no events.
EXPORT_DELAY = timedelta(hours=2)

# Amplitude allows 360 Export API requests an hour per API key, which is one
# every 10 seconds. Starting one every 11 seconds leaves about 30 requests an
# hour for the CDK's retries, which don't go through ExportRateLimiter.
MIN_EXPORT_REQUEST_INTERVAL = timedelta(seconds=11)

# Amplitude answers 504 when an export times out, and its docs say to retry
# with a smaller range. By default the CDK retries a server error forever,
# which would stall the stream without failing the task, so the connector
# gives up after this many attempts.
# https://amplitude.com/docs/apis/analytics/export#status-codes
MAX_EXPORT_ATTEMPTS = 5

# aiohttp ends a request after 5 minutes in total by default. An export
# downloads for as long as its window has events to send, so there's no total
# limit here. A download fails only if nothing arrives for 5 minutes, which is
# a guess at how long Amplitude can pause.
EXPORT_TIMEOUT = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=5 * 60)

# About how many bytes of events one read of an export file returns.
EXPORT_READ_BYTES = 1024 * 1024

# How many days one Dashboard REST API request asks for. A request's cost
# grows with the days it covers, and Amplitude limits the cost of the requests
# running at the same time to 1,000. 30 days is the longest range we've tried.
# https://amplitude.com/docs/apis/analytics/dashboard-rest
MAX_DAYS_PER_REQUEST = 30
# Amplitude's docs say a past day's user count can go up or down as late
# events arrive and users are merged, and they name no point after which it
# is final. So each pass reads this many days, ending at the newest finished
# day, which reads a day again for about a month after it ends. The number is
# our choice.
# https://amplitude.com/docs/data/troubleshooting/missing-data#user-counts-from-past-events
LOOKBACK_DAYS = 30
# The Dashboard REST API names a day like 20261229.
DASHBOARD_DAY_FORMAT = "%Y%m%d"
# Amplitude counts days in the project's time zone, and no documented endpoint
# says which zone that is. UTC-12 is the last time zone to finish a calendar
# day, so a day that has ended there has ended for every project.
LAST_TIME_ZONE_UTC_OFFSET = timedelta(hours=-12)

# Amplitude refuses a date range that starts before the oldest day it will
# answer for. The response is a 403 whose error names that day as its
# `cutoff_date`. Amplitude's docs don't mention it.
# `Average Session Length / range at the cutoff` in the Bruno collection
# shows it.
DATE_RESTRICTED_CODE = 403


def utc_now() -> datetime:
    return datetime.now(tz=UTC)


class ExportRateLimiter:
    """Keeps the connector under Amplitude's Export API rate limit by starting
    requests at least MIN_EXPORT_REQUEST_INTERVAL apart. The `events` backfill
    and incremental read share one because the limit is per API key."""

    def __init__(self) -> None:
        # asyncio.Lock serves waiters in order, so the incremental read waits
        # behind at most one backfill request.
        self._lock = asyncio.Lock()
        self._next_start = 0.0

    async def wait(self) -> None:
        async with self._lock:
            await asyncio.sleep(max(0.0, self._next_start - time.monotonic()))
            self._next_start = (
                time.monotonic() + MIN_EXPORT_REQUEST_INTERVAL.total_seconds()
            )


def floor_to_hour(dt: datetime) -> datetime:
    """Return the start of the UTC hour that contains `dt`."""
    return dt.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def _should_retry(status: int, headers: Headers, body: bytes, attempt: int) -> bool:
    return attempt < MAX_EXPORT_ATTEMPTS


async def _read_export_zip(
    download: AsyncGenerator[bytes, None],
) -> AsyncGenerator[Event, None]:
    """Yield every event in the Export API zip that `download` delivers. The
    zip holds gzip files with one event per line. Raises if the zip or a file
    in it ends early, so a read that finishes without an error has read every
    event."""
    # The CDK's UnzipStream reads a zip while it downloads, but it can't read
    # Amplitude's. A reader that works through a zip as it arrives needs each
    # file's size in front of the file to know where the file ends, and
    # Amplitude's zip leaves that size blank and writes it after the file.
    # The size is also in the index at the end of the zip, and zipfile reads
    # that index first, which takes the whole download. So we save the
    # download to a temporary file for zipfile to read. A file on disk keeps
    # memory use flat however many events the window has.
    # `Export / one hour` in the Bruno collection shows the zip's layout.
    with tempfile.TemporaryFile() as zip_file:
        async for chunk in download:
            zip_file.write(chunk)

        with zipfile.ZipFile(zip_file) as archive:
            for name in archive.namelist():
                with (
                    archive.open(name) as gzip_file,
                    gzip.GzipFile(fileobj=gzip_file) as lines,
                ):
                    # Reading in a thread lets the other streams run while a
                    # large file is read.
                    while batch := await asyncio.to_thread(
                        lines.readlines, EXPORT_READ_BYTES
                    ):
                        for line in batch:
                            yield Event.model_validate_json(line)


async def _read_window(
    log: Logger,
    http: HTTPSession,
    base_url: str,
    rate_limiter: ExportRateLimiter,
    start: datetime,
    end: datetime,
) -> AsyncGenerator[Event, None]:
    """Yield every event in Amplitude's export of the hours from `start` up
    to, but not including, `end`, or nothing when Amplitude has no export
    files for them."""
    first_hour = start.astimezone(UTC).strftime(EXPORT_HOUR_FORMAT)
    # Amplitude's `end` names the last hour to include.
    last_hour = (end - HOUR).astimezone(UTC).strftime(EXPORT_HOUR_FORMAT)
    params = {Event.START_PARAM: first_hour, Event.END_PARAM: last_hour}

    await rate_limiter.wait()
    started = time.monotonic()
    try:
        _, body = await http.request_stream(
            log,
            f"{base_url}{Event.PATH}",
            params=params,
            should_retry=_should_retry,
            timeout=EXPORT_TIMEOUT,
        )
    except HTTPError as err:
        if err.code == NO_EXPORT_FILES_CODE:
            log.debug(
                "no export files for window",
                {"first_hour": first_hour, "last_hour": last_hour},
            )
            return
        raise

    events = 0
    async for event in _read_export_zip(body()):
        events += 1
        yield event

    log.info(
        "read export window",
        {
            "first_hour": first_hour,
            "last_hour": last_hour,
            "events": events,
            "seconds": round(time.monotonic() - started),
        },
    )


async def fetch_events(
    http: HTTPSession,
    base_url: str,
    rate_limiter: ExportRateLimiter,
    window_size: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[Event | LogCursor, None]:
    """Yield the events Amplitude uploaded during one window that starts at
    `log_cursor`, then the end of the window as the new cursor. The window is
    `window_size` long, or ends sooner so that it only holds hours that ended
    at least EXPORT_DELAY ago. Yield nothing until one whole hour after
    `log_cursor` is that old."""
    assert isinstance(log_cursor, datetime)
    horizon = floor_to_hour(utc_now() - EXPORT_DELAY)
    end = min(log_cursor + window_size, horizon)
    if end <= log_cursor:
        return

    async for event in _read_window(log, http, base_url, rate_limiter, log_cursor, end):
        yield event

    yield end


async def backfill_events(
    http: HTTPSession,
    base_url: str,
    rate_limiter: ExportRateLimiter,
    start_date: datetime,
    window_size: timedelta,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[Event | PageCursor, None]:
    """Yield the events Amplitude uploaded during one window before `cutoff`,
    then the start of that window as the page to read next. `page` is the
    Unix time, in seconds, of the end of the window to read, or None for the
    window that ends at `cutoff`. Return without a page once the window that
    starts at `start_date`'s hour is read."""
    assert isinstance(cutoff, datetime)
    first_hour = floor_to_hour(start_date)
    # The default `start_date` is years before most projects' first event.
    # Reading the newest windows first captures a project's history before
    # the years it has no events for.
    if page is None:
        end = cutoff
    else:
        assert isinstance(page, int)
        end = datetime.fromtimestamp(page, tz=UTC)

    if end <= first_hour:
        return

    start = max(end - window_size, first_hour)
    async for event in _read_window(log, http, base_url, rate_limiter, start, end):
        yield event

    if start > first_hour:
        yield int(start.timestamp())


def newest_finished_day(now: datetime) -> date:
    """Return the newest calendar day that has ended in every time zone."""
    return (now + LAST_TIME_ZONE_UTC_OFFSET).date() - timedelta(days=1)


async def _fetch_days[T: DailyMetric](
    log: Logger,
    http: HTTPSession,
    base_url: str,
    model: type[T],
    first_day: date,
    last_day: date,
) -> list[T]:
    """Return one document for each day from `first_day` through `last_day`.
    Raises if the response isn't a single series with one value for each of
    those days."""
    params = {
        **model.REQUEST_PARAMS,
        model.START_PARAM: first_day.strftime(DASHBOARD_DAY_FORMAT),
        model.END_PARAM: last_day.strftime(DASHBOARD_DAY_FORMAT),
    }
    response = DashboardResponse.model_validate_json(
        await http.request(log, f"{base_url}{model.PATH}", params=params)
    )

    # The cursor moves to the newest day requested, so a response that leaves
    # days out has to fail instead of being emitted.
    days_requested = (last_day - first_day).days + 1
    if len(response.data.xValues) != days_requested:
        raise RuntimeError(
            f"Amplitude returned {len(response.data.xValues)} days of {model.NAME}"
            f" for the {days_requested} days from {first_day} through {last_day}."
        )

    docs: list[T] = []
    for day, value in zip(response.data.xValues, response.data.series[0], strict=True):
        docs.append(model.model_validate({"date": day, "value": value}))
    return docs


def _cutoff_date(err: HTTPError) -> date | None:
    """Return the oldest day Amplitude answers for when `err` is its refusal
    of a range that starts before that day, and None for any other error."""
    if err.code != DATE_RESTRICTED_CODE or err.body is None:
        return None
    try:
        error = DateRestrictedError.model_validate_json(err.body).error
    except ValidationError:
        # Amplitude also answers 403 for invalid or blocked keys, and that
        # error names no cutoff date.
        return None
    return error.metadata.cutoff_date


async def _fetch_daily_metric[T: DailyMetric](
    http: HTTPSession,
    base_url: str,
    model: type[T],
    start_date: datetime,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[T | LogCursor, None]:
    """Yield one document per day, then the newest finished day as the cursor.
    A pass reads the days after `log_cursor` through the newest finished day,
    and starts early enough to read the last LOOKBACK_DAYS days. It reads no
    day before `start_date`, and none before the oldest day Amplitude answers
    for. Yield nothing until another day has finished."""
    assert isinstance(log_cursor, datetime)

    horizon = newest_finished_day(utc_now())
    cursor_day = log_cursor.astimezone(UTC).date()
    first_day = start_date.astimezone(UTC).date()
    if horizon <= cursor_day or horizon < first_day:
        return

    range_start = max(
        first_day,
        min(
            cursor_day + timedelta(days=1),
            horizon - timedelta(days=LOOKBACK_DAYS - 1),
        ),
    )

    while range_start <= horizon:
        range_end = min(range_start + timedelta(days=MAX_DAYS_PER_REQUEST - 1), horizon)
        try:
            docs = await _fetch_days(log, http, base_url, model, range_start, range_end)
        except HTTPError as err:
            oldest_day = _cutoff_date(err)
            if oldest_day is None or not range_start < oldest_day <= horizon:
                raise
            log.info(
                "Amplitude returns no days before its cutoff date",
                {"stream": model.NAME, "cutoff_date": oldest_day.isoformat()},
            )
            # Nothing can read the days before the oldest day, so the pass
            # goes on from that day.
            range_start = oldest_day
            continue
        for doc in docs:
            yield doc
        range_start = range_end + timedelta(days=1)

    yield datetime(horizon.year, horizon.month, horizon.day, tzinfo=UTC)


async def _backfill_daily_metric[T: DailyMetric](
    http: HTTPSession,
    base_url: str,
    model: type[T],
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[T | PageCursor, None]:
    """Yield one document per day for one range of up to MAX_DAYS_PER_REQUEST
    days, then the last day of the range before it as the page to read next.
    `page` is the last day of the range to read, as an ISO date, or None for
    the range that ends on `cutoff`'s day. Return without a page once the
    range that starts on `start_date`'s day is read, or once Amplitude refuses
    the days before the oldest day it answers for."""
    assert isinstance(cutoff, datetime)
    first_day = start_date.astimezone(UTC).date()
    if page is None:
        range_end = cutoff.astimezone(UTC).date()
    else:
        assert isinstance(page, str)
        range_end = date.fromisoformat(page)

    if range_end < first_day:
        return

    range_start = max(first_day, range_end - timedelta(days=MAX_DAYS_PER_REQUEST - 1))
    try:
        docs = await _fetch_days(log, http, base_url, model, range_start, range_end)
    except HTTPError as err:
        oldest_day = _cutoff_date(err)
        if oldest_day is None or oldest_day <= range_start:
            raise
        log.info(
            "Amplitude returns no days before its cutoff date",
            {"stream": model.NAME, "cutoff_date": oldest_day.isoformat()},
        )
        if oldest_day > range_end:
            # Amplitude answers for none of the days left to read, and it
            # would refuse them in a new backfill too, so the backfill is
            # complete.
            return
        # Amplitude refuses a range as a whole when it starts before the
        # oldest day, so the backfill ends with the days from that day on.
        first_day = oldest_day
        range_start = oldest_day
        docs = await _fetch_days(log, http, base_url, model, range_start, range_end)

    for doc in docs:
        yield doc

    if range_start > first_day:
        yield (range_start - timedelta(days=1)).isoformat()


async def fetch_active_users(
    http: HTTPSession,
    base_url: str,
    start_date: datetime,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[ActiveUsers | LogCursor, None]:
    """Yield the project's daily active user count for each newly finished
    day and for the days in the lookback."""
    async for item in _fetch_daily_metric(
        http, base_url, ActiveUsers, start_date, log, log_cursor
    ):
        yield item


async def backfill_active_users(
    http: HTTPSession,
    base_url: str,
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ActiveUsers | PageCursor, None]:
    """Yield the project's daily active user count for one range of days up
    to the cutoff."""
    async for item in _backfill_daily_metric(
        http, base_url, ActiveUsers, start_date, log, page, cutoff
    ):
        yield item


async def fetch_average_session_length(
    http: HTTPSession,
    base_url: str,
    start_date: datetime,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[AverageSessionLength | LogCursor, None]:
    """Yield the project's average session length in seconds for each newly
    finished day and for the days in the lookback."""
    async for item in _fetch_daily_metric(
        http, base_url, AverageSessionLength, start_date, log, log_cursor
    ):
        yield item


async def backfill_average_session_length(
    http: HTTPSession,
    base_url: str,
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[AverageSessionLength | PageCursor, None]:
    """Yield the project's average session length in seconds for one range of
    days up to the cutoff."""
    async for item in _backfill_daily_metric(
        http, base_url, AverageSessionLength, start_date, log, page, cutoff
    ):
        yield item


async def snapshot_cohorts(
    http: HTTPSession,
    base_url: str,
    log: Logger,
) -> AsyncGenerator[Cohort, None]:
    """Yield each cohort in Amplitude's cohort list response. Raises if the
    response isn't the documented cohort list."""
    response = CohortsResponse.model_validate_json(
        await http.request(
            log, f"{base_url}{Cohort.PATH}", params=Cohort.REQUEST_PARAMS
        )
    )
    for cohort in response.cohorts:
        yield cohort


async def snapshot_annotations(
    http: HTTPSession,
    base_url: str,
    log: Logger,
) -> AsyncGenerator[Annotation, None]:
    """Yield each annotation in Amplitude's annotation list response. Raises if
    the response isn't the documented annotation list."""
    response = AnnotationsResponse.model_validate_json(
        await http.request(log, f"{base_url}{Annotation.PATH}")
    )
    for annotation in response.data:
        yield annotation
