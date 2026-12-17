import asyncio
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from logging import DEBUG, INFO, Logger
from typing import Any, AsyncGenerator, Literal

import aiohttp
from pydantic import create_model

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPError, HTTPSession
from estuary_cdk.incremental_csv_processor import CSVConfig, IncrementalCSVProcessor
from estuary_cdk.unzip_stream import UnzipStream

from .api import AccountContext, reporting_url
from .errors import (
    REPORT_REQUEST_FAULT_CODES,
    UNPARSED_REQUEST,
    ReportRequestRejected,
    fault_of,
)
from .models import (
    MAX_LOOKBACK_WINDOW_DAYS,
    CustomReportRow,
    PollResponse,
    ReportRequestStatus,
    ReportRow,
    SubmitResponse,
    utc_now,
)

# One cap on in-flight report jobs (submit through download) for the whole
# connector process. Microsoft doesn't publish the concurrent-report limit
# behind fault 207, nor whether it counts per customer, user or developer
# token, so this covers the broadest scope the connector controls.
# [UNVERIFIED] Tune from production.
MAX_CONCURRENT_REPORT_JOBS = 10
_report_jobs = asyncio.Semaphore(MAX_CONCURRENT_REPORT_JOBS)

# Microsoft suggests polling every few minutes and giving up after an hour.
# Small reports finish in seconds, so the wait starts short and doubles up
# to a minute, which also keeps a stopping task from being held up long.
# https://learn.microsoft.com/en-us/advertising/guides/request-download-report?view=bingads-13
FIRST_POLL_INTERVAL = timedelta(seconds=1)
MAX_POLL_INTERVAL = timedelta(minutes=1)
MAX_POLL_WAIT = timedelta(hours=1)
# A large report might take longer to download than aiohttp's default
# 5-minute total, and a download that fails is submitted again on restart,
# so it could fail the same way forever. No download that slow has been
# seen; the hour is a guess that matches MAX_POLL_WAIT. The total also runs
# while rows wait to be emitted, since the body is read as they are. It is
# raised for downloads only, and the read timeout is what catches a
# download that stalls midway.
DOWNLOAD_TIMEOUT = aiohttp.ClientTimeout(total=60 * 60, sock_connect=30, sock_read=5 * 60)
# A download slower than this is logged at info, so the task logs show how
# close real downloads come to DOWNLOAD_TIMEOUT before it is ever lowered.
SLOW_DOWNLOAD = timedelta(minutes=1)

# How many rows of each custom report download are checked for duplicate
# keys. A key that is too coarse shows duplicates early, and a set of every
# key of a large report costs too much memory.
DUPLICATE_KEY_CHECK_ROWS = 100_000

# How often a job that is still pending is logged, so a slow report shows
# up in the task logs before it hits MAX_POLL_WAIT.
PENDING_LOG_INTERVAL = timedelta(minutes=5)

# Days requested per backfill job, so a long history checkpoints often.
BACKFILL_WINDOW_DAYS = 30
# Days requested per incremental job: enough that the longest regular sweep
# (the maximum lookback of 90 days, plus the cursor's day and today) is one
# job. Only catching up after a long outage splits a sweep. Microsoft
# documents no maximum custom date range, and Airbyte's connector requests
# its whole start-date-to-today range in a single job.
INCREMENTAL_WINDOW_DAYS = MAX_LOOKBACK_WINDOW_DAYS + 2

TICK = timedelta(days=1)

# Reports are requested in London time, as in Airbyte's connector, which
# customers are migrating from. Microsoft says the time zone only sets which
# day is "today" and that report data is always in UTC; Fivetran's docs
# suggest it also sets which day a row's numbers fall on. Neither is verified.
# "Greenwich Mean Time" observes British Summer Time, so a UTC date is never
# later than London's today and is always a valid range end. Microsoft offers
# no UTC time zone.
# https://learn.microsoft.com/en-us/advertising/reporting-service/reporttimezone?view=bingads-13
# https://learn.microsoft.com/en-us/advertising/guides/reports?view=bingads-13#time-zones-in-reporting
REPORT_TIME_ZONE = "GreenwichMeanTimeDublinEdinburghLisbonLondon"

# Attribute columns that split a report into rows: entity IDs and segments.
# Only these join AccountId and the time column in a report's key. Every other
# attribute (names, numbers, statuses, quality scores, bids, CurrencyCode)
# describes the entity a row is about, and some of them change over time, so
# keying on them would leave a stale duplicate behind whenever one changed.
# A column added to a report and missing here is never keyed: add it here
# only if it splits rows, since that changes the key.
# https://learn.microsoft.com/en-us/advertising/guides/reports?view=bingads-13#columnrestrictions
GRAIN_COLUMNS = frozenset(
    {
        "AccountId",
        "CampaignId",
        "AdGroupId",
        "AdId",
        "KeywordId",
        "AdDistribution",
        "BidMatchType",
        "DeliveredMatchType",
        "DeviceOS",
        "DeviceType",
        "Language",
        "Network",
        "TopVsOther",
    }
)

# Microsoft's aggregations whose rows cover more than one day, and the
# weekday (Monday is 0) that starts a week. `Weekly` weeks start on Sunday.
# https://learn.microsoft.com/en-us/advertising/reporting-service/reportaggregation?view=bingads-13
WEEK_START = {"Weekly": 6, "WeeklyStartingMonday": 0}
MONTHLY = "Monthly"


def period_start(day: date, aggregation: str | None) -> date:
    """The first day of the week or month that holds `day`. For every other
    aggregation a period is one day."""
    if aggregation in WEEK_START:
        return day - ((day.weekday() - WEEK_START[aggregation]) % 7) * TICK
    if aggregation == MONTHLY:
        return day.replace(day=1)
    return day


def period_end(day: date, aggregation: str | None) -> date:
    """The last day of the week or month that holds `day`."""
    start = period_start(day, aggregation)
    if aggregation in WEEK_START:
        return start + 6 * TICK
    if aggregation == MONTHLY:
        return (start + 31 * TICK).replace(day=1) - TICK
    return day


def months_before(day: date, months: int) -> date:
    month_index = day.year * 12 + day.month - 1 - months
    year, month = divmod(month_index, 12)
    # Clamp to the end of shorter months.
    for d in (day.day, 30, 29, 28):
        try:
            return date(year, month + 1, d)
        except ValueError:
            continue
    raise AssertionError("unreachable")


@dataclass(frozen=True)
class ReportDefinition:
    name: str
    request_type: str
    columns: tuple[str, ...]
    # How far back Microsoft keeps this report at this aggregation.
    # https://learn.microsoft.com/en-us/advertising/guides/reports?view=bingads-13#reportretention
    retention_months: int
    # Set when Microsoft gives the retention in days. It then replaces
    # `retention_months`.
    retention_days: int | None = None
    time_column: Literal["TimePeriod", "Date"] = "TimePeriod"
    # None for reports that are always daily and take no Aggregation element.
    aggregation: str | None = "Daily"
    # The key columns after AccountId and the time column. None for the
    # built-in reports, whose grain is every column in GRAIN_COLUMNS.
    grain: tuple[str, ...] | None = None
    # A report the user defined. Its columns are not known in advance, so
    # its rows are read with `CustomReportRow` and checked for duplicate keys.
    is_custom: bool = False

    def grain_columns(self) -> list[str]:
        if self.grain is not None:
            return sorted(self.grain)
        return sorted(c for c in self.columns if c in GRAIN_COLUMNS and c != "AccountId")

    def key(self) -> list[str]:
        return [
            "/AccountId",
            f"/{self.time_column}",
            *(f"/{c}" for c in self.grain_columns()),
        ]

    def row_model(self) -> type[ReportRow]:
        """Declares only the key columns. Schema inference types the rest.

        Grain columns must be in every row and never blank, so a requested
        column missing from the download, or a blank cell in one, fails
        loudly. Microsoft documents `Unknown` for segments it can't tell, but
        doesn't promise that no cell is ever blank. A blank key would put a
        null key into the collection, which most materializations reject.

        A custom report keeps a blank key cell as an empty string instead
        (see `CustomReportRow`).

        Each call builds a new class, which is heavy, so build one per
        binding and share it across accounts.
        """
        fields: dict[str, Any] = {self.time_column: (str, ...)}
        fields.update({c: (str, ...) for c in self.grain_columns()})
        if not self.is_custom:
            return create_model(f"{self.request_type}Row", __base__=ReportRow, **fields)

        model = create_model(f"{self.request_type}Row", __base__=CustomReportRow, **fields)
        model.KEY_COLUMNS = frozenset(fields)
        model.ADD_ACCOUNT_ID = "AccountId" not in self.columns
        return model


# Where Microsoft says a request stopped parsing, when that is a column.
_UNPARSED_COLUMN = re.compile(r"\$\.Columns\[(\d+)\]")


def _date(day: date) -> dict[str, int]:
    return {"Day": day.day, "Month": day.month, "Year": day.year}


def _report_request(
    definition: ReportDefinition,
    account_id: str,
    first_day: date,
    last_day: date,
) -> dict[str, Any]:
    request: dict[str, Any] = {
        "Type": definition.request_type,
        "Format": "Csv",
        "FormatVersion": "2.0",
        "ReportName": definition.name,
        "ExcludeColumnHeaders": False,
        "ExcludeReportHeader": True,
        "ExcludeReportFooter": True,
        # "Complete" data still changes with late conversions and invalid
        # traffic credits; the lookback re-fetch corrects it instead.
        "ReturnOnlyCompleteData": False,
        "Columns": list(definition.columns),
        "Scope": {"AccountIds": [account_id]},
        "Time": {
            "CustomDateRangeStart": _date(first_day),
            "CustomDateRangeEnd": _date(last_day),
            "ReportTimeZone": REPORT_TIME_ZONE,
        },
    }
    if definition.aggregation is not None:
        request["Aggregation"] = definition.aggregation
    return {"ReportRequest": request}


async def _submit(
    log: Logger,
    http: HTTPSession,
    context: AccountContext,
    request: dict[str, Any],
) -> str:
    """https://learn.microsoft.com/en-us/advertising/reporting-service/submitgeneratereport?view=bingads-13"""
    response = SubmitResponse.model_validate_json(
        await http.request(
            log,
            f"{reporting_url(context.is_sandbox)}/GenerateReport/Submit",
            method="POST",
            json=request,
            headers=context.headers(),
        )
    )
    return response.ReportRequestId


async def report_request_rejection(
    log: Logger,
    http: HTTPSession,
    context: AccountContext,
    definition: ReportDefinition,
    day: date,
) -> str | None:
    """Why Microsoft rejects the report's request, or None if it accepts it.

    Submits the report for one day and does not wait for the job. Microsoft
    checks the columns when a request is submitted, so the submit alone
    answers the question. Any failure that is not about the request itself
    is raised."""
    try:
        await _submit(log, http, context, _report_request(definition, context.id, day, day))
    except HTTPError as err:
        reason = _request_rejection(definition, err)
        if reason is None:
            raise
        return reason
    return None


def _request_rejection(definition: ReportDefinition, err: HTTPError) -> str | None:
    """Why Microsoft rejected a submit of the report's request, or None if
    `err` is not about the request itself.

    Microsoft gives only the position of a column the report type does not
    have, so the column is named here."""
    fault = fault_of(err)
    if err.code != 400 or fault is None:
        return None
    for error in fault.errors:
        column = _UNPARSED_COLUMN.search(error.Details or "")
        if (error.Code, error.ErrorCode) == UNPARSED_REQUEST and column:
            name = definition.columns[int(column.group(1))]
            report_type = definition.request_type.removesuffix("ReportRequest")
            return (
                f"the {report_type} report type has no column named {name}. "
                "Remove it from the report's columns"
            )
    if any(e.Code in REPORT_REQUEST_FAULT_CODES for e in fault.errors):
        return f"Microsoft rejected its request: {fault.describe()}"
    return None


async def _poll(
    log: Logger,
    http: HTTPSession,
    context: AccountContext,
    request_id: str,
) -> ReportRequestStatus:
    """https://learn.microsoft.com/en-us/advertising/reporting-service/pollgeneratereport?view=bingads-13"""
    response = PollResponse.model_validate_json(
        await http.request(
            log,
            f"{reporting_url(context.is_sandbox)}/GenerateReport/Poll",
            method="POST",
            json={"ReportRequestId": request_id},
            headers=context.headers(),
        )
    )
    return response.ReportRequestStatus


async def fetch_report_rows(
    log: Logger,
    http: HTTPSession,
    context: AccountContext,
    definition: ReportDefinition,
    row_model: type[ReportRow],
    first_day: date,
    last_day: date,
) -> AsyncGenerator[ReportRow, None]:
    """Every row of one account's report for the inclusive day range.

    The request ID is never persisted: Microsoft keeps it for as little as a
    day, so an interrupted job is resubmitted.
    """
    request = _report_request(definition, context.id, first_day, last_day)
    job = f"{definition.name} for account {context.id} ({first_day} to {last_day})"
    fields: dict[str, Any] = {
        "report": definition.name,
        "account_id": context.id,
        "first_day": str(first_day),
        "last_day": str(last_day),
    }

    async with _report_jobs:
        request_id: str | None = None
        try:
            request_id = await _submit(log, http, context, request)
            # Microsoft support asks for the request ID to trace a job.
            fields["report_request_id"] = request_id
            job = f"{job}, request {request_id},"
            log.debug("report submitted", fields)

            started = datetime.now(tz=UTC)
            deadline = started + MAX_POLL_WAIT
            next_pending_log = started + PENDING_LOG_INTERVAL
            poll_interval = FIRST_POLL_INTERVAL
            while True:
                status = await _poll(log, http, context, request_id)
                if status.Status != "Pending":
                    break
                now = datetime.now(tz=UTC)
                if now >= deadline:
                    raise RuntimeError(f"{job} was still pending after {MAX_POLL_WAIT}.")
                if now >= next_pending_log:
                    log.info("report still pending", fields | {"waited": str(now - started)})
                    next_pending_log = now + PENDING_LOG_INTERVAL
                await asyncio.sleep(poll_interval.total_seconds())
                poll_interval = min(poll_interval * 2, MAX_POLL_INTERVAL)
        except HTTPError as err:
            # Every report shares one submit URL, so the error alone doesn't
            # say which job failed.
            fault = fault_of(err)
            log.error("report failed", fields | {"detail": fault.describe() if fault else err.message})
            # A rejected submit says the same at run time as at validation, as
            # when Microsoft retires a column of a report that was not changed
            # and so not checked again.
            reason = _request_rejection(definition, err) if request_id is None else None
            if reason is None:
                raise
            raise ReportRequestRejected(f"Report {job}: {reason}.") from err

        if status.Status != "Success":
            raise RuntimeError(f"{job} failed with status {status.Status}.")

        # Success without a URL means the report has no rows.
        if status.ReportDownloadUrl is None:
            log.debug("report has no data", fields)
            return

        # The URL is signed, so it carries its own access and is fetched
        # without the access token. Fetching it over plain HTTP would expose
        # that signature.
        if not status.ReportDownloadUrl.startswith("https://"):
            raise RuntimeError(f"{job} has a download URL that isn't HTTPS.")

        # The URL lasts about five minutes after the poll that returned it,
        # so it's fetched straight away.
        download_started = datetime.now(tz=UTC)
        try:
            _, body = await http.request_stream(
                log, status.ReportDownloadUrl, with_token=False, timeout=DOWNLOAD_TIMEOUT
            )
        except HTTPError as err:
            # The CDK's message includes the URL, and with it the signature.
            # Status and body are enough to say what went wrong.
            raise HTTPError(
                f"Downloading {job} failed with HTTP status {err.code}.", err.code, err.body
            ) from None

        async def unzipped() -> AsyncGenerator[bytes, None]:
            async for chunk in UnzipStream(body()):
                yield chunk

        # Only built when debugging: a set of every key in a large report
        # costs memory the capture otherwise does not need. A custom report's
        # key comes from columns the user chose, so its first rows are
        # always checked.
        seen_keys: set[int] | None = (
            set() if log.isEnabledFor(DEBUG) or definition.is_custom else None
        )
        key_fields = [k.lstrip("/") for k in definition.key()]
        duplicate_keys = 0

        rows = 0
        async for row in IncrementalCSVProcessor(
            unzipped(), row_model, CSVConfig(encoding="utf-8-sig"), validation_context=context.id
        ):
            rows += 1
            if seen_keys is not None and (
                log.isEnabledFor(DEBUG) or rows <= DUPLICATE_KEY_CHECK_ROWS
            ):
                key = tuple(getattr(row, f) for f in key_fields)
                # A hash stands in for the key, so long cell values are not held.
                if hash(key) in seen_keys:
                    # Two rows sharing a key means the key is coarser than
                    # the report's real grain, and one row overwrites the other.
                    duplicate_keys += 1
                    log.debug("duplicate report key", fields | {"key": key})
                seen_keys.add(hash(key))
            yield row

        if duplicate_keys and definition.is_custom:
            log.warning(
                "custom report rows share a key, so some documents replace others",
                fields | {"duplicate_keys": duplicate_keys, "key_columns": key_fields},
            )

        took = datetime.now(tz=UTC) - download_started
        log.log(
            INFO if took >= SLOW_DOWNLOAD else DEBUG,
            "report downloaded",
            fields | {"rows": rows, "took": str(took)},
        )


def earliest_day(definition: ReportDefinition, start_date: datetime, today: date) -> date:
    """The configured start date, clamped to Microsoft's retention for the report."""
    if definition.retention_days is not None:
        oldest_kept = today - definition.retention_days * TICK
    else:
        oldest_kept = months_before(today, definition.retention_months)
    return max(start_date.date(), oldest_kept + TICK)


def _window_end(definition: ReportDefinition, window_start: date, days: int, last_day: date) -> date:
    """The last day of a window of about `days` days. A window ends on the
    last day of a period, or on `last_day`, so no request covers part of a
    period that another request also covers. Microsoft's reports guide says
    it widens a part week or month to the whole one. [UNVERIFIED] The
    sandbox returns no rows, so this is not seen. If a part period came back
    as its own row, that row would have the whole period's key and smaller
    numbers.
    https://learn.microsoft.com/en-us/advertising/guides/reports?view=bingads-13#timeperiodcolumn"""
    return min(period_end(window_start + (days - 1) * TICK, definition.aggregation), last_day)


def _windows(
    definition: ReportDefinition, first_day: date, last_day: date, days: int
) -> list[tuple[date, date]]:
    windows: list[tuple[date, date]] = []
    start = first_day
    while start <= last_day:
        end = _window_end(definition, start, days, last_day)
        windows.append((start, end))
        start = end + TICK
    return windows


def day_cursor(day: date) -> datetime:
    """Midnight UTC at the start of a report day."""
    return datetime(day.year, day.month, day.day, tzinfo=UTC)


async def fetch_report(
    http: HTTPSession,
    context: AccountContext,
    definition: ReportDefinition,
    row_model: type[ReportRow],
    start_date: datetime,
    lookback_window_days: int,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[ReportRow | LogCursor, None]:
    """Fetch report days through today, re-fetching the lookback on the first
    run of each day to pick up late conversions and invalid-traffic credits.

    The cursor is when the last sweep finished. Its day was only partly over
    then, so that day is always fetched again.

    First run of a day (cursor's day before today):

     cursor day - lookback   cursor day                today
    ─────────┼───────────────────┼──────────────────────┼──▶ 1d ticks
             │                   │                      │
    RangeStart [═════════════════╪══════════════════════╪══▶
    RangeEnd ══╪═════════════════╪══════════════════════]
    emitted ───[═════════════════╪══════════════════════]
             │                   │                      └─ partial; fetched
             │                   │                         again next run
             │                   └─ partial when last fetched; final now
             └─ clamped to start_date and Microsoft's retention

    Later runs the same day (cursor's day is today):

                                                   today
    ────────────────────────────────────────────────┼──▶ 1d ticks
    RangeStart ─────────────────────────────────────[══▶
    RangeEnd ═══════════════════════════════════════]
    emitted ────────────────────────────────────────[]

    Both range ends are inclusive whole days. Days are UTC dates, which are
    never later than the report's London day, so `today` is a valid range end.
    Re-fetched rows overwrite earlier ones by key, so emitting a partial day
    is safe: its final numbers arrive on a later run.

    A weekly or monthly report, on any run:

        period start    RangeStart above              today
    ─────────┼───────────────┼──────────────────────────┼──▶ 1d ticks
             │               │                          │
    RangeStart [═════════════╪══════════════════════════╪══▶
    RangeEnd ══╪═════════════╪══════════════════════════]
    emitted ───[═════════════╪══════════════════════════]
             │                                          └─ its period is
             │                                             partial; fetched
             │                                             again next run
             └─ first day of the week or month that holds RangeStart above

    Each period is requested from its first day, so its row always covers
    the whole period so far. Microsoft accepts a range that starts before
    its retention, but not one that ends after today (bruno `Seeding/submit
    range starting past retention`, `Seeding/submit range ending after
    today`).
    """
    assert isinstance(log_cursor, datetime)

    now = utc_now()
    today = now.date()
    cursor_day = log_cursor.date()
    first_day = cursor_day - lookback_window_days * TICK if cursor_day < today else today
    first_day = max(first_day, earliest_day(definition, start_date, today))
    first_day = period_start(first_day, definition.aggregation)

    last_cursor = log_cursor
    for window_start, window_end in _windows(
        definition, first_day, today, INCREMENTAL_WINDOW_DAYS
    ):
        async for row in fetch_report_rows(
            log, http, context, definition, row_model, window_start, window_end
        ):
            yield row

        # Only a sweep long enough to split (catching up after an outage) has
        # windows before today. Checkpoint each one past the cursor, as the
        # start of the next day to fetch.
        if window_end < today and day_cursor(window_end + TICK) > last_cursor:
            last_cursor = day_cursor(window_end + TICK)
            yield last_cursor

    if now > last_cursor:
        yield now


async def backfill_report(
    http: HTTPSession,
    context: AccountContext,
    definition: ReportDefinition,
    row_model: type[ReportRow],
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ReportRow | PageCursor, None]:
    """Fetch one window of about BACKFILL_WINDOW_DAYS report days, starting
    at the page cursor (or the start date) and ending by the cutoff's day.

            page (or start_date)    window end         cutoff
    ───────────────────┼────────────────────┼─────────────┼──▶ 1d ticks
                       │                    │             │
    RangeStart ────────[════════════════════╪═════════════╪══▶
    RangeEnd ══════════╪════════════════════]             │
    emitted ───────────[════════════════════]             │
                       │                    │             └─ backfill's last
                       │                    │                day
                       │                    └─ the next call's page cursor is
                       │                       the day after
                       └─ start_date is clamped to Microsoft's retention

    Both range ends are inclusive whole days. The incremental task owns the
    days after the cutoff's day. A window that ends before the cutoff's day
    yields the next window's first day as an ISO date and returns, so a
    resumed backfill starts at a window boundary. The last window returns
    without a cursor, which ends the backfill.

    A weekly or monthly report:

         period start       window end    last period end   cutoff
    ───────────┼──────────────────┼──────────────┼────────────┼──▶ 1d ticks
               │                  │              │            │
    RangeStart [══════════════════╪══════════════╪════════════╪══▶
    RangeEnd ══╪══════════════════]              │            │
    emitted ───[══════════════════]              │            │
               │                  │              │            └─ its period
               │                  │              │               is not over
               │                  │              └─ backfill's last day
               │                  └─ last day of a period
               └─ first day of the period that holds the page cursor (or
                  start_date)

    Every window is whole periods. When the cutoff's day is the last day of
    a period, that day is the backfill's last day. The incremental task owns
    the period that holds the day after the cutoff's day, from that period's
    first day.
    """
    assert isinstance(cutoff, datetime)

    aggregation = definition.aggregation
    cutoff_day = cutoff.date()
    last_day = (
        cutoff_day
        if period_end(cutoff_day, aggregation) == cutoff_day
        else period_start(cutoff_day, aggregation) - TICK
    )
    # Retention is counted from today, not from the cutoff. A backfill that
    # resumes after a long pause must not request a range that now ends
    # before the retention, because Microsoft rejects that range every time.
    window_start = period_start(
        earliest_day(definition, start_date, utc_now().date()), aggregation
    )
    if isinstance(page, str):
        window_start = max(window_start, date.fromisoformat(page))
    if window_start > last_day:
        return
    window_end = _window_end(definition, window_start, BACKFILL_WINDOW_DAYS, last_day)

    async for row in fetch_report_rows(
        log, http, context, definition, row_model, window_start, window_end
    ):
        yield row

    if window_end < last_day:
        yield (window_end + TICK).isoformat()
