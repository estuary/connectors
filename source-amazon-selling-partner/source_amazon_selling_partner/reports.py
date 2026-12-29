"""
Reads Reports API (2021-06-30) reports: lists them, requests them and waits
for Amazon to finish them, and streams a DONE report's document as rows.
"""

import codecs
import csv
import zlib
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from email.message import Message
from logging import Logger
from tempfile import TemporaryFile
from typing import Any, AsyncGenerator, AsyncIterator

from estuary_cdk.http import Headers, HTTPError
from estuary_cdk.incremental_csv_processor import (
    CSVConfig,
    IncrementalCSVProcessor,
    IncrementalCSVRowProcessor,
)
from pydantic import ValidationError

from .client import Operation, Priority, SPAPIClient
from .models import (
    JAPAN_MARKETPLACE_ID,
    AllOrdersRow,
    CatalogItem,
    CreateReportResponse,
    GetReportsResponse,
    ProcessingStatus,
    Report,
    ReportDocument,
    SalesAndTrafficByDate,
)

# Amazon keeps reports for at most 90 days, order reports for 30.
# getReports' createdSince defaults to 90 days.
REPORT_RETENTION = timedelta(days=90)

# Keeps a createdSince near the retention limit inside it by the time Amazon
# checks it. Whether Amazon rejects an older createdSince is unverified.
RETENTION_MARGIN = timedelta(minutes=10)

# zlib's wbits for a gzip header and trailer around a full-size window.
GZIP_WBITS = 16 + zlib.MAX_WBITS

# Charsets read as a superset that Amazon's documents use: Shift_JIS as
# cp932, Microsoft's extension of it, and ISO-8859-1 as Windows-1252, as the
# web encoding standard does, so bytes 0x80-0x9F are text (a euro sign,
# dashes, curly quotes) rather than control characters. A UTF-8 byte-order
# mark is dropped.
CHARSET_SUPERSETS = {
    "shift_jis": "cp932",
    "iso8859-1": "cp1252",
    "utf-8": "utf-8-sig",
}

# The first encoding tried for a document that names no charset. Amazon's
# sample code expects every document to name one; whether every document does
# is unverified. For flat files, see _undeclared_encodings.
DEFAULT_ENCODING = "utf-8-sig"

# All Listings rows with the wrong width are skipped, up to this many, or
# this share of data rows if larger. More suggests the file, not a few
# rows, is malformed.
MAX_SKIPPED_LISTING_ROWS = 10
MAX_SKIPPED_LISTING_SHARE = 0.01

# How many bytes of a buffered document each chunk replays.
BUFFERED_CHUNK_SIZE = 64 * 1024

# How long a requested report is waited on before the capture fails. The
# restart that follows waits on the same report again if it asks for a
# request that report made (see request_report).
REPORT_TIMEOUT = timedelta(hours=2)

# The waits before the first checks of a requested report's status, and
# between every later one.
FIRST_POLL_DELAYS = (timedelta(seconds=15), timedelta(seconds=30))
POLL_INTERVAL = timedelta(seconds=60)

# Amazon cancels a report that has no data, but also one requested too soon
# after another. A cancelled request waits on a same-request report Amazon
# lists, if any, or is made once more this much later. A second
# cancellation is taken to mean the range has no data.
CANCELLED_RETRY_DELAY = timedelta(minutes=5)

# createReport takes at most this many marketplaceIds
# (CreateReportSpecification.marketplaceIds, maxItems 25).
REPORT_MARKETPLACE_LIMIT = 25

# How far back a request looks for the same request in flight or finished,
# such as one made before a restart.
REUSE_LOOKBACK = timedelta(hours=24)

REUSABLE_STATUSES = (
    ProcessingStatus.IN_QUEUE,
    ProcessingStatus.IN_PROGRESS,
    ProcessingStatus.DONE,
)
TERMINAL_STATUSES = (
    ProcessingStatus.DONE,
    ProcessingStatus.CANCELLED,
    ProcessingStatus.FATAL,
)

# How much of a FATAL report's diagnostic document its error quotes.
DIAGNOSTIC_LIMIT = 2000

# Roles a report type needs beyond the Reports API's own. Amazon refuses
# createReport for such a type, with a 403, to an application or selling
# account without the role.
REPORT_TYPE_ROLES = {
    SalesAndTrafficByDate.REPORT_TYPE: "Brand Analytics",
    CatalogItem.REPORT_TYPE: "Product Listing",
}


def now() -> datetime:
    return datetime.now(tz=UTC)


def to_iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class ReportDocumentMissing(RuntimeError):
    """A DONE report has no document to read."""


class ReportDocumentTruncated(RuntimeError):
    """A compressed report document ended before its compressed data did."""


class ReportEncodingError(RuntimeError):
    """A report document isn't text in the encoding it was read with."""


class ReportColumnsMissing(RuntimeError):
    """A report's header lacks columns the stream reads."""


class ReportTimedOut(RuntimeError):
    """Amazon didn't finish a requested report within REPORT_TIMEOUT."""


class ReportFailed(RuntimeError):
    """Amazon aborted a requested report (FATAL)."""


class ReportMismatch(RuntimeError):
    """Amazon lists a requested report with other arguments than were sent."""


class ReportRoleMissing(RuntimeError):
    """Amazon refused to create a report of a type that needs a role."""


@dataclass(frozen=True)
class ReportRequest:
    """
    A report to request: its type, marketplaces, data time range and report
    options, if any. With `data_end_after`, a report of the same start that
    ends after it and no later than `data_end` also counts as made by this
    request. getReports doesn't list a report's options, so a report counts
    as made by this request whatever options it was requested with.
    """

    report_type: str
    marketplace_ids: tuple[str, ...]
    data_start: datetime
    data_end: datetime
    data_end_after: datetime | None = None
    report_options: dict[str, str] | None = None
    # Override the default reuse lookback, bounded by report retention.
    earliest_created: datetime | None = None

    def body(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "reportType": self.report_type,
            "marketplaceIds": list(self.marketplace_ids),
            "dataStartTime": to_iso(self.data_start),
            "dataEndTime": to_iso(self.data_end),
        }
        if self.report_options:
            body["reportOptions"] = dict(self.report_options)
        return body

    def made(self, report: Report, *, allow_missing: bool = False) -> bool:
        """
        Whether `report`, of this request's type, was requested with this
        request's arguments.
        """
        # That Amazon lists a report's marketplaceIds, dataStartTime and
        # dataEndTime as they were sent (the same instants, to the second) is
        # unverified. Only a report we just created may omit these fields.
        if not (allow_missing and report.marketplaceIds is None) and (
            sorted(report.marketplaceIds or []) != sorted(self.marketplace_ids)
        ):
            return False
        if not (allow_missing and report.dataStartTime is None) and (
            report.dataStartTime != self.data_start
        ):
            return False
        if report.dataEndTime is None:
            return allow_missing
        if self.data_end_after is None:
            return report.dataEndTime == self.data_end
        return self.data_end_after < report.dataEndTime <= self.data_end

    def __str__(self) -> str:
        return (
            f"{self.report_type} from {to_iso(self.data_start)} "
            f"to {to_iso(self.data_end)}"
        )


async def list_reports(
    log: Logger,
    client: SPAPIClient,
    request_params: dict[str, Any],
    priority: Priority,
) -> list[Report]:
    """
    Returns every report matching `request_params`, across all pages, in the
    order Amazon lists them.
    """
    params: dict[str, Any] = {**request_params, "pageSize": Report.PAGE_SIZE}
    reports: list[Report] = []

    while True:
        _, body = await client.get(
            log, Operation.GET_REPORTS, Report.LIST_PATH, params, priority
        )
        page = GetReportsResponse.model_validate_json(
            b"".join([chunk async for chunk in body()])
        )
        reports.extend(page.reports)

        if not page.nextToken:
            return reports

        # Amazon fails a nextToken request that carries any other parameter.
        params = {"nextToken": page.nextToken}


async def fetch_report_document(
    log: Logger,
    client: SPAPIClient,
    report_document_id: str,
    priority: Priority,
) -> ReportDocument:
    _, body = await client.get(
        log,
        Operation.GET_REPORT_DOCUMENT,
        ReportDocument.PATH.format(reportDocumentId=report_document_id),
        {},
        priority,
    )
    return ReportDocument.model_validate_json(b"".join([chunk async for chunk in body()]))


async def get_report(
    log: Logger,
    client: SPAPIClient,
    report_id: str,
    priority: Priority,
) -> Report:
    _, body = await client.get(
        log, Operation.GET_REPORT, Report.PATH.format(reportId=report_id), {}, priority
    )
    return Report.model_validate_json(b"".join([chunk async for chunk in body()]))


async def create_report(
    log: Logger,
    client: SPAPIClient,
    request: ReportRequest,
    priority: Priority,
) -> str:
    """
    Requests a report and returns its id. A report type Amazon limits
    further (see client.REPORT_TYPE_LIMITS) is paced by that limit as well.
    """
    try:
        _, body = await client.post(
            log,
            Operation.CREATE_REPORT,
            Report.LIST_PATH,
            request.body(),
            priority,
            pace=client.report_type_bucket(request.report_type),
        )
    except HTTPError as err:
        role = REPORT_TYPE_ROLES.get(request.report_type)
        if err.code != 403 or role is None:
            raise
        raise ReportRoleMissing(
            f"Amazon refused to create a {request.report_type} report (HTTP 403): "
            f"the application or the selling account lacks the {role} role, which "
            "this report needs. Grant the role, or disable the binding that "
            f"captures this report.\n\n{err.message}"
        ) from err
    response = CreateReportResponse.model_validate_json(
        b"".join([chunk async for chunk in body()])
    )
    log.info(
        "requested report",
        {
            "report_id": response.reportId,
            "report_type": request.report_type,
            "data_start_time": request.data_start,
            "data_end_time": request.data_end,
        },
    )
    return response.reportId


async def _reusable_report(
    log: Logger,
    client: SPAPIClient,
    request: ReportRequest,
    priority: Priority,
    skip: frozenset[str] = frozenset(),
) -> Report | None:
    """
    The newest report of `request` created within its lookback that
    Amazon is processing or has finished, if any, other than those in `skip`.
    """
    current = now()
    earliest = request.earliest_created if request.earliest_created is not None else current - REUSE_LOOKBACK
    earliest = max(earliest, current - REPORT_RETENTION + RETENTION_MARGIN)
    request_params = {
        "reportTypes": request.report_type,
        "processingStatuses": ",".join(REUSABLE_STATUSES),
        Report.SINCE_PARAM: to_iso(earliest),
    }
    reports = await list_reports(log, client, request_params, priority)
    return max(
        # With data_end_after, the reused report's end becomes the cursor. One
        # ending after it was created has a widened echo and holds rows only
        # up to its creation, so reusing it would move the cursor too far.
        # Amazon is asked for whole seconds, so it can list a report from
        # earlier in the first one.
        (r for r in reports if request.made(r) and r.reportId not in skip
         and r.createdTime >= earliest
         and (request.data_end_after is None or r.dataEndTime is None
              or r.dataEndTime <= r.createdTime)),
        key=lambda r: (r.createdTime, r.reportId),
        default=None,
    )


async def _wait_for(
    log: Logger,
    client: SPAPIClient,
    report_id: str,
    request: ReportRequest,
    priority: Priority,
    *,
    created: bool = False,
) -> Report:
    """Returns the report once its status is terminal."""
    started = client.clock()
    delays = iter(FIRST_POLL_DELAYS)
    warned_missing = False
    warned_range = False
    while True:
        await client.sleep(next(delays, POLL_INTERVAL).total_seconds())
        report = await get_report(log, client, report_id, priority)
        matches = request.made(report, allow_missing=created)
        if created and not matches:
            if _covers_request(report, request):
                matches = True
                if not warned_range:
                    log.warning(
                        "created report echoes a wider date range than requested",
                        {
                            "report_id": report_id,
                            "requested_start": request.data_start,
                            "requested_end": request.data_end,
                            "echoed_start": report.dataStartTime,
                            "echoed_end": report.dataEndTime,
                        },
                    )
                    warned_range = True
        if report.reportType != request.report_type or not matches:
            raise ReportMismatch(
                f"Amazon lists report {report_id} as {report.reportType} "
                f"{report.marketplaceIds} {report.dataStartTime}..{report.dataEndTime}, "
                f"not the requested {request} for {list(request.marketplace_ids)}; "
                "reuse after a restart can't find it."
            )
        if created and not warned_missing:
            missing = [
                name for name in ("marketplaceIds", "dataStartTime", "dataEndTime")
                if getattr(report, name) is None
            ]
            if missing:
                log.warning(
                    "created report omits request fields; trusting its reportId",
                    {"report_id": report_id, "missing_fields": missing},
                )
                warned_missing = True
        if report.processingStatus in TERMINAL_STATUSES:
            if created:
                report = _fill_from_request(report, request, widened=warned_range)
            return report
        if client.clock() - started >= REPORT_TIMEOUT.total_seconds():
            raise ReportTimedOut(
                f"Amazon has not finished report {report_id} ({request}) after "
                f"{REPORT_TIMEOUT}; it is {report.processingStatus}. A restart "
                "whose request this report made waits on it again."
            )


def _covers_request(report: Report, request: ReportRequest) -> bool:
    """
    Whether a report we just created spans at least the requested range for
    the requested type and marketplaces. A field it leaves out counts as a match.
    """
    return (
        report.reportType == request.report_type
        and (report.marketplaceIds is None or sorted(report.marketplaceIds) == sorted(request.marketplace_ids))
        and (report.dataStartTime is None or report.dataStartTime <= request.data_start)
        and (report.dataEndTime is None or report.dataEndTime >= request.data_end)
    )


def _fill_from_request(report: Report, request: ReportRequest, widened: bool) -> Report:
    """
    A report we just created, with the request's values in the fields it
    leaves out, and with the requested range when it echoed a wider one.
    """
    report = report.model_copy(update={
        name: value
        for name, value in (
            ("marketplaceIds", list(request.marketplace_ids)),
            ("dataStartTime", request.data_start),
            ("dataEndTime", request.data_end),
        )
        if getattr(report, name) is None
    })
    if widened:
        # Keep cursors at the requested end, not a wider echo.
        report = report.model_copy(update={
            "dataStartTime": request.data_start,
            "dataEndTime": request.data_end,
        })
    return report


async def _fatal_error(
    log: Logger,
    client: SPAPIClient,
    report: Report,
    request: ReportRequest,
    priority: Priority,
) -> ReportFailed:
    """The error for a FATAL report, quoting its diagnostic document if any."""
    message = f"Amazon aborted report {report.reportId} ({request}) with status FATAL."
    if not report.reportDocumentId:
        return ReportFailed(f"{message} It gives no diagnostic document.")

    # The diagnostic is context only, so failing to read it doesn't hide the
    # FATAL.
    try:
        document, headers, stream = await _download_document(
            log, client, report.reportDocumentId, priority
        )
        content = b"".join([chunk async for chunk in stream])
        encoding = charset_encoding(headers.get("Content-Type")) or DEFAULT_ENCODING
    except (HTTPError, LookupError, ReportDocumentTruncated, ValidationError, zlib.error) as err:
        return ReportFailed(
            f"{message} Its diagnostic document {report.reportDocumentId} could "
            f"not be read: {err}"
        )
    text = content.decode(encoding, errors="replace")[:DIAGNOSTIC_LIMIT]
    return ReportFailed(
        f"{message} Its diagnostic document {document.reportDocumentId} reads:\n{text}"
    )


async def reuse_matching_report(
    log: Logger,
    client: SPAPIClient,
    request: ReportRequest,
    priority: Priority,
    skip: frozenset[str] = frozenset(),
) -> Report | None:
    """Returns a matching terminal report, or None; an aborted report fails."""
    report = await _reusable_report(log, client, request, priority, skip)
    if report is not None and report.processingStatus != ProcessingStatus.DONE:
        log.info(
            "waiting on a report requested earlier",
            {"report_id": report.reportId, "report_type": request.report_type},
        )
        report = await _wait_for(log, client, report.reportId, request, priority)
    if report is not None and report.processingStatus == ProcessingStatus.FATAL:
        raise await _fatal_error(log, client, report, request, priority)
    return report


async def finish_report(
    log: Logger,
    client: SPAPIClient,
    report: Report,
    priority: Priority,
) -> Report:
    """
    Returns a listed report once it is DONE or CANCELLED, waiting on it if
    Amazon is still making it. An aborted report fails.
    """
    # Stands in for the request that made the report, which isn't known.
    request = ReportRequest(
        report.reportType,
        tuple(report.marketplaceIds or ()),
        report.dataStartTime or report.createdTime,
        report.dataEndTime or report.createdTime,
    )
    if report.processingStatus not in TERMINAL_STATUSES:
        # As if we had just created it, so that a field it leaves out isn't a mismatch.
        report = await _wait_for(log, client, report.reportId, request, priority, created=True)
    if report.processingStatus == ProcessingStatus.FATAL:
        raise await _fatal_error(log, client, report, request, priority)
    return report


async def request_report(
    log: Logger,
    client: SPAPIClient,
    request: ReportRequest,
    priority: Priority,
) -> Report | None:
    """
    Runs `request` to a terminal status and returns its DONE report, or None
    if Amazon cancels a report of its whole range twice, which is taken to
    mean the range has no data and is logged as a warning.

    A report this request made (see ReportRequest.made) that Amazon is
    processing or has finished within its lookback (REUSE_LOOKBACK by default)
    is used instead of
    requesting another, so a request made again, as after a restart, waits
    on or reads the report requested before.
    A cancelled or aborted report is never reused, even while Amazon still
    lists it as processing or finished. A report not finished
    within REPORT_TIMEOUT, or aborted, fails rather than being skipped.
    """
    cancelled: list[str] = []
    created_ids: set[str] = set()
    seen_cancelled: set[str] = set()
    retry_after_cancel = False
    report = await reuse_matching_report(log, client, request, priority)
    while report is None or report.processingStatus == ProcessingStatus.CANCELLED:
        if report is not None:
            # A reused report that ends before the request does covers only
            # part of its range, so its cancellation doesn't count.
            if report.reportId in created_ids or report.dataEndTime == request.data_end:
                cancelled.append(report.reportId)
            seen_cancelled.add(report.reportId)
            retry_after_cancel = True
            # Look for a reusable report again: Amazon may have cancelled this
            # one as too soon because a report of the same request was in flight.
            report = await reuse_matching_report(
                log, client, request, priority, frozenset(seen_cancelled)
            )
            continue
        if len(cancelled) >= 2:
            log.warning(
                "Amazon cancelled the report twice, so its range is taken to have no data",
                {
                    "report_type": request.report_type,
                    "data_start_time": request.data_start,
                    "data_end_time": request.data_end,
                    "report_ids": cancelled,
                },
            )
            return None
        if retry_after_cancel:
            await client.sleep(CANCELLED_RETRY_DELAY.total_seconds())
        report_id = await create_report(log, client, request, priority)
        created_ids.add(report_id)
        # Only a report requested before may end short of the request.
        exact = replace(request, data_end_after=None)
        report = await _wait_for(log, client, report_id, exact, priority, created=True)

    if report.processingStatus == ProcessingStatus.FATAL:
        raise await _fatal_error(log, client, report, request, priority)

    return report


def charset_encoding(content_type: str | None) -> str | None:
    """
    The text encoding named by a Content-Type's charset, or None if it names
    none. See CHARSET_SUPERSETS for the charsets read as a superset. A
    charset Python doesn't know fails rather than being guessed at.
    """
    if not content_type:
        return None
    message = Message()
    message["content-type"] = content_type
    charset = message.get_param("charset")
    if not isinstance(charset, str) or not charset:
        return None

    # Python 3.12 does not recognize this common CP932 alias.
    if charset.lower().replace("_", "-") == "windows-31j":
        return "cp932"
    try:
        name = codecs.lookup(charset).name
    except LookupError as err:
        raise LookupError(f"report document has unknown charset {charset!r}") from err

    return CHARSET_SUPERSETS.get(name, name)


async def gunzip(stream: AsyncIterator[bytes]) -> AsyncGenerator[bytes, None]:
    """
    Decompresses a gzip stream as gunzip does, reading every member of a
    file made of several. A stream that ends partway through a member fails
    rather than reading as a shorter document.
    """
    decompressor = zlib.decompressobj(wbits=GZIP_WBITS)
    async for chunk in stream:
        while chunk:
            if decompressor.eof:
                decompressor = zlib.decompressobj(wbits=GZIP_WBITS)
            data = decompressor.decompress(chunk)
            if data:
                yield data
            chunk = decompressor.unused_data if decompressor.eof else b""

    if not decompressor.eof:
        raise ReportDocumentTruncated(
            "the report document's gzip stream ended before its end marker"
        )


async def _download_document(
    log: Logger,
    client: SPAPIClient,
    report_document_id: str,
    priority: Priority,
) -> tuple[ReportDocument, Headers, AsyncGenerator[bytes, None]]:
    """Starts downloading a report document, returning its decompressed bytes as a stream."""
    # The URL expires five minutes after it is issued, so it's requested
    # immediately before every download and never kept.
    document = await fetch_report_document(log, client, report_document_id, priority)
    headers, body = await client.download(
        log, document.url, f"report document {document.reportDocumentId}"
    )
    stream: AsyncGenerator[bytes, None] = body()
    if document.compressionAlgorithm == "GZIP":
        stream = gunzip(stream)
    return document, headers, stream


def _done_document_id(report: Report) -> str:
    """The document id of a DONE report. Any other report fails."""
    if report.processingStatus != ProcessingStatus.DONE:
        raise ValueError(f"report {report.reportId} is {report.processingStatus}, not DONE")
    if not report.reportDocumentId:
        raise ReportDocumentMissing(
            f"Amazon lists report {report.reportId} ({report.reportType}) as DONE "
            "but gives no reportDocumentId to read it from."
        )
    return report.reportDocumentId


async def _undeclared_encodings(
    log: Logger, client: SPAPIClient, report: Report
) -> tuple[str, ...]:
    """The encodings to try, in order, for a flat file that names no charset."""
    # cp1252 accepts much Japanese text and garbles it, so cp932 goes first
    # wherever a report may be Japan's. One that names no marketplace may be from
    # any the account sells in, configured or not. So may an all_orders report's
    # rows, since the marketplaces it names are only the ones requested.
    marketplaces = report.marketplaceIds
    if not marketplaces or report.reportType == AllOrdersRow.REPORT_TYPE:
        marketplaces = await client.participating_marketplaces(log)
    japanese = JAPAN_MARKETPLACE_ID in marketplaces
    return (DEFAULT_ENCODING, "cp932", "cp1252") if japanese else (DEFAULT_ENCODING, "cp1252")


@asynccontextmanager
async def _detect_encoding(
    stream: AsyncIterator[bytes], encodings: tuple[str, ...]
) -> AsyncGenerator[tuple[str, AsyncGenerator[bytes, None]], None]:
    """Buffers a document on disk and gives the first of `encodings` it is valid in, with its bytes."""
    # Validate before yielding rows so a late decode failure cannot replay rows.
    decoders = {name: codecs.getincrementaldecoder(name)() for name in encodings}
    with TemporaryFile() as buffered:
        async for chunk in stream:
            buffered.write(chunk)
            for name, decoder in list(decoders.items()):
                try:
                    decoder.decode(chunk)
                except UnicodeDecodeError:
                    del decoders[name]
        for name, decoder in list(decoders.items()):
            try:
                decoder.decode(b"", final=True)
            except UnicodeDecodeError:
                del decoders[name]
        # latin-1 decodes any byte, so it is the last resort when none fits.
        encoding = next(iter(decoders), "latin-1")
        buffered.seek(0)
        # A UTF-8 file with a bad byte falls back too. Its byte order mark would
        # become part of the first column's name.
        if encoding != DEFAULT_ENCODING and buffered.read(len(codecs.BOM_UTF8)) != codecs.BOM_UTF8:
            buffered.seek(0)

        async def chunks() -> AsyncGenerator[bytes, None]:
            while chunk := buffered.read(BUFFERED_CHUNK_SIZE):
                yield chunk

        yield encoding, chunks()


async def read_report(
    log: Logger,
    client: SPAPIClient,
    report: Report,
    priority: Priority,
    empty_is_routine: bool = False,
    required_columns: tuple[str, ...] = (),
) -> AsyncGenerator[tuple[ReportDocument, dict[str, str]], None]:
    """
    Yields each data row of a DONE report's flat-file document, in file
    order, as its column values exactly as the file holds them, alongside the
    document's metadata. The document is never held whole in memory.

    The document is decoded with the charset its Content-Type names, and
    fails if it isn't text in that encoding. One that names none is read in
    the first encoding that fits (see _undeclared_encodings), with a warning
    if that isn't UTF-8: failing would stop the capture at the same report on
    every restart. A report without a document, or a document that can't be
    fetched or ends early, fails rather than reading as empty or short. A
    document with no data rows is logged, as a warning unless
    `empty_is_routine`. All Listings rows with a different width are skipped,
    up to MAX_SKIPPED_LISTING_ROWS or MAX_SKIPPED_LISTING_SHARE of data rows.
    """
    document, headers, stream = await _download_document(
        log, client, _done_document_id(report), priority
    )
    log_fields = {
        "report_id": report.reportId,
        "report_document_id": document.reportDocumentId,
        "report_type": report.reportType,
        "content_type": headers.get("Content-Type"),
    }
    async with AsyncExitStack() as stack:
        encoding = charset_encoding(headers.get("Content-Type"))
        is_listing = report.reportType == CatalogItem.REPORT_TYPE
        if encoding is None:
            encoding, stream = await stack.enter_async_context(
                _detect_encoding(stream, await _undeclared_encodings(log, client, report))
            )
            if encoding != DEFAULT_ENCODING:
                log.warning(
                    "report document names no charset and isn't UTF-8, so its encoding is a guess",
                    {**log_fields, "encoding": encoding},
                )
        skipped = 0

        # Flat files are tab-separated without quoting: a quote is an ordinary
        # character, and fields never hold tabs or line breaks.
        config = CSVConfig(
            delimiter="\t", quoting=csv.QUOTE_NONE, lineterminator="\n", encoding=encoding
        )

        async def rows() -> AsyncGenerator[dict[str, str], None]:
            nonlocal skipped
            if not required_columns and not is_listing:
                async for row in IncrementalCSVProcessor(stream, config=config):
                    yield row
                return
            processor = IncrementalCSVRowProcessor(stream, config=config)
            columns = await anext(processor, [])
            if not set(required_columns).issubset(columns):
                raise ReportColumnsMissing(
                    f"Report {report.reportId} ({report.reportType}) is missing required "
                    f"column(s) {required_columns}; columns seen: {columns}. "
                    "The report may have cached localized headers despite the requested en_US locale."
                )
            async for cells in processor:
                if len(cells) != len(columns):
                    if is_listing:
                        skipped += 1
                        continue
                    raise RuntimeError(
                        f"Report {report.reportId} row has {len(cells)} columns; "
                        f"expected {len(columns)}"
                    )
                yield dict(zip(columns, cells, strict=True))

        count = 0
        try:
            async for row in rows():
                count += 1
                yield document, row
        except UnicodeDecodeError as err:
            raise _encoding_error(
                report, document.reportDocumentId, encoding, headers.get("Content-Type"), err
            ) from err

        if is_listing:
            _check_listing_skips(report, skipped, count)
        if skipped:
            log.warning(
                "read All Listings report with skipped rows",
                {**log_fields, "rows_skipped": skipped, "encoding": encoding},
            )
        elif count == 0 and empty_is_routine:
            log.debug("report document has no data rows", log_fields)
        elif count == 0:
            log.warning("report document has no data rows", log_fields)
        else:
            log.info("read report document", {**log_fields, "rows": count, "encoding": encoding})


def _check_listing_skips(report: Report, skipped: int, count: int) -> None:
    """Fails an All Listings read that skipped every row, or more than the limit."""
    if skipped and count == 0:
        raise RuntimeError(
            f"Report {report.reportId} ({report.reportType}) has no row matching "
            f"its header's width; {skipped} row(s) skipped."
        )
    if skipped > max(
        MAX_SKIPPED_LISTING_ROWS, MAX_SKIPPED_LISTING_SHARE * (count + skipped)
    ):
        raise RuntimeError(
            f"Report {report.reportId} ({report.reportType}) has {skipped} of "
            f"{count + skipped} row(s) not matching its header's width, over the "
            f"limit of {MAX_SKIPPED_LISTING_ROWS} or {MAX_SKIPPED_LISTING_SHARE:.0%}."
        )


def _encoding_error(
    report: Report,
    document_id: str,
    encoding: str,
    content_type: str | None,
    err: UnicodeDecodeError,
) -> ReportEncodingError:
    return ReportEncodingError(
        f"report document {document_id} of report {report.reportId} "
        f"({report.reportType}) isn't {encoding} text. Its Content-Type is "
        f"{content_type!r}. {err}"
    )


async def _as_utf8(
    stream: AsyncIterator[bytes],
    encoding: str,
    report: Report,
    document_id: str,
    content_type: str | None,
) -> AsyncGenerator[bytes, None]:
    """Re-encodes a stream of `encoding` text as UTF-8. Bytes that aren't `encoding` text fail."""
    decoder = codecs.getincrementaldecoder(encoding)()
    try:
        async for chunk in stream:
            yield decoder.decode(chunk).encode()
        yield decoder.decode(b"", final=True).encode()
    except UnicodeDecodeError as err:
        raise _encoding_error(report, document_id, encoding, content_type, err) from err


async def read_json_report(
    log: Logger,
    client: SPAPIClient,
    report: Report,
    priority: Priority,
) -> AsyncGenerator[bytes, None]:
    """
    Starts reading a DONE report's JSON document, returning it as a stream
    of UTF-8 bytes. How much of the document is held at once is up to the
    caller.

    The document is decoded with the charset its Content-Type names, or as
    UTF-8 if it names none. A report without a document, or a document that
    can't be fetched, ends early or isn't text in that encoding, fails.
    """
    document, headers, stream = await _download_document(
        log, client, _done_document_id(report), priority
    )
    content_type = headers.get("Content-Type")
    encoding = charset_encoding(content_type) or DEFAULT_ENCODING
    return _as_utf8(stream, encoding, report, document.reportDocumentId, content_type)


@dataclass
class RecentReports:
    """
    The reports this process has read in full, so a re-listing of the same
    time doesn't download them again. Not persisted: after a restart, every
    report a listing returns is read again, which is harmless because rows
    are keyed by report and row number.
    """

    created: dict[str, datetime] = field(default_factory=dict)

    def __contains__(self, report: Report) -> bool:
        return report.reportId in self.created

    def add(self, report: Report) -> None:
        self.created[report.reportId] = report.createdTime

    def forget_before(self, instant: datetime) -> None:
        """Forgets reports created before `instant`, which are not listed again."""
        self.created = {k: v for k, v in self.created.items() if v >= instant}
