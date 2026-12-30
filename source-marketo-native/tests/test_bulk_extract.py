"""Tests for how the connector runs export jobs and reads their files, which
back the activity bindings.

No request for these bindings has been sent to Marketo. The job responses and
the file's first two rows are the examples in Adobe's documentation, some with
another status or export id, and a local server answers with them.
"""

import asyncio
import json
import logging
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta

import pytest
from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPMixin
from pydantic import JsonValue, ValidationError
from source_marketo_native.api.bulk_extract import (
    backfill_activities,
    fetch_activities,
)
from source_marketo_native.api.client import IDENTITY_TOKEN_PATH
from source_marketo_native.models import ActivityRow, ExportRow

from .harness import (
    HeldBody,
    ReceivedRequest,
    Reply,
    connector_session,
    fake_marketo,
    token,
)

LOG = logging.getLogger(__name__)

ACTIVITY_TYPE_ID = 104
INTERVAL = timedelta(hours=6)
ACTIVITIES_EXPORT_PATH = "/bulk/v1/activities/export"
EXPORT_ID = "ce45a7a1-f19d-4ce2-882c-a3c795940a7d"
# How long a test watches for a request that shouldn't be sent. A request to
# the local server arrives within a few milliseconds.
QUIET_SECONDS = 0.2

Document = dict[str, JsonValue]

# Adobe's example shows no line endings, so the newlines here are a guess.
HEADER = "marketoGUID,leadId,activityDate,activityTypeId,campaignId,primaryAttributeValueId,primaryAttributeValue,attributes\n"
ROW_1 = '783957693,5414087,2022-02-13T14:06:20Z,104,8497,1670,MembershipTest1,"{""Reason"":""Changed by Smart Campaign MembershipTestCampaignStepChoice.MembershipTestCampaignStepChoiceSetUp action Change Data Value"",""Program Member ID"":3240303,""Acquired By"":true,""Old Status"":""Not in Program"",""New Status ID"":21,""Success"":false,""New Status"":""On List"",""Old Status ID"":20}"\n'
ROW_2 = '783958220,5414094,2022-02-13T14:08:50Z,104,17240,3569,SuccessWebCPS,"{""Program Member ID"":3240305,""Acquired By"":false,""Old Status"":""Not in Program"",""New Status ID"":6,""Success"":true,""New Status"":""Attended"",""Old Status ID"":1}"\n'
# Adobe says a field with no data is written as `null` and shows no such row.
ROW_WITHOUT_DATA = "783958306,5414094,2022-02-13T14:09:16Z,104,null,null,null,null\n"

ACTIVITY_1: Document = {
    "marketoGUID": "783957693",
    "leadId": 5414087,
    "activityDate": "2022-02-13T14:06:20Z",
    "activityTypeId": 104,
    "campaignId": 8497,
    "primaryAttributeValueId": 1670,
    "primaryAttributeValue": "MembershipTest1",
    "attributes": {
        "Reason": "Changed by Smart Campaign MembershipTestCampaignStepChoice.MembershipTestCampaignStepChoiceSetUp action Change Data Value",
        "Program Member ID": 3240303,
        "Acquired By": True,
        "Old Status": "Not in Program",
        "New Status ID": 21,
        "Success": False,
        "New Status": "On List",
        "Old Status ID": 20,
    },
}
ACTIVITY_2: Document = {
    "marketoGUID": "783958220",
    "leadId": 5414094,
    "activityDate": "2022-02-13T14:08:50Z",
    "activityTypeId": 104,
    "campaignId": 17240,
    "primaryAttributeValueId": 3569,
    "primaryAttributeValue": "SuccessWebCPS",
    "attributes": {
        "Program Member ID": 3240305,
        "Acquired By": False,
        "Old Status": "Not in Program",
        "New Status ID": 6,
        "Success": True,
        "New Status": "Attended",
        "Old Status ID": 1,
    },
}
ACTIVITY_WITHOUT_DATA: Document = {
    "marketoGUID": "783958306",
    "leadId": 5414094,
    "activityDate": "2022-02-13T14:09:16Z",
    "activityTypeId": 104,
    "campaignId": None,
    "primaryAttributeValueId": None,
    "primaryAttributeValue": None,
    "attributes": None,
}

# `backfill_leads` or `backfill_activities` with its own leading arguments
# bound, which leaves the arguments the two share.
Backfill = Callable[
    [
        HTTPMixin,
        str,
        asyncio.Semaphore,
        asyncio.Event,
        datetime,
        logging.Logger,
        PageCursor,
        LogCursor,
    ],
    AsyncGenerator[ExportRow | PageCursor, None],
]


def job(status: str, export_id: str = EXPORT_ID, **fields: JsonValue) -> Reply:
    """Adobe's example of a job response, with another status."""
    body = {
        "requestId": "e42b#14272d07d78",
        "success": True,
        "result": [
            {
                "exportId": export_id,
                "status": status,
                "createdAt": "2017-01-21T11:47:30-08:00",
                "queuedAt": "2017-01-21T11:48:30-08:00",
                "format": "CSV",
                **fields,
            }
        ],
    }
    return 200, body


def completed(number_of_records: int, export_id: str = EXPORT_ID) -> Reply:
    return job(
        "Completed",
        export_id,
        startedAt="2017-01-21T11:51:30-08:00",
        finishedAt="2017-01-21T12:59:30-08:00",
        numberOfRecords=number_of_records,
        fileSize=12342,
        fileChecksum="sha256:c16514c7e80fcac5ea055dacae9617fc3c29aff5365e3743071313ce0ed2a815",
    )


def csv_file(*lines: str) -> Reply:
    return 200, "".join(lines).encode()


def job_script(
    statuses: list[Reply],
    file: Reply,
    export_path: str = ACTIVITIES_EXPORT_PATH,
    export_id: str = EXPORT_ID,
) -> dict[str, list[Reply]]:
    """What Marketo answers over one export job's life, by path."""
    return {
        IDENTITY_TOKEN_PATH: [token(1)],
        f"{export_path}/create.json": [job("Created", export_id)],
        f"{export_path}/{export_id}/enqueue.json": [job("Queued", export_id)],
        f"{export_path}/{export_id}/status.json": statuses,
        f"{export_path}/{export_id}/file.json": [file],
    }


def poll(
    http: HTTPMixin,
    base_url: str,
    cursor: datetime,
    export_slots: asyncio.Semaphore | None = None,
    stopping: asyncio.Event | None = None,
) -> AsyncGenerator[ActivityRow | LogCursor, None]:
    return fetch_activities(
        http,
        base_url,
        export_slots or asyncio.Semaphore(2),
        stopping or asyncio.Event(),
        INTERVAL,
        ACTIVITY_TYPE_ID,
        LOG,
        cursor,
    )


def backfill_one_activity_type(
    http: HTTPMixin,
    base_url: str,
    export_slots: asyncio.Semaphore,
    stopping: asyncio.Event,
    start_date: datetime,
    log: logging.Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ActivityRow | PageCursor, None]:
    return backfill_activities(
        http,
        base_url,
        export_slots,
        stopping,
        start_date,
        ACTIVITY_TYPE_ID,
        log,
        page,
        cutoff,
    )


def _now() -> datetime:
    return datetime.now(tz=UTC).replace(microsecond=0)


def _rfc3339(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _requests(
    received: list[ReceivedRequest], path_ending: str
) -> list[ReceivedRequest]:
    return [r for r in received if r.path.endswith(path_ending)]


def _export_requests(received: list[ReceivedRequest]) -> list[ReceivedRequest]:
    return [r for r in received if r.path != IDENTITY_TOKEN_PATH]


def _filter(create_request: ReceivedRequest) -> dict[str, JsonValue]:
    assert create_request.json_body is not None
    request_filter = create_request.json_body["filter"]
    assert isinstance(request_filter, dict)
    return request_filter


def _documents(yielded: list[ActivityRow | LogCursor]) -> list[Document]:
    """The rows in `yielded` as the CDK writes them to a collection
    (estuary_cdk/capture/task.py)."""
    documents: list[Document] = []
    for item in yielded:
        if isinstance(item, ActivityRow):
            dumped = item.model_dump_json(by_alias=True, exclude_unset=True)
            documents.append(json.loads(dumped))
    return documents


@pytest.mark.asyncio
async def test_a_poll_exports_the_range_since_the_cursor_and_yields_its_rows_then_the_ranges_end(
    waits: list[float],
):
    # The range since this cursor is four hours long. That's more than half the
    # interval and less than all of it.
    cursor = _now() - timedelta(hours=5)
    script = job_script(
        [completed(3)], csv_file(HEADER, ROW_1, ROW_2, ROW_WITHOUT_DATA)
    )
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        yielded = [item async for item in poll(connector, base_url, cursor)]
    polled_at = datetime.now(tz=UTC)

    assert _documents(yielded) == [ACTIVITY_1, ACTIVITY_2, ACTIVITY_WITHOUT_DATA]
    assert len(yielded) == 4
    end = yielded[-1]
    assert isinstance(end, datetime)
    assert abs(polled_at - timedelta(hours=1) - end) < timedelta(seconds=5)

    requests = _export_requests(received)
    assert [r.path for r in requests] == [
        f"{ACTIVITIES_EXPORT_PATH}/create.json",
        f"{ACTIVITIES_EXPORT_PATH}/{EXPORT_ID}/enqueue.json",
        f"{ACTIVITIES_EXPORT_PATH}/{EXPORT_ID}/status.json",
        f"{ACTIVITIES_EXPORT_PATH}/{EXPORT_ID}/file.json",
    ]
    assert requests[0].json_body == {
        "format": "CSV",
        "fields": [
            "marketoGUID",
            "leadId",
            "activityDate",
            "activityTypeId",
            "campaignId",
            "primaryAttributeValueId",
            "primaryAttributeValue",
            "attributes",
        ],
        "filter": {
            "createdAt": {"startAt": _rfc3339(cursor), "endAt": _rfc3339(end)},
            "activityTypeIds": [ACTIVITY_TYPE_ID],
        },
    }


@pytest.mark.asyncio
async def test_a_row_whose_lead_id_is_not_a_number_fails_the_poll(waits: list[float]):
    cursor = _now() - timedelta(hours=5)
    row = "783957693,abc,2022-02-13T14:06:20Z,104,8497,1670,MembershipTest1,null\n"
    script = job_script([completed(1)], csv_file(HEADER, row))
    async with (
        fake_marketo(script) as (base_url, _),
        connector_session(base_url) as connector,
    ):
        with pytest.raises(ValidationError, match="leadId"):
            [item async for item in poll(connector, base_url, cursor)]


@pytest.mark.asyncio
async def test_a_poll_sends_nothing_while_its_range_is_shorter_than_half_the_interval(
    waits: list[float],
):
    # The range since this cursor is half an hour long, and half the interval
    # is three hours.
    cursor = _now() - timedelta(minutes=90)
    script = job_script([completed(1)], csv_file(HEADER, ROW_1))
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        yielded = [item async for item in poll(connector, base_url, cursor)]

    assert yielded == []
    assert received == []


@pytest.mark.asyncio
async def test_a_poll_never_exports_more_than_30_days(waits: list[float]):
    cursor = _now() - timedelta(days=90)
    end = cursor + timedelta(days=30)
    script = job_script([completed(0)], csv_file(HEADER))
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        yielded = [item async for item in poll(connector, base_url, cursor)]

    assert yielded == [end]
    create = _requests(received, "/create.json")[0]
    assert _filter(create)["createdAt"] == {
        "startAt": _rfc3339(cursor),
        "endAt": _rfc3339(end),
    }
    # The job has no records, so its file is never requested.
    assert _requests(received, "/file.json") == []


@pytest.mark.asyncio
async def test_a_jobs_status_is_first_requested_after_a_minute_and_then_at_most_every_five(
    waits: list[float],
):
    cursor = _now() - timedelta(hours=5)
    statuses = [job("Queued"), job("Processing"), job("Processing"), completed(0)]
    script = job_script(statuses, csv_file(HEADER))
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        [item async for item in poll(connector, base_url, cursor)]

    # Four status requests with a wait before each. The fourth wait would be
    # 480 seconds if nothing held it at five minutes.
    assert len(_requests(received, "/status.json")) == 4
    assert waits == [60.0, 120.0, 240.0, 300.0]


@pytest.mark.asyncio
async def test_a_failed_job_fails_the_poll_with_marketos_message(waits: list[float]):
    cursor = _now() - timedelta(hours=5)
    # Adobe's docs show no failed job, so this message is made up.
    failed_job = job("Failed", errorMsg="Export failed for an unknown reason")
    script = job_script([failed_job], csv_file(HEADER, ROW_1))
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        with pytest.raises(RuntimeError, match="Export failed for an unknown reason"):
            [item async for item in poll(connector, base_url, cursor)]

    assert _requests(received, "/file.json") == []


@pytest.mark.asyncio
async def test_a_poll_sends_nothing_until_it_gets_an_export_slot(waits: list[float]):
    cursor = _now() - timedelta(hours=5)
    script = job_script([completed(0)], csv_file(HEADER))
    export_slots = asyncio.Semaphore(2)
    await export_slots.acquire()
    await export_slots.acquire()
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):

        async def run_poll() -> list[ActivityRow | LogCursor]:
            activities = poll(connector, base_url, cursor, export_slots)
            return [item async for item in activities]

        waiting_poll = asyncio.create_task(run_poll())
        await asyncio.wait([waiting_poll], timeout=QUIET_SECONDS)
        requests_sent_without_a_slot = len(received)

        export_slots.release()
        yielded = await waiting_poll

    assert requests_sent_without_a_slot == 0
    assert len(_requests(received, "/create.json")) == 1
    assert len(yielded) == 1


@pytest.mark.asyncio
async def test_a_poll_that_gets_its_slot_while_the_task_is_stopping_sends_nothing(
    waits: list[float],
):
    # This range is long enough to export, so only the stop keeps the poll from
    # exporting it.
    cursor = _now() - timedelta(hours=5)
    stopping = asyncio.Event()
    stopping.set()
    script = job_script([completed(1)], csv_file(HEADER, ROW_1))
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        activities = poll(connector, base_url, cursor, stopping=stopping)
        yielded = [item async for item in activities]

    assert yielded == []
    assert received == []


async def check_a_stopping_backfill_sends_nothing_and_yields_its_ranges_start(
    backfill: Backfill,
    export_path: str,
    other_replies: dict[str, list[Reply]] | None = None,
) -> None:
    """`other_replies` holds Marketo's replies on paths outside the export's
    own, such as Describe Lead's."""
    cutoff = datetime(2024, 5, 1, 12, tzinfo=UTC)
    start_date = cutoff - timedelta(days=40)
    stopping = asyncio.Event()
    stopping.set()
    script = job_script([completed(0)], csv_file(HEADER), export_path)
    script.update(other_replies or {})
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        pages = backfill(
            connector,
            base_url,
            asyncio.Semaphore(2),
            stopping,
            start_date,
            LOG,
            None,
            cutoff,
        )
        yielded = [item async for item in pages]

    # A backfill that yields no page cursor is marked complete.
    assert yielded == [start_date.isoformat()]
    assert received == []


@pytest.mark.asyncio
async def test_a_stopping_activity_backfill_sends_nothing_and_yields_its_ranges_start(
    waits: list[float],
):
    await check_a_stopping_backfill_sends_nothing_and_yields_its_ranges_start(
        backfill_one_activity_type, ACTIVITIES_EXPORT_PATH
    )


async def check_a_backfill_exports_30_days_at_a_time_up_to_the_cutoff(
    backfill: Backfill,
    export_path: str,
    range_filter: str,
    one_row_file: Reply,
    other_replies: dict[str, list[Reply]] | None = None,
) -> list[dict[str, JsonValue]]:
    """Returns the filter of each job the backfill created. Every job's file
    is `one_row_file`. `other_replies` holds Marketo's replies on paths outside
    the export's own, such as Describe Lead's."""
    cutoff = datetime(2024, 5, 1, 12, tzinfo=UTC)
    start_date = cutoff - timedelta(days=40)
    first_end = start_date + timedelta(days=30)
    script = job_script([completed(1)], one_row_file, export_path)
    script.update(other_replies or {})
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        export_slots = asyncio.Semaphore(2)
        stopping = asyncio.Event()
        first_pages = backfill(
            connector, base_url, export_slots, stopping, start_date, LOG, None, cutoff
        )
        first = [item async for item in first_pages]
        second_pages = backfill(
            connector,
            base_url,
            export_slots,
            stopping,
            start_date,
            LOG,
            first_end.isoformat(),
            cutoff,
        )
        second = [item async for item in second_pages]

    first_row, first_page_cursor = first
    assert isinstance(first_row, ExportRow)
    assert first_page_cursor == first_end.isoformat()
    # The last range yields its row and no page cursor.
    (last_row,) = second
    assert isinstance(last_row, ExportRow)
    filters = [_filter(r) for r in _requests(received, "/create.json")]
    ranges = [request_filter[range_filter] for request_filter in filters]
    assert ranges == [
        {"startAt": _rfc3339(start_date), "endAt": _rfc3339(first_end)},
        {"startAt": _rfc3339(first_end), "endAt": _rfc3339(cutoff)},
    ]
    return filters


@pytest.mark.asyncio
async def test_an_activity_backfill_exports_30_days_at_a_time_up_to_the_cutoff(
    waits: list[float],
):
    await check_a_backfill_exports_30_days_at_a_time_up_to_the_cutoff(
        backfill_one_activity_type,
        ACTIVITIES_EXPORT_PATH,
        "createdAt",
        csv_file(HEADER, ROW_1),
    )


@pytest.mark.asyncio
async def test_a_row_is_yielded_before_the_rest_of_its_file_arrives(
    waits: list[float],
):
    cursor = _now() - timedelta(hours=5)
    held = HeldBody(head=(HEADER + ROW_1).encode(), tail=ROW_2.encode())
    script = job_script([completed(2)], (200, held))
    async with (
        fake_marketo(script) as (base_url, _),
        connector_session(base_url) as connector,
    ):
        activities = poll(connector, base_url, cursor)
        # A poll that read the whole file first would hang here, because the
        # rest isn't sent until `release`.
        first = await anext(activities)
        held.release.set()
        rest = [item async for item in activities]

    assert _documents([first]) == [ACTIVITY_1]
    assert _documents(rest) == [ACTIVITY_2]
