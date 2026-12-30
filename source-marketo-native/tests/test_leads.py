"""Tests for the `leads` binding: which fields its export jobs ask for, which
filter they send, and how a file's cells are converted by their fields' types.

No request for this binding has been sent to Marketo. The Describe Lead response
has the shape of the example in Adobe's blog, the job responses are the examples in
Adobe's documentation, and a local server answers with them. Adobe's only
example of a lead file has four text columns, so the files here are made up.
"""

import asyncio
import json
import logging
import traceback
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta

import pytest
from estuary_cdk.capture.common import LogCursor
from estuary_cdk.http import HTTPMixin
from pydantic import JsonValue
from source_marketo_native.api.bulk_extract import backfill_leads, fetch_leads
from source_marketo_native.api.client import IDENTITY_TOKEN_PATH
from source_marketo_native.models import LeadRow

from .harness import Reply, connector_session, fake_marketo
from .test_bulk_extract import (
    EXPORT_ID,
    check_a_backfill_exports_30_days_at_a_time_up_to_the_cutoff,
    check_a_stopping_backfill_sends_nothing_and_yields_its_ranges_start,
    completed,
    csv_file,
    job_script,
)

LOG = logging.getLogger(__name__)

INTERVAL = timedelta(hours=6)
LEAD_DESCRIPTION_PATH = "/rest/v1/leads/describe2.json"
LEADS_EXPORT_PATH = "/bulk/v1/leads/export"

Document = dict[str, JsonValue]


def lead_field(name: str, display_name: str, data_type: str) -> dict[str, JsonValue]:
    """A field as Adobe's example of a Describe Lead response shows one."""
    return {
        "name": name,
        "displayName": display_name,
        "dataType": data_type,
        "updateable": True,
        "crmManaged": False,
    }


# One field for each `dataType` whose cells are converted, and two whose cells
# aren't. `LeadRow` declares `id` as an int, so `id` would be converted even if
# `integer` cells weren't. `numberOfEmployees` is the `integer` field that
# shows they are.
LEAD_FIELDS = [
    lead_field("id", "Id", "integer"),
    lead_field("numberOfEmployees", "Num Employees", "integer"),
    lead_field("leadScore", "Lead Score", "score"),
    lead_field("discountPercent", "Discount Percent", "percent"),
    lead_field("engagementIndex", "Engagement Index", "float"),
    lead_field("annualRevenue", "Annual Revenue", "currency"),
    lead_field("unsubscribed", "Unsubscribed", "boolean"),
    lead_field("sfdcAccountId", "SFDC Account Id", "reference"),
    lead_field("email", "Email Address", "email"),
]

LEAD_DESCRIPTION: Reply = (
    200,
    {
        "requestId": "37ca#1475b74e276",
        "success": True,
        "result": [
            {
                "name": "API Lead",
                "searchableFields": [["id"], ["email"]],
                "fields": LEAD_FIELDS,
            }
        ],
    },
)
LEAD_DESCRIPTION_REPLIES: dict[str, list[Reply]] = {
    LEAD_DESCRIPTION_PATH: [LEAD_DESCRIPTION]
}

HEADER = "id,numberOfEmployees,leadScore,discountPercent,engagementIndex,annualRevenue,unsubscribed,sfdcAccountId,email\n"
ROW_1 = (
    "1001,250,72,15,10.4,1250000.50,true,001000000000001AAA,first.lead@example.com\n"
)
ROW_2 = "1002,12,null,30,0.5,10.40,false,null,second.lead@example.com\n"

LEAD_1: Document = {
    "id": 1001,
    "numberOfEmployees": 250,
    "leadScore": 72,
    "discountPercent": 15,
    "engagementIndex": 10.4,
    "annualRevenue": 1250000.5,
    "unsubscribed": True,
    "sfdcAccountId": "001000000000001AAA",
    "email": "first.lead@example.com",
}
LEAD_2: Document = {
    "id": 1002,
    "numberOfEmployees": 12,
    "leadScore": None,
    "discountPercent": 30,
    "engagementIndex": 0.5,
    "annualRevenue": 10.4,
    "unsubscribed": False,
    "sfdcAccountId": None,
    "email": "second.lead@example.com",
}


def lead_job_script(statuses: list[Reply], file: Reply) -> dict[str, list[Reply]]:
    """What Marketo answers over one lead export job's life, by path."""
    script = job_script(statuses, file, LEADS_EXPORT_PATH)
    script.update(LEAD_DESCRIPTION_REPLIES)
    return script


def poll(
    http: HTTPMixin, base_url: str, cursor: datetime
) -> AsyncGenerator[LeadRow | LogCursor, None]:
    return fetch_leads(
        http,
        base_url,
        asyncio.Semaphore(2),
        asyncio.Event(),
        INTERVAL,
        LOG,
        cursor,
    )


def _now() -> datetime:
    return datetime.now(tz=UTC).replace(microsecond=0)


def _rfc3339(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _documents(yielded: list[LeadRow | LogCursor]) -> list[Document]:
    """The rows in `yielded` as the CDK writes them to a collection
    (estuary_cdk/capture/task.py)."""
    documents: list[Document] = []
    for item in yielded:
        if isinstance(item, LeadRow):
            dumped = item.model_dump_json(by_alias=True, exclude_unset=True)
            documents.append(json.loads(dumped))
    return documents


@pytest.mark.asyncio
async def test_a_poll_exports_every_described_field_of_the_leads_updated_since_the_cursor_and_converts_their_cells(
    waits: list[float],
):
    # The range since this cursor is four hours long. That's more than half the
    # interval and less than all of it.
    cursor = _now() - timedelta(hours=5)
    script = lead_job_script([completed(2)], csv_file(HEADER, ROW_1, ROW_2))
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        yielded = [item async for item in poll(connector, base_url, cursor)]
    polled_at = datetime.now(tz=UTC)

    documents = _documents(yielded)
    assert documents == [LEAD_1, LEAD_2]
    # Python counts 250 and 250.0 as equal, and 1 and True. JSON text doesn't.
    assert json.dumps(documents, sort_keys=True) == json.dumps(
        [LEAD_1, LEAD_2], sort_keys=True
    )
    assert len(yielded) == 3
    end = yielded[-1]
    assert isinstance(end, datetime)
    assert abs(polled_at - timedelta(hours=1) - end) < timedelta(seconds=5)

    requests = [r for r in received if r.path != IDENTITY_TOKEN_PATH]
    assert [r.path for r in requests] == [
        LEAD_DESCRIPTION_PATH,
        f"{LEADS_EXPORT_PATH}/create.json",
        f"{LEADS_EXPORT_PATH}/{EXPORT_ID}/enqueue.json",
        f"{LEADS_EXPORT_PATH}/{EXPORT_ID}/status.json",
        f"{LEADS_EXPORT_PATH}/{EXPORT_ID}/file.json",
    ]
    assert requests[1].json_body == {
        "format": "CSV",
        "fields": [
            "id",
            "numberOfEmployees",
            "leadScore",
            "discountPercent",
            "engagementIndex",
            "annualRevenue",
            "unsubscribed",
            "sfdcAccountId",
            "email",
        ],
        "filter": {
            "updatedAt": {"startAt": _rfc3339(cursor), "endAt": _rfc3339(end)},
        },
    }


@pytest.mark.asyncio
async def test_a_cell_that_does_not_match_its_fields_type_fails_the_poll_without_quoting_the_row(
    waits: list[float],
):
    cursor = _now() - timedelta(hours=5)
    row = "1001,250,abc,15,10.4,1250000.50,true,001000000000001AAA,first.lead@example.com\n"
    script = lead_job_script([completed(1)], csv_file(HEADER, row))
    async with (
        fake_marketo(script) as (base_url, _),
        connector_session(base_url) as connector,
    ):
        with pytest.raises(RuntimeError, match="leadScore") as err:
            [item async for item in poll(connector, base_url, cursor)]

    # The CDK logs a failed binding's error this way
    # (estuary_cdk/capture/task.py), with the errors it was raised from.
    logged = "".join(traceback.format_exception(err.value))
    assert "abc" not in logged
    assert "first.lead@example.com" not in logged


@pytest.mark.asyncio
async def test_a_stopping_lead_backfill_sends_nothing_and_yields_its_ranges_start(
    waits: list[float],
):
    await check_a_stopping_backfill_sends_nothing_and_yields_its_ranges_start(
        backfill_leads, LEADS_EXPORT_PATH, LEAD_DESCRIPTION_REPLIES
    )


@pytest.mark.asyncio
async def test_a_lead_backfill_exports_the_leads_created_in_30_days_at_a_time_up_to_the_cutoff(
    waits: list[float],
):
    filters = await check_a_backfill_exports_30_days_at_a_time_up_to_the_cutoff(
        backfill_leads,
        LEADS_EXPORT_PATH,
        "createdAt",
        csv_file(HEADER, ROW_1),
        LEAD_DESCRIPTION_REPLIES,
    )

    # Marketo takes one filter type per lead job.
    for request_filter in filters:
        assert list(request_filter) == ["createdAt"]
