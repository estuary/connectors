"""Tests for how the connector reads the Asset API's list endpoints, which back
the `programs`, `campaigns`, and `lists` bindings.

No request for these bindings has been sent to Marketo. The records are the
examples in Adobe's documentation, some with another id and `updatedAt`, and a
local server answers with them.
"""

import json
import logging
from datetime import UTC, datetime

import pytest
from estuary_cdk.capture.common import ResourceState
from estuary_cdk.flow import ClientCredentialsOAuth2Credentials
from freezegun import freeze_time
from pydantic import JsonValue
from source_marketo_native.api.assets import backfill_assets, fetch_assets
from source_marketo_native.api.client import IDENTITY_TOKEN_PATH
from source_marketo_native.models import (
    AssetRecord,
    EndpointConfig,
    Program,
    SmartCampaign,
    StaticList,
)
from source_marketo_native.resources import asset_resources

from .harness import (
    CLIENT_SECRET,
    ReceivedRequest,
    Reply,
    connector_session,
    fake_marketo,
    token,
)

LOG = logging.getLogger(__name__)

PROGRAMS_PATH = "/rest/asset/v1/programs.json"

Record = dict[str, JsonValue]

PROGRAM: Record = {
    "id": 1035,
    "name": "clone it",
    "description": "",
    "createdAt": "2015-11-18T15:25:35Z+0000",
    "updatedAt": "2015-11-18T15:25:46Z+0000",
    "url": "https://app-devlocal1.marketo.com/#NP1035A1",
    "type": "Engagement",
    "channel": "Nurture",
    "folder": {"type": "Folder", "value": 28, "folderName": "Nurturing"},
    "status": "on",
    "workspace": "Default",
    "headStart": False,
}

SMART_CAMPAIGN: Record = {
    "id": 1001,
    "name": "Process Bounced Emails",
    "description": "System smart campaign for processing bounced email events",
    "createdAt": "2016-09-10T23:16:19Z+0000",
    "updatedAt": "2016-09-10T23:16:19Z+0000",
    "status": "Never Run",
    "type": "batch",
    "isSystem": False,
    "isActive": False,
    "isRequestable": False,
    "isCommunicationLimitEnabled": False,
    "recurrence": {"weekdayOnly": False},
    "qualificationRuleType": "once",
    "workspace": "Default",
    "smartListId": 1001,
    "flowId": 1001,
    "computedUrl": "https://app-sjqe.marketo.com/#SC1001A1",
}

STATIC_LIST: Record = {
    "id": 1021,
    "name": "Foundation Seed List",
    "createdAt": "2017-07-27T01:38:33Z+0000",
    "updatedAt": "2017-07-27T01:39:26Z+0000",
    "folder": {"id": 13, "type": "Folder"},
    "computedUrl": "https://app-sjqe.marketo.com/#ST1021A1",
}

# What a forum post shows an Asset search returning when nothing matches: no
# `result`, and a warning. Adobe's docs give only the warning's text.
NO_ASSETS: Reply = (
    200,
    {
        "success": True,
        "errors": [],
        "requestId": "2407#1614cdc6a5c",
        "warnings": ["No assets found for the given search criteria."],
    },
)


def page(records: list[Record]) -> Reply:
    body = {
        "success": True,
        "warnings": [],
        "errors": [],
        "requestId": "7a39#1511bf8a41c",
        "result": records,
    }
    return 200, body


def program(id: int, updated_at: str) -> Record:
    """Adobe's example program with another id and `updatedAt`."""
    return {**PROGRAM, "id": id, "updatedAt": updated_at}


def _list_requests(received: list[ReceivedRequest]) -> list[ReceivedRequest]:
    return [r for r in received if r.path != IDENTITY_TOKEN_PATH]


@pytest.mark.parametrize(
    "model,record",
    [(Program, PROGRAM), (SmartCampaign, SMART_CAMPAIGN), (StaticList, STATIC_LIST)],
)
def test_adobes_example_of_each_asset_type_parses(
    model: type[AssetRecord], record: Record
):
    assert model.model_validate(record).id == record["id"]


@pytest.mark.asyncio
async def test_a_read_continues_past_a_short_page_and_ends_at_a_response_with_no_result():
    records = [
        program(1, "2024-04-01T00:00:00Z+0000"),
        program(2, "2024-04-02T00:00:00Z+0000"),
        program(3, "2024-04-03T00:00:00Z+0000"),
    ]
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        PROGRAMS_PATH: [page(records[:2]), page(records[2:]), NO_ASSETS],
    }
    cutoff = datetime(2024, 5, 1, 12, tzinfo=UTC)
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        yielded = [
            item
            async for item in backfill_assets(
                connector, base_url, Program, LOG, None, cutoff
            )
        ]

    assert yielded == [Program.model_validate(record) for record in records]
    assert [(r.path, r.query) for r in _list_requests(received)] == [
        (PROGRAMS_PATH, {"maxReturn": "200", "offset": "0"}),
        (PROGRAMS_PATH, {"maxReturn": "200", "offset": "2"}),
        (PROGRAMS_PATH, {"maxReturn": "200", "offset": "3"}),
    ]


@pytest.mark.asyncio
async def test_a_poll_emits_assets_after_the_cursor_up_to_the_horizon_then_the_latest_updated_at():
    cursor = datetime(2024, 5, 1, 10, tzinfo=UTC)
    at_cursor = program(1, "2024-05-01T10:00:00Z+0000")
    at_horizon = program(2, "2024-05-01T11:59:59Z+0000")
    before_horizon = program(3, "2024-05-01T11:00:00Z+0000")
    past_horizon = program(4, "2024-05-01T12:00:00Z+0000")
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        PROGRAMS_PATH: [
            page([at_cursor, at_horizon, before_horizon, past_horizon]),
            NO_ASSETS,
        ],
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        # The second 12:00:00 hasn't finished, so the horizon is 11:59:59.
        with freeze_time("2024-05-01T12:00:00.500Z", real_asyncio=True):
            yielded = [
                item
                async for item in fetch_assets(
                    connector, base_url, Program, LOG, cursor
                )
            ]

    assert yielded == [
        Program.model_validate(at_horizon),
        Program.model_validate(before_horizon),
        datetime(2024, 5, 1, 11, 59, 59, tzinfo=UTC),
    ]
    assert _list_requests(received)[0].query == {
        "maxReturn": "200",
        "offset": "0",
        "earliestUpdatedAt": "2024-05-01T10:00:00+00:00",
    }


@pytest.mark.asyncio
async def test_a_polls_cursor_is_the_latest_updated_at_it_emitted_and_not_the_horizon():
    cursor = datetime(2024, 5, 1, 10, tzinfo=UTC)
    long_before_horizon = program(1, "2024-05-01T11:00:00Z+0000")
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        PROGRAMS_PATH: [page([long_before_horizon]), NO_ASSETS],
    }
    async with (
        fake_marketo(script) as (base_url, _),
        connector_session(base_url) as connector,
    ):
        yielded = [
            item
            async for item in fetch_assets(connector, base_url, Program, LOG, cursor)
        ]

    assert yielded == [
        Program.model_validate(long_before_horizon),
        datetime(2024, 5, 1, 11, tzinfo=UTC),
    ]


@pytest.mark.asyncio
async def test_a_poll_that_finds_nothing_new_yields_nothing():
    cursor = datetime(2024, 5, 1, 10, tzinfo=UTC)
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        PROGRAMS_PATH: [page([program(1, "2024-05-01T10:00:00Z+0000")]), NO_ASSETS],
    }
    async with (
        fake_marketo(script) as (base_url, _),
        connector_session(base_url) as connector,
    ):
        yielded = [
            item
            async for item in fetch_assets(connector, base_url, Program, LOG, cursor)
        ]

    assert yielded == []


@pytest.mark.asyncio
async def test_the_backfill_reads_the_unfiltered_list_and_emits_assets_from_before_the_cutoff():
    cutoff = datetime(2024, 5, 1, 12, tzinfo=UTC)
    long_before_cutoff = program(1, "2015-11-18T15:25:46Z+0000")
    second_before_cutoff = program(2, "2024-05-01T11:59:59Z+0000")
    at_cutoff = program(3, "2024-05-01T12:00:00Z+0000")
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        PROGRAMS_PATH: [
            page([long_before_cutoff, second_before_cutoff, at_cutoff]),
            NO_ASSETS,
        ],
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        yielded = [
            item
            async for item in backfill_assets(
                connector, base_url, Program, LOG, None, cutoff
            )
        ]

    assert yielded == [
        Program.model_validate(long_before_cutoff),
        Program.model_validate(second_before_cutoff),
    ]
    assert not [r for r in received if "earliestUpdatedAt" in r.query]


@pytest.mark.asyncio
async def test_assets_updated_around_a_new_bindings_cutoff_are_each_emitted_once():
    config = EndpointConfig(
        munchkin_id="123-ABC-456",
        credentials=ClientCredentialsOAuth2Credentials(
            client_id="estuary-client-id", client_secret=CLIENT_SECRET
        ),
    )
    before_cutoff = program(1, "2024-05-01T11:59:59Z+0000")
    at_cutoff = program(2, "2024-05-01T12:00:00Z+0000")
    after_cutoff = program(3, "2024-05-01T12:00:01Z+0000")
    programs = page([before_cutoff, at_cutoff, after_cutoff])
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        # The backfill reads the list, then the poll reads it again.
        PROGRAMS_PATH: [programs, NO_ASSETS, programs, NO_ASSETS],
    }
    async with (
        fake_marketo(script) as (base_url, _),
        connector_session(base_url) as connector,
    ):
        with freeze_time("2024-05-01T12:00:00.500Z", real_asyncio=True):
            state = asset_resources(connector, config)[0].initial_state
        assert isinstance(state.inc, ResourceState.Incremental)
        assert isinstance(state.backfill, ResourceState.Backfill)

        backfilled = [
            item
            async for item in backfill_assets(
                connector, base_url, Program, LOG, None, state.backfill.cutoff
            )
        ]
        with freeze_time("2024-05-01T12:00:10Z", real_asyncio=True):
            polled = [
                item
                async for item in fetch_assets(
                    connector, base_url, Program, LOG, state.inc.cursor
                )
            ]

    assert backfilled == [Program.model_validate(before_cutoff)]
    assert polled == [
        Program.model_validate(at_cutoff),
        Program.model_validate(after_cutoff),
        datetime(2024, 5, 1, 12, 0, 1, tzinfo=UTC),
    ]


def _emitted(record: Record) -> Record:
    """`record` as the CDK writes it to a collection (estuary_cdk/capture/task.py)."""
    document = Program.model_validate(record)
    return json.loads(document.model_dump_json(by_alias=True, exclude_unset=True))


def test_a_document_is_emitted_as_marketo_sent_it_except_for_rfc_3339_timestamps():
    assert _emitted(PROGRAM) == {
        **PROGRAM,
        "createdAt": "2015-11-18T15:25:35Z",
        "updatedAt": "2015-11-18T15:25:46Z",
    }

    without_created_at = {**PROGRAM}
    del without_created_at["createdAt"]
    assert _emitted(without_created_at) == {
        **without_created_at,
        "updatedAt": "2015-11-18T15:25:46Z",
    }
