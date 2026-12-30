"""Tests for how the connector turns Marketo's list of activity types into
bindings, and how it builds a capture's resources without that list.

No request for the list has been sent to Marketo. The "Fill Out Form" type is
the example in Adobe's documentation, the other types are that example with
another id and name, and a local server answers with them.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from estuary_cdk.capture import common, request
from estuary_cdk.flow import ClientCredentialsOAuth2Credentials, CollectionSpec
from pydantic import JsonValue
from source_marketo_native import Connector, resources
from source_marketo_native.api.activity_types import snapshot_activity_types
from source_marketo_native.api.client import IDENTITY_TOKEN_PATH, MarketoError
from source_marketo_native.models import EndpointConfig, MarketoResourceConfig
from source_marketo_native.resources import all_resources

from .harness import (
    CLIENT_SECRET,
    ReceivedRequest,
    Reply,
    connector_session,
    failed,
    fake_marketo,
    token,
)

LOG = logging.getLogger(__name__)

ACTIVITY_TYPES_PATH = "/rest/v1/activities/types.json"
PAGE_TOKEN = "WQV2VQVPPCKHC6AQYVK7JDSA3I3LCWXH3Y6IIZ7YSGQLXHCPVE5Q===="

CONFIG = EndpointConfig(
    munchkin_id="123-ABC-456",
    credentials=ClientCredentialsOAuth2Credentials(
        client_id="estuary-client-id", client_secret=CLIENT_SECRET
    ),
)

Record = dict[str, JsonValue]

FILL_OUT_FORM: Record = {
    "id": 2,
    "name": "Fill Out Form",
    "description": "User fills out and submits form on web page",
    "primaryAttribute": {"name": "Webform ID", "dataType": "integer"},
    "attributes": [
        {"name": "Client IP Address", "dataType": "string"},
        {"name": "Form Fields", "dataType": "text"},
        {"name": "Query Parameters", "dataType": "string"},
        {"name": "Referrer URL", "dataType": "string"},
        {"name": "User Agent", "dataType": "string"},
        {"name": "Webpage ID", "dataType": "integer"},
    ],
}

# A made-up response. It's successful and has no `result`.
NO_RESULT: Reply = (200, {"requestId": "6e78#148ad3b76f1", "success": True})


def activity_type(id: int, name: str) -> Record:
    """Adobe's example activity type with another id and name."""
    return {**FILL_OUT_FORM, "id": id, "name": name}


def page(records: list[Record], next_page_token: str | None = None) -> Reply:
    body: dict[str, JsonValue] = {
        "requestId": "6e78#148ad3b76f1",
        "success": True,
        "result": [*records],
    }
    if next_page_token is not None:
        body["moreResult"] = True
        body["nextPageToken"] = next_page_token
    return 200, body


@asynccontextmanager
async def connector_with_fake_marketo(
    monkeypatch: pytest.MonkeyPatch, activity_type_replies: list[Reply]
) -> AsyncIterator[tuple[Connector, str, list[ReceivedRequest]]]:
    """A local server answering the activity type list with
    `activity_type_replies`, and a connector that sends `CONFIG`'s requests to
    it. Yields the connector, the server's base URL, and the requests the
    server received."""
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        ACTIVITY_TYPES_PATH: activity_type_replies,
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        monkeypatch.setattr(resources, "base_url", lambda munchkin_id: base_url)
        yield connector, base_url, received


async def discover(
    monkeypatch: pytest.MonkeyPatch, activity_type_replies: list[Reply]
) -> list[common.Resource]:
    async with connector_with_fake_marketo(monkeypatch, activity_type_replies) as (
        connector,
        _,
        _,
    ):
        return await all_resources(LOG, connector, CONFIG)


def _activity_bindings(
    discovered: list[common.Resource],
) -> list[tuple[str, list[str]]]:
    """The name and resource path of each activity binding in `discovered`."""
    bindings: list[tuple[str, list[str]]] = []
    for resource in discovered:
        path = resource.initial_config.path()
        if path[0] == "activities":
            bindings.append((resource.name, path))
    return bindings


@pytest.mark.asyncio
async def test_discovery_fails_when_marketo_answers_the_activity_type_list_with_an_error(
    monkeypatch: pytest.MonkeyPatch,
):
    with pytest.raises(MarketoError) as err:
        await discover(monkeypatch, [failed("603", "Access denied")])

    assert "603:" in str(err.value)


@pytest.mark.parametrize(
    "activity_type_replies",
    [
        pytest.param([NO_RESULT], id="on the only page"),
        pytest.param(
            [page([FILL_OUT_FORM], PAGE_TOKEN), NO_RESULT], id="on a later page"
        ),
    ],
)
@pytest.mark.asyncio
async def test_discovery_fails_when_an_activity_type_response_has_no_result(
    monkeypatch: pytest.MonkeyPatch, activity_type_replies: list[Reply]
):
    with pytest.raises(RuntimeError, match="had no result"):
        await discover(monkeypatch, activity_type_replies)


@pytest.mark.asyncio
async def test_discovery_fails_when_marketo_lists_no_activity_types(
    monkeypatch: pytest.MonkeyPatch,
):
    with pytest.raises(RuntimeError, match="listed no activity types"):
        await discover(monkeypatch, [page([])])


@pytest.mark.asyncio
async def test_every_page_of_the_activity_type_list_gets_bindings(
    monkeypatch: pytest.MonkeyPatch,
):
    first_page = page([activity_type(1, "Visit Webpage"), FILL_OUT_FORM], PAGE_TOKEN)
    second_page = page([activity_type(13, "Change Data Value")])
    async with connector_with_fake_marketo(monkeypatch, [first_page, second_page]) as (
        connector,
        _,
        received,
    ):
        discovered = await all_resources(LOG, connector, CONFIG)

    assert _activity_bindings(discovered) == [
        ("activities_visit_webpage", ["activities", "1"]),
        ("activities_fill_out_form", ["activities", "2"]),
        ("activities_change_data_value", ["activities", "13"]),
    ]
    assert [r.query for r in received if r.path == ACTIVITY_TYPES_PATH] == [
        {},
        {"nextPageToken": PAGE_TOKEN},
    ]


@pytest.mark.asyncio
async def test_the_delete_lead_type_gets_no_binding_and_is_still_captured_as_an_activity_type(
    monkeypatch: pytest.MonkeyPatch,
):
    activity_types = page([FILL_OUT_FORM, activity_type(37, "Delete Lead")])
    async with connector_with_fake_marketo(monkeypatch, [activity_types]) as (
        connector,
        base_url,
        _,
    ):
        discovered = await all_resources(LOG, connector, CONFIG)
        snapshot_ids: list[int] = []
        async for listed in snapshot_activity_types(connector, base_url, LOG):
            snapshot_ids.append(listed.id)

    assert _activity_bindings(discovered) == [
        ("activities_fill_out_form", ["activities", "2"]),
    ]
    assert snapshot_ids == [2, 37]


@pytest.mark.asyncio
async def test_activity_types_whose_names_would_collide_get_names_ending_in_their_ids(
    monkeypatch: pytest.MonkeyPatch,
):
    activity_types = page(
        [
            FILL_OUT_FORM,
            activity_type(100001, "Attend Conference"),
            activity_type(100002, "Attend conference!"),
        ]
    )

    discovered = await discover(monkeypatch, [activity_types])

    assert _activity_bindings(discovered) == [
        ("activities_fill_out_form", ["activities", "2"]),
        ("activities_attend_conference_100001", ["activities", "100001"]),
        ("activities_attend_conference_100002", ["activities", "100002"]),
    ]


@pytest.mark.asyncio
async def test_a_renamed_activity_type_keeps_its_resource_path(
    monkeypatch: pytest.MonkeyPatch,
):
    before = await discover(monkeypatch, [page([FILL_OUT_FORM])])
    renamed = activity_type(2, "Fill Out Web Form")
    after = await discover(monkeypatch, [page([renamed])])

    assert _activity_bindings(before) == [
        ("activities_fill_out_form", ["activities", "2"])
    ]
    assert _activity_bindings(after) == [
        ("activities_fill_out_web_form", ["activities", "2"])
    ]


@pytest.mark.asyncio
async def test_validate_accepts_an_activity_binding_without_asking_marketo_for_its_type(
    monkeypatch: pytest.MonkeyPatch,
):
    # Type 999 isn't in the list, as when a type was deleted in Marketo after
    # its binding was discovered.
    binding = request.ValidateBinding[MarketoResourceConfig](
        collection=CollectionSpec(
            name="acmeCo/activities_attend_conference",
            key=["/marketoGUID"],
            writeSchema={},
        ),
        resourceConfig=MarketoResourceConfig(name="activities", activityTypeId="999"),
    )
    validate = request.Validate[EndpointConfig, MarketoResourceConfig](
        name="acmeCo/source-marketo-native",
        connectorType="IMAGE",
        config=CONFIG,
        bindings=[binding],
    )
    async with connector_with_fake_marketo(monkeypatch, [page([FILL_OUT_FORM])]) as (
        connector,
        _,
        received,
    ):
        validated = await connector.validate(LOG, validate)

    assert [b.resourcePath for b in validated.bindings] == [["activities", "999"]]
    assert [r.path for r in received] == [IDENTITY_TOKEN_PATH]
