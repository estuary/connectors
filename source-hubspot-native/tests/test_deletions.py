import json
from datetime import UTC, datetime, timedelta
from logging import getLogger
from types import SimpleNamespace
from typing import Any

import pytest
from estuary_cdk.capture.common import LogCursor, _get_min_incremental_cursor

from source_hubspot_native import resources
from source_hubspot_native.api import deletions
from source_hubspot_native.api.deletions import (
    DELETION_LAG,
    MAX_DELETION_SLEEP,
    MIN_DELETION_WINDOW,
    fetch_deletions,
)
from source_hubspot_native.api.shared import HUB, dt_to_ms, dt_to_str
from source_hubspot_native.models import (
    ArchivedCRMObject,
    EndpointConfig,
    ResourceState,
)

log = getLogger("test_deletions")

NOW = datetime(2026, 12, 1, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class FrozenDatetime(datetime):
    instant = NOW

    @classmethod
    def now(cls, tz=None):
        return cls.instant


class FakeHTTP:
    """Returns canned response bodies in FIFO order, recording each request."""

    def __init__(self, responses: list[bytes]):
        self._responses = responses
        self.urls: list[str] = []
        self.params: list[dict[str, Any]] = []

    async def request(self, log, url, method="GET", params=None, **kwargs) -> bytes:
        self.urls.append(url)
        self.params.append(dict(params))
        return self._responses.pop(0)


def _page(records: list[tuple[int, datetime]], next_after: str | None) -> bytes:
    body: dict[str, Any] = {
        "results": [
            {
                "id": str(id),
                "properties": {"hs_object_id": str(id)},
                "createdAt": "2026-01-01T00:00:00Z",
                "updatedAt": "2026-01-01T00:00:00Z",
                "archived": True,
                "archivedAt": archived_at.isoformat(),
            }
            for id, archived_at in records
        ],
    }
    if next_after is not None:
        body["paging"] = {"next": {"after": next_after, "link": "https://next"}}
    return json.dumps(body).encode()


def _cursor(
    since: datetime, until: datetime | None = None, next_page_token: str = ""
) -> LogCursor:
    return (dt_to_str(since), dt_to_str(until) if until else "", next_page_token)


def _restart(cursor: LogCursor) -> LogCursor:
    """Returns `cursor` as a restarted capture would load it from its state."""
    saved = ResourceState.Incremental(cursor=cursor).model_dump_json()
    return ResourceState.Incremental.model_validate_json(saved).cursor


@pytest.mark.asyncio
async def test_a_sweep_that_restarts_after_every_page_keeps_its_window(monkeypatch):
    monkeypatch.setattr(deletions, "datetime", FrozenDatetime)
    since = NOW - timedelta(days=2)
    until = NOW - DELETION_LAG
    tick = timedelta(milliseconds=1)
    http = FakeHTTP(
        [
            # HubSpot orders archived records by id, so records from inside and
            # outside the window are interleaved.
            _page([(6, until + tick), (5, until)], next_after="token-1"),
            _page([(4, since), (3, since + tick)], next_after="token-2"),
            # Archived while the sweep was running.
            _page([(2, NOW + timedelta(hours=1)), (1, until)], next_after=None),
        ]
    )

    cursor = _cursor(since)
    cursors: list[LogCursor] = []
    documents: list[ArchivedCRMObject] = []
    for restarts in range(3):
        monkeypatch.setattr(FrozenDatetime, "instant", NOW + timedelta(days=restarts))
        items = [
            i async for i in fetch_deletions("contacts", http, log, _restart(cursor))
        ]
        documents.extend(i for i in items if isinstance(i, ArchivedCRMObject))
        assert isinstance(items[-1], tuple)
        cursor = items[-1]
        cursors.append(cursor)

    assert [(d.id, d.meta_.op) for d in documents] == [(5, "d"), (3, "d"), (1, "d")]
    assert cursors == [
        _cursor(since, until, "token-1"),
        _cursor(since, until, "token-2"),
        _cursor(until),
    ]

    assert [p["archived"] for p in http.params] == ["true"] * 3
    # Requesting one property keeps a deletion from overwriting captured values.
    assert [p["properties"] for p in http.params] == ["hs_object_id"] * 3
    assert [p.get("after") for p in http.params] == [None, "token-1", "token-2"]


@pytest.mark.asyncio
async def test_fetch_deletions_waits_until_its_window_covers_a_day(monkeypatch):
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(deletions.asyncio, "sleep", fake_sleep)
    http = FakeHTTP([])
    since = datetime.now(tz=UTC) - DELETION_LAG - MIN_DELETION_WINDOW + timedelta(hours=1)

    items = [i async for i in fetch_deletions("contacts", http, log, _cursor(since))]

    assert items == []
    assert http.params == []
    assert slept == [MAX_DELETION_SLEEP.total_seconds()]


async def _open(
    monkeypatch: pytest.MonkeyPatch,
    feature_flags: str,
    resource_name: str,
    state: ResourceState,
    http: FakeHTTP | None = None,
) -> dict[str, Any]:
    """Open a binding with `feature_flags` set, returning its fetch_changes functions."""
    opened: dict[str, Any] = {}

    async def list_custom_objects(log, http):
        return ["widgets"]

    async def probe_associations(log, cls, http, object_name):
        return ()

    async def fetch_properties(log, http, object_name):
        return SimpleNamespace(results=[])

    async def checkpoint(state):
        pass

    def open_binding(*args, fetch_changes, **kwargs):
        opened.update(fetch_changes)

    monkeypatch.setattr(resources, "list_custom_objects", list_custom_objects)
    monkeypatch.setattr(resources, "probe_associations", probe_associations)
    monkeypatch.setattr(resources, "fetch_properties", fetch_properties)
    monkeypatch.setattr(resources, "open_binding", open_binding)

    config = EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "Private App Credentials",
                "access_token": "token",
            },
            "advanced": {"feature_flags": feature_flags},
        }
    )
    config.advanced.resolve_feature_flags(created_at=None)

    all_resources = await resources.all_resources(log, http or FakeHTTP([]), config)
    [resource] = [r for r in all_resources if r.name == resource_name]

    task = SimpleNamespace(
        log=log, sourced_schema=lambda *args: None, checkpoint=checkpoint
    )
    await resource.open(None, 0, state, task, [])
    return opened


def _existing_state(**cursors: LogCursor) -> ResourceState:
    return ResourceState(
        inc={
            "realtime": ResourceState.Incremental(cursor=NOW),
            "delayed": ResourceState.Incremental(cursor=NOW - timedelta(hours=1)),
            **{
                name: ResourceState.Incremental(cursor=cursor)
                for name, cursor in cursors.items()
            },
        }
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resource_name, path_component",
    [("contacts", "contacts"), ("custom_widgets", "p_widgets")],
)
async def test_flag_adds_deletions_to_an_existing_capture(
    monkeypatch, resource_name, path_component
):
    state = _existing_state()
    http = FakeHTTP([_page([], None)])

    fetch_changes = await _open(
        monkeypatch, "capture_deletions", resource_name, state, http
    )

    assert list(fetch_changes) == ["realtime", "delayed", "deletions"]
    assert state == _existing_state(deletions=_cursor(EPOCH))
    # The daily refresh's cutoff has to stay at the delayed cursor. Otherwise,
    # the refresh skips every record updated since the deletions cursor.
    assert _get_min_incremental_cursor(state) == NOW - timedelta(hours=1)

    async for _ in fetch_changes["deletions"](log, _cursor(EPOCH)):
        pass
    assert http.urls == [f"{HUB}/crm/v3/objects/{path_component}"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "saved, resumed",
    [
        pytest.param(
            _cursor(NOW - timedelta(days=1), NOW, "token"),
            _cursor(NOW - timedelta(days=1), NOW, "token"),
            id="partway through a sweep",
        ),
        pytest.param(dt_to_ms(NOW), _cursor(NOW), id="integer cursor"),
    ],
)
async def test_deletions_resume_from_their_cursor(
    monkeypatch, saved: LogCursor, resumed: LogCursor
):
    state = _existing_state(deletions=saved)

    await _open(monkeypatch, "capture_deletions", "contacts", state)

    assert state == _existing_state(deletions=resumed)


@pytest.mark.asyncio
async def test_deletions_are_not_captured_without_the_flag(monkeypatch):
    state = _existing_state(deletions=1_790_000_000_000)

    fetch_changes = await _open(monkeypatch, "", "contacts", state)

    assert list(fetch_changes) == ["realtime", "delayed"]
