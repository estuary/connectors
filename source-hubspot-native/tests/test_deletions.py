import json
from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import Any

import pytest

from source_hubspot_native.api import deletions
from source_hubspot_native.api.deletions import (
    DELETION_LAG,
    MAX_DELETION_SLEEP,
    MIN_DELETION_WINDOW,
    fetch_deletions,
)
from source_hubspot_native.api.shared import dt_to_ms
from source_hubspot_native.models import ArchivedCRMObject

log = getLogger("test_deletions")

NOW = datetime(2026, 12, 1, tzinfo=UTC)


class FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW


class FakeHTTP:
    """Returns canned response bodies in FIFO order, recording each request's params."""

    def __init__(self, responses: list[bytes]):
        self._responses = responses
        self.params: list[dict[str, Any]] = []

    async def request(self, log, url, method="GET", params=None, **kwargs) -> bytes:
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


@pytest.mark.asyncio
async def test_fetch_deletions_emits_records_archived_within_the_window(monkeypatch):
    monkeypatch.setattr(deletions, "datetime", FrozenDatetime)
    cursor = NOW - timedelta(days=2)
    horizon = NOW - DELETION_LAG
    tick = timedelta(milliseconds=1)
    http = FakeHTTP(
        [
            # HubSpot orders archived records by id, so records from inside and
            # outside the window are interleaved.
            _page([(5, horizon + tick), (4, horizon)], next_after="token"),
            _page([(3, cursor), (2, cursor + tick)], None),
        ]
    )

    items = [i async for i in fetch_deletions("contacts", http, log, dt_to_ms(cursor))]

    documents = [i for i in items if isinstance(i, ArchivedCRMObject)]
    assert [(d.id, d.meta_.op) for d in documents] == [(4, "d"), (2, "d")]
    assert items[-1] == dt_to_ms(horizon)

    assert [p["archived"] for p in http.params] == ["true", "true"]
    # Requesting one property keeps a deletion from overwriting captured values.
    assert [p["properties"] for p in http.params] == ["hs_object_id", "hs_object_id"]
    assert [p.get("after") for p in http.params] == [None, "token"]


@pytest.mark.asyncio
async def test_fetch_deletions_waits_until_its_window_covers_a_day(monkeypatch):
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(deletions.asyncio, "sleep", fake_sleep)
    http = FakeHTTP([])
    cursor = datetime.now(tz=UTC) - DELETION_LAG - MIN_DELETION_WINDOW + timedelta(hours=1)

    items = [i async for i in fetch_deletions("contacts", http, log, dt_to_ms(cursor))]

    assert items == []
    assert http.params == []
    assert slept == [MAX_DELETION_SLEEP.total_seconds()]
