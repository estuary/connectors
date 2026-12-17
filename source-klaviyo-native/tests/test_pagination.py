import json
from logging import getLogger

import pytest

from source_klaviyo_native.api.common import _paginate_through_resources
from source_klaviyo_native.models import Events, Metrics


def _event(id: str, attribution_ids: list[str]) -> dict:
    return {
        "type": "event",
        "id": id,
        "attributes": {"datetime": "2026-06-23T00:15:23+00:00", "event_properties": {}},
        "relationships": {
            "attributions": {"data": [{"type": "attribution", "id": a} for a in attribution_ids]},
        },
    }


class FakeHTTP:
    """Serves the given pages in order, in small chunks, as the real response stream would."""

    def __init__(self, pages: list[dict]):
        self.pages = pages
        self.params: list[dict] = []

    async def request_stream(self, log, url, params=None, headers=None):
        self.params.append(dict(params or {}))
        body = json.dumps(self.pages[len(self.params) - 1]).encode()

        async def chunks():
            for i in range(0, len(body), 64):
                yield body[i : i + 64]

        return {}, chunks


@pytest.mark.asyncio
async def test_events_get_attributions_listed_after_data():
    attribution = {
        "type": "attribution",
        "id": "ATT1",
        "relationships": {"flow": {"data": {"type": "flow", "id": "FLW1"}}},
    }
    # Klaviyo puts `included` after `data`, so it arrives after the page's events.
    pages = [
        {
            "data": [_event("EVT1", ["ATT1"]), _event("EVT2", [])],
            "links": {"next": "https://a.klaviyo.com/api/events?page%5Bcursor%5D=abc"},
            "included": [attribution],
        },
        {"data": [_event("EVT3", [])], "links": {"next": None}},
    ]
    http = FakeHTTP(pages)

    docs = [
        d.model_dump(mode="json")
        async for d in _paginate_through_resources(http, "url", dict(Events.extra_params), Events, getLogger())
    ]

    assert [d["id"] for d in docs] == ["EVT1", "EVT2", "EVT3"]
    assert docs[0]["attributions"] == [attribution]
    assert "attributions" not in docs[1]
    assert http.params[0]["include"] == "attributions"
    assert http.params[1]["page[cursor]"] == "abc"


@pytest.mark.asyncio
async def test_streams_without_included_are_unchanged():
    http = FakeHTTP([
        {"data": [{"type": "metric", "id": "M1", "attributes": {"name": "Placed Order"}}], "links": {"next": None}},
    ])

    docs = [d async for d in _paginate_through_resources(http, "url", {}, Metrics, getLogger())]

    assert [d.id for d in docs] == ["M1"]
    assert "attributions" not in docs[0].model_dump(mode="json")
