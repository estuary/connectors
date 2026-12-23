"""Exercise the repository fixture through HTTP messages without opening sockets."""

import asyncio
import io
import json
import logging
import runpy
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from unittest.mock import MagicMock

import pytest

from estuary_cdk.capture import Task, request
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.utils import json_merge_patch
from source_fleetio.models import ConnectorState, EndpointConfig, ResourceConfig

from .fakes import FakeResponse, connector

FIXTURE_DIR = Path(__file__).resolve().parents[2] / "tests" / "source-fleetio"
FIXTURE = runpy.run_path(str(FIXTURE_DIR / "mock_fleetio.py"))
LOG = logging.getLogger(__name__)


class InMemoryHandler(FIXTURE["Handler"]):
    def setup(self):
        self.rfile = io.BytesIO(self.request)
        self.wfile = io.BytesIO()

    def finish(self):
        pass

    def log_message(self, *args):
        pass


def response(path, headers):
    raw = f"GET {path} HTTP/1.0\r\n"
    raw += "".join(f"{key}: {value}\r\n" for key, value in headers.items())
    handler = InMemoryHandler((raw + "\r\n").encode(), ("127.0.0.1", 0), None)
    head, body = handler.wfile.getvalue().split(b"\r\n\r\n", 1)
    result = FakeResponse(status=int(head.split(b" ", 2)[1]))
    result.read.return_value = body

    async def chunks():
        yield body

    result.content.iter_any = chunks
    return result


def fixture_connector():
    instance = connector()

    async def send(method, url, params, headers, **kwargs):
        assert method == "GET"
        parsed = urlsplit(url)
        return response(f"{parsed.path}?{urlencode(params or {})}", headers)

    instance.inner.request.side_effect = send
    return instance


def fixture_config():
    return EndpointConfig.model_validate(
        {
            "api_base_url": "http://source-fleetio-db:8000/api",
            "account_token": "fixture-account-token",
            "credentials": {"access_token": "fixture-api-key"},
            "start_date": "2020-01-01T00:00:00Z",
        }
    )


@pytest.mark.parametrize(
    "header,value,status",
    [
        ("Authorization", "Token wrong", 401),
        ("Account-Token", "wrong", 401),
        ("X-Api-Version", "wrong", 400),
        ("Accept", "text/plain", 400),
    ],
)
def test_fixture_rejects_incorrect_headers(header, value, status):
    """Guards that the repository mock rejects wrong auth, version and Accept headers."""
    headers = {**FIXTURE["HEADERS"], header: value}
    assert response("/api/accidents?per_page=1", headers).status == status


@pytest.mark.parametrize(
    "path",
    [
        "/api/accidents?per_page=101",
        "/api/accidents?start_cursor=unknown",
        "/api/accidents?filter[updated_at][gte]=2020-01-01T00:00:00Z",
        "/api/vehicles?filter[updated_at][gte]=2020-01-01T00:00:00Z",
    ],
)
def test_fixture_rejects_invalid_pages_and_filters(path):
    """Guards that the mock rejects bad page sizes, unknown cursors and unsupported filters."""
    assert response(path, FIXTURE["HEADERS"]).status == 400


def test_fixture_rejects_versioned_urls():
    assert response("/api/v1/accidents?per_page=1", FIXTURE["HEADERS"]).status == 404


def test_repository_fixture_supports_discovery():
    """Guards discovery against the repository mock."""
    instance = fixture_connector()
    discovered = asyncio.run(
        instance.discover(
            LOG, request.Discover(connectorType="IMAGE", config=fixture_config())
        )
    )
    assert [binding.recommendedName for binding in discovered.bindings] == [
        "accidents",
        "fuel_entries",
        "vehicles",
        "contacts",
        "parts",
    ]
    assert [binding.key for binding in discovered.bindings] == [["/id"]] * 2 + [
        ["/_meta/row_id"]
    ] * 3


async def capture_accidents(state=None, *, stop_after_page=False):
    instance = fixture_connector()
    open_request = request.Open[
        EndpointConfig, ResourceConfig, ConnectorState
    ].model_validate(
        {
            "capture": {
                "name": "tests/source-fleetio/from-source",
                "connectorType": "IMAGE",
                "config": fixture_config().model_dump(mode="json"),
                "intervalSeconds": 0,
                "bindings": [
                    {
                        "collection": {
                            "name": "tests/source-fleetio/data",
                            "key": ["/id"],
                            "writeSchema": {"type": "object"},
                        },
                        "resourceConfig": {"name": "accidents", "interval": "PT1M"},
                        "resourcePath": ["accidents"],
                        "stateKey": "accidents",
                    }
                ],
            },
            "version": "v1",
            "range": {},
            "state": state or {},
        }
    )
    _, run = await instance.open(LOG, open_request)
    output = io.BytesIO()
    stopping = Task.Stopping()

    def messages():
        return [json.loads(line) for line in output.getvalue().splitlines()]

    class CaptureTransactor(Transactor):
        async def commit(self, buffer, wait_for_ack=False):
            result = await super().commit(buffer, wait_for_ack)
            updated = messages()[-1]["checkpoint"]["state"]["updated"]
            binding = updated["bindingStateV1"]["accidents"]
            if "backfill" in binding:
                backfill = binding["backfill"]
                if backfill is None or (
                    stop_after_page and backfill.get("next_page") is not None
                ):
                    stopping.event.set()
            return result

    async with asyncio.timeout(5):
        async with asyncio.TaskGroup() as group:
            task = Task(
                log=LOG,
                connector_status=MagicMock(),
                name="capture",
                output=output,
                stopping=stopping,
                tg=group,
                transactor=CaptureTransactor(output),
                catalog_task_name=open_request.capture.name,
            )
            await run(task)
    assert stopping.first_error is None
    return messages(), instance.inner.request.call_args_list


def preview_lines(messages):
    lines = []
    for message in messages:
        if "captured" not in message:
            continue
        doc = message["captured"]["doc"]
        # flowctl adds a stable placeholder UUID and sorts object properties.
        doc.setdefault("_meta", {})["uuid"] = "DocUUIDPlaceholder-329Bb50aa48EAa9ef"
        lines.append(
            json.dumps(
                ["tests/source-fleetio/data", doc],
                sort_keys=True,
                separators=(",", ":"),
            )
        )
    return sorted(lines)


def test_repository_snapshot_matches_cdk_capture():
    """Guards that a CDK capture from the mock matches tests/source-fleetio/snapshot.jsonl."""
    messages, calls = asyncio.run(capture_accidents())
    docs = [message["captured"]["doc"] for message in messages if "captured" in message]
    assert [doc["id"] for doc in docs] == list(range(1, 102))
    assert docs[-2]["updated_at"] == docs[-1]["updated_at"]
    assert len(calls) == 2
    assert all(call.kwargs["params"]["per_page"] == 100 for call in calls)
    expected = (FIXTURE_DIR / "snapshot.jsonl").read_text().splitlines()
    assert preview_lines(messages) == expected


def test_backfill_resumes_from_cdk_checkpoint():
    """Restart the binding between two records with the same updated_at."""
    first, first_calls = asyncio.run(capture_accidents(stop_after_page=True))
    state = {}
    for message in first:
        if "checkpoint" in message:
            json_merge_patch(state, message["checkpoint"]["state"]["updated"])
    cursor = state["bindingStateV1"]["accidents"]["backfill"]["next_page"]
    assert cursor == "opaque:accidents/page=100 +?"
    assert len(first_calls) == 1
    assert [m["captured"]["doc"]["id"] for m in first if "captured" in m] == list(
        range(1, 101)
    )

    resumed, calls = asyncio.run(capture_accidents(state))
    assert len(calls) == 1
    assert calls[0].kwargs["params"] == {
        **first_calls[0].kwargs["params"],
        "start_cursor": cursor,
    }
    assert [m["captured"]["doc"]["id"] for m in resumed if "captured" in m] == [101]
    assert (
        preview_lines(first + resumed)
        == (FIXTURE_DIR / "snapshot.jsonl").read_text().splitlines()
    )
