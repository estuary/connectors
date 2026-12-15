import asyncio
import copy
import io
import json
import subprocess
import sys
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Any
from urllib.parse import urlencode

import aiohttp
import pytest
from estuary_cdk import flow
from estuary_cdk.capture import Request, Task, _emit, request
from estuary_cdk.logger import FlowLogger
from estuary_cdk.utils import json_merge_patch
from freezegun import freeze_time

from source_lob.models import ConnectorState, EndpointConfig, ResourceConfig

from .test_connector import (
    BASE_URL,
    DENIED,
    INCREMENTAL_STREAMS,
    LOG,
    NAMES,
    NOW,
    SNAPSHOT_STREAMS,
    config,
    connector,
    denied_response,
    page,
    probe_responses,
    response,
)

ENABLED = [name for name in NAMES if name not in DENIED]


def test_spec(snapshot: Any):
    """Guards the spec output against its snapshot."""
    result = subprocess.run(
        [sys.executable, "-m", "source_lob"],
        input='{"spec": {}}\n',
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert snapshot("capture.stdout.json") == [
        json.loads(line)["spec"] for line in result.stdout.splitlines()
    ]


@pytest.mark.asyncio
async def test_discover(snapshot: Any):
    """Guards the discover output against its snapshot."""
    c, _ = connector(*probe_responses())
    output = io.BytesIO()
    c.output = output
    await c.handle(
        LOG,
        c.request_class().model_validate(
            {
                "discover": {
                    "connectorType": "IMAGE",
                    "config": config().model_dump(mode="json", by_alias=True),
                }
            }
        ),
    )
    assert snapshot("capture.stdout.json") == [
        json.loads(line)["discovered"] for line in output.getvalue().splitlines()
    ]


def seed() -> dict[str, list[dict[str, Any]]]:
    records: dict[str, list[dict[str, Any]]] = {}
    for name in ENABLED:
        records[name] = [
            {
                "id": f"{name}_{index:015x}",
                "canary": f"{name}-a-{index}",
                "metadata": {"reference": str(index)},
                "description": None,
            }
            for index in range(1, 4 if name == "letters" else 3)
        ]
        for index, row in enumerate(records[name], 1):
            if name in INCREMENTAL_STREAMS:
                age = 60 if name == "letters" and index == 1 else 2
                row.update(
                    date_created=(NOW - timedelta(days=age)).isoformat(),
                    date_modified=(NOW - timedelta(days=1)).isoformat(),
                    tracking_events=[],
                    expected_delivery_date=None,
                    to={"address_city": "SAN FRANCISCO", "address_line2": None},
                )
            if name == "checks":
                row.update(amount=12.34, check_number=1000 + index)
            elif name == "templates":
                row["versions"] = [{"engine": "handlebars", "published": True}]
            elif name == "uploads":
                row.update(
                    dateCreated="2026-09-01T00:00:00Z",
                    dateModified="2026-09-02T00:00:00Z",
                    totalMailpieces=2,
                    optionalAddressColumnMapping={"address_line2": None},
                )
    return records


def reseed(records: dict[str, list[dict[str, Any]]]) -> None:
    for index, kind in ((0, "old"), (1, "recent")):
        records["letters"][index].update(
            canary=f"letters-b-{kind}-updated",
            date_modified=NOW.isoformat(),
            tracking_events=[{"type": "delivered", "details": None}],
            expected_delivery_date="2026-11-30",
        )
    for name in ("letters", "postcards", *SNAPSHOT_STREAMS):
        if name not in records:
            continue
        new = copy.deepcopy(records[name][-1])
        new.update(id=f"{name}_{len(records[name]) + 1:015x}", canary=f"{name}-b-new")
        if name in INCREMENTAL_STREAMS:
            new.update(date_created=NOW.isoformat(), date_modified=NOW.isoformat())
        else:
            records[name][0]["canary"] = f"{name}-b-updated"
        records[name].append(new)


class ListAPI:
    """Synthetic lists with exact, single-use continuation URLs and short pages."""

    def __init__(self, records: dict[str, list[dict[str, Any]]]):
        self.records = records
        self.continuations: dict[str, Any] = {}

    def __call__(self, **kwargs: Any) -> Any:
        url = str(kwargs["url"])
        params = kwargs["params"]
        if url == f"{BASE_URL}/uploads":
            assert params is None
            return response(self.records["uploads"])
        if params is None:
            return self.continuations.pop(url)

        assert url.startswith(BASE_URL + "/")
        name = url.removeprefix(BASE_URL + "/")
        if name in DENIED:
            return denied_response(name, DENIED[name])
        rows = self.records[name]
        if params == {"limit": 1}:
            return response(page(*rows[:1]))

        assert params["limit"] == 100
        if name in INCREMENTAL_STREAMS:
            assert set(params) == {"limit", "date_created", "sort_by"}
            bounds = json.loads(params["date_created"])
            assert set(bounds) == {"gte", "lt"}
            assert json.loads(params["sort_by"]) == {"date_created": "asc"}
            rows = sorted(
                [r for r in rows if bounds["gte"] <= r["date_created"] < bounds["lt"]],
                key=lambda r: r["date_created"],
            )
        else:
            assert params == {"limit": 100}

        # Short pages ensure count is never treated as a completion signal.
        split = 2 if name in INCREMENTAL_STREAMS else 1
        next_url = None
        if len(rows) > split:
            next_url = f"{url}?{urlencode(params)}&after=opaque%2f%2B%3d"
            assert next_url not in self.continuations
            self.continuations[next_url] = response(page(*rows[split:]))
        return response(page(*rows[:split], next_url=next_url))


async def capture(
    monkeypatch: pytest.MonkeyPatch,
    records: dict[str, list[dict[str, Any]]],
    state: dict[str, Any],
    use_defaults: bool = False,
) -> tuple[list[list[Any]], dict[str, Any]]:
    c, transport = connector()
    service = ListAPI(records)
    transport.side_effect = service
    open_request = request.Open[
        EndpointConfig, ResourceConfig, ConnectorState
    ].model_validate(
        {
            "capture": {
                "name": "acmeCo/source-lob",
                "connectorType": "IMAGE",
                "config": config().model_dump(mode="json", by_alias=True),
                "intervalSeconds": 0,
                "bindings": [
                    {
                        "resourceConfig": {
                            "name": name,
                            "interval": (
                                "PT30M" if name in INCREMENTAL_STREAMS else "PT1H"
                            )
                            if use_defaults
                            else "PT1M",
                        },
                        "resourcePath": [name],
                        "stateKey": name,
                        "collection": {
                            "name": f"acmeCo/{name}",
                            "writeSchema": {},
                            "key": ["/id"]
                            if name in INCREMENTAL_STREAMS
                            else ["/_meta/row_id"],
                        },
                    }
                    for name in ENABLED
                ],
            },
            "version": "v1",
            "range": {},
            "state": state,
        }
    )
    output = io.BytesIO()
    c.output = output
    completed: set[str] = set()
    checkpoint = Task.checkpoint

    async def requests(
        request_type: type[Request[EndpointConfig, ResourceConfig, ConnectorState]],
    ) -> AsyncGenerator[Request[EndpointConfig, ResourceConfig, ConnectorState], None]:
        c.rate_limiter.delay = 0
        yield request_type(open=open_request)

    async def stop_after_poll(task: Task, update: Any, merge_patch: bool = True):
        await checkpoint(task, update, merge_patch)
        for name, patch in (
            update.model_dump(exclude_unset=True).get("bindingStateV1", {}).items()
        ):
            if (
                patch.get("snapshot") is not None
                or ("backfill" in patch and patch["backfill"] is None)
                or (state and patch.get("inc") is not None)
            ):
                completed.add(name)
        if completed == set(ENABLED):
            task.stopping.event.set()

    # Run the entrypoint lifecycle with real CDK tasks and output serialization,
    # stopping only after each binding commits a complete window or snapshot.
    with monkeypatch.context() as patcher:
        patcher.setattr(aiohttp.ClientSession, "request", transport)
        patcher.setattr(Task, "checkpoint", stop_after_poll)
        # Each serve invocation represents a fresh process with its own globals.
        patcher.setattr(_emit, "_emit_lock", asyncio.Lock())
        patcher.setattr(flow, "_retain_projections", True)
        async with asyncio.timeout(10):
            await c.serve(log=FlowLogger(__name__), requests=requests)
    assert c.inner.closed
    assert completed == set(ENABLED)
    assert not service.continuations

    documents: list[list[Any]] = []
    committed = copy.deepcopy(state)
    messages = [json.loads(line) for line in output.getvalue().splitlines()]
    assert messages[0] == {"opened": {"explicitAcknowledgements": False}}
    for message in messages[1:]:
        if "captured" in message:
            captured = message["captured"]
            documents.append([ENABLED[captured["binding"]], captured["doc"]])
        elif "checkpoint" in message:
            update = message["checkpoint"]["state"]
            assert update["mergePatch"] is True
            json_merge_patch(committed, update["updated"])

    # Concurrent bindings may commit in either order; preserve every document.
    documents.sort(key=lambda d: (d[0], d[1]["id"]))
    return documents, committed


@pytest.mark.asyncio
async def test_capture_starts_before_default_poll_intervals(
    monkeypatch: pytest.MonkeyPatch,
):
    """Guards that a first run with default intervals backfills and snapshots at once."""
    records = seed()
    with freeze_time(NOW, real_asyncio=True):
        documents, state = await capture(monkeypatch, records, {}, use_defaults=True)
    assert len(documents) == 19
    assert {d[1]["canary"] for d in documents} == {
        row["canary"] for rows in records.values() for row in rows
    }
    assert all("backfill" not in s for s in state["bindingStateV1"].values())


@pytest.mark.asyncio
async def test_capture(monkeypatch: pytest.MonkeyPatch, snapshot: Any):
    """Guards both runs against snapshots; the rerun skips letters past the lookback."""
    records = seed()
    with freeze_time(NOW, real_asyncio=True):
        first, state = await capture(monkeypatch, records, {})
    assert len(first) == 19
    assert {d[1]["canary"] for d in first} == {
        row["canary"] for rows in records.values() for row in rows
    }
    assert all("backfill" not in s for s in state["bindingStateV1"].values())
    assert snapshot("backfill.json") == {"documents": first, "state": state}

    reseed(records)
    with freeze_time(NOW + timedelta(minutes=2), real_asyncio=True):
        second, resumed = await capture(monkeypatch, records, state)
    assert len(second) == 25
    assert {d[1]["canary"] for d in second} == {
        row["canary"]
        for name, rows in records.items()
        for row in rows
        if name != "letters" or row["id"] != "letters_000000000000001"
    }
    for name in ENABLED:
        if name in INCREMENTAL_STREAMS:
            assert resumed["bindingStateV1"][name]["inc"]["cursor"] == (
                NOW + timedelta(minutes=2)
            ).isoformat().replace("+00:00", "Z")
        else:
            assert resumed["bindingStateV1"][name]["snapshot"]["last_count"] == 3
    assert snapshot("incremental.json") == {"documents": second, "state": resumed}
