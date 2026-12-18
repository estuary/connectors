"""Run Fleetio bindings through the CDK polling loops with a simulated clock."""

import asyncio
import io
import json
import logging
from collections.abc import Coroutine
from datetime import UTC, datetime, timedelta, tzinfo
from typing import Any
from unittest.mock import MagicMock

import pytest
from estuary_cdk.capture import Task, common
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.flow import CaptureBinding, CollectionSpec

import source_fleetio.api as api
from source_fleetio.models import ResourceConfig
from source_fleetio.resources import all_resources

from .fakes import INCREMENTAL_NAMES, FakeFleetio, config, connector, parse

LOG = logging.getLogger(__name__)


async def run_polls(monkeypatch: pytest.MonkeyPatch, cfg: ResourceConfig):
    elapsed = 0.0
    waits = 0
    sent: list[float] = []
    stopping = Task.Stopping()
    output = io.BytesIO()
    incremental = cfg.name in INCREMENTAL_NAMES
    http = FakeFleetio([] if incremental else [{"id": 1}, {"id": 2}])

    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = UTC):
            return cls(2026, 1, 1, tzinfo=tz) + timedelta(seconds=elapsed)

    async def wait_for(wait: Coroutine, timeout: float):
        nonlocal elapsed, waits
        wait.close()
        waits += 1
        assert waits <= 10, "Polling loop did not make progress"
        elapsed += max(0, timeout)
        raise TimeoutError

    async def send(log: logging.Logger, url: str, **kwargs: Any):
        sent.append(elapsed)
        if len(sent) == 3:
            stopping.event.set()
        if incremental:
            upper = parse(kwargs["params"]["filter[updated_at][lte]"])
            assert upper == Clock.now() - timedelta(seconds=61)
        return await http.request(log, url, **kwargs)

    instance = connector()
    monkeypatch.setattr(common, "datetime", Clock)
    monkeypatch.setattr(asyncio, "wait_for", wait_for)
    monkeypatch.setattr(api, "now", Clock.now)
    monkeypatch.setattr(instance, "request", send)

    resources = await all_resources(LOG, instance, config())
    resource = next(r for r in resources if r.name == cfg.name)
    binding = CaptureBinding(
        collection=CollectionSpec(name=cfg.name, key=resource.key, writeSchema={}),
        resourceConfig=cfg,
        resourcePath=cfg.path(),
        stateKey=cfg.name,
    )
    state = common.ResourceState()
    if incremental:
        state.inc = common.ResourceState.Incremental(cursor=api.horizon())

    async with asyncio.TaskGroup() as group:
        task = Task(
            log=LOG,
            connector_status=MagicMock(),
            name=cfg.name,
            output=output,
            stopping=stopping,
            tg=group,
            transactor=Transactor(output),
            catalog_task_name="test",
        )
        resource.open(binding, 0, state, task, [(binding, resource)])

    assert stopping.first_error is None
    assert len(sent) == 3
    return sent, [json.loads(line) for line in output.getvalue().splitlines()]


@pytest.mark.parametrize("name", INCREMENTAL_NAMES)
@pytest.mark.parametrize("interval", [None, "PT5M", "PT1M", "PT61S"])
@pytest.mark.asyncio
async def test_incremental_polling(
    monkeypatch: pytest.MonkeyPatch, name: str, interval: str | None
):
    params = {"name": name}
    if interval:
        params["interval"] = interval
    cfg = ResourceConfig.model_validate(params)
    sent, messages = await run_polls(monkeypatch, cfg)
    assert len([m for m in messages if "checkpoint" in m]) == 3
    for gap in (sent[0], sent[1] - sent[0], sent[2] - sent[1]):
        if interval in (None, "PT5M"):
            assert 239 <= gap <= 361
        else:
            assert gap == cfg.interval.total_seconds()


@pytest.mark.parametrize("name", ["vehicles", "contacts", "parts"])
@pytest.mark.asyncio
async def test_snapshot_default_interval_and_unchanged_rows(
    monkeypatch: pytest.MonkeyPatch, name: str
):
    sent, messages = await run_polls(monkeypatch, ResourceConfig(name=name))
    passes = []
    ops = []
    for message in messages:
        if "checkpoint" in message:
            passes.append(ops)
            ops = []
        else:
            ops.append(message["captured"]["doc"]["_meta"]["op"])
    assert passes == [["c", "c"], ["u", "u"], []]
    assert sent == [0, 300, 600]
