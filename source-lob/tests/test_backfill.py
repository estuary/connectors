import asyncio
import io
import json
from collections.abc import Coroutine
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import Mock

import pytest
from estuary_cdk.capture import Task, _emit, common
from estuary_cdk.capture.common import ResourceConfig, ResourceState
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.flow import CaptureBinding
from estuary_cdk.utils import json_merge_patch
from freezegun import freeze_time

from source_lob import api
from source_lob.resources import all_resources

from .test_connector import (
    BASE_URL,
    LOG,
    NOW,
    config,
    connector,
    page,
    probe_responses,
    response,
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "delay", [timedelta(minutes=2), timedelta(days=2)], ids=["recent", "aged-out"]
)
async def test_incremental_waits_for_backfill_commit(
    monkeypatch: pytest.MonkeyPatch, delay: timedelta
):
    c, transport = connector(*probe_responses())
    endpoint = config(lookback_days=1)
    resources = await all_resources(LOG, c, endpoint)
    resource = next(r for r in resources if r.name == "letters")
    binding = CaptureBinding[ResourceConfig].model_validate(
        {
            "resourceConfig": {"name": "letters", "interval": "PT1M"},
            "resourcePath": ["letters"],
            "stateKey": "letters",
            "collection": {"name": "test/letters", "writeSchema": {}, "key": ["/id"]},
        }
    )
    cursor = NOW - timedelta(minutes=2)
    cutoff = cursor - api.LAG
    state = ResourceState(
        inc=ResourceState.Incremental(cursor=cursor),
        backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
    )
    committed = {"bindingStateV1": {"letters": state.model_dump(mode="json")}}
    old = {
        "id": "ltr_updated",
        "date_created": (cutoff - timedelta(hours=1)).isoformat(),
        "status": "mailed",
    }
    new = {
        "id": "ltr_after_cutoff",
        "date_created": cutoff.isoformat(),
        "status": "mailed",
    }
    next_url = f"{BASE_URL}/letters?after=opaque"
    page_pending = asyncio.Event()
    finish_page = asyncio.Event()
    checkpoint_pending = asyncio.Event()
    finish_checkpoint = asyncio.Event()
    poll_idle = asyncio.Event()
    next_poll = asyncio.Event()
    backfill_task: asyncio.Task[Any] | None = None
    windows: list[tuple[datetime, datetime]] = []
    output = io.BytesIO()
    stopping = Task.Stopping()
    checkpoint = Task.checkpoint

    async def mail_response(**kwargs: Any) -> Any:
        nonlocal backfill_task
        if kwargs["params"] is None:
            assert str(kwargs["url"]) == next_url
            backfill_task = asyncio.current_task()
            page_pending.set()
            await finish_page.wait()
            return response(page())
        bounds = json.loads(kwargs["params"]["date_created"])
        lower, upper = (
            datetime.fromisoformat(bounds["gte"]),
            datetime.fromisoformat(bounds["lt"]),
        )
        if upper == cutoff:
            assert lower == endpoint.start_date
            return response(page(old, next_url=next_url))
        await page_pending.wait()
        windows.append((lower, upper))
        return response(
            page(
                *[
                    row
                    for row in ({**old, "status": "delivered"}, new)
                    if lower <= datetime.fromisoformat(row["date_created"]) < upper
                ]
            )
        )

    async def wait_for_poll(awaitable: Coroutine[Any, Any, Any], timeout: float):
        awaitable.close()
        if timeout > 0:
            poll_idle.set()
            await next_poll.wait()
            next_poll.clear()
        raise TimeoutError

    async def delay_checkpoint(task: Task, update: Any, merge_patch: bool = True):
        patch = update.model_dump(exclude_unset=True)["bindingStateV1"]["letters"]
        if "backfill" in patch:
            assert patch["backfill"] is None
            checkpoint_pending.set()
            await finish_checkpoint.wait()
        await checkpoint(task, update, merge_patch)
        if "inc" in patch and finish_checkpoint.is_set():
            stopping.event.set()

    transport.side_effect = mail_response
    monkeypatch.setattr(common.asyncio, "wait_for", wait_for_poll)
    monkeypatch.setattr(Task, "checkpoint", delay_checkpoint)
    monkeypatch.setattr(_emit, "_emit_lock", asyncio.Lock())
    with freeze_time(NOW, real_asyncio=True) as frozen:
        async with asyncio.timeout(10), asyncio.TaskGroup() as tg:
            resource.open(
                binding,
                0,
                state,
                Task(
                    log=LOG,
                    connector_status=Mock(),
                    name="capture",
                    output=output,
                    stopping=stopping,
                    tg=tg,
                    transactor=Transactor(output),
                    catalog_task_name="test/source-lob",
                ),
                [],
            )
            await page_pending.wait()
            await poll_idle.wait()
            assert isinstance(state.inc, ResourceState.Incremental)
            cursors_before_commit = [state.inc.cursor]

            # Finish pagination but hold the CDK's final checkpoint open.
            finish_page.set()
            await checkpoint_pending.wait()
            poll_idle.clear()
            frozen.tick(delay)
            next_poll.set()
            await poll_idle.wait()
            cursors_before_commit.append(state.inc.cursor)
            windows_before_commit = list(windows)
            output_before_commit = output.getvalue()

            finish_checkpoint.set()
            assert backfill_task is not None
            await backfill_task
            frozen.tick(timedelta(minutes=1))
            next_poll.set()

    assert stopping.first_error is None
    messages = [json.loads(line) for line in output.getvalue().splitlines()]
    documents = [m["captured"]["doc"] for m in messages if "captured" in m]
    statuses = [d["status"] for d in documents if d["id"] == old["id"]]
    assert statuses == (
        ["mailed", "delivered"] if delay < timedelta(days=1) else ["mailed"]
    )
    assert cursors_before_commit == [cursor, cursor]
    assert windows_before_commit == []
    assert output_before_commit == b""
    assert [d["id"] for d in documents].count(new["id"]) == 1

    now = NOW + delay + timedelta(minutes=1)
    assert windows == [(min(cutoff, now - timedelta(days=1)), now - api.LAG)]
    for message in messages:
        if "checkpoint" in message:
            json_merge_patch(committed, message["checkpoint"]["state"]["updated"])
    restored = ResourceState.model_validate(committed["bindingStateV1"]["letters"])
    assert restored.backfill is None
    assert isinstance(restored.inc, ResourceState.Incremental)
    assert restored.inc.cursor == now


@pytest.mark.asyncio
@freeze_time(NOW, real_asyncio=True)
async def test_failed_backfill_keeps_incremental_gated(monkeypatch: pytest.MonkeyPatch):
    c, transport = connector(*probe_responses())
    resources = await all_resources(LOG, c, config())
    resource = next(r for r in resources if r.name == "letters")
    binding = CaptureBinding[ResourceConfig].model_validate(
        {
            "resourceConfig": {"name": "letters", "interval": "PT1M"},
            "resourcePath": ["letters"],
            "stateKey": "letters",
            "collection": {"name": "test/letters", "writeSchema": {}, "key": ["/id"]},
        }
    )
    cursor = NOW - timedelta(minutes=2)
    cutoff = cursor - api.LAG
    state = ResourceState(
        inc=ResourceState.Incremental(cursor=cursor),
        backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
    )
    backfill_finished = asyncio.Event()
    requested: list[datetime] = []
    output = io.BytesIO()
    stopping = Task.Stopping()
    failure = RuntimeError("backfill interrupted")

    async def mail_response(**kwargs: Any) -> Any:
        bounds = json.loads(kwargs["params"]["date_created"])
        upper = datetime.fromisoformat(bounds["lt"])
        requested.append(upper)
        if upper == cutoff:
            backfill_task = asyncio.current_task()
            assert backfill_task is not None
            backfill_task.add_done_callback(lambda _: backfill_finished.set())
            raise failure
        return response(page({"id": "ltr_updated", "status": "delivered"}))

    async def poll_after_failure(awaitable: Coroutine[Any, Any, Any], timeout: float):
        awaitable.close()
        # A poll timeout can resume just after a backfill failure sets stopping.
        await backfill_finished.wait()
        raise TimeoutError

    transport.side_effect = mail_response
    monkeypatch.setattr(common.asyncio, "wait_for", poll_after_failure)
    monkeypatch.setattr(_emit, "_emit_lock", asyncio.Lock())
    async with asyncio.timeout(10), asyncio.TaskGroup() as tg:
        resource.open(
            binding,
            0,
            state,
            Task(
                log=LOG,
                connector_status=Mock(),
                name="capture",
                output=output,
                stopping=stopping,
                tg=tg,
                transactor=Transactor(output),
                catalog_task_name="test/source-lob",
            ),
            [],
        )

    assert stopping.first_error is failure
    assert stopping.event.is_set()
    assert output.getvalue() == b""
    assert requested == [cutoff]
    assert isinstance(state.inc, ResourceState.Incremental)
    assert state.inc.cursor == cursor
