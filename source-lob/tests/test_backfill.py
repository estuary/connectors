import asyncio
import io
import json
from collections.abc import Coroutine
from datetime import datetime, timedelta
from typing import Any

import pytest
from estuary_cdk.capture import Task, _emit, common
from estuary_cdk.capture.common import ResourceState
from estuary_cdk.utils import json_merge_patch
from freezegun import freeze_time

from source_lob import api
from source_lob.models import MailPiece
from source_lob.resources import all_resources

from .test_connector import (
    BASE_URL,
    LOG,
    NOW,
    capture_task,
    config,
    connector,
    letters_binding,
    page,
    probe_responses,
    response,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("documents_after_cursor", [0, 1])
async def test_backfill_resumes_from_timestamp_cursor(
    monkeypatch: pytest.MonkeyPatch, documents_after_cursor: int
):
    """Guards that a backfill resumed from its saved timestamp loses no mail."""
    monkeypatch.setattr(api, "PAGE_SIZE", 3)
    start = config().start_date
    dates = [5, 4, 4, 4, 3, 3, 3, 3, 2, 1, 1, 0.5, 0.5]
    rows = [
        {"id": f"ltr_{i}", "date_created": (NOW - timedelta(days=age)).isoformat()}
        for i, age in enumerate(dates)
    ]

    def paginated_client(records: list[dict[str, Any]]):
        replies = [
            response(
                page(
                    *records[i : i + api.PAGE_SIZE],
                    next_url=f"{BASE_URL}/letters?after=opaque-{i + api.PAGE_SIZE}"
                    if i + api.PAGE_SIZE < len(records)
                    else None,
                )
            )
            for i in range(0, len(records), api.PAGE_SIZE)
        ]
        c, transport = connector(*replies)
        return api.LobClient(c, BASE_URL), transport

    # Interrupt: stop at the first saved cursor, optionally after reading past it.
    client, _ = paginated_client(rows)
    backfill = api.backfill_mail(client, "letters", start, LOG, None, NOW)
    captured: list[MailPiece] = []
    cursor = None
    try:
        async for item in backfill:
            if isinstance(item, str):
                cursor = item
                break
            assert isinstance(item, MailPiece)
            captured.append(item)
        assert isinstance(cursor, str)
        assert cursor == rows[4]["date_created"]
        assert [d.id for d in captured] == [r["id"] for r in rows[:4]]
        for _ in range(documents_after_cursor):
            item = await anext(backfill)
            assert isinstance(item, MailPiece)
            captured.append(item)
    finally:
        await backfill.aclose()

    # Resume: round-trip the saved state and read on from its timestamp.
    state = ResourceState.Backfill(cutoff=NOW, next_page=cursor)
    restored = ResourceState.Backfill.model_validate_json(state.model_dump_json())
    client, transport = paginated_client(rows[4:])
    output = [
        item
        async for item in api.backfill_mail(
            client, "letters", start, LOG, restored.next_page, restored.cutoff
        )
    ]
    resumed = [item for item in output if isinstance(item, MailPiece)]
    assert [d.id for d in resumed] == [r["id"] for r in rows[4:]]
    assert {d.id for d in captured + resumed} == {r["id"] for r in rows}
    assert all(
        datetime.fromisoformat(d.date_created) >= datetime.fromisoformat(cursor)
        for d in resumed
    )
    assert isinstance(output[-1], MailPiece)
    params = transport.await_args_list[0].kwargs["params"]
    assert json.loads(params["date_created"]) == {"gte": cursor, "lt": NOW.isoformat()}
    assert json.loads(params["sort_by"]) == {"date_created": "asc"}
    assert [item for item in output if isinstance(item, str)] == [
        rows[8]["date_created"],
        rows[11]["date_created"],
    ]
    for i, item in enumerate(output):
        if isinstance(item, str):
            document = output[i + 1]
            assert isinstance(document, MailPiece)
            assert document.date_created == item
            assert all(
                d.date_created < item for d in output[:i] if isinstance(d, MailPiece)
            )


@pytest.mark.asyncio
@freeze_time(NOW, real_asyncio=True)
async def test_raised_start_date_on_resume(monkeypatch: pytest.MonkeyPatch):
    """A newer start date takes precedence over an interrupted backfill's cursor."""
    monkeypatch.setattr(api, "PAGE_SIZE", 1)
    rows = [
        {"id": day, "date_created": f"{day}T00:00:00+00:00"}
        for day in ("2025-12-31", "2026-01-01", "2026-01-05", "2026-10-01")
    ]
    c, transport = connector(*probe_responses())
    resources = await all_resources(LOG, c, config())
    letters = next(r for r in resources if r.name == "letters")
    transport.side_effect = [
        response(page(rows[0], next_url=f"{BASE_URL}/letters?after=1")),
        response(page(rows[1], next_url=f"{BASE_URL}/letters?after=2")),
        RuntimeError("interrupted"),
    ]
    output = io.BytesIO()
    stopping = Task.Stopping()
    async with asyncio.timeout(5), asyncio.TaskGroup() as tg:
        letters.open(
            letters_binding("PT1M"),
            0,
            letters.initial_state,
            capture_task(output, stopping, tg),
            [],
        )
    assert isinstance(stopping.first_error, RuntimeError)
    checkpoint = json.loads(output.getvalue().splitlines()[-1])["checkpoint"]
    saved = ResourceState.model_validate(
        checkpoint["state"]["updated"]["bindingStateV1"]["letters"]
    )
    assert isinstance(saved.backfill, ResourceState.Backfill)
    assert saved.backfill.next_page == rows[1]["date_created"]

    def mail_response(**kwargs: Any) -> Any:
        bounds = json.loads(kwargs["params"]["date_created"])
        return response(
            page(
                *(r for r in rows if bounds["gte"] <= r["date_created"] < bounds["lt"])
            )
        )

    resumed, requests = connector()
    requests.side_effect = mail_response
    start = config(start_date=rows[-1]["date_created"]).start_date
    documents = [
        item.id
        async for item in api.backfill_mail(
            api.LobClient(resumed, BASE_URL),
            "letters",
            start,
            LOG,
            saved.backfill.next_page,
            saved.backfill.cutoff,
        )
        if isinstance(item, MailPiece)
    ]
    assert documents == ["2026-10-01"]
    assert isinstance(saved.backfill.cutoff, datetime)
    assert json.loads(requests.await_args_list[0].kwargs["params"]["date_created"]) == {
        "gte": start.isoformat(),
        "lt": saved.backfill.cutoff.isoformat(),
    }


@pytest.mark.asyncio
async def test_resumed_backfill_without_documents_finishes():
    """Guards that a resume with nothing left ends without a cursor."""
    c, transport = connector(response(page()))
    cursor = (NOW - timedelta(days=1)).isoformat()
    output = [
        item
        async for item in api.backfill_mail(
            api.LobClient(c, BASE_URL), "letters", config().start_date, LOG, cursor, NOW
        )
    ]
    assert output == []
    assert transport.await_count == 1


@pytest.mark.asyncio
async def test_first_poll_rereads_mail_aged_out_during_backfill():
    """Guards that the first poll re-reads backfilled mail that aged out since."""
    cutoff = NOW - api.LAG
    row = {
        "id": "ltr_updated",
        "date_created": (cutoff - timedelta(hours=1)).isoformat(),
        "status": "mailed",
    }
    c, transport = connector(response(page(row)))
    client = api.LobClient(c, BASE_URL)
    start = config().start_date
    documents = [
        item
        async for item in api.backfill_mail(client, "letters", start, LOG, None, cutoff)
        if isinstance(item, MailPiece)
    ]
    row["status"] = "delivered"

    def mail_response(**kwargs: Any) -> Any:
        bounds = json.loads(kwargs["params"]["date_created"])
        return response(
            page(
                *([row] if bounds["gte"] <= row["date_created"] < bounds["lt"] else [])
            )
        )

    transport.side_effect = mail_response
    with freeze_time(NOW + timedelta(days=2)):
        documents.extend(
            [
                item
                async for item in api.fetch_mail(
                    client, "letters", start, 1, timedelta(minutes=1), LOG, NOW
                )
                if isinstance(item, MailPiece)
            ]
        )
    assert [d.model_dump()["status"] for d in documents] == ["mailed", "delivered"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "delay", [timedelta(minutes=2), timedelta(days=2)], ids=["recent", "aged-out"]
)
async def test_incremental_waits_for_backfill_commit(
    monkeypatch: pytest.MonkeyPatch, delay: timedelta
):
    """Guards that polling stays shut until the backfill's final commit lands.

    Forced order: backfill page held, poll idles; page done but commit held,
    poll still idles; commit lands; the next poll reads its window once.
    """
    c, transport = connector(*probe_responses())
    endpoint = config(lookback_days=1)
    resources = await all_resources(LOG, c, endpoint)
    resource = next(r for r in resources if r.name == "letters")
    binding = letters_binding("PT1M")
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
                capture_task(output, stopping, tg),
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
    assert statuses == ["mailed", "delivered"]
    assert cursors_before_commit == [cursor, cursor]
    assert windows_before_commit == []
    assert output_before_commit == b""
    assert [d["id"] for d in documents].count(new["id"]) == 1

    now = NOW + delay + timedelta(minutes=1)
    assert windows == [(cutoff - timedelta(days=1), now - api.LAG)]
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
    """Guards that a failed backfill keeps polling shut, so nothing is captured."""
    c, transport = connector(*probe_responses())
    resources = await all_resources(LOG, c, config())
    resource = next(r for r in resources if r.name == "letters")
    binding = letters_binding("PT1M")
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
            capture_task(output, stopping, tg),
            [],
        )

    assert stopping.first_error is failure
    assert stopping.event.is_set()
    assert output.getvalue() == b""
    assert requested == [cutoff]
    assert isinstance(state.inc, ResourceState.Incremental)
    assert state.inc.cursor == cursor
