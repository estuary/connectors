"""Deletes, end to end through the CDK's snapshot task: what reaches the
collection when quotes or line items disappear from DealHub between syncs."""

import io
import json
import logging
from collections.abc import AsyncGenerator, Callable
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest
from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceState,
    _binding_snapshot_task,  # pyright: ignore[reportPrivateUsage]
)
from estuary_cdk.capture.task import Task
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.flow import CaptureBinding, CollectionSpec

from source_dealhub import api
from source_dealhub.models import ResourceConfig
from source_dealhub.resources import (
    _with_had_rows,  # pyright: ignore[reportPrivateUsage]
)

from .test_api import (
    BASE,
    DETAILS_UNAVAILABLE,
    FakeHTTP,
    collect,
    needs_upgrade,
    page,
    quote_row,
)


def account(details: dict[int, Any]) -> FakeHTTP:
    """A DealHub account holding these quotes. A value is the quote's line item
    SKUs, or the body or error its detail request gets."""
    rows = {i: quote_row(i) for i in details}
    responses: dict[tuple[str, int | None], Any] = {
        (api.QUOTES_PATH, 0): page("quotes", list(rows.values()), 0, 50, False)
    }
    for i, row in rows.items():
        detail = details[i]
        if isinstance(detail, list):
            detail = {**row, "line_items": [{"sku": sku} for sku in detail]}
        responses[(f"/api/v2/quote/{row['dealhub_quote_id']}", None)] = detail
    return FakeHTTP(responses)


async def sync(
    snapshot: Callable[..., AsyncGenerator[BaseDocument, None]],
    accounts: list[FakeHTTP],
    output: io.BytesIO,
) -> None:
    """Run one snapshot per account, writing the connector's messages to output."""
    stopping = Task.Stopping()
    remaining = list(accounts)

    async def fetch(log: logging.Logger) -> AsyncGenerator[BaseDocument, None]:
        http = remaining.pop(0)
        if not remaining:
            stopping.event.set()
        async for doc in snapshot(http, BASE, log):
            yield doc

    await _binding_snapshot_task(
        CaptureBinding(
            collection=CollectionSpec(
                name="acmeCo/dealhub", key=["/_meta/row_id"], writeSchema={}
            ),
            resourceConfig=ResourceConfig(
                name="dealhub", interval=timedelta(microseconds=1)
            ),
            resourcePath=["dealhub"],
            stateKey="dealhub",
        ),
        0,
        fetch,
        None,
        Task(
            log=logging.getLogger(__name__),
            connector_status=MagicMock(),
            name="dealhub",
            output=output,
            stopping=stopping,
            tg=MagicMock(),
            transactor=Transactor(output),
            catalog_task_name="acmeCo/source-dealhub",
        ),
        BaseDocument(_meta=BaseDocument.Meta(op="d")),
    )


def commits(output: io.BytesIO) -> list[list[dict[str, Any]]]:
    """The documents of each committed snapshot. Uncommitted ones are dropped."""
    done: list[list[dict[str, Any]]] = []
    pending: list[dict[str, Any]] = []
    for line in output.getvalue().splitlines():
        message = json.loads(line)
        if "captured" in message:
            pending.append(message["captured"]["doc"])
        elif "checkpoint" in message:
            done.append(pending)
            pending = []
    return done


def stored(output: io.BytesIO) -> list[dict[str, Any]]:
    """The rows a destination holds after applying every commit in order."""
    rows: dict[int, dict[str, Any]] = {}
    for doc in (doc for commit in commits(output) for doc in commit):
        row_id = doc["_meta"]["row_id"]
        if doc["_meta"]["op"] == "d":
            del rows[row_id]
        else:
            rows[row_id] = doc
    return list(rows.values())


@pytest.mark.asyncio
async def test_deleted_quote_leaves_the_collection():
    output = io.BytesIO()
    await sync(
        api.snapshot_quotes,
        [account({1: [], 2: [], 3: []}), account({1: [], 3: []})],
        output,
    )
    deleted = [d for d in commits(output)[1] if d["_meta"]["op"] == "d"]
    assert [d["_meta"]["row_id"] for d in deleted] == [2]
    assert [row["dealhub_quote_id"] for row in stored(output)] == [
        quote_row(1)["dealhub_quote_id"],
        quote_row(3)["dealhub_quote_id"],
    ]


@pytest.mark.parametrize(
    "after, skus",
    [
        pytest.param({1: ["a"], 2: ["c"]}, ["a", "c"], id="line removed"),
        pytest.param({2: ["c"]}, ["c"], id="quote deleted"),
        # DealHub can start refusing a quote's details, and its line items go too.
        pytest.param({1: DETAILS_UNAVAILABLE, 2: ["c"]}, ["c"], id="quote refused"),
        pytest.param(
            {1: needs_upgrade(quote_row(1)), 2: ["c"]}, ["c"], id="needs upgrade"
        ),
    ],
)
@pytest.mark.asyncio
async def test_line_items_that_disappear_are_deleted(
    after: dict[int, Any], skus: list[str]
):
    output = io.BytesIO()
    await sync(
        api.snapshot_line_items,
        [account({1: ["a", "b"], 2: ["c"]}), account(after)],
        output,
    )
    assert [row["sku"] for row in stored(output)] == skus


@pytest.mark.asyncio
async def test_failed_snapshot_deletes_nothing():
    # Every detail request refused points at the token, so the sync fails and the
    # rows already stored stay as they were.
    quotes = range(api.MIN_QUOTES_TO_FAIL_ON_REFUSAL)
    output = io.BytesIO()
    with pytest.raises(RuntimeError, match="listed quotes"):
        await sync(
            api.snapshot_line_items,
            [
                account({i: [f"sku-{i}"] for i in quotes}),
                account({i: DETAILS_UNAVAILABLE for i in quotes}),
            ],
            output,
        )
    assert [row["sku"] for row in stored(output)] == [f"sku-{i}" for i in quotes]


@pytest.mark.asyncio
async def test_unchanged_account_commits_no_documents():
    # The second snapshot re-emits each row once, as its op goes from "c" to "u".
    output = io.BytesIO()
    await sync(api.snapshot_line_items, [account({1: ["a"]}) for _ in range(3)], output)
    assert [len(commit) for commit in commits(output)] == [1, 1, 0]


@pytest.mark.parametrize("snapshot", ["snapshot_quotes", "snapshot_line_items"])
@pytest.mark.asyncio
async def test_empty_quote_list_after_rows_deletes_nothing(snapshot: str):
    current: list[FakeHTTP] = []
    guarded = _with_had_rows(
        lambda log, had_rows: getattr(api, snapshot)(
            current[-1], BASE, log, had_rows=had_rows
        ),
        ResourceState(),
    )

    def next_account(http: FakeHTTP, _: str, log: logging.Logger):
        current.append(http)
        return guarded(log)

    output = io.BytesIO()
    with pytest.raises(RuntimeError, match="empty quote list"):
        await sync(next_account, [account({1: ["a"], 2: ["b"]}), account({})], output)
    assert len(stored(output)) == 2


@pytest.mark.parametrize("last_count, fails", [(2, True), (0, False), (None, False)])
@pytest.mark.asyncio
async def test_empty_quote_list_is_judged_by_the_checkpointed_count(
    last_count: int | None, fails: bool
):
    # After a restart, the only record of the last snapshot is the checkpoint.
    state = ResourceState.model_validate(
        {}
        if last_count is None
        else {
            "snapshot": {
                "updated_at": "2026-12-21T00:00:00Z",
                "last_count": last_count,
                "last_digest": "x",
            }
        }
    )
    fetch = _with_had_rows(
        lambda log, had_rows: api.snapshot_quotes(
            account({}),  # type: ignore[arg-type]
            BASE,
            log,
            had_rows=had_rows,
        ),
        state,
    )
    docs = collect(fetch(logging.getLogger(__name__)))
    if fails:
        with pytest.raises(RuntimeError, match="empty quote list"):
            await docs
    else:
        assert await docs == []


@pytest.mark.asyncio
async def test_refusing_the_only_quotes_with_line_items_deletes_nothing():
    # Too few refusals for the share check, but every stored row would go.
    others: dict[int, Any] = {i: [] for i in range(2, 11)}
    current: list[FakeHTTP] = []
    guarded = _with_had_rows(
        lambda log, had_rows: api.snapshot_line_items(
            current[-1],  # type: ignore[arg-type]
            BASE,
            log,
            had_rows=had_rows,
        ),
        ResourceState(),
    )

    def next_account(http: FakeHTTP, _: str, log: logging.Logger):
        current.append(http)
        return guarded(log)

    output = io.BytesIO()
    with pytest.raises(RuntimeError, match="the last snapshot had rows"):
        await sync(
            next_account,
            [
                account({1: ["a", "b"], **others}),
                account({1: DETAILS_UNAVAILABLE, **others}),
            ],
            output,
        )
    assert len(stored(output)) == 2
