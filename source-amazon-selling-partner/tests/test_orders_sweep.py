import logging
from datetime import datetime, timedelta
from typing import Any, cast

import pytest
from pydantic import ValidationError

from source_amazon_selling_partner import api, resources
from source_amazon_selling_partner.client import Operation, Priority
from source_amazon_selling_partner.models import EndpointConfig, Order, ResourceState

from .fake_amazon import FakeAmazon, order
from .helpers import (
    LOG,
    MARKETPLACES,
    NOW,
    Binding,
    CheckpointingTask,
    FrozenDatetime,
    client_for,
    collect,
    make_config,
)

LOOKBACK = timedelta(hours=48)


# Guards that orders_lookback takes ISO 8601 durations of an hour or more and defaults to 48 hours.
@pytest.mark.parametrize("value", ["PT1H", "PT48H", "P7D"])
def test_orders_lookback_accepts_iso_duration(value: str):
    assert EndpointConfig.Advanced.model_validate({"orders_lookback": value}).orders_lookback >= timedelta(hours=1)
    assert EndpointConfig.Advanced.model_validate({}).orders_lookback == LOOKBACK


# Guards that orders_lookback rejects durations under an hour, negative or unparseable.
@pytest.mark.parametrize("value", ["PT59M", "PT0S", "-P1D", "invalid"])
def test_orders_lookback_rejects_invalid_duration(value: str):
    with pytest.raises(ValidationError):
        EndpointConfig.Advanced.model_validate({"orders_lookback": value})


# Guards that late and slow sweep runs still request back-to-back ranges, no gap or overlap.
@pytest.mark.asyncio
async def test_sweep_ranges_chain_when_runs_are_late_and_slow(monkeypatch: pytest.MonkeyPatch):
    fake = FakeAmazon(now=NOW, orders=[])
    monkeypatch.setattr(api, "now", lambda: fake.now)
    client = client_for(fake)
    covered = NOW - LOOKBACK - timedelta(days=1)
    first = covered
    ranges = []
    original_get = client.get

    async def get(log: logging.Logger, operation: Operation, path: str, params: dict[str, Any], priority: Priority):
        result = await original_get(log, operation, path, params, priority)
        fake.now += timedelta(hours=8)
        return result

    monkeypatch.setattr(client, "get", get)
    for delay in [timedelta(), timedelta(days=3), timedelta(days=4)]:
        fake.now += delay
        horizon = api.floor_to_tick(fake.now - LOOKBACK)
        before = len(fake.requests)
        out = await collect(api.fetch_orders_sweep(
            client, MARKETPLACES, LOOKBACK, timedelta(hours=12), LOG, covered
        ))
        assert out[-1] == horizon
        assert all(a < b for a, b in zip([covered] + out, out))
        for request in fake.requests[before:]:
            ranges.append((datetime.fromisoformat(request["lastUpdatedAfter"]),
                           datetime.fromisoformat(request["lastUpdatedBefore"])))
        covered = out[-1]
    assert ranges[0][0] == first
    assert all(lo == previous_hi for (_, previous_hi), (lo, _) in zip(ranges, ranges[1:]))
    assert ranges[-1][1] == covered


# Guards that the sweep finds an order that became searchable up to orders_lookback late.
@pytest.mark.asyncio
@pytest.mark.parametrize("delay", [timedelta(hours=2), LOOKBACK])
async def test_sweep_emits_orders_indexed_up_to_lookback_late(monkeypatch: pytest.MonkeyPatch, delay: timedelta):
    updated = NOW - LOOKBACK
    fake = FakeAmazon(now=NOW, orders=[order("late", updated, updated)],
                      order_index_delays={"late": delay})
    monkeypatch.setattr(api, "now", lambda: fake.now)
    out = await collect(api.fetch_orders_sweep(
        client_for(fake), MARKETPLACES, LOOKBACK, timedelta(days=1), LOG,
        updated - timedelta(days=1),
    ))
    assert [o.orderId for o in out if isinstance(o, Order)] == ["late"]
    assert out[-1] == updated


# Guards that sweep windows meet with no gap: orders at a seam, a tick after it, and at the end.
@pytest.mark.asyncio
async def test_sweep_includes_window_seams_and_range_end(monkeypatch: pytest.MonkeyPatch):
    end = NOW - LOOKBACK
    covered = end - timedelta(days=2)
    seam = covered + timedelta(days=1)
    fake = FakeAmazon(now=NOW, orders=[
        order("seam", covered, seam),
        order("after-seam", covered, seam + api.TICK),
        order("end", covered, end),
    ])
    monkeypatch.setattr(api, "now", lambda: fake.now)
    out = await collect(api.fetch_orders_sweep(
        client_for(fake), MARKETPLACES, LOOKBACK, timedelta(days=1), LOG, covered
    ))
    assert [o.orderId for o in out if isinstance(o, Order)] == ["seam", "seam", "after-seam", "end"]
    assert [item for item in out if isinstance(item, datetime)] == [seam, end]
    assert fake.requests[1]["lastUpdatedAfter"] == api.to_iso(seam)
    assert fake.requests[-1]["lastUpdatedBefore"] == api.to_iso(end)


# Guards that a restart resumes the sweep at the end of the last checkpointed window.
@pytest.mark.asyncio
async def test_restart_resumes_after_last_complete_window(monkeypatch: pytest.MonkeyPatch):
    start = NOW - LOOKBACK - timedelta(days=3)
    fake = FakeAmazon(now=NOW, orders=[
        order(str(i), start, start + timedelta(days=i, hours=1)) for i in range(3)
    ])
    monkeypatch.setattr(api, "now", lambda: fake.now)
    client = client_for(fake)
    gen = api.fetch_orders_sweep(client, MARKETPLACES, LOOKBACK, timedelta(days=1), LOG, start)
    assert cast(Order, await anext(gen)).orderId == "0"
    checkpoint = cast(datetime, await anext(gen))
    saved = ResourceState.Incremental.model_validate_json(
        ResourceState.Incremental(cursor=checkpoint).model_dump_json()
    ).cursor
    saved = cast(datetime, saved)
    assert saved == start + timedelta(days=1)
    assert cast(Order, await anext(gen)).orderId == "1"
    await gen.aclose()

    fake.now += timedelta(days=2)
    before = len(fake.requests)
    resumed = await collect(api.fetch_orders_sweep(
        client, MARKETPLACES, LOOKBACK, timedelta(days=1), LOG, saved
    ))
    assert [o.orderId for o in resumed if isinstance(o, Order)] == ["1", "2"]
    assert fake.requests[before]["lastUpdatedAfter"] == api.to_iso(saved)
    assert resumed[-1] == fake.now - LOOKBACK


# Guards that the sweep sends nothing until a whole window, here one day, is due.
@pytest.mark.asyncio
async def test_no_request_before_a_full_day_is_due(monkeypatch: pytest.MonkeyPatch):
    fake = FakeAmazon(now=NOW, orders=[])
    monkeypatch.setattr(api, "now", lambda: fake.now)
    covered = NOW - LOOKBACK
    client = client_for(fake)
    for delay in [timedelta(), timedelta(days=1) - api.TICK]:
        fake.now = NOW + delay
        assert await collect(api.fetch_orders_sweep(
            client, MARKETPLACES, LOOKBACK, timedelta(days=1), LOG, covered
        )) == []
    assert fake.requests == []
    fake.now = NOW + timedelta(days=1)
    assert await collect(api.fetch_orders_sweep(
        client, MARKETPLACES, LOOKBACK, timedelta(days=1), LOG, covered
    )) == [covered + timedelta(days=1)]


# Guards that the sweep halves on a rejected token and uses backfill rate-limit priority.
@pytest.mark.asyncio
async def test_sweep_reuses_token_halving_and_backfill_priority(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(api, "now", lambda: NOW)
    covered = NOW - LOOKBACK - timedelta(days=1)
    fake = FakeAmazon(now=NOW, orders=[
        order(str(i), covered, covered + timedelta(minutes=i + 1)) for i in range(4)
    ], expire_token_once=True)
    client = client_for(fake)
    priorities = []
    original_get = client.get

    async def get(log: logging.Logger, operation: Operation, path: str, params: dict[str, Any], priority: Priority):
        priorities.append(priority)
        return await original_get(log, operation, path, params, priority)

    monkeypatch.setattr(client, "get", get)
    out = await collect(api.fetch_orders_sweep(
        client, MARKETPLACES, LOOKBACK, timedelta(days=1), LOG, covered
    ))
    assert {o.orderId for o in out if isinstance(o, Order)} == {"0", "1", "2", "3"}
    assert set(priorities) == {Priority.BACKFILL}
    assert fake.requests[2]["lastUpdatedBefore"] < fake.requests[0]["lastUpdatedBefore"]
    assert out[-1] == NOW - LOOKBACK


# Guards that the first sweep reads updates from before the capture started that Amazon
# made searchable only after the backfill had read their creation window.
@pytest.mark.asyncio
async def test_first_sweep_reads_updates_indexed_after_the_backfill(monkeypatch: pytest.MonkeyPatch):
    cutoff = NOW
    updated = cutoff - timedelta(hours=1)
    fake = FakeAmazon(now=NOW, orders=[order("late", updated, updated)], order_index_delays={"late": timedelta(hours=3)})
    monkeypatch.setattr(resources, "datetime", FrozenDatetime(cutoff))
    monkeypatch.setattr(api, "now", lambda: fake.now)
    client = client_for(fake)
    state = resources.raw_orders(LOG, client, make_config(MARKETPLACES, start_date="2026-01-01T00:00:00Z")).initial_state

    fake.now = cutoff + timedelta(minutes=5)
    first = await collect(api.backfill_orders(
        client, MARKETPLACES, cutoff - timedelta(days=1), timedelta(days=1), LOG,
        api.to_iso(cutoff - timedelta(days=1)), cutoff,
    ))
    assert [o for o in first if isinstance(o, Order)] == []

    fake.now = cutoff + LOOKBACK
    swept = await collect(api.fetch_orders_sweep(
        client, MARKETPLACES, LOOKBACK, timedelta(days=1), LOG, state.inc[resources.SWEEP].cursor
    ))
    assert [o.orderId for o in swept if isinstance(o, Order)] == ["late"]


# Guards that the first sweep starts its lookback before the cutoff, but never before start_date.
@pytest.mark.parametrize("start_offset, sweep_offset", [
    (timedelta(days=-30), -LOOKBACK),
    (timedelta(hours=-6), timedelta(hours=-6)),
    # A start inside a second rounds up, as the backfill's does.
    (timedelta(hours=-6, milliseconds=500), timedelta(hours=-6, seconds=1)),
    (timedelta(days=2), timedelta()),
])
def test_initial_sweep_starts_at_its_lower_bound(monkeypatch: pytest.MonkeyPatch, start_offset: timedelta, sweep_offset: timedelta):
    monkeypatch.setattr(resources, "datetime", FrozenDatetime(NOW))
    config = make_config(MARKETPLACES, start_date=(NOW + start_offset).isoformat())
    state = resources.raw_orders(LOG, client_for(FakeAmazon(now=NOW, orders=[])), config).initial_state
    assert state.inc[resources.SWEEP].cursor == NOW + sweep_offset
    assert state.inc[resources.REALTIME].cursor == NOW - api.TICK


# Guards that a scheduled backfill, which the CDK ends at the oldest cursor (the sweep's),
# reads up to the realtime pass. With a start_date inside the sweep's lookback it would
# otherwise read nothing.
@pytest.mark.asyncio
async def test_scheduled_orders_backfill_reads_up_to_realtime(monkeypatch: pytest.MonkeyPatch):
    start = NOW - timedelta(hours=6)
    recorded: dict[str, Any] = {}
    monkeypatch.setattr(resources, "open_binding", lambda *args, **kwargs: recorded.update(kwargs))  # pyright: ignore
    monkeypatch.setattr(resources, "datetime", FrozenDatetime(NOW - timedelta(hours=1)))
    monkeypatch.setattr(api, "now", lambda: NOW)
    fake = FakeAmazon(now=NOW, orders=[order("o", start + timedelta(hours=1), start + timedelta(hours=1))])
    resource = resources.raw_orders(LOG, client_for(fake), make_config(MARKETPLACES, start_date=api.to_iso(start)))
    state = resource.initial_state.model_copy(deep=True)
    state.is_connector_initiated = True
    state.backfill.cutoff = state.inc[resources.SWEEP].cursor
    await resource.open(Binding(), 0, state, CheckpointingTask(state), [])  # type: ignore[arg-type,misc]
    out = await collect(recorded["fetch_page"](LOG, state.backfill.next_page, state.backfill.cutoff))
    assert [o.orderId for o in out if isinstance(o, Order)] == ["o"]
