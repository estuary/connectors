import asyncio
import json
import time
from datetime import UTC, datetime, timedelta
from functools import partial
from logging import getLogger
from typing import Any

import pytest
from pydantic import ValidationError

from source_rivo import api
from source_rivo.api import (
    PAGE_SIZE,
    RequestPacer,
    RivoClient,
    backfill_by_id,
    fetch_new_rows,
    fetch_window,
)
from source_rivo.models import (
    Customer,
    PointsRedemption,
    Referral,
    Reward,
    RivoObject,
)
from source_rivo.resources import INTERVAL, LOOKBACK_LAG, REFERRALS_LAG, all_resources

from .fake_rivo import FakeRivo

LOG = getLogger("test")


async def _collect(gen) -> tuple[list[Any], list[Any]]:
    docs, cursors = [], []
    async for item in gen:
        (docs if isinstance(item, RivoObject) else cursors).append(item)
    return docs, cursors


def collect(gen) -> tuple[list[Any], list[Any]]:
    return asyncio.run(_collect(gen))


def client(rivo: FakeRivo, capture_discount_codes: bool = False) -> RivoClient:
    return RivoClient(rivo, capture_discount_codes)


def read_new(rivo: FakeRivo, cursor: int, **kwargs: Any):
    return collect(
        fetch_new_rows(client(rivo, **kwargs), PointsRedemption, LOG, cursor)
    )


def read_referrals(rivo: FakeRivo, cursor: datetime, interval=INTERVAL, **kwargs: Any):
    window = fetch_window(
        client(rivo, **kwargs), Referral, REFERRALS_LAG, interval, LOG, cursor
    )
    return collect(window)


def redemption(**changes: Any) -> dict[str, Any]:
    return {"code": "SECRET", "refunded_at": None, "used_at": None, **changes}


def redemptions(count: int) -> FakeRivo:
    return FakeRivo(
        {"points_redemptions": {i: redemption() for i in range(1, count + 1)}}
    )


def run_backfill(
    rivo: FakeRivo, model=PointsRedemption, cutoff: Any = 10**9, page=None
):
    """Drive a backfill as the CDK does: call again with each page cursor until none is given."""
    docs = []
    while True:
        got, cursors = collect(backfill_by_id(client(rivo), model, LOG, page, cutoff))
        docs += got
        if not cursors:
            return docs
        page = cursors[-1]


# --- Paging and full reads ---


@pytest.mark.parametrize("count", [0, 1, PAGE_SIZE, PAGE_SIZE + 1, 2 * PAGE_SIZE, 601])
def test_every_row_is_read_once_across_pages(count):
    want = list(range(1, count + 1))
    rivo = redemptions(count)
    assert [d.id for d in run_backfill(rivo)] == want

    docs, _ = read_new(rivo, 0)
    assert [d.id for d in docs] == want

    rivo = FakeRivo({"rewards": {i: {} for i in want}})
    docs, _ = collect(client(rivo).rows(Reward, LOG))
    assert [d.id for d in docs] == want


@pytest.mark.parametrize("count", [0, PAGE_SIZE, 601])
def test_a_missing_next_link_does_not_cut_a_table_short(count):
    # Rivo's paging docs describe `next_since_id` and no `next`.
    class WithoutNext(FakeRivo):
        def respond(self, path, raw_params):
            page = json.loads(super().respond(path, raw_params))
            page["links"].pop("next", None)
            return json.dumps(page).encode()

    rivo = WithoutNext(redemptions(count).tables)
    assert [d.id for d in run_backfill(rivo)] == list(range(1, count + 1))


def test_backfill_resumes_past_a_row_deleted_mid_way():
    rivo = redemptions(601)
    first, cursors = collect(
        backfill_by_id(client(rivo), PointsRedemption, LOG, None, 601)
    )
    del rivo.tables["points_redemptions"][10]
    rest = run_backfill(rivo, cutoff=601, page=cursors[-1])
    assert [d.id for d in first + rest] == list(range(1, 602))


def test_backfill_stops_at_the_cutoff_where_new_rows_take_over():
    rivo = redemptions(300)
    cutoff = asyncio.run(client(rivo).newest_id(PointsRedemption, LOG))
    assert cutoff == 300
    rivo.tables["points_redemptions"][301] = redemption()

    assert [d.id for d in run_backfill(rivo, cutoff=cutoff)] == list(range(1, 301))
    docs, cursors = read_new(rivo, cutoff)
    assert ([d.id for d in docs], cursors) == ([301], [301])


def test_newest_id_of_an_empty_table_is_zero():
    rivo = FakeRivo({"customers": {}})
    assert asyncio.run(client(rivo).newest_id(Customer, LOG)) == 0


def test_refund_on_an_old_row_needs_the_full_read():
    rivo = redemptions(300)
    rivo.tables["points_redemptions"][5] = redemption(
        refunded_at="2026-12-28T21:50:31.769Z"
    )

    docs, cursors = read_new(rivo, 300)
    assert (docs, cursors) == ([], [])

    refunded = [
        d.id for d in run_backfill(rivo, cutoff=300) if d.attributes["refunded_at"]
    ]
    assert refunded == [5]


def test_out_of_order_rows_raise():
    class Unsorted(FakeRivo):
        def respond(self, path, raw_params):
            page = json.loads(super().respond(path, raw_params))
            page["data"].reverse()
            return json.dumps(page).encode()

    rivo = Unsorted(redemptions(3).tables)
    with pytest.raises(RuntimeError, match="out of order"):
        read_new(rivo, 0)


# --- Second reads and referral windows ---


def test_a_late_row_is_caught_by_the_lookback():
    now = datetime.now(tz=UTC)
    settled = (now - LOOKBACK_LAG - timedelta(minutes=2)).isoformat()
    rivo = FakeRivo(
        {
            "points_redemptions": {
                1: redemption(applied_at=(now - timedelta(days=2)).isoformat()),
                # Showed up after id 9 had been read.
                8: redemption(applied_at=settled),
                9: redemption(applied_at=settled),
                10: redemption(applied_at=now.isoformat()),
            }
        }
    )
    docs, _ = read_new(rivo, 9)
    assert [d.id for d in docs] == [10]

    start = now - LOOKBACK_LAG - timedelta(minutes=10)
    lookback = partial(
        fetch_window, client(rivo), PointsRedemption, LOOKBACK_LAG, INTERVAL, LOG
    )
    docs, cursors = collect(lookback(start))
    assert [d.id for d in docs] == [8, 9]

    # The next window is shorter than the interval, so it waits.
    seen = len(rivo.requests)
    assert collect(lookback(cursors[0])) == ([], [])
    assert len(rivo.requests) == seen


def test_referral_windows_meet_without_gap_or_overlap():
    now = datetime.now(tz=UTC).replace(microsecond=0)
    start = now - timedelta(hours=2)
    times = {
        1: start - timedelta(seconds=1),
        2: start,
        **{i: now - timedelta(hours=1) for i in range(3, 3 + PAGE_SIZE + 5)},
        999: now,  # too recent for this window
    }
    rivo = FakeRivo(
        {"referrals": {i: {"updated_at": t.isoformat()} for i, t in times.items()}}
    )
    docs, cursors = read_referrals(rivo, start)
    assert [d.id for d in docs] == list(range(2, 3 + PAGE_SIZE + 5))
    assert len(cursors) == 1 and start < cursors[0] < now

    docs, _ = read_referrals(rivo, cursors[0])
    assert docs == []


def test_referrals_do_not_checkpoint_inside_the_lag():
    rivo = FakeRivo({"referrals": {}})
    assert read_referrals(rivo, datetime.now(tz=UTC)) == ([], [])
    assert rivo.requests == []


def test_a_short_interval_does_not_poll_without_pause():
    # The CDK only sleeps after a poll that returns no cursor, so a window that has
    # only just opened must return none.
    rivo = FakeRivo({"referrals": {}})
    ten_seconds_open = datetime.now(tz=UTC) - REFERRALS_LAG - timedelta(seconds=10)
    assert read_referrals(rivo, ten_seconds_open, timedelta(seconds=30)) == ([], [])
    assert rivo.requests == []


def test_referral_backfill_does_not_use_the_updated_filter():
    rivo = FakeRivo(
        {"referrals": {i: {"updated_at": "2026-01-01T00:00:00Z"} for i in range(1, 4)}}
    )
    docs = run_backfill(rivo, model=Referral, cutoff=datetime.now(tz=UTC))
    assert [d.id for d in docs] == [1, 2, 3]
    assert not any("updated_at" in p for _, params in rivo.requests for p in params)


# --- What a row keeps ---


@pytest.mark.parametrize("capture", [False, True])
def test_discount_codes_follow_the_setting(capture):
    docs, _ = read_new(redemptions(1), 0, capture_discount_codes=capture)
    assert ("code" in docs[0].attributes) is capture

    old = (datetime.now(tz=UTC) - timedelta(hours=1)).isoformat()
    codes = {"referrer_discount_code": "A", "referred_discount_code": "B"}
    rivo = FakeRivo({"referrals": {1: {"updated_at": old, **codes}}})
    start = datetime.now(tz=UTC) - timedelta(days=1)
    docs, _ = read_referrals(rivo, start, capture_discount_codes=capture)
    assert (codes.keys() <= docs[0].attributes.keys()) is capture


def test_redemption_codes_are_dropped_wherever_they_are():
    # A customer's own refer-a-friend code isn't one Rivo issued to spend.
    customer = {"id": 1, "referral_code": "friend", "referral_url": "https://x/friend"}
    row = PointsRedemption.model_validate(
        {
            "id": 1,
            "type": "points_redemption",
            "attributes": redemption(
                gift_card_code="SECRET",
                reward={"id": 2, "code": "SECRET"},
                customer=customer,
            ),
        }
    )
    row.drop_discount_codes()
    assert row.attributes == {
        "refunded_at": None,
        "used_at": None,
        "reward": {"id": 2},
        "customer": customer,
    }


def test_referral_codes_are_dropped_wherever_they_are():
    row = Referral.model_validate(
        {
            "id": 1,
            "type": "referral",
            "discount_code": "SECRET",
            "links": {"self": "x", "coupon": "SECRET"},
            "attributes": {
                "status": "pending",
                "Code": "SECRET",
                "referred_discount_code": "SECRET",
                "referred_discount_code_used_at": None,
                "rewards": [{"id": 1, "coupon": "SECRET"}],
            },
        }
    )
    row.drop_discount_codes()
    assert row.model_dump(exclude={"meta_"}) == {
        "id": 1,
        "type": "referral",
        "links": {"self": "x"},
        "attributes": {
            "status": "pending",
            "referred_discount_code_used_at": None,
            "rewards": [{"id": 1}],
        },
    }
    assert "SECRET" not in row.model_dump_json()


def test_decimals_stay_numbers():
    rivo = FakeRivo({"rewards": {1: {"reward_value": 5.0}}})
    docs, _ = collect(client(rivo).rows(Reward, LOG))
    assert docs[0].attributes["reward_value"] == 5.0
    assert isinstance(docs[0].attributes["reward_value"], float)


def test_a_page_that_does_not_parse_keeps_its_contents_out_of_the_error():
    class Malformed(FakeRivo):
        def respond(self, path, raw_params):
            row = {"id": "not a number", "attributes": redemption(code="SECRETCODE")}
            return json.dumps({"data": [row, "SECRETCODE"], "links": {}}).encode()

    with pytest.raises(ValidationError) as err:
        read_new(Malformed({}), 0, capture_discount_codes=True)
    assert "SECRETCODE" not in str(err.value)
    assert "not a number" not in str(err.value)


# --- Request pacing ---


def test_concurrent_requests_are_spaced_out():
    async def run() -> list[float]:
        pacer, starts = RequestPacer(), []

        async def request() -> None:
            await pacer.wait()
            starts.append(time.monotonic())

        await asyncio.gather(*(request() for _ in range(6)))
        return starts

    starts = asyncio.run(run())
    gaps = [b - a for a, b in zip(starts, starts[1:], strict=False)]
    assert min(gaps) >= api.MIN_REQUEST_SPACING * 0.95


@pytest.fixture
def clock(monkeypatch) -> list[float]:
    """The pacer's clock, moved by hand through its only item."""
    now = [100.0]
    monkeypatch.setattr(api.time, "monotonic", lambda: now[0])
    return now


def pause(pacer: RequestPacer, clock: list[float]) -> float:
    return pacer._next_start - clock[0]


def test_each_429_doubles_the_pause_up_to_a_minute(clock):
    pacer, pauses = RequestPacer(), []
    for _ in range(8):
        clock[0] += 1
        pacer.record(429, started=clock[0])
        pauses.append(pause(pacer, clock))
        clock[0] = pacer._next_start
    assert pauses == [1, 2, 4, 8, 16, 32, 60, 60]


def test_a_burst_of_429s_counts_once(clock):
    pacer = RequestPacer()
    for _ in range(3):
        pacer.record(429, started=clock[0] - 0.5)
    assert pause(pacer, clock) == 1


def test_only_a_success_sent_after_the_429_resets_the_pause(clock):
    pacer = RequestPacer()
    pacer.record(429, started=clock[0])
    in_flight = clock[0] - 0.5
    pacer.record(200, started=in_flight)
    clock[0] += 5
    pacer.record(429, started=clock[0])
    assert pause(pacer, clock) == 2

    clock[0] += 5
    pacer.record(200, started=clock[0])
    clock[0] += 5
    pacer.record(429, started=clock[0])
    assert pause(pacer, clock) == 1


# --- Defaults ---


def test_every_stream_that_changes_in_place_is_read_in_full_daily():
    resources = all_resources(client(FakeRivo({})))
    schedules = {r.name: r.initial_config.schedule for r in resources}
    assert schedules == {
        "customers": "0 0 * * *",
        "points_events": "0 0 * * *",
        "points_redemptions": "0 0 * * *",
        "referrals": "0 0 * * *",
        "rewards": "",
        "earning_rules": "",
        "vip_tiers": "",
    }
