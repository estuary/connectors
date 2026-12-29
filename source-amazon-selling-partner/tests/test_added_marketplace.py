"""Marketplaces added to a running capture, run through the CDK from the state each run saves."""

import json
import logging
from datetime import datetime, timedelta
from typing import Any

import pytest

from source_amazon_selling_partner import api, resources

from .fake_amazon import FakeAmazon, order, order_line, sales_and_traffic_day
from .helpers import LOG, NOW, make_config
from .run_capture import RunCapture, Session

US = "ATVPDKIKX0DER"
CANADA = "A2EUQ1WTGCTBG2"
MEXICO = "A1AM78C64UM0Y8"
DAY = timedelta(days=1)
# Long enough that every stream's backfill takes several windows.
START = NOW - 70 * DAY
BEFORE = NOW - 5 * DAY
STREAMS = ["raw_orders", "all_orders", "sales_and_traffic_by_date"]
# How many days before NOW each marketplace sold something.
SALES = [65, 40, 33, 12]


@pytest.fixture
def run_capture(monkeypatch: pytest.MonkeyPatch) -> RunCapture:
    return RunCapture(monkeypatch)


def region() -> FakeAmazon:
    """A seller with an order, an order line and a day of sales on each of SALES, in three marketplaces."""
    fake = FakeAmazon(now=NOW, orders=[], filter_marketplaces=True, page_size=100)
    for marketplace in (US, CANADA, MEXICO):
        for days in SALES:
            sold = NOW - days * DAY
            fake.orders.append({**order(f"{marketplace}-{days}", sold, sold), "salesChannel": {"marketplaceId": marketplace}})
            fake.order_lines.append({**order_line(f"{marketplace}-{days}", sold), "marketplace": marketplace})
        fake.sales_and_traffic[marketplace] = [
            sales_and_traffic_day((NOW - days * DAY).date().isoformat()) for days in SALES
        ]
    return fake


def captured(name: str, *sessions: Session) -> set[tuple[str, int]]:
    """The marketplace and day of everything a stream captured, as listed in SALES."""
    documents = [document for session in sessions for document in session.documents(name)]
    if name == "sales_and_traffic_by_date":
        return {(d["marketplaceId"], (NOW.date() - datetime.fromisoformat(d["date"]).date()).days) for d in documents}
    order_ids = [d["orderId" if name == "raw_orders" else "amazon-order-id"].rsplit("-", 1) for d in documents]
    return {(marketplace, int(days)) for marketplace, days in order_ids}


def history(*marketplaces: str) -> set[tuple[str, int]]:
    return {(marketplace, days) for marketplace in marketplaces for days in SALES}


def cursors(session: Session, name: str) -> Any:
    return session.stream(name)["inc"]


# Guards that an added marketplace's history is captured, once, and that this is logged.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_an_added_marketplace_gets_its_history(run_capture: RunCapture, name: str, caplog: pytest.LogCaptureFixture):
    fake = region()
    first = await run_capture(fake, [name], BEFORE, [US], start_date=START)
    assert captured(name, first) == history(US)

    with caplog.at_level(logging.INFO):
        second = await run_capture(fake, [name], NOW, [CANADA, US], first.state, start_date=START)
    assert history(CANADA) <= captured(name, second)
    (logged,) = [r for r in caplog.records if "marketplaces were added" in r.message]
    assert isinstance(logged.args, dict)
    assert (logged.args["stream"], logged.args["added"]) == (name, [CANADA])
    assert "Start Date is blank" not in caplog.text

    # Loaded now, so nothing old is read again, whatever order the marketplaces are listed in.
    third = await run_capture(fake, [name], NOW + DAY, [US, CANADA], second.state, start_date=START)
    assert not captured(name, third) & {(CANADA, 65), (CANADA, 40)}


# Guards that the first thing saved is the new list with the backfill, and that no cursor moves with it.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_incremental_cursors_stay_where_they_are(run_capture: RunCapture, name: str):
    fake = region()
    first = await run_capture(fake, [name], BEFORE, [US], start_date=START)
    added = await run_capture(fake, [name], NOW, [US, CANADA], first.state, start_date=START, crash_after=1)

    assert added.documents(name) == []
    assert cursors(added, name) == cursors(first, name)
    state = added.stream(name)
    assert state["marketplaces"] == sorted([US, CANADA])
    realtime = cursors(first, name).get("realtime", cursors(first, name))
    assert state["backfill"]["cutoff"] == realtime["cursor"]


# Guards that an order updated while the capture was stopped, and too old for the backfill, isn't skipped.
@pytest.mark.asyncio
async def test_updates_made_while_stopped_are_still_read(run_capture: RunCapture):
    fake = region()
    first = await run_capture(fake, ["raw_orders"], BEFORE, [US], start_date=START)
    fake.orders.append(order(f"{US}-90", NOW - 90 * DAY, NOW - 4 * DAY))
    second = await run_capture(fake, ["raw_orders"], NOW, [US, CANADA], first.state, start_date=START)
    assert (US, 90) in captured("raw_orders", second)


# Guards that a crash at any point, the first save included, leaves no gap.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_a_crash_while_adding_leaves_no_gap(run_capture: RunCapture, name: str):
    fake = region()
    first = await run_capture(fake, [name], BEFORE, [US], start_date=START)
    for checkpoints in range(1, 7):
        crashed = await run_capture(fake, [name], NOW, [US, CANADA], first.state, start_date=START, crash_after=checkpoints)
        resumed = await run_capture(fake, [name], NOW, [US, CANADA], crashed.state, start_date=START)
        assert history(CANADA) <= captured(name, crashed, resumed), checkpoints


# Guards that adding a marketplace while a backfill runs still loads all of both marketplaces.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_adding_while_a_backfill_is_running(run_capture: RunCapture, name: str):
    fake = region()
    reached = set()
    for checkpoints in range(1, 7):
        stopped = await run_capture(fake, [name], BEFORE, [US], start_date=START, crash_after=checkpoints)
        backfill = stopped.stream(name).get("backfill")
        if backfill:
            reached.add(backfill["next_page"])
        added = await run_capture(fake, [name], NOW, [US, CANADA], stopped.state, start_date=START)
        assert history(CANADA) <= captured(name, added), checkpoints
        assert history(US) <= captured(name, stopped, added), checkpoints
    # The backfill was caught both before its first window and after one.
    assert len(reached) > 1


# Guards that adding one keeps what a running backfill has left to read, though a blank Start Date
# has since moved past it.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_a_blank_start_date_that_moved_leaves_no_gap(run_capture: RunCapture, name: str):
    fake = region()
    stopped = await run_capture(fake, [name], NOW - 25 * DAY, [US], crash_after=1)
    # Then: 30 days before that run, which is 55 before this one.
    added = await run_capture(fake, [name], NOW, [US, CANADA], stopped.state)
    assert {(US, 40), (US, 33), (US, 12), (CANADA, 40)} <= captured(name, stopped, added)


# Guards that a second marketplace added before the first one's backfill ends loses neither.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_adding_two_marketplaces_one_after_the_other(run_capture: RunCapture, name: str):
    fake = region()
    first = await run_capture(fake, [name], BEFORE, [US], start_date=START)
    one = await run_capture(fake, [name], NOW, [US, CANADA], first.state, start_date=START, crash_after=2)
    two = await run_capture(fake, [name], NOW, [US, CANADA, MEXICO], one.state, start_date=START)
    assert history(CANADA, MEXICO) <= captured(name, one, two)


# Guards that state from before the list was kept saves it without a backfill, and that later additions count.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_state_without_a_marketplace_list(run_capture: RunCapture, name: str):
    fake = region()
    first = await run_capture(fake, [name], BEFORE, [US], start_date=START)
    first.stream(name).pop("marketplaces", None)

    second = await run_capture(fake, [name], NOW, [US], first.state, start_date=START)
    assert not captured(name, second) & {(US, 65), (US, 40)}
    assert second.stream(name)["marketplaces"] == [US]
    third = await run_capture(fake, [name], NOW + DAY, [US, CANADA], second.state, start_date=START)
    assert history(CANADA) <= captured(name, third)


# Guards that a marketplace removed and added back counts as new, since its updates were missed meanwhile.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_a_marketplace_added_back_is_loaded_again(run_capture: RunCapture, name: str):
    fake = region()
    both = await run_capture(fake, [name], BEFORE - 2 * DAY, [US, CANADA], start_date=START)
    removed = await run_capture(fake, [name], BEFORE, [US], both.state, start_date=START)
    assert not captured(name, removed) & {(US, 65), (US, 40)}
    assert removed.stream(name)["marketplaces"] == [US]
    back = await run_capture(fake, [name], NOW, [US, CANADA], removed.state, start_date=START)
    assert history(CANADA) <= captured(name, back)


# Guards that a blank Start Date warns that older history is left out.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_a_blank_start_date_warns(run_capture: RunCapture, name: str, caplog: pytest.LogCaptureFixture):
    fake = region()
    first = await run_capture(fake, [name], BEFORE, [US])
    with caplog.at_level(logging.WARNING):
        second = await run_capture(fake, [name], NOW, [US, CANADA], first.state)
    assert (CANADA, 12) in captured(name, second) and (CANADA, 40) not in captured(name, second)
    assert "only the last 30 days" in caplog.text


# Guards which streams keep the list. Finances and settlements already cover the whole region, and
# catalog_items reads every configured marketplace at each refresh (see test_catalog_backfill).
@pytest.mark.asyncio
async def test_only_streams_that_would_miss_history_keep_the_list():
    every = await resources.all_resources(LOG, region(), make_config([US, CANADA]))  # type: ignore[arg-type]
    kept = {resource.name: resource.initial_state.marketplaces for resource in every}
    assert {name for name, marketplaces in kept.items() if marketplaces is not None} == set(STREAMS)


# Guards that a requested backfill loads the added marketplace without a second one.
@pytest.mark.asyncio
@pytest.mark.parametrize("name", STREAMS)
async def test_adding_with_a_manual_backfill(run_capture: RunCapture, name: str, caplog: pytest.LogCaptureFixture):
    fake = region()
    first = await run_capture(fake, [name], BEFORE, [US], start_date=START)
    with caplog.at_level(logging.INFO):
        second = await run_capture(
            fake, [name], NOW, [US, CANADA], {**first.state, "backfillRequests": {name: True}}, start_date=START
        )
    assert history(US, CANADA) <= captured(name, second)
    assert "marketplaces were added" not in caplog.text


def newest(documents: list[dict[str, Any]], key: list[str], newer_by: str | None) -> dict[Any, dict[str, Any]]:
    """What a collection keeps: per key, the copy with the largest `newer_by`, or the last one written."""
    kept: dict[Any, dict[str, Any]] = {}
    for document in documents:
        at = tuple(json.dumps(document[field]) for field in key)
        if at not in kept or newer_by is None or document[newer_by] >= kept[at][newer_by]:
            kept[at] = document
    return kept


# Guards that whichever of the backfill and the incremental sync commits last, the newer copy is kept.
@pytest.mark.asyncio
@pytest.mark.parametrize("backfill_last", [True, False])
async def test_older_copies_do_not_replace_newer_ones(run_capture: RunCapture, backfill_last: bool):
    fake = region()
    first = await run_capture(fake, STREAMS, BEFORE, [US], start_date=START)
    # Read by the backfill as it was...
    stale = await run_capture(fake, STREAMS, NOW - 2 * DAY, [US, CANADA], first.state, start_date=START)
    # ...then changed, and read by the incremental sync.
    changed = NOW - DAY
    fake.orders = [{**o, "lastUpdatedTime": api.to_iso(changed)} if o["orderId"] == f"{US}-12" else o for o in fake.orders]
    fake.order_lines.append({**order_line(f"{US}-12", changed, price="99.00"), "marketplace": US})
    fake.sales_and_traffic[US][-1] = sales_and_traffic_day((NOW - 12 * DAY).date().isoformat(), sales=99.0)
    fresh = await run_capture(fake, STREAMS, NOW, [US, CANADA], stale.state, start_date=START)

    def written(name: str) -> list[dict[str, Any]]:
        sessions = [fresh, stale] if backfill_last else [stale, fresh]
        return [document for session in sessions for document in session.documents(name)]

    orders = newest(written("raw_orders"), ["orderId"], "lastUpdatedTime")
    assert orders[(json.dumps(f"{US}-12"),)]["lastUpdatedTime"] == "2026-02-28T12:00:00.000000Z"

    days = newest(written("sales_and_traffic_by_date"), ["marketplaceId", "date"], "reportCreatedTime")
    day = days[(json.dumps(US), json.dumps((NOW - 12 * DAY).date().isoformat()))]
    assert day["salesByDate"]["orderedProductSales"]["amount"] == 99.0

    # Every report's rows are kept, and the newest report has the current one.
    lines = newest(written("all_orders"), ["reportId", "rowNumber"], None).values()
    current = max((line for line in lines if line["amazon-order-id"] == f"{US}-12"), key=lambda line: line["reportCreatedTime"])
    assert current["item-price"] == "99.00"
