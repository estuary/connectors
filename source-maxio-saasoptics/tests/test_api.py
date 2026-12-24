"""Unit tests for the fetch layer, against an in-memory stand-in for Maxio Core.

There is no test account: the only account available is a customer's
production account, so `tests/test_snapshots.py` covers spec and discover only.
The stand-in filters, counts and pages the way the redacted probes found the
real API does:

  - `<field>__gte` and `<field>__lte` are inclusive and compare naive server
    times to the microsecond; a record whose field is null never matches;
  - `count` counts every match, and `next` is null on the last page;
  - pages hold at most 100 records, and some lists ignore a smaller
    `page_size`.

The first full capture of that account added what the probes hadn't reached:
thousands of records can share one change timestamp.
"""

import asyncio
import gc
import json
import logging
import random
from types import SimpleNamespace
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from estuary_cdk.capture.common import is_recurring_fetch_page_fn
from estuary_cdk.http import HTTPSession

import source_maxio_saasoptics.api as api
from source_maxio_saasoptics.api import (
    PAGE_SIZE,
    TICK,
    VISIBILITY_LAG,
    backfill_records,
    fetch_changes,
    snapshot_accounts,
)
from source_maxio_saasoptics.models import (
    Account,
    Contract,
    Deletion,
    Invoice,
    Transaction,
)
from source_maxio_saasoptics.server_time import format_server_time, to_server_time

LOG = logging.getLogger(__name__)
URL = "https://app.saasoptics.com/ns/api/v1.0/contracts/"
NOW = datetime(2026, 7, 1, 16, 0, tzinfo=UTC)
FIVE_MINUTES = timedelta(minutes=5)
# Bodies arrive in pieces this size, so records and values straddle chunks.
BODY_CHUNK_BYTES = 1000


class FakeMaxio:
    """Stand-in for HTTPSession serving one Maxio Core list."""

    def __init__(
        self,
        records: list[dict[str, Any]],
        honors_page_size: bool = True,
        before_request: Callable[["FakeMaxio"], None] | None = None,
        unstable_order: bool = False,
        unreadable: frozenset[int] = frozenset(),
    ):
        self.records = records
        self.honors_page_size = honors_page_size
        self.before_request = before_request
        # Orders each request's matches differently, as lists without a stable
        # default order do.
        self.shuffler = random.Random(7) if unstable_order else None
        # Ids counted but never returned in a page.
        self.unreadable = unreadable
        self.requests: list[dict[str, Any]] = []
        # Records sent in response bodies, wanted or not.
        self.records_sent = 0
        self.in_flight = 0
        self.most_in_flight = 0

    async def request_stream(
        self,
        log: logging.Logger,
        url: str,
        method: str = "GET",
        params: dict[str, Any] | None = None,
        **kwargs: Any,
    ):
        params = dict(params or {})
        self.requests.append(params)
        if self.before_request:
            self.before_request(self)
        self.in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self.in_flight)
        # Lets the other requests in flight start before this one answers.
        await asyncio.sleep(0)
        self.in_flight -= 1

        matches = sorted(
            (r for r in self.records if _matches(r, params)), key=lambda r: r["id"]
        )
        if self.shuffler:
            self.shuffler.shuffle(matches)
        if params.get("sort") == "-auditentry__modified":
            # Newest first, after the records with no timestamp, in whatever
            # order those came.
            def stamp(r: dict[str, Any]) -> str:
                return (r.get("auditentry") or {}).get("modified") or "9999"

            matches.sort(key=stamp, reverse=True)
        size = PAGE_SIZE
        if self.honors_page_size and "page_size" in params:
            size = min(int(params["page_size"]), PAGE_SIZE)
        page = int(params.get("page", 1))
        results = [
            r for r in matches[(page - 1) * size : page * size] if r["id"] not in self.unreadable
        ]
        self.records_sent += len(results)
        more = page * size < len(matches)
        body = json.dumps(
            {
                "count": len(matches),
                "next": f"{url}?page={page + 1}" if more else None,
                "previous": None,
                "results": results,
            }
        ).encode()

        async def gen() -> AsyncGenerator[bytes, None]:
            for start in range(0, len(body), BODY_CHUNK_BYTES):
                yield body[start : start + BODY_CHUNK_BYTES]

        return {}, gen


def _matches(record: dict[str, Any], params: dict[str, Any]) -> bool:
    for key, bound in params.items():
        if not key.endswith(("__gte", "__lte")):
            continue
        value: Any = record
        for part in key[:-5].split("__"):
            value = value.get(part) if isinstance(value, dict) else None
        if value is None:
            return False
        if key.endswith("__gte") and value < bound:
            return False
        if key.endswith("__lte") and value > bound:
            return False
    return True


def session(fake: FakeMaxio) -> HTTPSession:
    return cast(HTTPSession, fake)


def stamped(at: datetime) -> str:
    return format_server_time(to_server_time(at))


def contract(contract_id: int, at: datetime) -> dict[str, Any]:
    return {"id": contract_id, "modified": stamped(at), "name": f"contract {contract_id}"}


async def collect(gen: AsyncGenerator[Any, None]) -> list[Any]:
    return [item async for item in gen]


async def drive(
    fetch_page: Callable[[Any], AsyncGenerator[Any, None]],
) -> tuple[list[Any], int]:
    """Every document of a backfill called the way the CDK calls it: again
    from the last PageCursor, until a call yields none. Also the calls made."""
    documents: list[Any] = []
    page = None
    calls = 0
    while True:
        calls += 1
        checkpointed = False
        async for item in fetch_page(page):
            if isinstance(item, str):
                page = item
                checkpointed = True
            else:
                documents.append(item)
        if not checkpointed:
            return documents, calls


async def backfill(
    http: FakeMaxio, model: Any, start: datetime, cutoff: datetime
) -> list[Any]:
    documents, _ = await drive(
        lambda page: backfill_records(session(http), URL, model, start, LOG, page, cutoff)
    )
    return documents


@pytest.fixture
def frozen_now(monkeypatch: pytest.MonkeyPatch) -> Callable[[datetime], None]:
    def freeze(at: datetime) -> None:
        monkeypatch.setattr(api, "_now", lambda: at)

    freeze(NOW)
    return freeze


@pytest.fixture
def small_ranges(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ranges of a page or two, so a few hundred records take several."""
    monkeypatch.setattr(api, "MAX_RANGE_RECORDS", 2 * PAGE_SIZE)
    monkeypatch.setattr(api, "TARGET_RANGE_RECORDS", PAGE_SIZE)


@pytest.mark.asyncio
async def test_window_holding_several_pages_is_read_page_by_page(frozen_now: Callable[[datetime], None]):
    cursor = NOW - timedelta(hours=1)
    records = [contract(i, cursor + timedelta(seconds=10 * i)) for i in range(1, 251)]
    http = FakeMaxio(records)

    items = await collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))

    assert [i.id for i in items[:-1]] == list(range(1, 251))
    assert [r.get("page", 1) for r in http.requests] == [1, 2, 3]
    assert http.records_sent == 250
    assert items[-1] == NOW - VISIBILITY_LAG


@pytest.mark.asyncio
async def test_window_holding_too_many_records_is_read_in_ranges(
    frozen_now: Callable[[datetime], None], small_ranges: None
):
    cursor = NOW - timedelta(hours=1)
    records = [contract(i, cursor + timedelta(seconds=3 * i)) for i in range(1, 1001)]
    http = FakeMaxio(records)

    items = await collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))

    documents = [i for i in items if isinstance(i, Contract)]
    assert [d.id for d in documents] == list(range(1, 1001))
    checkpoints = [i for i in items if isinstance(i, datetime)]
    assert len(checkpoints) > 4
    assert checkpoints == sorted(set(checkpoints))
    assert checkpoints[-1] == NOW - VISIBILITY_LAG
    assert isinstance(items[-1], datetime)


@pytest.mark.asyncio
async def test_window_bounds_exclude_the_cursor_and_include_the_horizon(frozen_now: Callable[[datetime], None]):
    cursor = NOW - timedelta(minutes=30)
    horizon = NOW - VISIBILITY_LAG
    records = [
        contract(1, cursor),
        contract(2, cursor + TICK),
        contract(3, horizon),
        contract(4, horizon + TICK),
    ]
    http = FakeMaxio(records)

    items = await collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))

    assert [i.id for i in items if isinstance(i, Contract)] == [2, 3]


@pytest.mark.asyncio
async def test_poll_called_again_at_once_waits_for_a_whole_interval(frozen_now: Callable[[datetime], None]):
    # The last poll's cursor is VISIBILITY_LAG old, which is no less than the
    # default interval, so the CDK calls again as soon as that poll ends.
    cursor = NOW - VISIBILITY_LAG - timedelta(seconds=1)
    http = FakeMaxio([contract(1, cursor + timedelta(microseconds=5))])

    items = await collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))

    assert items == []
    assert http.requests == []


@pytest.mark.asyncio
async def test_poll_reads_once_an_interval_has_passed(frozen_now: Callable[[datetime], None]):
    # A poll that returns nothing puts the CDK to sleep for one interval.
    cursor = NOW - VISIBILITY_LAG - FIVE_MINUTES
    http = FakeMaxio([contract(1, cursor + timedelta(seconds=1))])

    items = await collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))

    assert [i.id for i in items if isinstance(i, Contract)] == [1]
    assert items[-1] == NOW - VISIBILITY_LAG


@pytest.mark.asyncio
@pytest.mark.parametrize("minutes", [1, 5, 5.5, 6, 7, 10, 60])
async def test_reads_are_never_closer_than_the_interval(
    frozen_now: Callable[[datetime], None], minutes: float
):
    # Follows the CDK's loop: a poll without a checkpoint sleeps `interval`; a
    # cursor older than `interval` is polled again at once; any other sleeps
    # `interval` less the cursor's age.
    interval = timedelta(minutes=minutes)
    now = NOW
    cursor = now - VISIBILITY_LAG - TICK
    http = FakeMaxio([])
    reads: list[datetime] = []
    while now < NOW + 6 * interval + timedelta(hours=1):
        frozen_now(now)
        sent = len(http.requests)
        items = await collect(fetch_changes(session(http), URL, Contract, interval, LOG, cursor))
        if len(http.requests) > sent:
            reads.append(now)
        now += timedelta(seconds=1)
        if not items:
            now += interval
            continue
        cursor = items[-1]
        age = now - cursor
        if age <= interval:
            now += interval - age

    gaps = [later - earlier for earlier, later in zip(reads, reads[1:])]
    assert len(gaps) >= 2
    assert all(interval <= gap < 2 * interval + timedelta(seconds=5) for gap in gaps)


@pytest.mark.asyncio
async def test_requests_in_flight_are_capped(frozen_now: Callable[[datetime], None]):
    cursor = NOW - timedelta(hours=1)
    in_flight = 0
    most = 0

    class Slow(FakeMaxio):
        async def request_stream(self, *args: Any, **kwargs: Any):
            nonlocal in_flight, most
            in_flight += 1
            most = max(most, in_flight)
            await asyncio.sleep(0)
            try:
                return await super().request_stream(*args, **kwargs)
            finally:
                in_flight -= 1

    http = Slow([contract(1, cursor + timedelta(seconds=1))])
    polls = [
        collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))
        for _ in range(20)
    ]
    await asyncio.gather(*polls)

    assert len(http.requests) == 20
    assert most == api.MAX_CONCURRENT_REQUESTS


@pytest.mark.asyncio
async def test_changes_saved_after_clocks_fall_back_are_read(frozen_now: Callable[[datetime], None]):
    fall_back = datetime(2026, 11, 1, 6, 0, tzinfo=UTC)
    cursor = fall_back - timedelta(minutes=20)  # 01:40 EDT
    frozen_now(fall_back + timedelta(hours=2) + VISIBILITY_LAG)
    records = [
        contract(1, fall_back - timedelta(minutes=10)),  # 01:50 EDT
        contract(2, fall_back + timedelta(minutes=10)),  # 01:10 EST
        contract(3, fall_back + timedelta(minutes=90)),  # 02:30 EST
    ]
    http = FakeMaxio(records)

    items = await collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))

    assert sorted(i.id for i in items if isinstance(i, Contract)) == [1, 2, 3]


@pytest.mark.asyncio
async def test_no_checkpoint_lands_on_a_repeated_reading(
    frozen_now: Callable[[datetime], None], small_ranges: None
):
    fall_back = datetime(2026, 11, 1, 6, 0, tzinfo=UTC)
    cursor = fall_back - timedelta(minutes=50)
    frozen_now(fall_back + timedelta(minutes=50) + VISIBILITY_LAG)
    records = [
        contract(i, cursor + timedelta(seconds=17 * i)) for i in range(1, 300)
    ]
    http = FakeMaxio(records)

    items = await collect(fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, cursor))

    checkpoints = [i for i in items if isinstance(i, datetime)]
    assert checkpoints == sorted(set(checkpoints))
    assert all(c > cursor for c in checkpoints)

    # The poll ended inside the repeated hour, below the readings of changes
    # saved late in the first pass. The next poll starts from that reading.
    frozen_now(fall_back + timedelta(hours=2) + VISIBILITY_LAG)
    items += await collect(
        fetch_changes(session(http), URL, Contract, FIVE_MINUTES, LOG, checkpoints[-1])
    )
    assert len({i.id for i in items if isinstance(i, Contract)}) == 299


@pytest.mark.asyncio
async def test_deletions_are_emitted_as_deletes(frozen_now: Callable[[datetime], None]):
    cursor = NOW - timedelta(minutes=30)
    http = FakeMaxio(
        [{"id": 7, "deleted": stamped(cursor + timedelta(minutes=1)), "deleted_by": "a@b.c"}]
    )

    items = await collect(
        fetch_changes(session(http), f"{URL}deleted/", Deletion, FIVE_MINUTES, LOG, cursor)
    )

    deletion = items[0]
    assert isinstance(deletion, Deletion)
    # As the CDK writes it: without unset fields.
    written = json.loads(deletion.model_dump_json(by_alias=True, exclude_unset=True))
    assert written["_meta"]["op"] == "d"
    assert written["deleted_by"] == "a@b.c"
    assert "deleted__gte" in http.requests[0]


@pytest.mark.asyncio
async def test_transactions_filter_on_their_audit_entry(frozen_now: Callable[[datetime], None]):
    cursor = NOW - timedelta(minutes=30)
    record = {"id": 1, "auditentry": {"modified": stamped(cursor + timedelta(minutes=1))}}
    http = FakeMaxio([record])

    items = await collect(fetch_changes(session(http), URL, Transaction, FIVE_MINUTES, LOG, cursor))

    assert [i.id for i in items if isinstance(i, Transaction)] == [1]
    assert "auditentry__modified__gte" in http.requests[0]


@pytest.mark.asyncio
async def test_more_than_a_page_sharing_one_timestamp_is_paged():
    at = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    records = [contract(i, at) for i in range(1, 251)]
    http = FakeMaxio(records, honors_page_size=False, unstable_order=True)

    items = await backfill(http, Contract, at - timedelta(days=1), at + TICK)

    assert sorted(i.id for i in items if isinstance(i, Contract)) == list(range(1, 251))


@pytest.mark.asyncio
async def test_pages_of_a_range_are_requested_several_at_a_time():
    at = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    records = [contract(i, at + timedelta(seconds=i)) for i in range(1, 2_001)]
    http = FakeMaxio(records)

    start, cutoff = at - timedelta(days=1), at + timedelta(days=1)
    items = await collect(
        backfill_records(session(http), URL, Contract, start, LOG, None, cutoff)
    )

    ids = [i.id for i in items if isinstance(i, Contract)]
    assert sorted(ids) == list(range(1, 2_001))
    assert http.most_in_flight == api.MAX_CONCURRENT_REQUESTS
    # No page is requested twice, and none past a range's last.
    pages = [(r.get("modified__gte"), r.get("modified__lte"), r.get("page", 1)) for r in http.requests]
    assert len(pages) == len(set(pages))
    assert http.records_sent == 2_000


@pytest.mark.asyncio
async def test_a_large_group_sharing_one_timestamp_is_read_without_holding_it():
    at = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    group = 20_000
    records = [contract(i, at) for i in range(1, group + 1)]
    http = FakeMaxio(records, honors_page_size=False)

    ids: set[int] = set()
    emitted = 0
    most_held = 0
    start, cutoff = at - timedelta(days=400), at + timedelta(days=30)
    async for item in backfill_records(session(http), URL, Contract, start, LOG, None, cutoff):
        if not isinstance(item, Contract):
            continue
        ids.add(item.id)
        emitted += 1
        if emitted % 2_500 == 0:
            del item
            held = sum(1 for o in gc.get_objects() if isinstance(o, Contract))
            most_held = max(most_held, held)

    assert emitted == group and ids == set(range(1, group + 1))
    # The group's first page, the page being read and the pages requested
    # ahead of it: never the group.
    assert 0 < most_held <= (api.MAX_CONCURRENT_REQUESTS + 2) * PAGE_SIZE
    assert api.MAX_RANGE_RECORDS < group


@pytest.mark.asyncio
async def test_a_group_sharing_one_timestamp_that_keeps_changing_fails(small_ranges: None):
    at = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

    def add_one(fake: FakeMaxio) -> None:
        fake.records.append(contract(len(fake.records) + 1, at))

    http = FakeMaxio([contract(i, at) for i in range(1, 301)], before_request=add_one)

    with pytest.raises(RuntimeError, match="couldn't be read whole"):
        await backfill(http, Contract, at - timedelta(days=1), at + TICK)


def history(start: datetime) -> list[dict[str, Any]]:
    """Five years as bulk loads and bulk updates leave them: a steady trickle,
    a quiet year, two bursts, and two groups that share one timestamp, one of
    them too large to read as part of a wider range."""
    stamps = [start + timedelta(hours=6 * i) for i in range(1, 1461)]
    stamps += [start + timedelta(days=730, hours=i) for i in range(1, 8761)]
    burst = start + timedelta(days=1200)
    stamps += [burst + timedelta(milliseconds=40 * i) for i in range(9000)]
    stamps += [start + timedelta(days=1500)] * 6000
    stamps += [start + timedelta(days=1600)] * 700
    burst = start + timedelta(days=1700)
    stamps += [burst + timedelta(seconds=i) for i in range(3000)]
    return [contract(i, at) for i, at in enumerate(stamps, start=1)]


async def restarting_backfill(
    http: FakeMaxio, start: datetime, cutoff: datetime
) -> tuple[list[int], list[int]]:
    """A backfill restarted after every checkpoint, so that each call after
    the first has only a PageCursor to go by. Returns the ids emitted and, for
    each call that emitted any, how many requests it sent up to the first."""
    page = None
    ids: list[int] = []
    waits: list[int] = []
    while True:
        sent = len(http.requests)
        emitted = 0
        checkpoint = None
        async for item in backfill_records(session(http), URL, Contract, start, LOG, page, cutoff):
            if isinstance(item, str):
                checkpoint = item
                break
            if emitted == 0:
                waits.append(len(http.requests) - sent)
            emitted += 1
            ids.append(item.id)
        if checkpoint is None:
            return ids, waits
        page = checkpoint


@pytest.mark.asyncio
async def test_a_resumed_backfill_reaches_its_first_records_in_two_requests():
    # Six years: each busier than the last, then a quiet one, then a busy one.
    start = datetime(2020, 1, 1, tzinfo=UTC)
    stamps: list[datetime] = []
    for year, hours in enumerate([12, 8, 4, 2, None, 1]):
        if hours:
            first = start + timedelta(days=365 * year)
            stamps += [first + timedelta(hours=h) for h in range(1, 365 * 24, hours)]
    records = [contract(i, at) for i, at in enumerate(stamps, start=1)]
    http = FakeMaxio(records, honors_page_size=False)

    ids, waits = await restarting_backfill(http, start, start + timedelta(days=6 * 365))

    assert sorted(ids) == list(range(1, len(records) + 1))
    assert len(waits) > 10
    assert max(waits) <= 2
    assert waits.count(1) >= len(waits) - 1


@pytest.mark.asyncio
async def test_restarts_cost_a_backfill_few_requests():
    start = datetime(2021, 1, 1, tzinfo=UTC)
    cutoff = start + timedelta(days=1826)
    records = history(start)
    uninterrupted = FakeMaxio(records, honors_page_size=False)
    restarted = FakeMaxio(records, honors_page_size=False)

    _ = await backfill(uninterrupted, Contract, start, cutoff)
    ids, _ = await restarting_backfill(restarted, start, cutoff)

    assert sorted(ids) == list(range(1, len(records) + 1))
    # A restart forgets which stretches were found crowded, and finds out again.
    assert len(restarted.requests) < 1.2 * len(uninterrupted.requests)


@pytest.mark.asyncio
async def test_most_of_what_a_backfill_downloads_is_emitted():
    start = datetime(2021, 1, 1, tzinfo=UTC)
    cutoff = start + timedelta(days=1826)
    records = history(start)
    http = FakeMaxio(records, honors_page_size=False)

    items = await backfill(http, Contract, start, cutoff)

    assert sorted(i.id for i in items) == list(range(1, len(records) + 1))
    share = len(records) / http.records_sent
    emitting = -(-len(records) // PAGE_SIZE)
    print(
        f"emitted {share:.1%} of {http.records_sent} records downloaded, "
        f"in {len(http.requests)} requests ({emitting} at 100 a page)"
    )
    assert share > 0.85
    assert len(http.requests) < 1.3 * emitting


@pytest.mark.asyncio
async def test_backfill_covers_start_date_to_just_before_cutoff():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 6, 1, tzinfo=UTC)
    records = [
        contract(1, start),
        contract(2, start + TICK),
        contract(3, cutoff - TICK),
        contract(4, cutoff),
    ]
    http = FakeMaxio(records)

    items = await backfill(http, Contract, start, cutoff)

    assert [i.id for i in items] == [2, 3]


@pytest.mark.asyncio
async def test_backfill_checkpoints_resume_where_they_left_off():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 1, 2, tzinfo=UTC)
    records = [contract(i, start + timedelta(minutes=5 * i)) for i in range(1, 250)]
    http = FakeMaxio(records)

    first_pass = await collect(backfill_records(session(http), URL, Contract, start, LOG, None, cutoff))
    checkpoint = next(i for i in first_pass if isinstance(i, str))
    before = [i.id for i in first_pass[: first_pass.index(checkpoint)]]
    resumed = await collect(
        backfill_records(session(http), URL, Contract, start, LOG, checkpoint, cutoff)
    )

    resumed_ids = {i.id for i in resumed if isinstance(i, Contract)}
    assert set(before) | resumed_ids == set(range(1, 250))
    assert not set(before) & resumed_ids


@pytest.mark.asyncio
async def test_records_leaving_a_page_mid_backfill_are_not_skipped():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 1, 2, tzinfo=UTC)
    records = [contract(i, start + timedelta(minutes=5 * i)) for i in range(1, 250)]

    def edit_one(fake: FakeMaxio) -> None:
        # Each request moves the oldest unedited record past the cutoff.
        for record in fake.records:
            if not record.get("edited"):
                record["modified"] = stamped(cutoff + timedelta(hours=1))
                record["edited"] = True
                return

    http = FakeMaxio(records, before_request=edit_one)
    items = await backfill(http, Contract, start, cutoff)

    read = {i.id for i in items if isinstance(i, Contract)}
    edited = {r["id"] for r in records if r.get("edited")}
    assert read | edited == set(range(1, 250))


def invoice(invoice_id: int, at: datetime | None) -> dict[str, Any]:
    return {"id": invoice_id, "auditentry": {"modified": stamped(at)} if at else None}


@pytest.mark.asyncio
async def test_invoices_without_a_change_timestamp_are_read_after_the_backfill():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    invoices = [invoice(i, start + timedelta(hours=i)) for i in range(1, 400)]
    invoices += [invoice(1001, None), {"id": 1002, "auditentry": {"modified": None}}]
    http = FakeMaxio(invoices)

    items, calls = await drive(
        lambda page: backfill_records(session(http), URL, Invoice, start, LOG, page, cutoff)
    )

    ids = [i.id for i in items]
    assert calls > 1
    assert sorted(ids) == [*range(1, 400), 1001, 1002]
    assert sum("sort" in r for r in http.requests) == 1


@pytest.mark.asyncio
async def test_more_than_a_page_of_invoices_without_a_change_timestamp_is_read_whole():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    invoices = [invoice(i, start + timedelta(hours=i)) for i in range(1, 260)]
    invoices += [invoice(2000 + i, None) for i in range(250)]
    http = FakeMaxio(invoices, unstable_order=True)

    items, _ = await drive(
        lambda page: backfill_records(session(http), URL, Invoice, start, LOG, page, cutoff)
    )

    ids = [i.id for i in items if i.id >= 2000]
    assert sorted(ids) == list(range(2000, 2250))


@pytest.mark.asyncio
async def test_no_sorted_read_when_every_invoice_has_a_change_timestamp():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    http = FakeMaxio([invoice(i, start + timedelta(hours=i)) for i in range(1, 50)])

    items = await backfill(http, Invoice, start, cutoff)

    assert len([i for i in items if isinstance(i, Invoice)]) == 49
    assert not any("sort" in r for r in http.requests)


@pytest.mark.asyncio
async def test_an_invoice_counted_but_never_listed_fails_the_backfill():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    http = FakeMaxio([invoice(1, None)], unreadable=frozenset({1}))

    with pytest.raises(RuntimeError, match="have no change timestamp"):
        await backfill(http, Invoice, start, cutoff)


@pytest.mark.asyncio
async def test_invoices_created_during_the_count_do_not_fail_the_backfill(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(api, "RECOUNT_WAIT", timedelta(0))
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    invoices = [invoice(i, start + timedelta(hours=i)) for i in range(1, 60)]
    invoices.append(invoice(1001, None))
    made = 0

    def create_one(fake: FakeMaxio) -> None:
        # A bulk run: an invoice with an audit entry lands before each of the
        # first 40 requests.
        nonlocal made
        if made < 40:
            made += 1
            fake.records.append(invoice(5000 + made, cutoff + timedelta(days=made)))

    http = FakeMaxio(invoices, before_request=create_one)
    items = await backfill(http, Invoice, start, cutoff)

    assert [i.id for i in items if isinstance(i, Invoice) and i.id > 1000] == [1001]
    assert sum("sort" in r for r in http.requests) == 1


@pytest.mark.asyncio
async def test_invoices_deleted_during_the_count_do_not_fail_the_backfill(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(api, "RECOUNT_WAIT", timedelta(0))
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    # Changed after the cutoff, so the backfill itself is one request.
    invoices = [invoice(i, cutoff + timedelta(hours=i)) for i in range(1, 200)]
    invoices.append(invoice(1001, None))
    calls = 0

    def delete_two(fake: FakeMaxio) -> None:
        # A bulk delete: two invoices with an audit entry go before each of
        # the first 40 requests.
        nonlocal calls
        calls += 1
        if calls <= 40:
            del fake.records[:2]

    http = FakeMaxio(invoices, before_request=delete_two)
    items = await backfill(http, Invoice, start, cutoff)

    assert [i.id for i in items if isinstance(i, Invoice)] == [1001]
    assert sum("sort" in r for r in http.requests) == 1


@pytest.mark.asyncio
async def test_backfill_warns_of_records_without_a_change_timestamp(
    caplog: pytest.LogCaptureFixture,
):
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    record = {"id": 1, "auditentry": {"modified": stamped(start + timedelta(hours=1))}}
    http = FakeMaxio([record, {"id": 2, "auditentry": None}])

    with caplog.at_level(logging.WARNING):
        items = await backfill(http, Transaction, start, cutoff)

    assert [i.id for i in items if isinstance(i, Transaction)] == [1]
    assert "without a change timestamp" in caplog.text


@pytest.mark.asyncio
async def test_backfill_over_several_calls_warns_once(caplog: pytest.LogCaptureFixture):
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    records: list[dict[str, Any]] = [
        {"id": i, "auditentry": {"modified": stamped(start + timedelta(minutes=7 * i))}}
        for i in range(1, 1000)
    ]
    records.append({"id": 5000, "auditentry": None})
    http = FakeMaxio(records)

    with caplog.at_level(logging.WARNING):
        items, calls = await drive(
            lambda page: backfill_records(session(http), URL, Transaction, start, LOG, page, cutoff)
        )

    assert calls > 1
    assert sorted(i.id for i in items) == list(range(1, 1000))
    assert caplog.text.count("without a change timestamp") == 1


@pytest.mark.asyncio
async def test_a_backfill_call_past_its_limit_returns_at_its_next_checkpoint(
    monkeypatch: pytest.MonkeyPatch, small_ranges: None
):
    monkeypatch.setattr(api, "BACKFILL_CALL_LIMIT", timedelta(0))
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    http = FakeMaxio([contract(i, start + timedelta(minutes=7 * i)) for i in range(1, 1000)])

    first = await collect(backfill_records(session(http), URL, Contract, start, LOG, None, cutoff))
    items, calls = await drive(
        lambda page: backfill_records(session(http), URL, Contract, start, LOG, page, cutoff)
    )

    assert isinstance(first[-1], str) and sum(isinstance(i, str) for i in first) == 1
    assert calls > 5
    assert sorted(i.id for i in items) == list(range(1, 1000))


class Outnumbered(FakeMaxio):
    """Counts one more record with a change timestamp than records."""

    async def request_stream(self, log: Any, url: str, method: str = "GET", params: Any = None, **kwargs: Any):
        if any(key.endswith("__gte") for key in params) and "page" not in params and params.get("page_size") == 1:
            self.requests.append(dict(params))
            body = json.dumps({"count": len(self.records) + 1, "next": None, "previous": None, "results": []}).encode()

            async def gen() -> AsyncGenerator[bytes, None]:
                yield body

            return {}, gen
        return await super().request_stream(log, url, method, params, **kwargs)


@pytest.mark.asyncio
async def test_invoices_with_a_timestamp_outnumbering_all_invoices_fail_the_backfill(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(api, "RECOUNT_WAIT", timedelta(0))
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    http = Outnumbered([invoice(1, cutoff + timedelta(hours=1))])

    with pytest.raises(RuntimeError, match="outnumbered all invoices"):
        await backfill(http, Invoice, cutoff - timedelta(days=1), cutoff)


@pytest.mark.asyncio
async def test_a_count_that_never_holds_still_does_not_hold_the_backfill_open(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    monkeypatch.setattr(api, "RECOUNT_WAIT", timedelta(0))
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)

    def create_one(fake: FakeMaxio) -> None:
        fake.records.append(contract(len(fake.records) + 1, cutoff + timedelta(days=1)))

    for fake in (FakeMaxio, Outnumbered):
        http = fake([contract(1, start + timedelta(hours=1))], before_request=create_one)
        with caplog.at_level(logging.WARNING):
            items = await backfill(http, Contract, start, cutoff)

        assert [i.id for i in items] == [1]
        counts = [r for r in http.requests if r["page_size"] == 1]
        assert len(counts) == 3 * api.MAX_COUNT_ATTEMPTS
        assert caplog.text == ""


@pytest.mark.asyncio
async def test_backfill_does_not_warn_when_every_record_has_a_change_timestamp(
    caplog: pytest.LogCaptureFixture,
):
    start = datetime(2026, 1, 1, tzinfo=UTC)
    cutoff = datetime(2026, 2, 1, tzinfo=UTC)
    http = FakeMaxio([contract(1, start + timedelta(hours=1))])

    with caplog.at_level(logging.WARNING):
        _ = await backfill(http, Contract, start, cutoff)

    assert caplog.text == ""


@pytest.mark.asyncio
async def test_accounts_snapshot_reads_an_unstable_order_whole():
    accounts = [{"id": i, "name": f"account {i}"} for i in range(1, 431)]
    http = FakeMaxio(accounts, unstable_order=True)

    items = await collect(snapshot_accounts(session(http), URL, LOG))

    assert [i.id for i in items] == list(range(1, 431))


@pytest.mark.asyncio
async def test_accounts_snapshot_rereads_until_the_count_holds():
    accounts = [{"id": i, "name": f"account {i}"} for i in range(1, 231)]
    calls = {"n": 0}

    def add_one_during_first_read(fake: FakeMaxio) -> None:
        calls["n"] += 1
        if calls["n"] == 2:
            fake.records.append({"id": 999, "name": "new"})

    http = FakeMaxio(accounts, before_request=add_one_during_first_read)
    items = await collect(snapshot_accounts(session(http), URL, LOG))

    assert [i.id for i in items] == [*range(1, 231), 999]
    assert all(isinstance(i, Account) for i in items)


@pytest.mark.asyncio
async def test_a_full_page_of_large_invoices_parses(frozen_now: Callable[[datetime], None]):
    cursor = NOW - timedelta(minutes=30)
    line = {"id": 1, "description": "x" * 400, "amount": "123.45", "transaction": 9}
    invoices = [
        {
            "id": i,
            "auditentry": {"modified": stamped(cursor + timedelta(seconds=i))},
            "line_items": [line] * 50,
        }
        for i in range(1, PAGE_SIZE + 1)
    ]
    http = FakeMaxio(invoices)

    items = await collect(fetch_changes(session(http), URL, Invoice, FIVE_MINUTES, LOG, cursor))

    documents = [i for i in items if isinstance(i, Invoice)]
    assert len(documents) == PAGE_SIZE
    assert len(documents[0].model_dump()["line_items"]) == 50


def test_backfill_partials_are_not_mistaken_for_recurring():
    import functools

    for model in (Contract, Invoice):
        fn = functools.partial(backfill_records, cast(HTTPSession, None), URL, model, NOW)
        assert not is_recurring_fetch_page_fn(fn, LOG, None, NOW, False)


@pytest.mark.asyncio
async def test_streams_start_with_both_subtasks_behind_the_lag(frozen_now: Callable[[datetime], None]):
    from source_maxio_saasoptics.models import EndpointConfig
    from source_maxio_saasoptics.resources import (
        CHANGES,
        CUSTOMERS_BACKFILL_SCHEDULE,
        DELETIONS,
        all_resources,
    )

    config = EndpointConfig.model_validate(
        {
            "account_url": "https://app.saasoptics.com/ns/",
            "credentials": {"credentials_title": "API Token", "access_token": "x"},
        }
    )
    before = datetime.now(tz=UTC)
    resources = await all_resources(LOG, cast(Any, SimpleNamespace()), config)

    names = [r.name for r in resources]
    assert names == [
        "customers", "contracts", "transactions", "invoices",
        "items", "payments", "revenue_entries", "accounts",
    ]
    for resource in resources[:-1]:
        state = resource.initial_state
        assert isinstance(state.inc, dict) and set(state.inc) == {CHANGES, DELETIONS}
        assert state.backfill is not None and not isinstance(state.backfill, dict)
        cutoff = state.backfill.cutoff
        assert isinstance(cutoff, datetime) and cutoff <= before - VISIBILITY_LAG + timedelta(seconds=5)
        assert all(sub.cursor == cutoff - TICK for sub in state.inc.values())
        expected = CUSTOMERS_BACKFILL_SCHEDULE if resource.name == "customers" else ""
        assert resource.initial_config.schedule == expected
