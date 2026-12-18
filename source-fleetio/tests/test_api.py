import asyncio
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from estuary_cdk.flow import ValidationError
from estuary_cdk.http import HTTPError

import source_fleetio.api as api
import source_fleetio.resources as resources
from source_fleetio.models import (
    INCREMENTAL_MODELS,
    Accident,
    EndpointConfig,
    Part,
    Vehicle,
)
from source_fleetio.shared import dt_to_str

from .fakes import API_BASE_URL, NAMES, FakeFleetio, config, fleetio_time, parse

LOG = logging.getLogger("test")
INTERVAL = timedelta(minutes=1)
T0 = datetime(2026, 1, 1, tzinfo=UTC)
US = timedelta(microseconds=1)


# --- Helpers ---


def collect(gen):
    async def run():
        return [item async for item in gen]

    return asyncio.run(run())


def row(id, at: datetime):
    return {"id": id, "updated_at": fleetio_time(at)}


def rows_at(*offsets: timedelta, start_id=1):
    return [row(start_id + i, T0 + o) for i, o in enumerate(offsets)]


def backfill_page(http, start, page, cutoff):
    out = collect(
        api.backfill_resources(
            Accident, http, API_BASE_URL, "acct", start, LOG, page, cutoff
        )
    )
    assert None not in out
    docs = [d for d in out if not isinstance(d, str)]
    pages = [p for p in out if isinstance(p, str)]
    assert len(pages) <= 1
    return docs, (pages[0] if pages else None)


def backfill_all(http, start, cutoff, between_pages=None):
    docs, page, calls = [], None, 0
    while True:
        calls += 1
        page_docs, page = backfill_page(http, start, page, cutoff)
        docs.extend(page_docs)
        if page is None:
            return docs, calls
        if between_pages:
            between_pages(calls)


def split_incremental(out):
    docs = [d for d in out if not isinstance(d, datetime)]
    cursors = [c for c in out if isinstance(c, datetime)]
    return docs, cursors


# --- Backfill: [start_date, cutoff) ---


def test_backfill_pages_through_every_record_before_cutoff():
    """Guards backfill paging across ties on updated_at."""
    # 250 records, with ties on updated_at to exercise the id tie-break.
    rows = [row(i, T0 + timedelta(seconds=i // 3)) for i in range(250)]
    http = FakeFleetio(rows)

    docs, calls = backfill_all(http, T0, T0 + timedelta(days=1))

    assert sorted(d.id for d in docs) == list(range(250))
    assert calls == 3
    assert len(http.requests) == calls
    assert all(request["per_page"] == 100 for request in http.requests)


@pytest.mark.parametrize("change", ["update", "delete"])
def test_backfill_resumes_when_the_cursor_record_changes(change):
    """Guards against skips or repeats when the record a page cursor names changes."""
    rows = [row(i, T0 + timedelta(seconds=i)) for i in range(250)]
    http = FakeFleetio(rows)
    cutoff = T0 + timedelta(days=1)
    changed: set[int] = set()

    def mutate(cursor):
        # Change the first record of the page about to be read, the one the
        # page cursor names, plus its neighbour.
        for r in list(http.rows):
            if r["id"] in (http.cursor_ids[cursor], http.cursor_ids[cursor] + 1):
                changed.add(r["id"])
                if change == "delete":
                    http.rows.remove(r)
                else:
                    r["updated_at"] = fleetio_time(cutoff + timedelta(minutes=1))

    http.before_page = mutate
    docs, calls = backfill_all(http, T0, cutoff)
    assert calls == 3
    assert changed

    # Every record that stayed in the window is captured exactly once; the
    # changed ones left the window (to the incremental task, or deleted).
    ids = [d.id for d in docs]
    assert len(ids) == len(set(ids))
    assert set(ids) == set(range(250)) - changed


# --- Seam between backfill and incremental ---


@pytest.mark.parametrize("model", INCREMENTAL_MODELS)
def test_incremental_resources_use_same_windows_without_requiring_updated_at(
    monkeypatch, model
):
    """Submitted inspection forms omit updated_at even when filtered on it."""
    cutoff = T0 + timedelta(days=1)
    monkeypatch.setattr(api, "now", lambda: cutoff + timedelta(hours=1))
    http = FakeFleetio([])
    http.request = AsyncMock(
        side_effect=[
            b'{"records":[{"id":1,"cost":"2.50"}],"next_cursor":null}',
            b'{"records":[{"id":2,"cost":null}],"next_cursor":null}',
        ]
    )
    args = (model, http, API_BASE_URL, "acct")
    [old] = collect(api.backfill_resources(*args, T0, LOG, None, cutoff))
    new, cursor = collect(api.fetch_resources(*args, INTERVAL, LOG, cutoff - US))
    assert isinstance(old, model) and (old.id, old.cost) == (1, "2.50")
    assert isinstance(new, model) and (new.id, new.cost) == (2, None)
    assert cursor == api.horizon()
    backfill, incremental = http.request.await_args_list
    assert backfill.args[1] == incremental.args[1] == f"{API_BASE_URL}/{model.NAME}"
    assert backfill.kwargs["params"] == {
        "filter[updated_at][gte]": dt_to_str(T0),
        "filter[updated_at][lt]": dt_to_str(cutoff),
        "sort[updated_at]": "asc",
        "per_page": 100,
    }
    assert incremental.kwargs["params"] == {
        "filter[updated_at][gt]": dt_to_str(cutoff - US),
        "filter[updated_at][lte]": dt_to_str(cursor),
        "sort[updated_at]": "asc",
        "per_page": 100,
    }


def test_backfill_and_incremental_meet_at_cutoff_without_gap_or_overlap(monkeypatch):
    """Guards the seam: records around the cutoff are read once, by one side."""
    cutoff = T0 + timedelta(hours=1)
    rows = rows_at(
        timedelta(hours=1) - US,  # last backfill microsecond
        timedelta(hours=1),  # exactly at cutoff
        timedelta(hours=1) + US,
    )
    http = FakeFleetio(rows)

    backfilled, _ = backfill_all(http, T0, cutoff)

    monkeypatch.setattr(api, "now", lambda: cutoff + timedelta(hours=1))
    incremental, _ = split_incremental(
        collect(
            api.fetch_resources(
                Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, cutoff - US
            )
        )
    )

    assert [d.id for d in backfilled] == [1]
    assert sorted(d.id for d in incremental) == [2, 3]


def test_initial_cutoff_leaves_the_update_lag(monkeypatch):
    """Guards that a new binding's cutoff trails now by a whole second plus UPDATE_LAG."""
    present = T0 + timedelta(hours=1, microseconds=500_000)
    monkeypatch.setattr(api, "now", lambda: present)
    config = EndpointConfig.model_validate(
        {"account_token": "acct", "credentials": {"access_token": "key"}}
    )

    found = asyncio.run(resources.all_resources(LOG, FakeFleetio([]), config))

    cutoff = T0 + timedelta(hours=1) - timedelta(seconds=1) - api.UPDATE_LAG
    for resource in found[: len(INCREMENTAL_MODELS)]:
        assert resource.initial_state.backfill.cutoff == cutoff
        assert resource.initial_state.inc.cursor == cutoff - US


def test_future_start_date_skips_backfill(monkeypatch):
    """Guards that a future start_date skips the backfill and seeds the cursor before it."""
    monkeypatch.setattr(api, "now", lambda: T0)
    start = T0 + timedelta(days=10)
    config = EndpointConfig.model_validate(
        {
            "account_token": "acct",
            "credentials": {"access_token": "key"},
            "start_date": start.isoformat(),
        }
    )

    found = asyncio.run(resources.all_resources(LOG, FakeFleetio([]), config))

    for resource in found[: len(INCREMENTAL_MODELS)]:
        assert resource.initial_state.backfill is None
        assert resource.initial_state.inc.cursor == start - US


# --- Incremental windows: (cursor, upper] ---


def test_incremental_trails_the_present_and_yields_upper_bound(monkeypatch):
    """Guards the window end: rows at the horizon are read, later rows wait."""
    present = T0 + timedelta(hours=1, microseconds=500_000)
    horizon = T0 + timedelta(hours=1) - timedelta(seconds=1) - api.UPDATE_LAG
    rows = rows_at(
        timedelta(minutes=30),
        horizon - T0,  # at the horizon: included (`lte`)
        horizon - T0 + US,  # after the horizon: left for the next run
    )
    http = FakeFleetio(rows)
    monkeypatch.setattr(api, "now", lambda: present)

    docs, cursors = split_incremental(
        collect(
            api.fetch_resources(Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0)
        )
    )

    assert [d.id for d in docs] == [1, 2]
    assert cursors == [horizon]


def test_incremental_returns_nothing_before_the_horizon(monkeypatch):
    """Guards that no request is sent while the horizon is behind the cursor."""
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(seconds=30))
    http = FakeFleetio(rows_at(timedelta(seconds=10)))

    assert (
        collect(
            api.fetch_resources(Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0)
        )
        == []
    )
    assert http.requests == []


def test_incremental_waits_for_a_complete_interval(monkeypatch):
    """Guards that a window shorter than `interval` sends no request."""
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(seconds=120))
    http = FakeFleetio([])
    assert (
        collect(
            api.fetch_resources(Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0)
        )
        == []
    )
    assert http.requests == []


def test_incremental_window_is_capped(monkeypatch):
    """Guards MAX_INCREMENTAL_WINDOW: one window ends 30 days after the cursor."""
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(days=90))
    http = FakeFleetio(rows_at(timedelta(days=10), timedelta(days=40)))

    docs, cursors = split_incremental(
        collect(
            api.fetch_resources(Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0)
        )
    )

    assert [d.id for d in docs] == [1]
    assert cursors == [T0 + api.MAX_INCREMENTAL_WINDOW]


@pytest.mark.parametrize("n", [0, 49, 50, 51, 99, 100, 101, 205])
def test_incremental_paginates(monkeypatch, n):
    """Guards incremental paging at and around page-size boundaries."""
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(days=1))
    rows = [row(i, T0 + timedelta(seconds=1)) for i in range(n)]
    http = FakeFleetio(rows)

    docs, _ = split_incremental(
        collect(
            api.fetch_resources(Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0)
        )
    )

    assert sorted(d.id for d in docs) == list(range(n))


def test_incremental_checkpoints_complete_window_and_resumes_without_gaps(monkeypatch):
    """Guards that the watermark follows every page of a window, ties included."""
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(days=2))
    # Groups of three split ties across 100-record pages.
    rows = [row(i, T0 + timedelta(seconds=1 + i // 3)) for i in range(350)]
    http = FakeFleetio(rows)

    out = collect(
        api.fetch_resources(Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0)
    )
    _, cursors = split_incremental(out)

    # A watermark follows all pages, including every row tied at a boundary.
    assert cursors == [api.horizon()]
    assert len(http.requests) == 4  # 350 rows / 100 per page
    assert out[-1] == cursors[0]

    # Every checkpoint is safe: no record at or before it comes after it.
    seen: list[int] = []
    for item in out:
        if isinstance(item, datetime):
            unseen = [r for r in rows if r["id"] not in seen]
            assert all(parse(r["updated_at"]) > item for r in unseen)
        else:
            seen.append(item.id)

    assert set(seen) == set(range(350))
    assert len(seen) == 350

    # Resuming after a fully committed window never replays its records.
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(days=3))
    resumed, _ = split_incremental(
        collect(
            api.fetch_resources(
                Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, cursors[0]
            )
        )
    )
    assert resumed == []


# --- Paging failures ---


@pytest.mark.parametrize("cursors", [["same", "same"], ["first", "second", "first"]])
def test_repeated_cursor_fails_without_a_checkpoint(monkeypatch, cursors):
    """Guards against an endless loop when Fleetio repeats a page cursor."""
    http = FakeFleetio([])
    calls = []

    async def request(log, url, params, **kwargs):
        calls.append(dict(params))
        return json.dumps(
            {"records": [], "next_cursor": cursors[len(calls) - 1]}
        ).encode()

    monkeypatch.setattr(http, "request", request)
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(days=1))
    output = []

    async def run():
        async for item in api.fetch_resources(
            Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0
        ):
            output.append(item)

    with pytest.raises(RuntimeError, match="Repeated pagination cursor"):
        asyncio.run(run())
    assert len(calls) == len(cursors)
    assert output == []


def test_backfill_rejects_repeated_cursor():
    http = FakeFleetio([])
    http.request = AsyncMock(return_value=b'{"records":[],"next_cursor":"same"}')
    with pytest.raises(RuntimeError, match="Repeated pagination cursor on accidents"):
        backfill_page(http, T0, "same", T0 + timedelta(days=1))


def test_backfill_retries_failed_page_without_replaying_committed_ties():
    cutoff = T0 + timedelta(days=1)
    http = FakeFleetio([row(i, T0) for i in range(101)])
    first, page = backfill_page(http, T0, None, cutoff)
    assert len(first) == 100
    assert page == "opaque:/page 1+=?"

    def fail(cursor):
        raise HTTPError("Synthetic failure on the second page", 500)

    http.before_page = fail
    with pytest.raises(HTTPError):
        backfill_page(http, T0, page, cutoff)
    http.before_page = None
    resumed, last = backfill_page(http, T0, page, cutoff)
    assert last is None
    assert len(resumed) == 1
    assert sorted(doc.id for doc in first + resumed) == list(range(101))
    assert (
        http.requests[1]
        == http.requests[2]
        == {**http.requests[0], "start_cursor": page}
    )


def test_partial_incremental_window_restarts_without_skipping_ties(monkeypatch):
    """Guards that a failed incremental window rereads from its start."""
    monkeypatch.setattr(api, "now", lambda: T0 + timedelta(days=1))
    rows = [row(i, T0 + timedelta(seconds=1)) for i in range(101)]
    http = FakeFleetio(rows)

    def fail(cursor):
        raise HTTPError("Synthetic failure on the second page", 500)

    http.before_page = fail
    output = []

    def fetch():
        return api.fetch_resources(
            Accident, http, API_BASE_URL, "acct", INTERVAL, LOG, T0
        )

    async def run():
        async for item in fetch():
            output.append(item)

    with pytest.raises(HTTPError):
        asyncio.run(run())
    assert len(output) == 100
    assert all(isinstance(item, Accident) for item in output)
    http.before_page = None
    resumed = collect(fetch())
    assert sorted(item.id for item in resumed if isinstance(item, Accident)) == list(
        range(101)
    )
    assert http.requests[2].get("start_cursor") is None
    assert resumed[-1] == api.horizon()
    assert len(resumed) == 102


@pytest.mark.parametrize("per_page", [0, 101])
def test_invalid_page_size_fails_before_request(per_page):
    """Guards the per_page range check in _paginate."""
    http = FakeFleetio([])
    with pytest.raises(ValueError, match="per_page"):
        collect(
            api._paginate(LOG, http, API_BASE_URL, "acct", Accident, per_page=per_page)
        )
    assert http.requests == []


# --- Snapshots ---


@pytest.mark.parametrize("name", ["vehicles", "contacts", "parts"])
def test_snapshots_read_all_pages_without_date_filters(name):
    """Guards snapshot paging without date filters, and that JSON number types survive."""
    rows = [
        {
            "id": i,
            "updated_at": "2010-01-01T00:00:00Z",
            "nested": {"number": 1.25, "integer": 9, "null": None},
            "list": [False, "text", 3.5],
        }
        for i in range(201)
    ]
    http = FakeFleetio(rows)
    docs = collect(api.SNAPSHOT_FETCHERS[name](http, API_BASE_URL, "acct", LOG))
    assert len(docs) == 201
    assert len(http.requests) == 3
    assert http.urls == [f"{API_BASE_URL}/{name}"] * 3
    assert all(set(params) <= {"per_page", "start_cursor"} for params in http.requests)
    assert http.requests[1]["start_cursor"] == "opaque:/page 1+=?"
    assert http.requests[2]["start_cursor"] == "opaque:/page 2+=?"
    for doc, expected in zip(docs, rows):
        actual = json.loads(doc.model_dump_json(by_alias=True))
        assert actual.pop("_meta") == {"op": "u", "row_id": -1}
        assert actual == expected
        assert type(actual["id"]) is int
        assert type(actual["nested"]["number"]) is float
        assert type(actual["nested"]["integer"]) is int
        assert type(actual["list"][0]) is bool


# --- Permissions: discovery and validation ---


def test_can_read_reports_403_and_raises_other_errors():
    """Guards can_read: a 403 means unreadable, any other error raises."""
    http = FakeFleetio([], forbidden={"parts"})

    assert asyncio.run(api.can_read(http, API_BASE_URL, "acct", Vehicle, LOG))
    assert not asyncio.run(api.can_read(http, API_BASE_URL, "acct", Part, LOG))

    class Broken(FakeFleetio):
        async def request(self, *args, **kwargs):
            raise HTTPError("Internal Server Error", 500)

    with pytest.raises(HTTPError):
        asyncio.run(api.can_read(Broken([]), API_BASE_URL, "acct", Vehicle, LOG))


def test_discovery_leaves_out_unreadable_streams(monkeypatch):
    """Guards that discovery drops a stream whose endpoint returns 403."""
    http = FakeFleetio([], forbidden={"parts"})

    found = asyncio.run(resources.discoverable_resources(LOG, http, config()))

    names = {r.name for r in found}
    assert "parts" not in names
    assert names == set(NAMES) - {"parts"}


def test_validation_names_unreadable_bindings():
    """Guards that validation names each enabled binding the key can't read."""
    http = FakeFleetio([], forbidden={"parts"})

    class Binding:
        def __init__(self, name):
            self.resourceConfig = type("RC", (), {"path": lambda self: [name]})()

    bindings = [Binding("vehicles"), Binding("parts")]
    with pytest.raises(ValidationError, match="parts"):
        asyncio.run(resources.validate_bindings(LOG, http, config(), bindings))

    asyncio.run(resources.validate_bindings(LOG, http, config(), bindings[:1]))


# --- Request pacing ---


def test_pacer_spaces_requests():
    """Guards that RequestPacer spaces requests by its interval."""
    pacer = api.RequestPacer(per_minute=1200)  # one request per 50ms

    async def run():
        start = time.monotonic()
        for _ in range(5):
            await pacer.wait()
        return time.monotonic() - start

    assert asyncio.run(run()) >= 0.19
