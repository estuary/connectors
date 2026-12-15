import asyncio
import json
import logging
import re
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import estuary_cdk.emitted_changes_cache as cache
import pytest

from source_posthog import api
from source_posthog.models import (
    Event,
    EventPropertyDefinition,
    Insight,
    Person,
    PersonPropertyDefinition,
    SessionPropertyDefinition,
)

LOG = logging.getLogger("test")
BASE_URL = "https://posthog.test/"
PROJECT_ID = 1
T0 = datetime(2026, 11, 24, 15, 0, tzinfo=UTC)
INTERVAL = timedelta(minutes=5)

_TS = r"toDateTime64\('([^']+)', 6, 'UTC'\)"
_CURSOR = r"(?:COALESCE\([^)]*\)|\w+)"


def _ts(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


class FakePostHog:
    """Answers the HogQL queries the connector sends from rows held in memory.

    It reads the bounds, the tie-break and the LIMIT back out of each query and
    applies them, so a test checks what the connector asks for, not only what
    it does with an answer.
    """

    def __init__(
        self,
        table: str,
        columns: list[str],
        rows: list[dict[str, Any]],
        distinct_ids: dict[str, list[str]] | None = None,
    ):
        self.table = table
        self.columns = columns
        self.rows = rows
        # person id -> its distinct ids, in the order PostHog stored them.
        self.distinct_ids = distinct_ids or {}
        # person id -> (event name, timestamp) of events naming that person.
        self.person_events: dict[str, list[tuple[str, datetime]]] = {}
        self.queries: list[str] = []

    def _cursor(self, row: dict[str, Any]) -> datetime:
        if self.table == "events":
            return datetime.fromisoformat(row["timestamp"])
        return datetime.fromisoformat(row["last_seen_at"] or row["created_at"])

    def _id(self, row: dict[str, Any]) -> str:
        return row["uuid"] if self.table == "events" else row["id"]

    def _answer(self, query: str) -> dict[str, Any]:
        self.queries.append(query)
        if query == f"SELECT * FROM {self.table} LIMIT 0":
            return {"columns": self.columns, "results": []}

        if query.startswith("SELECT DISTINCT toString(person_id) AS id FROM events "):
            return self._answer_merged_person_ids(query)
        if re.search(r"persons\.id WHERE id IN \('", query):
            return self._answer_persons_by_id(query)

        # The page's own clause is the last WHERE; Persons repeats it earlier
        # inside the join that groups distinct ids.
        where = query.rsplit(" WHERE ", 1)[1].split(" ORDER BY ", 1)[0]
        limit_match = re.search(r"LIMIT (\d+)$", query)
        assert limit_match
        limit = int(limit_match.group(1))

        start: datetime
        after_id: str | None = None
        inclusive = False
        if m := re.match(
            rf"\({_CURSOR} > {_TS} OR \({_CURSOR} = {_TS} "
            + rf"AND toString\(\w+\) > '([^']*)'\)\)",
            where,
        ):
            start, after_id = _ts(m.group(1)), m.group(3)
        elif m := re.match(rf"{_CURSOR} (>=|>) {_TS}", where):
            start, inclusive = _ts(m.group(2)), m.group(1) == ">="
        else:
            raise AssertionError(f"unexpected WHERE: {where}")

        def lower(row: dict[str, Any]) -> bool:
            c = self._cursor(row)
            if after_id is not None:
                return c > start or (c == start and self._id(row) > after_id)
            return c >= start if inclusive else c > start

        end_match = re.search(rf"<= {_TS}", where)
        end = _ts(end_match.group(1)) if end_match else None

        selected = [
            r
            for r in self.rows
            if lower(r) and (end is None or self._cursor(r) <= end)
        ]
        selected.sort(key=lambda r: (self._cursor(r), self._id(r)))
        results = [[r[c] for c in self.columns] for r in selected[:limit]]
        if "ids.distinct_ids" in query:
            for row, r in zip(results, selected[:limit]):
                row.append(self._joined_ids(query, r["id"]))
        return {"columns": self.columns, "results": results}

    def _answer_merged_person_ids(self, query: str) -> dict[str, Any]:
        """Answer the query listing persons named on merge events.

        Reads the [start, end) timestamp bounds, the event names, the id
        position and the LIMIT back out of the query.
        """
        m = re.fullmatch(
            r"SELECT DISTINCT toString\(person_id\) AS id FROM events "
            + rf"WHERE timestamp >= {_TS} AND timestamp < {_TS} "
            + r"AND event IN \(([^)]*)\) "
            + r"(?:AND toString\(person_id\) > '([^']*)' )?"
            + r"ORDER BY id ASC LIMIT (\d+)",
            query,
        )
        assert m, f"unexpected merged-person-ids query: {query}"
        start, end = _ts(m.group(1)), _ts(m.group(2))
        names = set(re.findall(r"'([^']*)'", m.group(3)))
        after_id, limit = m.group(4), int(m.group(5))
        ids = sorted(
            person_id
            for person_id, events in self.person_events.items()
            if any(n in names and start <= ts < end for n, ts in events)
            and (after_id is None or person_id > after_id)
        )
        return {"columns": ["id"], "results": [[i] for i in ids[:limit]]}

    def _answer_persons_by_id(self, query: str) -> dict[str, Any]:
        """Answer a Persons page that lists the person ids it wants."""
        outer = query.rsplit("AS ids ON ids.person_id = persons.id ", 1)[1]
        m = re.fullmatch(
            r"WHERE id IN \(([^)]*)\) ORDER BY toString\(id\) ASC LIMIT (\d+)",
            outer,
        )
        assert m, f"unexpected persons-by-id clause: {outer}"
        wanted = set(re.findall(r"'([^']*)'", m.group(1)))
        assert int(m.group(2)) == len(wanted)
        selected = sorted((r for r in self.rows if r["id"] in wanted), key=lambda r: r["id"])
        results = [[r[c] for c in self.columns] for r in selected]
        for row, r in zip(results, selected):
            row.append(self._joined_ids(query, r["id"]))
        return {"columns": self.columns, "results": results}

    def _joined_ids(self, query: str, person_id: str) -> list[str]:
        """Answer the Persons join the way PostHog would, from `distinct_ids`.

        The join must key on the person and group ids for the same page the
        outer query reads. groupArray keeps no order, so ids come back
        reversed unless the query sorts them.
        """
        assert "AS ids ON ids.person_id = persons.id " in query
        inner = re.search(r"IN \(SELECT id FROM persons (.*?)\) GROUP BY", query)
        assert inner, f"join is not limited to the page: {query}"
        outer = query.rsplit("AS ids ON ids.person_id = persons.id ", 1)[1]
        assert inner.group(1) == outer
        ids = list(reversed(self.distinct_ids.get(person_id, [])))
        if "arraySort(groupArray(distinct_id))" in query:
            ids.sort()
        return ids

    async def request(self, *_: Any, json: dict[str, Any], **__: Any) -> bytes:
        return _dumps(self._answer(json["query"]["query"]))

    async def request_stream(self, *_: Any, json: dict[str, Any], **__: Any):
        body = _dumps(self._answer(json["query"]["query"]))

        async def gen() -> AsyncGenerator[bytes, None]:
            yield body

        return None, gen


def _dumps(value: Any) -> bytes:
    return json.dumps(value).encode()


def _event(i: int, ts: datetime) -> dict[str, Any]:
    return {"uuid": f"00000000-0000-0000-0000-{i:012d}", "timestamp": ts.isoformat()}


def _person(i: int, created: datetime, last_seen: datetime | None) -> dict[str, Any]:
    return {
        "id": f"00000000-0000-0000-0000-{i:012d}",
        "created_at": created.isoformat(),
        "last_seen_at": last_seen.isoformat() if last_seen else None,
    }


def _config(start_date: datetime) -> Any:
    return SimpleNamespace(
        start_date=start_date, advanced=SimpleNamespace(base_url=BASE_URL)
    )


async def _collect(gen: AsyncGenerator[Any, None]) -> list[Any]:
    return [item async for item in gen]


def _run(gen: AsyncGenerator[Any, None]) -> list[Any]:
    return asyncio.run(_collect(gen))


def _ids(items: list[Any]) -> list[str]:
    return [item.id for item in items if isinstance(item, Event | Person)]


@pytest.fixture(autouse=True)
def small_pages(monkeypatch):
    # Three rows to a page, so a handful of rows spans several pages.
    monkeypatch.setattr(api, "HOGQL_PAGE_SIZE", 3)
    cache.emitted_cache.clear()
    api._hogql_columns_cache.clear()
    yield
    cache.emitted_cache.clear()
    api._hogql_columns_cache.clear()


# Paging


def test_events_page_through_rows_that_share_a_timestamp():
    # Seven events, five of them on one instant, so pages end inside the group.
    rows = [_event(i, T0) for i in range(5)] + [
        _event(5, T0 + timedelta(seconds=1)),
        _event(6, T0 + timedelta(seconds=2)),
    ]
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], rows)

    items = _run(
        api.fetch_project_events(
            fake, _config(T0), PROJECT_ID, None, INTERVAL, LOG, T0 - timedelta(seconds=1)
        )
    )

    assert _ids(items) == [r["uuid"] for r in rows]
    assert items[-1] == T0 + timedelta(seconds=2)


def test_persons_backfill_pages_through_one_hour_of_persons():
    # PostHog writes `last_seen_at` as the start of the hour, so every person
    # seen in one hour shares one cursor value.
    rows = [_person(i, T0 + timedelta(minutes=i), T0) for i in range(8)]
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], rows)

    items = _run(
        api.backfill_persons(
            fake,
            _config(T0 - timedelta(days=1)),
            PROJECT_ID,
            LOG,
            None,
            T0 + timedelta(hours=1),
        )
    )

    assert sorted(_ids(items)) == sorted(r["id"] for r in rows)
    assert len(_ids(items)) == len(rows)


def test_persons_carry_their_distinct_ids():
    rows = [_person(i, T0 + timedelta(minutes=i), T0) for i in range(2)]
    ids = {rows[0]["id"]: ["anon-a", "user-a"], rows[1]["id"]: ["user-b"]}
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], rows, ids)

    items = _run(
        api.backfill_persons(
            fake,
            _config(T0 - timedelta(days=1)),
            PROJECT_ID,
            LOG,
            None,
            T0 + timedelta(hours=1),
        )
    )

    persons = {i.id: i for i in items if isinstance(i, Person)}
    assert persons[rows[0]["id"]].model_dump()["distinct_ids"] == ["anon-a", "user-a"]
    assert persons[rows[1]["id"]].model_dump()["distinct_ids"] == ["user-b"]
    page_queries = [q for q in fake.queries if "WHERE" in q]
    assert all("FROM person_distinct_ids" in q for q in page_queries)


def test_single_cursor_column_is_not_wrapped_in_coalesce():
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], [_event(0, T0)])

    _run(
        api.fetch_project_events(
            fake, _config(T0), PROJECT_ID, None, INTERVAL, LOG, T0 - timedelta(seconds=1)
        )
    )

    data_queries = [q for q in fake.queries if "WHERE" in q]
    assert data_queries
    for query in data_queries:
        assert "COALESCE" not in query
        assert "ORDER BY timestamp ASC, toString(uuid) ASC" in query


# Persons incremental


def _poll_persons(fake: Any, cursor: datetime) -> tuple[list[str], datetime]:
    """Run one Persons poll and check the CDK's cursor rules on the result."""
    items = _run(api.fetch_persons(fake, _config(T0), PROJECT_ID, LOG, cursor))
    cursors = [i for i in items if isinstance(i, datetime)]
    ids = _ids(items)

    # The CDK rejects documents without a final cursor, and any cursor that is
    # not strictly greater than the one before.
    if ids:
        assert cursors and not isinstance(items[-1], Person)
    for c in cursors:
        assert c > cursor
    return ids, cursors[-1] if cursors else cursor


def _this_hour() -> datetime:
    # The Persons cursor is the real time of the poll, so these tests work
    # from the real current hour.
    return datetime.now(tz=UTC).replace(minute=0, second=0, microsecond=0)


def test_persons_added_later_in_the_cursors_hour_are_captured():
    hour = _this_hour()
    persons: list[dict[str, Any]] = [_person(0, hour, hour)]
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], persons)

    ids, cursor = _poll_persons(fake, hour - timedelta(minutes=55))
    assert ids == [persons[0]["id"]]

    # Added later in the same hour, so PostHog gives it the same `last_seen_at`
    # as the first one.
    persons.append(_person(1, hour, hour))
    ids, _ = _poll_persons(fake, cursor)
    assert persons[1]["id"] in ids


def test_persons_are_emitted_again_by_every_poll_that_reads_their_hour():
    # A person changed later in the hour keeps the same `last_seen_at`, so the
    # connector cannot tell a change apart and emits them again.
    hour = _this_hour()
    person = _person(0, hour, hour)
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], [person])

    ids, cursor = _poll_persons(fake, hour - timedelta(minutes=1))
    assert ids == [person["id"]]
    ids, _ = _poll_persons(fake, cursor)
    assert ids == [person["id"]]
    assert cache.count_for(f"persons/{PROJECT_ID}") == 0


def test_persons_written_late_for_the_previous_hour_are_captured():
    hour = _this_hour()
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], [])
    cursor = datetime.now(tz=UTC) - timedelta(seconds=1)

    # Seen in the previous hour, written after the cursor moved into this one.
    fake.rows.append(_person(0, hour - timedelta(hours=1), hour - timedelta(hours=1)))
    ids, _ = _poll_persons(fake, cursor)
    assert ids == [fake.rows[0]["id"]]


def test_an_id_merged_into_an_older_person_arrives_on_the_next_poll():
    # A merge adds a distinct id without moving `last_seen_at`, so the person
    # is outside the `last_seen_at` window and only its merge event finds it.
    hour = _this_hour()
    old = hour - timedelta(days=2)
    person = _person(0, old, old)
    fake: Any = FakePostHog(
        "persons",
        ["id", "created_at", "last_seen_at"],
        [person],
        {person["id"]: ["anon-0", "user-0"]},
    )
    cursor = datetime.now(tz=UTC) - timedelta(seconds=1)

    ids, cursor = _poll_persons(fake, cursor)
    assert ids == []

    fake.distinct_ids[person["id"]].append("merged-0")
    fake.person_events[person["id"]] = [("$identify", datetime.now(tz=UTC))]
    items = _run(api.fetch_persons(fake, _config(T0), PROJECT_ID, LOG, cursor))
    persons = [i for i in items if isinstance(i, Person)]
    assert [p.id for p in persons] == [person["id"]]
    assert persons[0].model_dump()["distinct_ids"] == ["anon-0", "merged-0", "user-0"]
    assert isinstance(items[-1], datetime)


def test_only_merge_events_bring_in_an_older_person():
    hour = _this_hour()
    old = hour - timedelta(days=2)
    persons = [_person(i, old, old) for i in range(4)]
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], persons)
    now = datetime.now(tz=UTC)
    fake.person_events = {
        persons[0]["id"]: [("$pageview", now)],
        persons[1]["id"]: [("$identify", now)],
        persons[2]["id"]: [("$create_alias", now)],
        persons[3]["id"]: [("$merge_dangerously", now)],
    }

    ids, _ = _poll_persons(fake, now - timedelta(minutes=5))
    assert sorted(ids) == sorted(p["id"] for p in persons[1:])


def test_merged_persons_are_listed_by_page_and_read_by_chunk(monkeypatch):
    # Seven merged persons: ids are listed three to a page, then persons are
    # read two to a query, so both positions carry over.
    monkeypatch.setattr(api, "MERGED_PERSONS_CHUNK", 2)
    hour = _this_hour()
    old = hour - timedelta(days=2)
    persons = [_person(i, old, old) for i in range(7)]
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], persons)
    now = datetime.now(tz=UTC)
    fake.person_events = {p["id"]: [("$identify", now)] for p in persons}

    ids, _ = _poll_persons(fake, now - timedelta(minutes=5))
    assert ids == sorted(p["id"] for p in persons)
    id_queries = [q for q in fake.queries if q.startswith("SELECT DISTINCT toString(person_id)")]
    chunk_queries = [q for q in fake.queries if "persons.id WHERE id IN (" in q]
    assert len(id_queries) == 3
    assert len(chunk_queries) == 4


def test_no_merges_costs_one_query():
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], [])
    _poll_persons(fake, datetime.now(tz=UTC) - timedelta(minutes=5))
    assert not [q for q in fake.queries if "persons.id WHERE id IN (" in q]


def test_the_merge_window_is_inclusive_at_start_and_exclusive_at_the_poll():
    # The window opens an hour before the cursor's hour, like the
    # `last_seen_at` pass, and ends at the time of the poll.
    old = _this_hour() - timedelta(days=2)
    persons = [_person(i, old, old) for i in range(3)]
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], persons)
    cursor = datetime.now(tz=UTC) - timedelta(minutes=5)
    start = cursor.replace(minute=0, second=0, microsecond=0) - api.PERSONS_REREAD
    fake.person_events = {
        persons[0]["id"]: [("$identify", start)],
        persons[1]["id"]: [("$identify", start - timedelta(microseconds=1))],
        persons[2]["id"]: [("$identify", datetime.now(tz=UTC) + timedelta(minutes=1))],
    }

    ids, _ = _poll_persons(fake, cursor)
    assert ids == [persons[0]["id"]]


def test_a_long_merge_window_is_read_one_day_per_query():
    # After a three-day pause, the window spans four days. A person named on
    # two of them is emitted once.
    old = _this_hour() - timedelta(days=10)
    persons = [_person(i, old, old) for i in range(2)]
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], persons)
    cursor = datetime.now(tz=UTC) - timedelta(days=3)
    fake.person_events = {
        persons[0]["id"]: [
            ("$identify", cursor),
            ("$identify", cursor + timedelta(days=2)),
        ],
        persons[1]["id"]: [("$create_alias", datetime.now(tz=UTC) - timedelta(minutes=1))],
    }

    ids, _ = _poll_persons(fake, cursor)
    assert sorted(ids) == sorted(p["id"] for p in persons)
    for query in fake.queries:
        if m := re.search(rf"timestamp >= {_TS} AND timestamp < {_TS}", query):
            assert _ts(m.group(2)) - _ts(m.group(1)) <= api.EVENTS_BACKFILL_WINDOW
    assert len([q for q in fake.queries if "AS id FROM events" in q]) == 4


class StuckMergeIdsPostHog(FakePostHog):
    """Ignores the id position in the merge-event query, as a broken server might."""

    def _answer_merged_person_ids(self, query: str) -> dict[str, Any]:
        query = re.sub(r"AND toString\(person_id\) > '[^']*' ", "", query)
        return super()._answer_merged_person_ids(query)


def test_a_merge_event_page_that_does_not_advance_raises(monkeypatch):
    monkeypatch.setattr(api, "HOGQL_PAGE_SIZE", 1)
    old = _this_hour() - timedelta(days=2)
    persons = [_person(i, old, old) for i in range(2)]
    fake: Any = StuckMergeIdsPostHog(
        "persons", ["id", "created_at", "last_seen_at"], persons
    )
    now = datetime.now(tz=UTC)
    fake.person_events = {p["id"]: [("$identify", now)] for p in persons}

    with pytest.raises(RuntimeError, match="did not advance"):
        _poll_persons(fake, now - timedelta(minutes=5))


def test_a_merge_event_outside_the_window_is_not_read():
    hour = _this_hour()
    old = hour - timedelta(days=2)
    person = _person(0, old, old)
    fake: Any = FakePostHog("persons", ["id", "created_at", "last_seen_at"], [person])
    # Before the window, which opens an hour before the cursor's hour.
    fake.person_events = {person["id"]: [("$identify", hour - timedelta(hours=3))]}

    ids, _ = _poll_persons(fake, datetime.now(tz=UTC) - timedelta(minutes=5))
    assert ids == []


def test_the_persons_cursor_is_the_time_of_the_poll():
    hour = _this_hour()
    fake: Any = FakePostHog(
        "persons", ["id", "created_at", "last_seen_at"], [_person(0, hour, hour)]
    )

    before = datetime.now(tz=UTC)
    _, cursor = _poll_persons(fake, hour - timedelta(minutes=1))
    # Close to the present, so the CDK waits a full interval before the next
    # poll.
    assert before <= cursor <= datetime.now(tz=UTC)

    # A poll that emits nothing leaves the cursor where it was.
    fake.rows.clear()
    ids, same_cursor = _poll_persons(fake, cursor)
    assert ids == []
    assert same_cursor == cursor


# Events dedupe cache


def _events_backfill(fake: Any, start: datetime, cutoff: datetime) -> list[str]:
    """Run an Events backfill to the end, the way the CDK calls it."""
    ids: list[str] = []
    page = None
    while True:
        items = _run(
            api.backfill_project_events(
                fake, _config(start), PROJECT_ID, LOG, page, cutoff
            )
        )
        ids += _ids(items)
        if not items or not isinstance(items[-1], str):
            return ids
        page = items[-1]


def test_events_backfill_caches_only_the_lookback_overlap():
    cutoff = T0
    # One event an hour for two days, plus three in the last hour.
    rows = [_event(i, cutoff - timedelta(hours=48 - i)) for i in range(48)]
    rows += [_event(100 + i, cutoff - timedelta(minutes=10 * (i + 1))) for i in range(3)]
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], rows)

    ids = _events_backfill(fake, cutoff - timedelta(days=3), cutoff)

    assert sorted(ids) == sorted(r["uuid"] for r in rows)
    # Only the three after the overlap start. The event exactly one hour
    # before the cutoff is not in the overlap.
    assert cache.count_for(f"events/{PROJECT_ID}") == 3


def test_events_lookback_skips_what_the_backfill_emitted_and_cleans_up():
    cutoff = T0
    lookback_cursor = cutoff - api.EVENTS_EVENTUAL_CONSISTENCY_HORIZON
    rows = [_event(i, cutoff - timedelta(minutes=10 * (i + 1))) for i in range(3)]
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], rows)

    backfilled = _events_backfill(fake, cutoff - timedelta(days=1), cutoff)
    assert len(backfilled) == 3

    # The lookback subtask runs two hours later and reads the same events.
    lookback = _run(
        api.fetch_project_events(
            fake,
            _config(T0),
            PROJECT_ID,
            api.EVENTS_EVENTUAL_CONSISTENCY_HORIZON,
            INTERVAL,
            LOG,
            lookback_cursor,
        )
    )
    assert _ids(lookback) == []
    assert cache.count_for(f"events/{PROJECT_ID}") == 3

    # Its next poll starts past them, so they are removed.
    next_cursor = lookback[-1]
    _run(
        api.fetch_project_events(
            fake,
            _config(T0),
            PROJECT_ID,
            api.EVENTS_EVENTUAL_CONSISTENCY_HORIZON,
            INTERVAL,
            LOG,
            next_cursor,
        )
    )
    assert cache.count_for(f"events/{PROJECT_ID}") == 0


# Events backfill windows


def _query_bounds(query: str) -> tuple[datetime, datetime]:
    stamps = [_ts(m) for m in re.findall(_TS, query)]
    return stamps[0], stamps[-1]


def test_events_backfill_reads_one_day_per_query_and_ends_at_the_cutoff():
    cutoff = T0
    start = cutoff - timedelta(days=5, hours=6)
    # A few events on some days, none on others, one at the cutoff.
    rows = [
        _event(0, start + timedelta(minutes=1)),
        _event(1, start + timedelta(days=2)),
        _event(2, start + timedelta(days=2)),
        _event(3, cutoff),
    ]
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], rows)

    ids = _events_backfill(fake, start, cutoff)

    assert sorted(ids) == sorted(r["uuid"] for r in rows)
    data_queries = [q for q in fake.queries if "WHERE" in q]
    for query in data_queries:
        low, high = _query_bounds(query)
        assert high - low <= api.EVENTS_BACKFILL_WINDOW
    # Six windows: five whole days and the six hours before the cutoff.
    assert len(data_queries) == 6
    assert _query_bounds(data_queries[-1])[1] == cutoff
    # The columns are looked up one time, not before each window.
    assert len(fake.queries) == len(data_queries) + 1


def test_events_backfill_checkpoints_each_window_and_resumes_from_it():
    cutoff = T0
    start = cutoff - timedelta(days=2)
    rows = [_event(0, start + timedelta(hours=1)), _event(1, cutoff)]
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], rows)

    first = _run(
        api.backfill_project_events(fake, _config(start), PROJECT_ID, LOG, None, cutoff)
    )
    assert _ids(first) == [rows[0]["uuid"]]
    assert first[-1] == (start + timedelta(days=1)).isoformat()

    second = _run(
        api.backfill_project_events(
            fake, _config(start), PROJECT_ID, LOG, first[-1], cutoff
        )
    )
    # The last window ends at the cutoff, so no cursor follows: the backfill
    # is done.
    assert _ids(second) == [rows[1]["uuid"]]
    assert not isinstance(second[-1], str)


def test_a_future_person_does_not_move_the_cursor_past_other_persons():
    now = datetime.now(tz=UTC).replace(minute=0, second=0, microsecond=0)
    future = _person(0, now - timedelta(hours=1), now + timedelta(hours=20))
    fake: Any = FakePostHog(
        "persons", ["id", "created_at", "last_seen_at"], [future]
    )

    ids, cursor = _poll_persons(fake, now - timedelta(minutes=30))
    assert ids == []
    assert cursor < now + timedelta(hours=1)

    # A person seen in the current hour, after the future one arrived.
    fake.rows.append(_person(1, now + timedelta(minutes=1), now))
    ids, _ = _poll_persons(fake, cursor)
    assert ids == [fake.rows[1]["id"]]


def _drop_second_event(gen: AsyncGenerator[Any, None]) -> list[Any]:
    """Take two items, then stop, the way the timeout wrapper drops the second."""

    async def run() -> list[Any]:
        taken = [await anext(gen), await anext(gen)]
        await gen.aclose()
        return taken

    return asyncio.run(run())


def test_an_event_dropped_by_the_backfill_timeout_is_not_cached():
    cutoff = T0
    rows = [_event(i, cutoff - timedelta(minutes=10 - i)) for i in range(2)]
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], rows)

    inner = api.backfill_project_events.__wrapped__  # type: ignore[attr-defined]
    _drop_second_event(
        inner(fake, _config(cutoff - timedelta(days=1)), PROJECT_ID, LOG, None, cutoff)
    )

    name = f"events/{PROJECT_ID}"
    assert cache.has_as_recent_as(name, rows[0]["uuid"], _ts(rows[0]["timestamp"]))
    assert not cache.has_as_recent_as(name, rows[1]["uuid"], _ts(rows[1]["timestamp"]))


def test_a_future_event_does_not_move_the_realtime_cursor():
    now = datetime.now(tz=UTC)
    future = _event(0, now + timedelta(hours=20))
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], [future])
    cursor = now - timedelta(minutes=10)

    items = _run(
        api.fetch_project_events(fake, _config(T0), PROJECT_ID, None, INTERVAL, LOG, cursor)
    )
    assert items == []

    # An event from now, read by the next poll.
    fake.rows.append(_event(1, now - timedelta(minutes=1)))
    items = _run(
        api.fetch_project_events(fake, _config(T0), PROJECT_ID, None, INTERVAL, LOG, cursor)
    )
    assert _ids(items) == [fake.rows[1]["uuid"]]


def test_a_lookback_poll_shorter_than_the_interval_reads_nothing():
    # The lookback ran a minute ago, so its window would be a minute long.
    horizon = api.EVENTS_EVENTUAL_CONSISTENCY_HORIZON
    cursor = datetime.now(tz=UTC) - horizon - timedelta(minutes=1)
    fake: Any = FakePostHog("events", ["uuid", "timestamp"], [_event(0, cursor)])

    items = _run(
        api.fetch_project_events(
            fake, _config(T0), PROJECT_ID, horizon, INTERVAL, LOG, cursor
        )
    )

    # No cursor, so the CDK sleeps a full interval before the next poll.
    assert items == []
    assert fake.queries == []


class FakeProjectsApi:
    """Answers the project list and each project's settings endpoint."""

    def __init__(self, listed: list[dict[str, Any]], settings: dict[int, dict[str, Any]]):
        self.listed = listed
        self.settings = settings
        self.urls: list[str] = []

    async def request(self, _log: Any, url: str, **_: Any) -> bytes:
        self.urls.append(url)
        project_id = int(url.rstrip("/").rsplit("/", 1)[1])
        return _dumps(self.settings[project_id])

    async def request_stream(self, _log: Any, url: str, **_: Any):
        self.urls.append(url)
        body = _dumps({"next": None, "results": self.listed})

        async def gen() -> AsyncGenerator[bytes, None]:
            yield body

        return None, gen


def test_projects_snapshot_reads_full_settings_without_secrets():
    org = "org-1"
    fake: Any = FakeProjectsApi(
        listed=[{"id": 7, "name": "Web"}, {"id": 8, "name": "App"}],
        settings={
            project_id: {
                "id": project_id,
                "name": name,
                "app_urls": [f"https://{name.lower()}.test"],
                "test_account_filters": [],
                "heatmaps_screenshot_secret": "secret",
                "live_events_token": "token",
            }
            for project_id, name in [(7, "Web"), (8, "App")]
        },
    )
    list_url = f"{BASE_URL}api/organizations/{org}/projects/"

    projects = _run(api.snapshot_projects(fake, list_url, LOG))

    assert fake.urls == [list_url, f"{list_url}7/", f"{list_url}8/"]
    assert [p.id for p in projects] == [7, 8]
    for project in projects:
        doc = project.model_dump(by_alias=True)
        assert "app_urls" in doc and "test_account_filters" in doc
        assert "heatmaps_screenshot_secret" not in doc
        assert "live_events_token" not in doc


# Insights and property definitions


class FakeRestApi:
    """Answers REST list calls from pages held in memory, keyed by URL."""

    def __init__(self, pages: dict[str, list[dict[str, Any]]]):
        self.pages = pages
        self.urls: list[str] = []

    async def request_stream(self, _log: Any, url: str, **_: Any):
        self.urls.append(url)
        body = _dumps({"next": None, "results": self.pages[url.removeprefix(BASE_URL)]})

        async def gen() -> AsyncGenerator[bytes, None]:
            yield body

        return None, gen


def test_insights_carry_the_project_they_were_listed_from():
    fake: Any = FakeRestApi(
        {
            "api/organizations/org/projects/": [{"id": 1}, {"id": 2}],
            "api/projects/1/insights/?order=id&saved=true": [{"id": 10, "result": [1, 2]}],
            "api/projects/2/insights/?order=id&saved=true": [{"id": 20, "result": None}],
        }
    )
    config: Any = SimpleNamespace(
        organization_id="org", advanced=SimpleNamespace(base_url=BASE_URL)
    )

    items = _run(api.fetch_project_entity(Insight, fake, config, LOG))

    assert [(i.id, i.meta_.project_id) for i in items] == [(10, 1), (20, 2)]


@pytest.mark.parametrize(
    "model, path",
    [
        (EventPropertyDefinition, "property_definitions/?type=event&limit=1000"),
        (PersonPropertyDefinition, "property_definitions/?type=person&limit=1000"),
        (SessionPropertyDefinition, "sessions/property_definitions/"),
    ],
)
def test_property_definitions_are_read_per_kind_and_project(model: Any, path: str):
    fake: Any = FakeRestApi(
        {
            "api/organizations/org/projects/": [{"id": 1}, {"id": 2}],
            f"api/projects/1/{path}": [{"id": "a", "name": "$browser"}],
            f"api/projects/2/{path}": [{"id": "b", "name": "plan"}],
        }
    )
    config: Any = SimpleNamespace(
        organization_id="org", advanced=SimpleNamespace(base_url=BASE_URL)
    )

    items = _run(api.fetch_project_entity(model, fake, config, LOG))

    assert [(i.id, i.meta_.project_id) for i in items] == [("a", 1), ("b", 2)]
