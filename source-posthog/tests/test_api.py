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
    FeatureFlag,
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

    def __init__(self, table: str, columns: list[str], rows: list[dict[str, Any]]):
        self.table = table
        self.columns = columns
        self.rows = rows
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

        where = query.split(" WHERE ", 1)[1].split(" ORDER BY ", 1)[0]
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
        return {"columns": self.columns, "results": results}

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
    monkeypatch.setattr(api, "_person_distinct_ids_columns", None)
    yield
    cache.emitted_cache.clear()
    api._hogql_columns_cache.clear()


# Paging


class FakeRestPostHog:
    """Serves a REST list as pages linked by `next`, recording each request."""

    def __init__(self, pages: list[list[dict[str, Any]]]):
        self.pages = pages
        self.requests: list[tuple[str, dict[str, str] | None]] = []

    async def request_stream(
        self, _log: Any, url: str, params: dict[str, str] | None = None, **_: Any
    ):
        self.requests.append((url, params))
        page = len(self.requests) - 1
        has_next = page + 1 < len(self.pages)
        body = _dumps(
            {
                "results": self.pages[page],
                "next": f"{url.split('?')[0]}?page={page + 1}" if has_next else None,
            }
        )

        async def gen() -> AsyncGenerator[bytes, None]:
            yield body

        return None, gen


def test_project_lists_send_list_params_on_the_first_page_only():
    http: Any = FakeRestPostHog(
        [
            [{"id": 2, "updated_at": (T0 - timedelta(hours=1)).isoformat()}],
            [{"id": 1, "updated_at": (T0 - timedelta(hours=2)).isoformat()}],
        ]
    )

    items = _run(
        api.fetch_feature_flags(
            http, _config(T0), PROJECT_ID, LOG, T0 - timedelta(days=1)
        )
    )

    assert [item.id for item in items if isinstance(item, FeatureFlag)] == [2, 1]
    url = f"{BASE_URL}api/projects/{PROJECT_ID}/feature_flags/"
    assert http.requests == [
        (url, {"order": "-updated_at"}),
        (f"{url}?page=1", None),
    ]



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


class FakeRestEndpoints:
    """Serves REST lists and single items keyed by URL, recording each request."""

    def __init__(
        self,
        lists: dict[str, list[dict[str, Any]]],
        items: dict[str, dict[str, Any]] | None = None,
    ):
        self.lists = lists
        self.items = items or {}
        self.requests: list[tuple[str, dict[str, str] | None]] = []

    async def request(self, _log: Any, url: str, **_: Any) -> bytes:
        self.requests.append((url, None))
        return _dumps(self.items[url])

    async def request_stream(
        self, _log: Any, url: str, params: dict[str, str] | None = None, **_: Any
    ):
        self.requests.append((url, params))
        body = _dumps({"next": None, "results": self.lists[url]})

        async def gen() -> AsyncGenerator[bytes, None]:
            yield body

        return None, gen


def test_projects_snapshot_reads_full_settings_without_credentials():
    org = "org-1"
    list_url = f"{BASE_URL}api/organizations/{org}/projects/"
    fake: Any = FakeRestEndpoints(
        lists={list_url: [{"id": 7, "name": "Web"}, {"id": 8, "name": "App"}]},
        items={
            f"{list_url}{project_id}/": {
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

    projects = _run(api.snapshot_projects(fake, BASE_URL, org, LOG))

    assert [url for url, _ in fake.requests] == [
        list_url,
        f"{list_url}7/",
        f"{list_url}8/",
    ]
    assert [p.id for p in projects] == [7, 8]
    for project in projects:
        doc = project.model_dump(by_alias=True)
        assert "app_urls" in doc and "test_account_filters" in doc
        assert "heatmaps_screenshot_secret" not in doc
        assert "live_events_token" not in doc


def test_insights_list_saved_insights_with_their_project():
    org = "org-1"
    projects_url = f"{BASE_URL}api/organizations/{org}/projects/"
    fake: Any = FakeRestEndpoints(
        {
            projects_url: [{"id": 1}, {"id": 2}],
            f"{BASE_URL}api/projects/1/insights/": [{"id": 10, "result": [1, 2]}],
            f"{BASE_URL}api/projects/2/insights/": [{"id": 20, "result": None}],
        }
    )
    config: Any = SimpleNamespace(
        organization_id=org, advanced=SimpleNamespace(base_url=BASE_URL)
    )

    insights = _run(api.fetch_project_entity(Insight, fake, config, LOG))

    assert [(i.id, i.meta_.project_id) for i in insights] == [(10, 1), (20, 2)]
    assert [params for url, params in fake.requests if url != projects_url] == [
        {"order": "id", "saved": "true"},
        {"order": "id", "saved": "true"},
    ]


@pytest.mark.parametrize(
    "model, path, params",
    [
        (
            EventPropertyDefinition,
            "property_definitions/",
            {"type": "event", "limit": "1000"},
        ),
        (
            PersonPropertyDefinition,
            "property_definitions/",
            {"type": "person", "limit": "1000"},
        ),
        (SessionPropertyDefinition, "sessions/property_definitions/", {}),
    ],
)
def test_property_definitions_are_read_per_kind_and_project(
    model: Any, path: str, params: dict[str, str]
):
    org = "org-1"
    projects_url = f"{BASE_URL}api/organizations/{org}/projects/"
    fake: Any = FakeRestEndpoints(
        {
            projects_url: [{"id": 1}, {"id": 2}],
            f"{BASE_URL}api/projects/1/{path}": [{"id": "a", "name": "$browser"}],
            f"{BASE_URL}api/projects/2/{path}": [{"id": "b", "name": "plan"}],
        }
    )
    config: Any = SimpleNamespace(
        organization_id=org, advanced=SimpleNamespace(base_url=BASE_URL)
    )

    definitions = _run(api.fetch_project_entity(model, fake, config, LOG))

    assert [(d.id, d.meta_.project_id) for d in definitions] == [("a", 1), ("b", 2)]
    assert [request for request in fake.requests if request[0] != projects_url] == [
        (f"{BASE_URL}api/projects/1/{path}", params),
        (f"{BASE_URL}api/projects/2/{path}", params),
    ]


# Person distinct ids


class FakePersonDistinctIds:
    """Answers person_distinct_ids pages from rows held in memory.

    It applies the query's `distinct_id` lower bound, order and LIMIT, so a
    test checks what the connector asks for.
    """

    # What PostHog returns for `SELECT *`, which leaves out `team_id`.
    columns = ["distinct_id", "person_id"]

    def __init__(self, rows: list[dict[str, Any]], newest_event: str = ""):
        self.rows = rows
        # What `SELECT max(timestamp)` over the poll's window answers.
        self.newest_event = newest_event
        self.queries: list[str] = []

    async def request(self, *_: Any, json: dict[str, Any], **__: Any) -> bytes:
        query = json["query"]["query"]
        self.queries.append(query)
        if query.startswith("SELECT max(timestamp) FROM events WHERE "):
            return _dumps({"results": [[self.newest_event]]})
        assert query == "SELECT * FROM person_distinct_ids LIMIT 0"
        return _dumps({"columns": self.columns, "results": []})

    async def request_stream(self, *_: Any, json: dict[str, Any], **__: Any):
        query = json["query"]["query"]
        self.queries.append(query)
        assert query.startswith(f"SELECT {', '.join(self.columns)} FROM ")

        after: str | None = None
        if m := re.search(r"distinct_id > '((?:[^'\\]|\\.)*)' ORDER BY", query):
            after = re.sub(r"\\(.)", r"\1", m.group(1))
        limit_match = re.search(r"LIMIT (\d+)$", query)
        assert limit_match

        selected = sorted(
            (r for r in self.rows if after is None or r["distinct_id"] > after),
            key=lambda r: r["distinct_id"],
        )
        results = [
            [r[c] for c in self.columns] for r in selected[: int(limit_match.group(1))]
        ]
        body = _dumps({"results": results})

        async def gen() -> AsyncGenerator[bytes, None]:
            yield body

        return None, gen


def _backfill_person_distinct_ids(fake: Any, page: str | None) -> list[Any]:
    return _run(
        api.backfill_person_distinct_ids(fake, BASE_URL, PROJECT_ID, LOG, page, T0)
    )


def test_person_distinct_ids_backfill_resumes_after_the_last_id_of_a_full_page():
    fake = FakePersonDistinctIds(
        [{"distinct_id": d, "person_id": "p1"} for d in ["d", "", "b", "a", "c"]]
    )

    first = _backfill_person_distinct_ids(fake, None)
    assert [i.id for i in first[:-1]] == ["", "a", "b"]
    assert first[-1] == "b"
    assert all(i.meta_.project_id == PROJECT_ID for i in first[:-1])

    # A short page ends the backfill without a cursor.
    second = _backfill_person_distinct_ids(fake, first[-1])
    assert [i.id for i in second] == ["c", "d"]

    assert "WHERE" not in fake.queries[1]
    assert "WHERE distinct_id > 'b' " in fake.queries[2]


def test_person_distinct_ids_backfill_quotes_the_watermark():
    fake = FakePersonDistinctIds(
        [{"distinct_id": d, "person_id": "p1"} for d in ["o'brien", "o'brien\\x", "z"]]
    )

    items = _backfill_person_distinct_ids(fake, "o'brien")

    assert [i.id for i in items] == ["o'brien\\x", "z"]
    assert "WHERE distinct_id > 'o\\'brien' " in fake.queries[1]


def test_person_distinct_ids_probe_their_columns_once_for_every_project():
    fake: Any = FakePersonDistinctIds([{"distinct_id": "a", "person_id": "p1"}])

    for project_id in [1, 2]:
        _run(
            api.backfill_person_distinct_ids(fake, BASE_URL, project_id, LOG, None, T0)
        )

    probes = [q for q in fake.queries if q.endswith("LIMIT 0")]
    assert len(probes) == 1


def _hogql_literal(when: datetime) -> str:
    return f"toDateTime64('{when.replace(tzinfo=None).isoformat()}', 6, 'UTC')"


def _poll_person_distinct_ids(fake: Any, cursor: datetime) -> list[Any]:
    return _run(
        api.fetch_person_distinct_ids(fake, BASE_URL, PROJECT_ID, INTERVAL, LOG, cursor)
    )


def test_person_distinct_ids_poll_waits_for_a_full_interval():
    fake = FakePersonDistinctIds([{"distinct_id": "a", "person_id": "p1"}])
    now = datetime.now(tz=UTC).replace(microsecond=0)
    cursor = now - api.PERSON_DISTINCT_IDS_LAG - INTERVAL + timedelta(seconds=30)

    assert _poll_person_distinct_ids(fake, cursor) == []
    assert fake.queries == []


def test_person_distinct_ids_poll_reads_up_to_the_newest_event_second():
    now = datetime.now(tz=UTC).replace(microsecond=0)
    cursor = now - api.PERSON_DISTINCT_IDS_LAG - timedelta(minutes=10)
    newest = cursor + timedelta(minutes=4, seconds=7, microseconds=250_000)
    fake = FakePersonDistinctIds(
        [{"distinct_id": d, "person_id": "p1"} for d in ["a", "b", "c", "d"]],
        newest_event=newest.isoformat(),
    )

    items = _poll_person_distinct_ids(fake, cursor)

    # Four rows span two pages of three, both read in this one poll.
    assert [i.id for i in items[:-1]] == ["a", "b", "c", "d"]
    assert all(i.meta_.project_id == PROJECT_ID for i in items[:-1])
    end = cursor + timedelta(minutes=4, seconds=7)
    assert items[-1] == end

    # The newest event is measured before any id is read.
    measure, _probe, first_page, second_page = fake.queries
    assert measure.startswith(
        f"SELECT max(timestamp) FROM events WHERE timestamp >= {_hogql_literal(cursor)} "
    )
    start, stop = _hogql_literal(cursor), _hogql_literal(end + timedelta(seconds=1))
    for query in (first_page, second_page):
        assert f"timestamp >= {start} AND timestamp < {stop}" in query
        assert f"poe.created_at >= {start} AND poe.created_at < {stop}" in query
        assert "event IN ('$identify', '$create_alias', '$merge_dangerously')" in query
    assert "distinct_id > 'c' ORDER BY" in second_page


def test_person_distinct_ids_poll_keeps_the_cursor_on_an_empty_window():
    # PostHog's answer for a window with no events.
    fake = FakePersonDistinctIds(
        [{"distinct_id": "a", "person_id": "p1"}], newest_event="1970-01-01T00:00:00Z"
    )
    now = datetime.now(tz=UTC).replace(microsecond=0)
    cursor = now - api.PERSON_DISTINCT_IDS_LAG - timedelta(minutes=10)

    assert _poll_person_distinct_ids(fake, cursor) == []
    assert len(fake.queries) == 1


def test_person_distinct_ids_poll_keeps_the_cursor_while_no_event_passes_its_second():
    now = datetime.now(tz=UTC).replace(microsecond=0)
    cursor = now - api.PERSON_DISTINCT_IDS_LAG - timedelta(minutes=10)
    fake = FakePersonDistinctIds(
        [{"distinct_id": "a", "person_id": "p1"}],
        newest_event=(cursor + timedelta(microseconds=500_000)).isoformat(),
    )

    assert _poll_person_distinct_ids(fake, cursor) == []
    assert len(fake.queries) == 1
