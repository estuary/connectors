import json
import logging
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, date, datetime, timedelta
from typing import cast

import pytest
from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPError, HTTPSession
from source_amplitude_native import api
from source_amplitude_native.api import (
    backfill_active_users,
    backfill_average_session_length,
    fetch_active_users,
    fetch_average_session_length,
    newest_finished_day,
)
from source_amplitude_native.models import DailyMetric

BASE_URL = "https://amplitude.com"
LOG = logging.getLogger()

# Every fetch test runs at this time, when the newest finished day is
# December 28.
NOW = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
NEWEST_FINISHED_DAY = date(2026, 12, 28)

Responder = Callable[[date, date], bytes]


def days_between(first_day: date, last_day: date) -> list[date]:
    days: list[date] = []
    day = first_day
    while day <= last_day:
        days.append(day)
        day += timedelta(days=1)
    return days


def value_on(day: date) -> int | float:
    """An integer on even days of the month and a float on odd ones."""
    if day.day % 2 == 0:
        return day.day
    return day.day + 0.5


def rows_body(days: list[date], day_suffix: str = "") -> bytes:
    """Amplitude's Dashboard REST response, cut down to the keys the connector
    reads, with one row per day. `/api/2/sessions/average` writes each day
    with a midnight time after it, and `/api/2/users` doesn't."""
    values: list[int | float] = []
    x_values: list[str] = []
    for day in days:
        values.append(value_on(day))
        x_values.append(day.isoformat() + day_suffix)
    return json.dumps({"data": {"series": [values], "xValues": x_values}}).encode()


def a_row_for_every_day(first_day: date, last_day: date) -> bytes:
    return rows_body(days_between(first_day, last_day))


def date_restricted_error(start: date, cutoff_date: date) -> HTTPError:
    """Amplitude's answer to a range that starts before its cutoff date."""
    body = {
        "error": {
            "http_code": 403,
            "type": "date restricted",
            "message": "Date too far back",
            "metadata": {
                "details": f"{start} is before cutoff date of {cutoff_date}",
                "cutoff_date": cutoff_date.isoformat(),
            },
        }
    }
    return HTTPError(
        "Encountered HTTP error status 403.", 403, json.dumps(body).encode()
    )


def parse_request_day(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").replace(tzinfo=UTC).date()


class StubSession:
    """Stand-in for HTTPSession that records each request's URL and params and
    answers with the body its responder builds for the requested days."""

    def __init__(self, responder: Responder = a_row_for_every_day):
        self.responder = responder
        self.requests: list[tuple[str, dict[str, str]]] = []

    async def request(
        self,
        log: logging.Logger,
        url: str,
        method: str = "GET",
        params: dict[str, str] | None = None,
    ) -> bytes:
        assert params is not None
        self.requests.append((url, params))
        return self.responder(
            parse_request_day(params["start"]), parse_request_day(params["end"])
        )


def as_session(stub: StubSession) -> HTTPSession:
    # The fetch functions only call `request`, so the stub implements nothing
    # else of HTTPSession and has to be cast.
    return cast(HTTPSession, stub)


async def read_all(
    changes: AsyncGenerator[DailyMetric | LogCursor, None],
) -> list[DailyMetric | LogCursor]:
    items: list[DailyMetric | LogCursor] = []
    async for item in changes:
        items.append(item)
    return items


async def run_backfill(
    backfill: Callable[[PageCursor], AsyncGenerator[DailyMetric | PageCursor, None]],
) -> tuple[list[DailyMetric], list[str]]:
    """Call `backfill` with each page it yields until it returns without one,
    and return the documents and the pages it yielded."""
    docs: list[DailyMetric] = []
    pages: list[str] = []
    page: PageCursor = None
    while True:
        next_page: str | None = None
        async for item in backfill(page):
            if isinstance(item, DailyMetric):
                docs.append(item)
            else:
                assert isinstance(item, str)
                next_page = item
        if next_page is None:
            return docs, pages
        pages.append(next_page)
        page = next_page


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(api, "utc_now", lambda: NOW)


def test_newest_finished_day_moves_at_noon_utc() -> None:
    # December 28 ends in UTC-12 at 12:00 UTC on December 29.
    assert newest_finished_day(datetime(2026, 12, 29, 11, 59, tzinfo=UTC)) == date(
        2026, 12, 27
    )
    assert newest_finished_day(datetime(2026, 12, 29, 12, 0, tzinfo=UTC)) == date(
        2026, 12, 28
    )


@pytest.mark.asyncio
async def test_pass_reads_the_30_days_that_end_at_the_newest_finished_day() -> None:
    stub = StubSession()
    start_date = datetime(2026, 1, 1, tzinfo=UTC)
    # The last pass read through December 27, so one day is new.
    cursor = datetime(2026, 12, 27, tzinfo=UTC)

    items = await read_all(
        fetch_active_users(as_session(stub), BASE_URL, start_date, LOG, cursor)
    )

    url = f"{BASE_URL}/api/2/users"
    assert stub.requests == [
        (url, {"m": "active", "i": "1", "start": "20261129", "end": "20261228"}),
    ]

    # repr() tells 28 from 28.0, which == does not.
    emitted: list[tuple[str, str]] = []
    for item in items[:-1]:
        assert isinstance(item, DailyMetric)
        emitted.append((item.date, repr(item.value)))
    expected: list[tuple[str, str]] = []
    for day in days_between(date(2026, 11, 29), NEWEST_FINISHED_DAY):
        expected.append((day.isoformat(), repr(value_on(day))))
    assert emitted == expected

    cursor = items[-1]
    assert isinstance(cursor, datetime)
    assert cursor == datetime(2026, 12, 28, tzinfo=UTC)

    # No other day has finished, so the next pass has nothing to read.
    items = await read_all(
        fetch_active_users(as_session(stub), BASE_URL, start_date, LOG, cursor)
    )
    assert items == []
    assert len(stub.requests) == 1


@pytest.mark.asyncio
async def test_pass_starts_after_the_cursor_when_it_is_over_30_days_back() -> None:
    stub = StubSession()
    start_date = datetime(2026, 1, 1, tzinfo=UTC)
    cursor = datetime(2026, 11, 10, tzinfo=UTC)

    await read_all(
        fetch_active_users(as_session(stub), BASE_URL, start_date, LOG, cursor)
    )

    url = f"{BASE_URL}/api/2/users"
    assert stub.requests == [
        (url, {"m": "active", "i": "1", "start": "20261111", "end": "20261210"}),
        (url, {"m": "active", "i": "1", "start": "20261211", "end": "20261228"}),
    ]


@pytest.mark.asyncio
async def test_pass_starts_at_the_oldest_day_amplitude_answers_for() -> None:
    oldest_day = date(2026, 11, 20)

    def responder(first_day: date, last_day: date) -> bytes:
        if first_day < oldest_day:
            raise date_restricted_error(first_day, oldest_day)
        return rows_body(days_between(first_day, last_day), "T00:00:00")

    stub = StubSession(responder)
    start_date = datetime(2026, 1, 1, tzinfo=UTC)
    # The last pass read through August 31, which is before the oldest day.
    cursor = datetime(2026, 8, 31, tzinfo=UTC)

    items = await read_all(
        fetch_average_session_length(
            as_session(stub), BASE_URL, start_date, LOG, cursor
        )
    )

    url = f"{BASE_URL}/api/2/sessions/average"
    assert stub.requests == [
        (url, {"start": "20260901", "end": "20260930"}),
        (url, {"start": "20261120", "end": "20261219"}),
        (url, {"start": "20261220", "end": "20261228"}),
    ]

    emitted_days: list[str] = []
    for item in items[:-1]:
        assert isinstance(item, DailyMetric)
        emitted_days.append(item.date)
    expected_days: list[str] = []
    for day in days_between(oldest_day, NEWEST_FINISHED_DAY):
        expected_days.append(f"{day.isoformat()}T00:00:00")
    assert emitted_days == expected_days
    assert items[-1] == datetime(2026, 12, 28, tzinfo=UTC)


@pytest.mark.asyncio
async def test_backfill_reads_every_day_from_the_cutoff_back_to_start_date() -> None:
    stub = StubSession()
    # 65 days through the cutoff.
    start_date = datetime(2026, 10, 25, 9, 30, tzinfo=UTC)
    cutoff = datetime(2026, 12, 28, tzinfo=UTC)

    docs, pages = await run_backfill(
        lambda page: backfill_active_users(
            as_session(stub), BASE_URL, start_date, LOG, page, cutoff
        )
    )

    url = f"{BASE_URL}/api/2/users"
    assert stub.requests == [
        (url, {"m": "active", "i": "1", "start": "20261129", "end": "20261228"}),
        (url, {"m": "active", "i": "1", "start": "20261030", "end": "20261128"}),
        (url, {"m": "active", "i": "1", "start": "20261025", "end": "20261029"}),
    ]
    assert pages == ["2026-11-28", "2026-10-29"]

    emitted_days: list[str] = []
    for doc in docs:
        emitted_days.append(doc.date)
    expected_days: list[str] = []
    for day in days_between(date(2026, 10, 25), date(2026, 12, 28)):
        expected_days.append(day.isoformat())
    assert sorted(emitted_days) == expected_days


@pytest.mark.asyncio
async def test_backfill_ends_at_the_oldest_day_amplitude_answers_for() -> None:
    oldest_day = date(2026, 11, 20)

    def responder(first_day: date, last_day: date) -> bytes:
        if first_day < oldest_day:
            raise date_restricted_error(first_day, oldest_day)
        return rows_body(days_between(first_day, last_day), "T00:00:00")

    stub = StubSession(responder)
    start_date = datetime(2026, 9, 1, tzinfo=UTC)
    cutoff = datetime(2026, 12, 28, tzinfo=UTC)

    docs, pages = await run_backfill(
        lambda page: backfill_average_session_length(
            as_session(stub), BASE_URL, start_date, LOG, page, cutoff
        )
    )

    url = f"{BASE_URL}/api/2/sessions/average"
    assert stub.requests == [
        (url, {"start": "20261129", "end": "20261228"}),
        (url, {"start": "20261030", "end": "20261128"}),
        (url, {"start": "20261120", "end": "20261128"}),
    ]
    assert pages == ["2026-11-28"]

    emitted_days: list[str] = []
    for doc in docs:
        emitted_days.append(doc.date)
    expected_days: list[str] = []
    for day in days_between(oldest_day, date(2026, 12, 28)):
        expected_days.append(f"{day.isoformat()}T00:00:00")
    assert sorted(emitted_days) == expected_days


@pytest.mark.asyncio
async def test_backfill_ends_when_every_day_left_is_before_the_oldest_day() -> None:
    oldest_day = date(2026, 11, 20)

    def responder(first_day: date, last_day: date) -> bytes:
        raise date_restricted_error(first_day, oldest_day)

    stub = StubSession(responder)
    start_date = datetime(2026, 9, 1, tzinfo=UTC)
    cutoff = datetime(2026, 12, 28, tzinfo=UTC)

    # The backfill saved this page while Amplitude still answered for it.
    items: list[DailyMetric | PageCursor] = []
    async for item in backfill_average_session_length(
        as_session(stub), BASE_URL, start_date, LOG, "2026-10-29", cutoff
    ):
        items.append(item)

    url = f"{BASE_URL}/api/2/sessions/average"
    assert stub.requests == [(url, {"start": "20260930", "end": "20261029"})]
    assert items == []
