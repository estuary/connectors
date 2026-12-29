"""Unit tests for the dates the insights incremental task reads."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise

import pytest

from source_facebook_marketing_native.api import (
    INSIGHTS_CATCH_UP_DAYS,
    next_insights_window,
)

LOOKBACK = 28
STUCK_CURSOR = datetime(2026, 9, 3, 10, tzinfo=UTC)
DEC_17 = datetime(2026, 12, 17, 8, tzinfo=UTC)
DEC_18 = datetime(2026, 12, 18, 8, tzinfo=UTC)


@dataclass
class Call:
    now: datetime
    since: date
    until: date
    cursor: datetime


def walk_to_first_pass(cursor: datetime, clock: Callable[[datetime], datetime]) -> list[Call]:
    """
    Feed each saved cursor back in, as the CDK does, until a call saves `now`.
    `clock` gives the time of the call that starts from a cursor.
    """
    calls: list[Call] = []
    while len(calls) < 100:
        now = clock(cursor)
        time_range, cursor = next_insights_window(cursor, now, LOOKBACK)
        calls.append(
            Call(
                now=now,
                since=date.fromisoformat(time_range["since"]),
                until=date.fromisoformat(time_range["until"]),
                cursor=cursor,
            )
        )
        if cursor == now:
            return calls
    raise AssertionError("the catch-up never reached the first pass of the day")


def assert_contiguous_chunks_past_the_lookback(calls: list[Call]) -> None:
    for previous, call in pairwise(calls):
        assert call.since == previous.until + timedelta(days=1)
        assert call.cursor > previous.cursor

    for chunk in calls[:-1]:
        assert (chunk.until - chunk.since).days + 1 == INSIGHTS_CATCH_UP_DAYS
        assert chunk.until <= chunk.now.date() - timedelta(days=LOOKBACK + 2)
        assert chunk.cursor < chunk.now


def test_catch_up_reads_every_day_once_before_the_first_pass():
    calls = walk_to_first_pass(STUCK_CURSOR, lambda _: DEC_17)

    assert_contiguous_chunks_past_the_lookback(calls)
    assert calls[0].since == date(2026, 8, 6)
    assert len(calls) == 15
    first_pass = calls[-1]
    assert (first_pass.since, first_pass.until) == (date(2026, 11, 12), date(2026, 12, 17))


def test_catch_up_past_midnight_leaves_newer_days_to_the_first_pass():
    # The clock reaches Dec 18 just as the cursor reaches Dec 10, so the
    # cursor that was caught up is now 8 days old.
    calls = walk_to_first_pass(
        STUCK_CURSOR,
        lambda cursor: DEC_18 if cursor.date() >= date(2026, 12, 10) else DEC_17,
    )

    assert_contiguous_chunks_past_the_lookback(calls)
    last_chunk, first_pass = calls[-2:]
    assert (last_chunk.now, last_chunk.since, last_chunk.until) == (
        DEC_18,
        date(2026, 11, 12),
        date(2026, 11, 18),
    )
    assert (first_pass.since, first_pass.until) == (date(2026, 11, 19), date(2026, 12, 18))


@pytest.mark.parametrize("days_old", [2, INSIGHTS_CATCH_UP_DAYS])
def test_cursor_up_to_a_week_old_gets_the_first_pass(days_old: int):
    """A binding whose `interval` is a few days wakes up to a cursor this old."""
    cursor = DEC_17 - timedelta(days=days_old)

    time_range, next_cursor = next_insights_window(cursor, DEC_17, LOOKBACK)

    since = cursor.date() - timedelta(days=LOOKBACK)
    assert time_range == {"since": since.isoformat(), "until": "2026-12-17"}
    assert next_cursor == DEC_17


def test_cursor_from_today_reads_today():
    time_range, cursor = next_insights_window(
        datetime(2026, 12, 17, 1, tzinfo=UTC), DEC_17, LOOKBACK
    )

    assert time_range == {"since": "2026-12-17", "until": "2026-12-17"}
    assert cursor == DEC_17
