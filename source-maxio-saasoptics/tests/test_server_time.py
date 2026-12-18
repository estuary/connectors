from datetime import UTC, datetime, timedelta

from source_maxio_saasoptics.server_time import (
    format_server_time,
    from_server_time,
    parse_server_time,
    server_window,
    to_server_time,
)


def wall(iso: str) -> datetime:
    """A naive server-clock reading."""
    return datetime.fromisoformat(iso)


# 2026-11-01: New York falls back at 06:00 UTC (02:00 EDT becomes 01:00 EST).
FALL_BACK = datetime(2026, 11, 1, 6, 0, tzinfo=UTC)
# 2026-03-08: New York springs forward at 07:00 UTC (02:00 EST becomes 03:00 EDT).
SPRING_FORWARD = datetime(2026, 3, 8, 7, 0, tzinfo=UTC)


def test_readings_follow_daylight_saving():
    assert to_server_time(datetime(2026, 7, 1, 16, 0, tzinfo=UTC)) == wall("2026-07-01T12:00:00")
    assert to_server_time(datetime(2026, 1, 1, 17, 0, tzinfo=UTC)) == wall("2026-01-01T12:00:00")


def test_unambiguous_readings_round_trip():
    instant = datetime(2026, 7, 1, 16, 0, 0, 123456, tzinfo=UTC)
    assert from_server_time(to_server_time(instant)) == instant


def test_repeated_and_skipped_readings_name_no_instant():
    assert from_server_time(wall("2026-11-01T01:30:00")) is None
    assert from_server_time(wall("2026-03-08T02:30:00")) is None
    assert from_server_time(wall("2026-11-01T02:00:00")) == FALL_BACK + timedelta(hours=1)


def test_format_round_trips():
    reading = wall("2026-07-01T12:00:00.000005")
    assert format_server_time(reading) == "2026-07-01T12:00:00.000005"
    assert parse_server_time(format_server_time(reading)) == reading


def test_window_without_a_changeover_starts_at_its_start():
    start = datetime(2026, 7, 1, 16, 0, tzinfo=UTC)
    end = start + timedelta(hours=1)
    assert server_window(start, end) == (wall("2026-07-01T12:00:00"), wall("2026-07-01T13:00:00"))


def test_window_across_fall_back_rereads_the_repeated_hour():
    # 01:30 EDT to 01:30 EST: changes saved in the second pass are stamped
    # 01:00 to 01:30, below the start's reading.
    start = FALL_BACK - timedelta(minutes=30)
    end = FALL_BACK + timedelta(minutes=30)
    lower, upper = server_window(start, end)
    assert upper == wall("2026-11-01T01:30:00")
    assert lower == wall("2026-11-01T00:30:00")
    assert lower <= to_server_time(FALL_BACK)


def test_long_window_across_fall_back_still_drops_an_hour():
    start = datetime(2026, 10, 1, 16, 0, tzinfo=UTC)
    end = datetime(2026, 12, 1, 17, 0, tzinfo=UTC)
    lower, _ = server_window(start, end)
    assert lower == to_server_time(start) - timedelta(hours=1)


def test_window_across_spring_forward_starts_at_its_start():
    start = SPRING_FORWARD - timedelta(minutes=30)
    end = SPRING_FORWARD + timedelta(minutes=30)
    assert server_window(start, end) == (wall("2026-03-08T01:30:00"), wall("2026-03-08T03:30:00"))
