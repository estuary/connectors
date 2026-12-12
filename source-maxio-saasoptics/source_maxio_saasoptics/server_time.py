"""Conversions between instants and Maxio Core's server clock.

Maxio Core stores and filters timestamps as naive New York wall-clock times,
daylight saving included. Filters compare a naive value sent in the request
with those stored values directly, so every window is planned in server time.

Wall-clock time is not monotonic. When clocks fall back, the hour from 01:00
to 02:00 repeats, and a change saved in the second pass carries an earlier
timestamp than one saved minutes before it. When clocks spring forward, the
hour from 02:00 to 03:00 never happens.
"""

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

# Unverified beyond one account: nothing published says every Maxio Core
# server keeps this clock. A server on a clock behind it would lose changes.
SERVER_TIMEZONE = ZoneInfo("America/New_York")
SERVER_TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%f"

# How often to sample the UTC offset when looking for a fall-back changeover.
# Offsets hold for months between changeovers, so daily samples can't miss one.
OFFSET_SAMPLE_STEP = timedelta(days=1)


def to_server_time(instant: datetime) -> datetime:
    """The naive server-clock reading at `instant`."""
    return instant.astimezone(SERVER_TIMEZONE).replace(tzinfo=None)


def from_server_time(wall: datetime) -> datetime | None:
    """The one instant whose server-clock reading is `wall`, or None when the
    reading is ambiguous (clocks fell back) or never happened (clocks sprang
    forward)."""
    first = wall.replace(tzinfo=SERVER_TIMEZONE, fold=0)
    second = wall.replace(tzinfo=SERVER_TIMEZONE, fold=1)
    if first.utcoffset() != second.utcoffset():
        return None
    return first.astimezone(UTC)


def format_server_time(wall: datetime) -> str:
    return wall.strftime(SERVER_TIME_FORMAT)


def parse_server_time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def server_window(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    """The server-clock range `(lower, upper]` to read for changes written after
    `start`, through the reading at `end`.

    Read after the range ending at `start`'s reading, it holds every change
    written in `(start, end]`, except that when `end` falls in the second pass
    of a fall-back hour, first-pass changes read later than `end` are left for
    the range after it.
    """
    lowest_offset = _utc_offset(start)
    sample = start
    while sample < end:
        sample = min(sample + OFFSET_SAMPLE_STEP, end)
        lowest_offset = min(lowest_offset, _utc_offset(sample))
    return (
        to_server_time(start) - (_utc_offset(start) - lowest_offset),
        to_server_time(end),
    )


def _utc_offset(instant: datetime) -> timedelta:
    offset = instant.astimezone(SERVER_TIMEZONE).utcoffset()
    assert offset is not None
    return offset
