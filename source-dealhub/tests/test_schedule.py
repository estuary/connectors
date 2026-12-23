"""Schedules, run for simulated days: the clock jumps to the next timer, so the
CDK's own timers, its daily restart among them, all take part."""

import asyncio
import heapq
import logging
import types
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from estuary_cdk.capture import (
    _emit,  # pyright: ignore[reportPrivateUsage]
    common,
    connector_status,
)
from pydantic import ValidationError

from source_dealhub import api, resources
from source_dealhub.models import ResourceConfig

from .test_deletes import account
from .test_failed_syncs import NOT_ALLOWED, Capture, quotes
from .test_api import FakeHTTP

DAILY = "0 23 * * *"
START = datetime(2027, 1, 4, 12, 0, tzinfo=UTC)
MINUTE, HOUR, DAY = timedelta(minutes=1), timedelta(hours=1), timedelta(days=1)


class SimulatedLoop(asyncio.SelectorEventLoop):
    def __init__(self) -> None:
        super().__init__()
        self.now = START.timestamp()
        # The wall clock, compared with the timers.
        self.clock_offset = 0.0
        # A float this large can't hold the default nanosecond, so timers would never
        # be due.
        self._clock_resolution = 1e-6

    def time(self) -> float:
        return self.now

    def _run_once(self) -> None:
        scheduled: list[Any] = self._scheduled  # type: ignore[attr-defined]
        while scheduled and scheduled[0]._cancelled:
            self._timer_cancelled_count -= 1  # type: ignore[attr-defined]
            heapq.heappop(scheduled)._scheduled = False
        if scheduled and not self._ready:  # type: ignore[attr-defined]
            self.now = max(self.now, scheduled[0]._when)
        super()._run_once()  # type: ignore[misc]


class Simulation:
    def __init__(self, loop: SimulatedLoop):
        self.loop = loop
        self.restarts: list[datetime] = []

    @property
    def now(self) -> datetime:
        return datetime.fromtimestamp(self.loop.now, tz=UTC)

    async def run(
        self, capture: Capture, http: "Account", until: datetime
    ) -> list[str]:
        """Run the capture until then, restarting it as the runtime does. Returns
        the errors it stopped with."""
        errors: list[str] = []
        while self.now < until:
            error = await capture.run(http, (until - self.now).total_seconds())
            if error:
                errors.append(error)
            if self.now < until:
                self.restarts.append(self.now)
                await asyncio.sleep(5)
        return errors


class Account(FakeHTTP):
    """An account that records when each sync starts and ends. Each quote takes
    `read` to answer."""

    def __init__(self, sim: Simulation, http: FakeHTTP, read: timedelta = timedelta()):
        super().__init__(http.responses)
        self.sim = sim
        self.read = read
        self.starts: list[datetime] = []
        self.reads: list[datetime] = []

    async def request(self, log: Any, url: str, *args: Any, **kwargs: Any):
        if "/api/v2/quote/" in url:
            self.reads.append(self.sim.now)
            await asyncio.sleep(self.read.total_seconds())
        else:
            self.starts.append(self.sim.now)
        return await super().request(log, url, *args, **kwargs)

    def started(self) -> list[str]:
        """The syncs' start times, to the minute."""
        starts = [t.strftime("%d %H:%M") for t in self.starts]
        self.starts.clear()
        return starts


@pytest.fixture
def simulate(monkeypatch: pytest.MonkeyPatch):
    def run(test: Callable[[Simulation], Awaitable[None]]) -> None:
        loop = SimulatedLoop()

        class Clock(datetime):
            @classmethod
            def now(cls, tz: Any = None) -> datetime:
                return datetime.fromtimestamp(loop.now + loop.clock_offset, tz=tz)

        async def inline(func: Callable[..., Any], *args: Any) -> Any:
            return func(*args)

        monkeypatch.setattr(asyncio, "to_thread", inline)
        monkeypatch.setattr(_emit, "_emit_lock", asyncio.Lock())
        monotonic = types.SimpleNamespace(monotonic=loop.time)
        for module in (api, resources):
            monkeypatch.setattr(module, "time", monotonic)
        # It wakes up every second, which adds up over days.
        monkeypatch.setattr(connector_status, "spawn", lambda log: log.close())
        for module in (common, resources):
            monkeypatch.setattr(module, "datetime", Clock)
        with asyncio.Runner(loop_factory=lambda: loop) as runner:
            runner.run(test(Simulation(loop)))  # type: ignore[arg-type]

    return run


Simulate = Callable[[Callable[[Simulation], Awaitable[None]]], None]


def test_a_schedule_starts_each_sync_at_its_time(simulate: Simulate):
    # The one-hour interval would have started one every hour.
    async def test(sim: Simulation):
        capture = Capture("quotes", schedule=DAILY, interval="PT1H")
        http = Account(sim, quotes(0, 3))
        assert not await sim.run(capture, http, START + 4 * DAY)
        # The first at once, as for any new binding.
        assert http.started() == [
            "04 12:00",
            "04 23:00",
            "05 23:00",
            "06 23:00",
            "07 23:00",
        ]

    simulate(test)


def test_without_a_schedule_the_interval_counts(simulate: Simulate):
    async def test(sim: Simulation):
        capture = Capture("quotes", interval="PT6H")
        http = Account(sim, quotes(0, 3))
        assert not await sim.run(capture, http, START + DAY - HOUR)
        assert http.started() == ["04 12:00", "04 18:00", "05 00:00", "05 06:00"]
        # Nothing about schedules is saved, and nothing restarts for one.
        assert "schedule_state" not in capture.saved("quotes")
        assert sim.restarts == []

    simulate(test)


@pytest.mark.parametrize("interval", ["PT1H", "P1D", "P30D"])
def test_adding_a_schedule_waits_for_its_next_time(interval: str, simulate: Simulate):
    async def test(sim: Simulation):
        capture = Capture("quotes", interval=interval)
        http = Account(sim, quotes(2, 8))
        await sim.run(capture, http, START + MINUTE)
        http.started()
        before = capture.saved("quotes")
        rows = dict(capture.rows["quotes"])

        # Added a day and a half later, when both the interval and a time the
        # schedule would have had (23:00) are past.
        sim.loop.now += (1.5 * DAY).total_seconds()
        added = sim.now
        capture.schedule = DAILY
        assert not await sim.run(capture, http, added + HOUR)
        assert http.started() == []
        after = dict(capture.saved("quotes"))
        assert after.pop("schedule_state")["schedule"] == DAILY
        assert after == before
        assert capture.rows["quotes"] == rows

        # A restart before the time changes nothing.
        assert not await sim.run(capture, http, datetime(2027, 1, 7, tzinfo=UTC))
        assert http.started() == ["06 23:00"]
        assert capture.saved("quotes")["snapshot"]["last_count"] == 10

    simulate(test)


def test_adding_a_schedule_before_the_first_good_sync(simulate: Simulate):
    # There is nothing stored yet, so only the wait after the failure counts.
    async def test(sim: Simulation):
        capture = Capture("quotes")
        http = Account(sim, quotes(20, 0))
        assert await sim.run(capture, http, START + MINUTE)
        http.started()
        capture.schedule = DAILY
        http.responses = quotes(0, 20).responses
        assert not await sim.run(capture, http, START + 12 * HOUR)
        assert http.started() == ["04 13:00", "04 23:00"]

    simulate(test)


def test_changing_and_removing_a_schedule(simulate: Simulate):
    async def test(sim: Simulation):
        capture = Capture("quotes", schedule=DAILY)
        http = Account(sim, quotes(0, 3))
        await sim.run(capture, http, START + HOUR)
        http.started()

        capture.schedule = "30 12 * * *"  # Passed half an hour ago today.
        await sim.run(capture, http, START + DAY + HOUR)
        assert http.started() == ["05 12:30"]

        capture.schedule = ""  # Back to a day after the last start.
        await sim.run(capture, http, START + 2 * DAY + HOUR)
        assert http.started() == ["06 12:30"]
        assert "schedule_state" not in capture.saved("quotes")

    simulate(test)


def test_missed_times_run_once(simulate: Simulate):
    async def test(sim: Simulation):
        capture = Capture("quotes", schedule=DAILY)
        http = Account(sim, quotes(0, 3))
        await sim.run(capture, http, START + HOUR)
        http.started()

        # Down from the 4th at 13:00 to the 8th at 13:00, over four 23:00s.
        sim.loop.now += (4 * DAY).total_seconds()
        assert not await sim.run(capture, http, START + 5 * DAY + 2 * HOUR)
        assert http.started() == ["08 13:00", "08 23:00"]

    simulate(test)


def test_a_sync_longer_than_the_schedule_runs_once_after_it(simulate: Simulate):
    async def test(sim: Simulation):
        # Three hours of reading on an hourly schedule.
        capture = Capture("quotes", schedule="0 * * * *")
        http = Account(sim, quotes(0, 3), read=HOUR)
        await sim.run(capture, http, START + 7 * HOUR)
        assert [t.strftime("%H:%M") for t in http.starts] == ["12:00", "15:00", "18:00"]

    simulate(test)


def test_a_timer_that_fires_early_does_not_sync_twice(simulate: Simulate):
    async def test(sim: Simulation):
        capture = Capture("quotes", schedule=DAILY)
        http = Account(sim, quotes(0, 3))
        # The clock is set back a little while the timer for 23:00 is running.
        before = datetime(2027, 1, 4, 22, 59, 30, tzinfo=UTC)
        sim.loop.call_at(
            before.timestamp(), lambda: setattr(sim.loop, "clock_offset", -0.1)
        )
        await sim.run(capture, http, before + MINUTE + 5 * HOUR)
        assert http.started() == ["04 12:00", "04 23:00"]
        started = capture.saved("quotes")["snapshot"]["updated_at"]
        assert started.startswith("2027-01-04T22:59:59.9")

        # Nor after a restart.
        await sim.run(capture, http, START + DAY)
        assert http.started() == []

    simulate(test)


@pytest.mark.parametrize("binding", ["quotes", "line_items"])
def test_deletes_and_checks_still_work_with_a_schedule(
    binding: str, simulate: Simulate
):
    async def test(sim: Simulation):
        # The interval would hold every wait after a failure to an hour.
        capture = Capture(binding, schedule=DAILY, interval="PT1H")
        http = Account(sim, quotes(2, 98))
        assert not await sim.run(capture, http, START + HOUR)
        stored = 100 if binding == "quotes" else 98
        assert len(capture.rows[binding]) == stored
        http.started()

        # Ten quotes are deleted: so are their rows.
        http.responses = quotes(2, 88).responses
        assert not await sim.run(capture, http, START + 12 * HOUR)
        assert http.started() == ["04 23:00"]
        assert len(capture.rows[binding]) == stored - 10

        for bad, message in (
            (account({}), "empty quote list"),
            (quotes(40, 50), "Refused in the last good sync: 2"),
        ):
            rows = dict(capture.rows[binding])
            good = capture.saved(binding)["snapshot"]
            # The next day, half an hour before the sync.
            day = (sim.now + HOUR).replace(hour=22, minute=30, second=0)
            sim.loop.now = day.timestamp()
            http.responses = bad.responses
            http.started()
            # Fails at 23:00, waits an hour, fails again, and waits two.
            errors = await sim.run(capture, http, day + 3 * HOUR)
            assert len(errors) == 2 and all(message in e for e in errors)
            assert [t.strftime("%H:%M") for t in http.starts] == ["23:00", "00:00"]
            assert capture.rows[binding] == rows
            assert capture.saved(binding)["snapshot"] == good

            # The retry works, and the next sync is back on schedule.
            http.starts.clear()
            http.responses = quotes(2, 88).responses
            assert not await sim.run(capture, http, day + DAY + HOUR)
            assert [t.strftime("%H:%M") for t in http.starts] == ["02:00", "23:00"]
            assert capture.saved(binding)["sync_history"] == {
                "refused": 2,
                "unexplained": 2,
                "listed": 90,
                "failures": 0,
            }

    simulate(test)


@pytest.mark.parametrize(
    "schedule, start",
    [
        (DAILY, "04 23:00"),
        # Before the wait after the failure is over.
        ("30 13 * * *", "04 14:00"),
    ],
)
def test_adding_a_schedule_after_a_failure_waits_for_both(
    schedule: str, start: str, simulate: Simulate
):
    async def test(sim: Simulation):
        capture = Capture("quotes", interval="PT1H")
        http = Account(sim, quotes(0, 20))
        assert not await sim.run(capture, http, START + MINUTE)
        http.responses = quotes(20, 0).responses
        assert await sim.run(capture, http, START + HOUR + MINUTE)
        http.started()
        capture.schedule = schedule
        http.responses = quotes(0, 20).responses
        assert not await sim.run(capture, http, START + 12 * HOUR)
        assert http.started() == [start]

    simulate(test)


@pytest.mark.parametrize("first_start", range(24))
def test_the_daily_restart_does_not_cut_off_a_long_sync(
    first_start: int, simulate: Simulate
):
    # The capture first starts at any hour, so its daily restart would come at that
    # hour too, during the sync for some of them.
    async def test(sim: Simulation):
        capture = Capture("quotes", "line_items", schedule=DAILY)
        http = Account(sim, quotes(0, 20))
        begin = START.replace(hour=first_start)
        sim.loop.now = begin.timestamp()
        await sim.run(capture, http, begin + MINUTE)

        # From here on, a sync of both takes four hours.
        http.read = timedelta(minutes=6)
        http.reads.clear()
        http.starts.clear()
        end = (begin + 6 * DAY).replace(hour=12)
        assert not await sim.run(capture, http, end)
        syncs = [t.strftime("%H:%M") for t in http.starts]
        # Both tables, every day. The one at once was at 23:00 if it started then.
        days = 5 if first_start == 23 else 6
        assert syncs == ["23:00"] * 2 * days
        # Every read counts: none was repeated after a restart.
        assert len(http.reads) == 20 * len(syncs)

    simulate(test)


def test_a_sync_cut_off_by_a_publish_starts_over_once(simulate: Simulate):
    # Saving the capture restarts it. That is the user's, so it can't be avoided.
    async def test(sim: Simulation):
        capture = Capture("quotes", schedule=DAILY)
        http = Account(sim, quotes(0, 20))
        await sim.run(capture, http, START + HOUR)
        http.started()
        http.read = timedelta(minutes=12)
        await sim.run(capture, http, datetime(2027, 1, 5, 1, 0, tzinfo=UTC))
        await sim.run(capture, http, datetime(2027, 1, 7, 12, 0, tzinfo=UTC))
        assert http.started() == ["04 23:00", "05 01:00", "05 23:00", "06 23:00"]

    simulate(test)


def test_other_bindings_do_not_restart_the_capture(simulate: Simulate):
    async def test(sim: Simulation):
        http = FakeHTTP({(api.USERS_PATH, None): {"users": [{"id": 1}]}})
        capture = Capture("users", schedule="0 */6 * * *")
        await sim.run(capture, Account(sim, http), START + 23 * HOUR)
        assert sim.restarts == []

    simulate(test)


@pytest.mark.parametrize(
    "schedule",
    [
        "daily",
        "0 25 * * *",
        "0 23 * *",
        "*/0 * * * *",
        "0,*/00 * * * *",
        "0 0 31 2 *",
        "0 22-2 * * *",
        "0 23 * * 5-1",
    ],
)
def test_a_bad_schedule_is_refused(schedule: str):
    with pytest.raises(ValidationError):
        ResourceConfig(name="quotes", schedule=schedule)


def test_extra_spaces_in_a_schedule():
    # The pattern allows them, but the scheduler doesn't.
    assert ResourceConfig(name="quotes", schedule="0  23 *\t* *").schedule == DAILY


def test_a_leap_day_is_a_schedule():
    ResourceConfig(name="quotes", schedule="0 0 29 2 *")


def test_two_tables_with_their_own_times(simulate: Simulate):
    # line_items starts while quotes is still being read, and the capture first
    # starts at an hour when the daily restart would come during both.
    async def test(sim: Simulation):
        capture = Capture("quotes", "line_items", schedule=DAILY)
        capture.schedules["line_items"] = "0 1 * * *"
        http = Account(sim, quotes(0, 20))
        begin = START.replace(hour=1, minute=30)
        sim.loop.now = begin.timestamp()
        await sim.run(capture, http, begin + MINUTE)
        http.read = timedelta(minutes=7)
        http.reads.clear()
        http.starts.clear()
        assert not await sim.run(capture, http, begin.replace(hour=12) + 6 * DAY)
        assert [t.strftime("%H:%M") for t in http.starts] == ["23:00", "01:00"] * 6
        assert len(http.reads) == 20 * len(http.starts)

    simulate(test)
