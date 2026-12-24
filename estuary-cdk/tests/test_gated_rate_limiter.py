"""
These tests run on a simulated clock. The `looptime` marker makes the event
loop's clock start at 0 and jump ahead whenever every task is waiting on a
timer, so a test that waits for minutes finishes at once.
"""

import asyncio
from collections import deque
from datetime import timedelta
from logging import Logger, getLogger
from typing import Literal

import pytest
from multidict import CIMultiDict, CIMultiDictProxy

from estuary_cdk.rate_limiter import GatedRateLimiter, RateLimiter, RequestAttempt
from estuary_cdk.rate_limiter.gates import MaxRequests, PauseWhenRateLimited

LOG: Logger = getLogger("test-gated-rate-limiter")

pytestmark = [pytest.mark.asyncio, pytest.mark.looptime]


def now() -> float:
    return asyncio.get_running_loop().time()


async def send(
    limiter: RateLimiter,
    *,
    start_at: float = 0.0,
    response_seconds: float = 0.0,
    is_rate_limited: bool = False,
    response_headers: dict[str, str] | None = None,
    raises: Exception | None = None,
) -> float:
    """
    Take one attempt through `limiter` the way the CDK does, starting at
    `start_at`. Returns the time the attempt was sent. If `raises` is set, the
    attempt fails with it instead of getting a response.
    """
    await asyncio.sleep(start_at - now())
    attempt = RequestAttempt(url="https://api.example.com/items")

    async with limiter.limit(LOG, attempt):
        sent_at = now()
        await asyncio.sleep(response_seconds)
        if raises is not None:
            raise raises
        attempt.response_headers = CIMultiDictProxy(CIMultiDict(response_headers or {}))
        attempt.is_rate_limited = is_rate_limited

    return sent_at


def most_sent_in_any_window(sent_at: list[float], window_seconds: float) -> int:
    most = 0
    for window_start in sent_at:
        in_window = 0
        for time in sent_at:
            if window_start <= time < window_start + window_seconds:
                in_window += 1
        most = max(most, in_window)
    return most


async def test_max_requests_never_sends_more_than_its_limit_in_a_window():
    limiter = GatedRateLimiter(MaxRequests(5, per=timedelta(seconds=10)))

    sent_at = await asyncio.gather(*(send(limiter) for _ in range(50)))

    assert most_sent_in_any_window(sent_at, 10) == 5
    # 5 go at once and 5 more every 10 seconds, so waiting any longer than
    # this would be slower than the limit allows.
    assert max(sent_at) == pytest.approx(90, abs=0.1)


async def test_rate_limiters_that_share_max_requests_stay_within_it_together():
    shared = MaxRequests(5, per=timedelta(seconds=10))
    accounts = GatedRateLimiter(shared)
    invoices = GatedRateLimiter(shared)

    sent_at = await asyncio.gather(
        *(send(accounts) for _ in range(20)),
        *(send(invoices) for _ in range(20)),
    )

    assert most_sent_in_any_window(sent_at, 10) == 5


@pytest.mark.parametrize(
    "response_headers, pause_seconds",
    [
        ({}, 30),
        ({"Retry-After": "7"}, 7),
        (
            {
                "Retry-After": "Wed, 23 Dec 2026 10:00:12 GMT",
                "Date": "Wed, 23 Dec 2026 10:00:00 GMT",
            },
            12,
        ),
        ({"Retry-After": "soon"}, 30),
        ({"Retry-After": "inf"}, 30),
    ],
)
async def test_nothing_is_sent_during_a_pause(
    response_headers: dict[str, str], pause_seconds: float
):
    limiter = GatedRateLimiter(
        PauseWhenRateLimited(default_pause=timedelta(seconds=30))
    )

    sent_at = await asyncio.gather(
        send(limiter, is_rate_limited=True, response_headers=response_headers),
        send(limiter, start_at=1),
        send(limiter, start_at=3),
        send(limiter, start_at=pause_seconds + 5),
    )

    assert sent_at == pytest.approx(
        [0, pause_seconds, pause_seconds, pause_seconds + 5], abs=0.1
    )


async def test_read_pause_decides_how_long_a_pause_lasts():
    def read_reset_header(attempt: RequestAttempt) -> timedelta | None:
        assert attempt.response_headers is not None
        if "X-RateLimit-Reset-After" not in attempt.response_headers:
            return None
        return timedelta(
            seconds=float(attempt.response_headers["X-RateLimit-Reset-After"])
        )

    limiter = GatedRateLimiter(
        PauseWhenRateLimited(
            default_pause=timedelta(seconds=30), read_pause=read_reset_header
        )
    )

    sent_at = await asyncio.gather(
        send(
            limiter,
            is_rate_limited=True,
            response_headers={"X-RateLimit-Reset-After": "4", "Retry-After": "20"},
        ),
        send(limiter, start_at=1),
    )

    assert sent_at == pytest.approx([0, 4], abs=0.1)


async def test_later_rate_limit_error_does_not_shorten_a_pause():
    limiter = GatedRateLimiter(PauseWhenRateLimited(default_pause=timedelta(seconds=5)))

    sent_at = await asyncio.gather(
        send(limiter, is_rate_limited=True, response_headers={"Retry-After": "60"}),
        # This attempt is in flight when the pause begins. Its response has no
        # Retry-After, so it asks for the 5-second default.
        send(limiter, response_seconds=2, is_rate_limited=True),
        send(limiter, start_at=3),
    )

    assert sent_at[2] == pytest.approx(60, abs=0.1)


async def test_attempt_waiting_on_a_pause_holds_no_place_in_a_shared_gate():
    shared = MaxRequests(2, per=timedelta(seconds=10))
    paused = GatedRateLimiter(
        shared, PauseWhenRateLimited(default_pause=timedelta(seconds=100))
    )
    other = GatedRateLimiter(shared)

    sent_at = await asyncio.gather(
        send(paused, is_rate_limited=True),
        send(paused, start_at=1),
        send(paused, start_at=1),
        send(paused, start_at=1),
        send(other, start_at=2),
        send(other, start_at=2),
        send(other, start_at=2),
        send(other, start_at=2),
    )

    # `other` gets every place in the shared window while `paused` waits. Its
    # first attempt shares a window with the rate-limited attempt from t=0.
    assert sorted(sent_at[4:]) == pytest.approx([2, 10, 12, 20], abs=0.1)
    assert min(sent_at[1:4]) >= 100


async def test_attempts_released_by_a_pause_still_stay_within_max_requests():
    limiter = GatedRateLimiter(
        MaxRequests(5, per=timedelta(seconds=10)),
        PauseWhenRateLimited(default_pause=timedelta(seconds=60)),
    )

    sent_at = await asyncio.gather(
        send(limiter, is_rate_limited=True),
        *(send(limiter, start_at=1) for _ in range(20)),
    )

    assert min(sent_at[1:]) == pytest.approx(60, abs=0.1)
    assert most_sent_in_any_window(sent_at, 10) == 5


class CountedMaxRequests(MaxRequests):
    """Fails a test whose attempts would otherwise wake and wait forever."""

    wait_count = 0

    async def wait(self, attempt: RequestAttempt) -> None:
        self.wait_count += 1
        assert self.wait_count < 100, "attempts keep waking before they may be sent"
        await super().wait(attempt)


async def test_attempt_that_wakes_just_before_its_deadline_gets_past_it():
    # 0.1 + 0.1 + 0.1 is a hair more than 0.3 in floating point, so a timer
    # set for the third attempt's deadline wakes it a hair before the deadline.
    limiter = GatedRateLimiter(CountedMaxRequests(1, per=timedelta(seconds=0.1)))

    sent_at = await asyncio.gather(*(send(limiter, start_at=0.1) for _ in range(3)))

    assert sorted(sent_at) == pytest.approx([0.1, 0.2, 0.3], abs=0.01)


class CountedPauseWhenRateLimited(PauseWhenRateLimited):
    """Fails a test whose attempts would otherwise wake and wait forever."""

    wait_count = 0

    async def wait(self, attempt: RequestAttempt) -> None:
        self.wait_count += 1
        assert self.wait_count < 100, "attempts keep waking before they may be sent"
        await super().wait(attempt)


async def test_attempt_that_wakes_just_before_a_pause_ends_gets_past_it():
    # 0.1 + 0.2 is a hair more than 0.3 in floating point, so a timer set for
    # the end of the pause wakes the waiting attempt a hair before it ends.
    limiter = GatedRateLimiter(
        CountedPauseWhenRateLimited(default_pause=timedelta(seconds=0.2))
    )

    sent_at = await asyncio.gather(
        send(limiter, start_at=0.1, is_rate_limited=True),
        send(limiter, start_at=0.2),
    )

    assert sent_at == pytest.approx([0.1, 0.3], abs=0.01)


class OneAtATime:
    """
    A gate that allows one attempt in flight and wakes one waiting attempt
    when it finishes. It only works if an attempt that finds it ready takes
    its place before any other task runs.

    Waking only one attempt is against Gate's rules. It's safe in these tests
    because it's the only gate and no waiting attempt is cancelled.
    """

    def __init__(self) -> None:
        self.is_busy = False
        self.most_in_flight = 0
        self._in_flight = 0
        self._waiting: deque[asyncio.Future[None]] = deque()

    def is_ready(self, attempt: RequestAttempt) -> bool:
        return not self.is_busy

    async def wait(self, attempt: RequestAttempt) -> None:
        woken: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiting.append(woken)
        await woken

    def before_send(self, attempt: RequestAttempt) -> None:
        self.is_busy = True
        self._in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self._in_flight)

    def after_send(self, attempt: RequestAttempt) -> None:
        self.is_busy = False
        self._in_flight -= 1
        if self._waiting:
            self._waiting.popleft().set_result(None)


async def test_attempt_takes_its_place_as_soon_as_it_finds_every_gate_ready():
    gate = OneAtATime()
    limiter = GatedRateLimiter(gate)

    sent_at = await asyncio.gather(
        *(send(limiter, response_seconds=1) for _ in range(10)),
        # These arrive at the moments an attempt finishes and wakes another.
        *(send(limiter, start_at=start_at, response_seconds=1) for start_at in range(1, 6)),
    )

    assert gate.most_in_flight == 1
    assert sorted(sent_at) == pytest.approx(list(range(15)), abs=0.1)


async def test_failed_and_cancelled_attempts_free_their_places():
    limiter = GatedRateLimiter(OneAtATime())

    with pytest.raises(ConnectionResetError):
        await send(limiter, raises=ConnectionResetError())

    cancelled = asyncio.create_task(send(limiter, response_seconds=100))
    await asyncio.sleep(1)
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled

    # If either attempt had kept its place, this one would wait forever.
    sent_at = await asyncio.wait_for(send(limiter), timeout=10)
    assert sent_at == pytest.approx(1, abs=0.1)


class RaisingGate:
    """A gate that's always ready and raises from one of its methods."""

    def __init__(self, raises_in: Literal["before_send", "after_send"]) -> None:
        self.raises_in = raises_in

    def is_ready(self, attempt: RequestAttempt) -> bool:
        return True

    async def wait(self, attempt: RequestAttempt) -> None:
        pass

    def before_send(self, attempt: RequestAttempt) -> None:
        if self.raises_in == "before_send":
            raise RuntimeError("before_send failed")

    def after_send(self, attempt: RequestAttempt) -> None:
        if self.raises_in == "after_send":
            raise RuntimeError("after_send failed")


@pytest.mark.parametrize("raises_in", ["before_send", "after_send"])
@pytest.mark.parametrize("is_raising_gate_first", [True, False])
async def test_gate_that_raises_does_not_keep_another_gates_place(
    raises_in: Literal["before_send", "after_send"], is_raising_gate_first: bool
):
    one_at_a_time = OneAtATime()
    if is_raising_gate_first:
        limiter = GatedRateLimiter(RaisingGate(raises_in), one_at_a_time)
    else:
        limiter = GatedRateLimiter(one_at_a_time, RaisingGate(raises_in))

    with pytest.raises(RuntimeError):
        await send(limiter)

    # If the failed attempt had kept its place, this one would wait forever.
    await asyncio.wait_for(send(GatedRateLimiter(one_at_a_time)), timeout=10)


async def test_warning_is_logged_once_rate_limit_errors_pass_5_percent(
    caplog: pytest.LogCaptureFixture,
):
    limiter = GatedRateLimiter(MaxRequests(1000, per=timedelta(seconds=1)))

    for _ in range(30):
        await send(limiter)
    # 1 of 31 attempts is 3%.
    await send(limiter, is_rate_limited=True)
    assert "rate limit errors are elevated" not in caplog.text

    # 2 of 32 attempts is 6%.
    await send(limiter, is_rate_limited=True)
    assert caplog.text.count("rate limit errors are elevated") == 1
