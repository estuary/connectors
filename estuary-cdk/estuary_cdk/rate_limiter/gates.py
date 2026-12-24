import asyncio
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime

from ._protocols import SHORTEST_WAIT, RequestAttempt


class MaxRequests:
    """
    MaxRequests is a gate that allows `requests` attempts in any window of
    length `per`. Every attempt counts, including a retry and an attempt that
    was rate limited.

    It doesn't space attempts out within a window.
    `MaxRequests(100, per=timedelta(minutes=1))` can send 100 attempts at once
    and then none for a minute. For evenly spaced attempts, allow one per
    window. `MaxRequests(1, per=timedelta(seconds=5))` sends attempts at least
    5 seconds apart.

    It doesn't slow down after a rate limit error, so combine it with a gate
    that does, such as PauseWhenRateLimited.
    """

    def __init__(self, requests: int, *, per: timedelta):
        if requests < 1 or per <= timedelta():
            raise ValueError(
                f"MaxRequests needs at least 1 request and a window longer than 0 seconds, but got {requests} per {per.total_seconds()} seconds"
            )

        self.requests = requests
        self.per = per
        self._sent_at: deque[float] = deque()

    def is_ready(self, attempt: RequestAttempt) -> bool:
        now = asyncio.get_running_loop().time()
        while self._sent_at and self._sent_at[0] + self.per.total_seconds() <= now:
            self._sent_at.popleft()

        return len(self._sent_at) < self.requests

    async def wait(self, attempt: RequestAttempt) -> None:
        now = asyncio.get_running_loop().time()
        oldest_leaves_window_in = self._sent_at[0] + self.per.total_seconds() - now
        await asyncio.sleep(max(oldest_leaves_window_in, SHORTEST_WAIT))

    def before_send(self, attempt: RequestAttempt) -> None:
        self._sent_at.append(asyncio.get_running_loop().time())

    def after_send(self, attempt: RequestAttempt) -> None:
        pass


def read_retry_after(attempt: RequestAttempt) -> timedelta | None:
    """
    Return how long the response's `Retry-After` header says to wait, or None
    if the response has no `Retry-After` that can be read.

    `Retry-After` is either a number of seconds or an HTTP date. A date is
    measured from the response's `Date` header when it has one, so the
    connector's clock doesn't have to agree with the API's.
    """
    if attempt.response_headers is None:
        return None

    retry_after = attempt.response_headers.get("Retry-After")
    if retry_after is None:
        return None

    try:
        return max(timedelta(seconds=float(retry_after)), timedelta())
    except ValueError:
        pass
    except OverflowError:
        # timedelta can't hold a number this large, such as infinity.
        pass

    try:
        resume_at = parsedate_to_datetime(retry_after)
        responded_at = datetime.now(tz=UTC)
        if "Date" in attempt.response_headers:
            responded_at = parsedate_to_datetime(attempt.response_headers["Date"])
    except ValueError:
        return None

    # parsedate_to_datetime returns a naive datetime for a date whose zone is
    # -0000, which means UTC.
    if resume_at.tzinfo is None:
        resume_at = resume_at.replace(tzinfo=UTC)
    if responded_at.tzinfo is None:
        responded_at = responded_at.replace(tzinfo=UTC)

    return max(resume_at - responded_at, timedelta())


class PauseWhenRateLimited:
    """
    PauseWhenRateLimited is a gate that lets no attempt go for a while after a
    rate limit error. When the pause ends, every waiting attempt may go.

    The pause lasts as long as the response's `Retry-After` header says, or
    `default_pause` if the response doesn't say.

    For an API that says how long to wait some other way, pass `read_pause`.
    It's called with each rate-limited attempt and returns how long to pause,
    or None to pause for `default_pause`. Returning `timedelta()` means no
    pause for that response.

    GatedRateLimiters that share one PauseWhenRateLimited pause together.
    Give each its own when the API limits each of them separately.
    """

    def __init__(
        self,
        *,
        default_pause: timedelta,
        read_pause: Callable[[RequestAttempt], timedelta | None] = read_retry_after,
    ):
        if default_pause < timedelta():
            raise ValueError(
                f"PauseWhenRateLimited needs a default pause of 0 seconds or longer, but got {default_pause.total_seconds()} seconds"
            )

        self.default_pause = default_pause
        self.read_pause = read_pause
        self._paused_until = 0.0

    def is_ready(self, attempt: RequestAttempt) -> bool:
        return asyncio.get_running_loop().time() >= self._paused_until

    async def wait(self, attempt: RequestAttempt) -> None:
        pause_ends_in = self._paused_until - asyncio.get_running_loop().time()
        await asyncio.sleep(max(pause_ends_in, SHORTEST_WAIT))

    def before_send(self, attempt: RequestAttempt) -> None:
        pass

    def after_send(self, attempt: RequestAttempt) -> None:
        if not attempt.is_rate_limited:
            return

        pause = self.read_pause(attempt)
        if pause is None:
            pause = self.default_pause

        self._paused_until = max(
            self._paused_until,
            asyncio.get_running_loop().time() + pause.total_seconds(),
        )
