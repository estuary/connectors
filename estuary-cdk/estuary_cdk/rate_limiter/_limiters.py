import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from logging import Logger

from ._protocols import RequestAttempt


class AdaptiveDelayRateLimiter:
    """
    AdaptiveDelayRateLimiter maintains a `delay` parameter, which is the number of seconds
    to wait before issuing an HTTP request. It attempts to achieve a low rate
    of HTTP 429 (Rate Limit Exceeded) errors (under 5%) while fully utilizing
    the available rate limit without excessively long delays due to more
    traditional exponential back-off strategies.

    As requests are made, AdaptiveDelayRateLimiter.update() is called to dynamically adjust
    the `delay` parameter, decreasing it as successful request occur and
    increasing it as HTTP 429 (Rate Limit Exceeded) failures are reported.

    It initially uses quadratic decrease of `delay` until a first failure is
    encountered. Additional failures result in quadratic increase, while
    successes apply a linear decay.

    To avoid excessively long delays, `delay` cannot grow larger than `MAX_DELAY`.
    """

    delay: float = 1.0
    MAX_DELAY: float = 300.0  # 5 minutes
    gain: float = 0.01

    failed: int = 0
    total: int = 0
    has_reached_max_delay: bool = False

    def update(self, log: Logger, cur_delay: float, failed: bool) -> None:
        self.total += 1
        update: float

        if failed:
            update = max(cur_delay * 4.0, 0.1)
            self.failed += 1
        elif self.failed == 0:
            update = cur_delay / 2.0
        else:
            update = cur_delay * (1 - self.gain)

        self.delay = (1 - self.gain) * self.delay + self.gain * update
        self.delay = min(self.delay, self.MAX_DELAY)

        if self.delay >= self.MAX_DELAY and not self.has_reached_max_delay:
            self.has_reached_max_delay = True
            log.warning(
                "rate limiter has reached its maximum delay",
                {
                    "delay": self.delay,
                    "failed": self.failed,
                    "total": self.total,
                },
            )

    @asynccontextmanager
    async def limit(
        self, log: Logger, attempt: RequestAttempt
    ) -> AsyncGenerator[None, None]:
        cur_delay = self.delay
        await asyncio.sleep(cur_delay)

        yield

        self.update(log, cur_delay, attempt.is_rate_limited)

        if attempt.is_rate_limited and self.error_ratio > 0.05:
            log.warning(
                "rate limit errors are elevated",
                {
                    "delay": self.delay,
                    "failed": self.failed,
                    "total": self.total,
                },
            )

    @property
    def error_ratio(self) -> float:
        return self.failed / self.total
