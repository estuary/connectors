import asyncio
from collections.abc import AsyncGenerator
from contextlib import ExitStack, asynccontextmanager
from logging import Logger

from ._protocols import Gate, RequestAttempt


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


class GatedRateLimiter:
    """
    GatedRateLimiter is a RateLimiter that sends an attempt once every one of
    its gates is ready. Each gate is one condition, such as a limit or a pause,
    and combining conditions means listing their gates. The CDK's gates are in
    `estuary_cdk.rate_limiter.gates`.

    An attempt that's waiting holds no place in any gate. To hold several
    GatedRateLimiters to one limit together, put the same gate object in each.
    Don't combine limits by nesting one rate limiter inside another, because
    an attempt would hold its place in the outer one while it waits in the
    inner one.

    It logs a warning when more than 5% of its attempts were rate limited.

    Examples:
        # 30 requests per minute. After a rate limit error, pause for as long
        # as the response's Retry-After header says, or for a minute.
        GatedRateLimiter(
            MaxRequests(30, per=timedelta(minutes=1)),
            PauseWhenRateLimited(default_pause=timedelta(minutes=1)),
        )

        # One request every 12 seconds.
        GatedRateLimiter(
            MaxRequests(1, per=timedelta(seconds=12)),
            PauseWhenRateLimited(default_pause=timedelta(minutes=1)),
        )

        # A limit per account under a limit for the whole capture. A rate
        # limit error pauses only the account that got it. Each account's
        # requests go through that account's scoped session. The request that
        # lists the accounts counts toward the capture's limit too, so its
        # rate limiter holds the same gate.
        capture_wide = MaxRequests(100, per=timedelta(seconds=1))
        listing_http = http.with_rate_limiter(
            GatedRateLimiter(
                capture_wide,
                PauseWhenRateLimited(default_pause=timedelta(seconds=1)),
            )
        )
        http_by_account_id = {}
        for account_id in await fetch_account_ids(listing_http, log):
            http_by_account_id[account_id] = http.with_rate_limiter(
                GatedRateLimiter(
                    capture_wide,
                    MaxRequests(25, per=timedelta(seconds=1)),
                    PauseWhenRateLimited(default_pause=timedelta(seconds=1)),
                )
            )
    """

    def __init__(self, *gates: Gate):
        self.gates = gates
        self.failed = 0
        self.total = 0

    @asynccontextmanager
    async def limit(
        self, log: Logger, attempt: RequestAttempt
    ) -> AsyncGenerator[None, None]:
        while True:
            gate_to_wait_on: Gate | None = None
            for gate in self.gates:
                if not gate.is_ready(attempt):
                    gate_to_wait_on = gate
                    break

            if gate_to_wait_on is None:
                break

            await gate_to_wait_on.wait(attempt)

        # Nothing is awaited between finding every gate ready and here, so no
        # other attempt can take this attempt's place in between.
        #
        # The ExitStack calls after_send on every gate whose before_send
        # returned, even if the attempt or another gate raises.
        with ExitStack() as gates_to_free:
            for gate in self.gates:
                gate.before_send(attempt)
                gates_to_free.callback(gate.after_send, attempt)

            yield

        self.total += 1
        if attempt.is_rate_limited:
            self.failed += 1

            if self.failed / self.total > 0.05:
                log.warning(
                    "rate limit errors are elevated",
                    {
                        "failed": self.failed,
                        "total": self.total,
                    },
                )
