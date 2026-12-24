from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from logging import Logger
from typing import Protocol

from multidict import CIMultiDictProxy


@dataclass(kw_only=True, eq=False)
class RequestAttempt:
    """
    RequestAttempt is one try at sending a request. A request that's retried
    gets a new RequestAttempt for each try.

    In a capture, only the CDK constructs a RequestAttempt. When a response
    arrives, it sets `response_headers`, and it sets `is_rate_limited` if the
    response's status is 429. Both keep their defaults if the attempt fails
    without a response, so the defaults don't mean the request succeeded. A
    test builds its own RequestAttempt and sets those fields the way the CDK
    would.

    Two attempts are equal only if they're the same object, so an attempt can
    be used as a dictionary key.
    """

    url: str
    response_headers: CIMultiDictProxy[str] | None = None
    is_rate_limited: bool = False


class RateLimiter(Protocol):
    """
    RateLimiter decides when each attempt at a request may be sent.

    The CDK enters `limit` before every attempt, including each retry, and
    sends the request inside the `async with` block. `limit` does the waiting:
    it yields once the attempt may be sent. The CDK sets the attempt's response
    fields before it leaves the block, so the code after the yield can read
    them. The CDK leaves the block as soon as the response's status and headers
    arrive, before it reads the body.

    Rules for an implementation:
     * Slow down after an attempt with `is_rate_limited` set. The CDK retries a
       rate-limited request until it succeeds.
     * If the attempt fails or is cancelled, the exception is raised at the
       yield. Free anything the limiter holds for the attempt in a `finally`,
       and let the exception propagate.
     * The wait can be cancelled at any `await`, so don't leave shared state
       half-updated across one.
     * Don't raise `TimeoutError` to stop waiting. The CDK treats it as a
       connection error and retries.

    Example:
        class DoublingDelayRateLimiter:
            delay = 1.0

            @asynccontextmanager
            async def limit(
                self, log: Logger, attempt: RequestAttempt
            ) -> AsyncGenerator[None, None]:
                await asyncio.sleep(self.delay)
                yield
                # A rate limit error doubles the delay, and any other response
                # resets it.
                if attempt.is_rate_limited:
                    self.delay = min(self.delay * 2, 60.0)
                else:
                    self.delay = 1.0
    """

    def limit(
        self, log: Logger, attempt: RequestAttempt
    ) -> AbstractAsyncContextManager[None]: ...
