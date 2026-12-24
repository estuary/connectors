from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from logging import Logger
from typing import Protocol

from multidict import CIMultiDictProxy

# asyncio can run a timer slightly before it's due. A gate that wakes just
# short of its deadline sleeps at least this long, so it gets past the deadline.
SHORTEST_WAIT = 0.001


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


class Gate(Protocol):
    """
    Gate is one condition that an attempt must meet before a GatedRateLimiter
    sends it, such as a limit or a pause.

    A GatedRateLimiter calls `is_ready` to ask whether the attempt may be sent
    now, and `wait` to wait until the answer might have changed. Once every
    gate is ready it calls each gate's `before_send`, sends the attempt, and
    then calls each gate's `after_send`.

    `after_send` is called once for every `before_send`, including when the
    attempt fails. It's called when the response's status and headers arrive,
    before the body is read, and the attempt's response fields are set by then
    if a response arrived.

    Rules for an implementation:
     * Change the gate's state for an attempt only in `before_send` and
       `after_send`. `is_ready` and `wait` are also called for an attempt that
       then waits on another gate or is cancelled, so they must not hold
       anything for it.
     * When `after_send` makes room for another attempt, wake every attempt
       that's in `wait`. A woken attempt isn't always sent, because it can find
       another gate not ready or be cancelled, and the gate isn't told. If only
       one were woken and it wasn't sent, the others would keep waiting.
     * If `wait` sleeps until a time, sleep at least `SHORTEST_WAIT`.
     * A gate that goes by the time reads it from
       `asyncio.get_running_loop().time()` and sleeps with `asyncio.sleep`, so
       a test can run the gate on a simulated clock.

    Example, a gate that sends one attempt at a time:
        class OneRequestAtATime:
            def __init__(self) -> None:
                self._is_free = asyncio.Event()
                self._is_free.set()

            def is_ready(self, attempt: RequestAttempt) -> bool:
                return self._is_free.is_set()

            async def wait(self, attempt: RequestAttempt) -> None:
                await self._is_free.wait()

            def before_send(self, attempt: RequestAttempt) -> None:
                self._is_free.clear()

            def after_send(self, attempt: RequestAttempt) -> None:
                # Every waiting attempt wakes. The first one to run takes the
                # gate, and the rest find it not ready and wait again.
                self._is_free.set()
    """

    def is_ready(self, attempt: RequestAttempt) -> bool: ...

    async def wait(self, attempt: RequestAttempt) -> None: ...

    def before_send(self, attempt: RequestAttempt) -> None: ...

    def after_send(self, attempt: RequestAttempt) -> None: ...
