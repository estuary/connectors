import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from logging import Logger
from typing import Literal

import pytest
import pytest_asyncio
from aiohttp import web

from estuary_cdk.http import HTTPMixin
from estuary_cdk.logger import init_logger
from estuary_cdk.rate_limiter import AdaptiveDelayRateLimiter, RequestAttempt

LOG = init_logger()

DROP_CONNECTION = 0

Outcome = Literal["response", "rate limited", "raised"]


class RecordingRateLimiter:
    """
    Lets every attempt through without waiting, and records each attempt and
    how it ended.
    """

    def __init__(self) -> None:
        self.attempts: list[RequestAttempt] = []
        self.outcomes: list[Outcome] = []

    @asynccontextmanager
    async def limit(
        self, log: Logger, attempt: RequestAttempt
    ) -> AsyncGenerator[None, None]:
        self.attempts.append(attempt)
        try:
            yield
        except BaseException:
            self.outcomes.append("raised")
            raise

        self.outcomes.append("rate limited" if attempt.is_rate_limited else "response")


@dataclass
class FakeAPI:
    """Answers each request with the next status in `statuses`, then with 200."""

    url: str
    statuses: list[int] = field(default_factory=list[int])
    request_count: int = 0


@pytest_asyncio.fixture
async def api() -> AsyncGenerator[FakeAPI, None]:
    async def respond(request: web.Request) -> web.Response:
        api.request_count += 1
        status = api.statuses.pop(0) if api.statuses else 200

        if status == DROP_CONNECTION:
            assert request.transport is not None
            request.transport.close()

        headers = {"Retry-After": "7"} if status == 429 else {}
        return web.Response(status=status or 200, body=b"ok", headers=headers)

    app = web.Application()
    app.router.add_get("/{tail:.*}", respond)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0][:2]
    api = FakeAPI(url=f"http://{host}:{port}")
    yield api
    await runner.cleanup()


@pytest_asyncio.fixture
async def http() -> AsyncGenerator[HTTPMixin, None]:
    mixin = HTTPMixin()
    await mixin._mixin_enter(LOG)  # pyright: ignore[reportPrivateUsage]
    yield mixin
    await mixin._mixin_exit(LOG)  # pyright: ignore[reportPrivateUsage]


@pytest.mark.asyncio
async def test_rate_limited_request_is_retried_through_the_rate_limiter(
    api: FakeAPI, http: HTTPMixin
):
    limiter = RecordingRateLimiter()
    http.rate_limiter = limiter
    api.statuses = [429, 429]

    assert await http.request(LOG, f"{api.url}/items") == b"ok"

    assert api.request_count == 3
    assert limiter.outcomes == ["rate limited", "rate limited", "response"]
    # The rate limiter can read each response's headers.
    rate_limited_headers = limiter.attempts[0].response_headers
    assert rate_limited_headers is not None
    assert rate_limited_headers["Retry-After"] == "7"


@pytest.mark.asyncio
async def test_adaptive_delay_rate_limiter_waits_and_slows_down_after_a_rate_limit_error(
    api: FakeAPI, http: HTTPMixin
):
    limiter = AdaptiveDelayRateLimiter()
    limiter.delay = 0.05
    http.rate_limiter = limiter
    api.statuses = [429]

    started_at = time.monotonic()
    assert await http.request(LOG, f"{api.url}/items") == b"ok"

    # Each of the two attempts waited at least the 0.05-second delay.
    assert time.monotonic() - started_at >= 0.1
    assert limiter.failed == 1
    assert limiter.total == 2
    assert limiter.delay > 0.05


@pytest.mark.asyncio
async def test_retry_after_connection_error_goes_through_the_rate_limiter(
    api: FakeAPI, http: HTTPMixin
):
    limiter = RecordingRateLimiter()
    http.rate_limiter = limiter
    # aiohttp sends a GET again once when the server disconnects, so the CDK
    # only sees the error after two disconnects in a row.
    api.statuses = [DROP_CONNECTION, DROP_CONNECTION]

    assert await http.request(LOG, f"{api.url}/items") == b"ok"

    assert api.request_count == 3
    assert limiter.outcomes == ["raised", "response"]
