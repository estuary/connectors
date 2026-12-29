"""A request can be given its own RateLimiter, and otherwise uses the session's."""

import asyncio
from collections import defaultdict
from collections.abc import AsyncGenerator
from types import SimpleNamespace
from typing import Any, cast

import pytest
import pytest_asyncio
from aiohttp import web

from estuary_cdk import http as http_module
from estuary_cdk.flow import BaseOAuth2Credentials, OAuth2Spec
from estuary_cdk.http import HTTPMixin, RateLimiter, TokenSource
from estuary_cdk.logger import init_logger

LOG = init_logger()


class Server:
    """Answers each path with the statuses in `script`, then with 200s."""

    def __init__(self) -> None:
        self.script: dict[str, list[int | str]] = defaultdict(list)
        self.requests: list[str] = []
        self.base_url = ""

    async def respond(self, request: web.Request) -> web.StreamResponse:
        path = request.path
        self.requests.append(path)
        answer = self.script[path].pop(0) if self.script[path] else 200
        if answer == "cut off":
            response = web.StreamResponse(headers={"Content-Length": "100"})
            await response.prepare(request)
            await response.write(b"partial")
            assert request.transport is not None
            request.transport.close()
            return response
        assert isinstance(answer, int)
        if path == "/token" and answer == 200:
            # Expires at once, so that every request logs in again.
            return web.json_response({"access_token": "token", "expires_in": 0})
        return web.Response(status=answer, body=b"line\n")


@pytest_asyncio.fixture
async def server() -> AsyncGenerator[Server, None]:
    server = Server()
    app = web.Application()
    app.router.add_route("*", "/{path}", server.respond)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    server.base_url = f"http://127.0.0.1:{runner.addresses[0][1]}"
    yield server
    await runner.cleanup()


@pytest.fixture
def slept(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """How long the session slept each time, without really sleeping."""
    slept: list[float] = []

    async def sleep(delay: float) -> None:
        slept.append(delay)

    monkeypatch.setattr(
        http_module, "asyncio", SimpleNamespace(sleep=sleep, TimeoutError=asyncio.TimeoutError)
    )
    return slept


async def opened(session: HTTPMixin) -> HTTPMixin:
    await session._mixin_enter(LOG)  # pyright: ignore[reportPrivateUsage]
    return session


@pytest_asyncio.fixture
async def session() -> AsyncGenerator[HTTPMixin, None]:
    session = await opened(HTTPMixin())
    yield session
    await session._mixin_exit(LOG)  # pyright: ignore[reportPrivateUsage]


async def send(session: HTTPMixin, entry_point: str, url: str, **kwargs: Any) -> None:
    result = await getattr(session, entry_point)(LOG, url, **kwargs)
    if entry_point != "request":
        _, body = result
        assert [chunk async for chunk in body()]


def counts(limiter: RateLimiter) -> tuple[int, int]:
    return limiter.total, limiter.failed


ENTRY_POINTS = ["request", "request_lines", "request_stream"]


@pytest.mark.asyncio
@pytest.mark.parametrize("entry_point", ENTRY_POINTS)
async def test_a_throttled_limiter_backs_off_alone(
    server: Server, session: HTTPMixin, slept: list[float], entry_point: str
):
    throttled, other = RateLimiter(), RateLimiter()
    server.script["/throttled"] = [429] * 100

    await send(session, entry_point, f"{server.base_url}/throttled", rate_limiter=throttled)
    assert counts(throttled) == (101, 100)
    # Each retry waited longer than the one before it.
    assert slept[0] == 1.0
    assert slept == sorted(set(slept))
    assert slept[-1] > 15

    slept.clear()
    await send(session, entry_point, f"{server.base_url}/fine", rate_limiter=other)
    await send(session, entry_point, f"{server.base_url}/fine")
    assert slept == [1.0, 1.0]
    assert counts(other) == counts(session.rate_limiter) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("entry_point", ENTRY_POINTS)
async def test_requests_share_the_session_limiter_by_default(
    server: Server, session: HTTPMixin, slept: list[float], entry_point: str
):
    server.script["/a"] = [429, 503, 200]
    await send(session, entry_point, f"{server.base_url}/a")
    await send(session, entry_point, f"{server.base_url}/b")

    # The delays of one limiter told of all four responses, and the wait after the 503.
    expected = RateLimiter()
    delays: list[float] = []
    for failed in (True, False, False, False):
        delays.append(expected.delay)
        expected.update(LOG, expected.delay, failed)
    assert slept == [delays[0], delays[1], http_module.SERVER_ERROR_INITIAL_BACKOFF, delays[2], delays[3]]
    assert counts(session.rate_limiter) == (4, 1)
    assert session.rate_limiter.delay == expected.delay


class Warnings:
    """Stands in for a Logger, keeping its warnings."""

    def __init__(self) -> None:
        self.logged: list[tuple[str, dict[str, Any]]] = []

    def warning(self, message: str, fields: dict[str, Any]) -> None:
        self.logged.append((message, fields))


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["search", None])
async def test_warnings_are_about_the_throttled_limiter(
    server: Server, session: HTTPMixin, slept: list[float], name: str | None
):
    # Were the session's limiter read instead, its share of failures would be too low to warn.
    for _ in range(30):
        session.rate_limiter.update(LOG, 0.0, False)
    limiter = RateLimiter(name)
    limiter.delay = RateLimiter.MAX_DELAY
    server.script["/a"] = [429]
    log = Warnings()
    await session.request(cast(Any, log), f"{server.base_url}/a", rate_limiter=limiter)

    fields = {"delay": RateLimiter.MAX_DELAY, "failed": 1, "total": 1}
    if name is not None:
        fields = {"rate_limiter": name, **fields}
    assert log.logged == [
        ("rate limiter has reached its maximum delay", fields),
        ("rate limit errors are elevated", fields),
    ]


def test_a_subclass_with_its_own_init_still_logs():
    class Slower(RateLimiter):
        def __init__(self) -> None:  # As a subclass could be written before RateLimiter had one.
            self.delay = RateLimiter.MAX_DELAY

    log = Warnings()
    Slower().update(cast(Any, log), RateLimiter.MAX_DELAY, True)
    assert log.logged == [
        ("rate limiter has reached its maximum delay", {"delay": RateLimiter.MAX_DELAY, "failed": 1, "total": 1})
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [429, 503, "cut off"])
async def test_a_retry_uses_the_limiter_of_its_request(
    server: Server, session: HTTPMixin, slept: list[float], failure: int | str
):
    limiter = RateLimiter()
    server.script["/a"] = [failure]
    assert await session.request(LOG, f"{server.base_url}/a", rate_limiter=limiter) == b"line\n"
    assert server.requests == ["/a", "/a"]
    assert counts(limiter) == (2, 1 if failure == 429 else 0)
    assert counts(session.rate_limiter) == (0, 0)


@pytest.mark.asyncio
async def test_logging_in_uses_the_session_limiter(server: Server, session: HTTPMixin, slept: list[float]):
    session.token_source = TokenSource(
        oauth_spec=OAuth2Spec(
            provider="test",
            accessTokenBody="",
            authUrlTemplate="",
            accessTokenHeaders={},
            accessTokenResponseMap={},
            accessTokenUrlTemplate=f"{server.base_url}/token",
        ),
        credentials=BaseOAuth2Credentials.for_provider("test")(
            credentials_title="OAuth Credentials", client_id="id", client_secret="secret", refresh_token="refresh"
        ),
    )
    limiter = RateLimiter()
    # The API throttles the request, and later the login service throttles the refresh.
    server.script["/a"] = [429]
    server.script["/token"] = [200, 200, 429]
    for _ in range(2):
        await session.request(LOG, f"{server.base_url}/a", rate_limiter=limiter)

    assert server.requests == ["/token", "/a", "/token", "/a", "/token", "/token", "/a"]
    assert counts(limiter) == (3, 1)
    assert counts(session.rate_limiter) == (4, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("entry_point", ENTRY_POINTS)
async def test_an_override_without_the_parameter_still_works(
    server: Server, slept: list[float], entry_point: str
):
    class Overriding(HTTPMixin):
        # As connectors wrote it before the parameter was added.
        async def _request_stream(  # pyright: ignore[reportIncompatibleMethodOverride]
            self, log: Any, url: Any, method: Any, params: Any, json: Any, form: Any, with_token: Any,
            headers: Any = None, should_retry: Any = None, timeout: Any = None,
        ):
            return await super()._request_stream(
                log, url, method, params, json, form, with_token, headers, should_retry, timeout
            )

    session = await opened(Overriding())
    try:
        await send(session, entry_point, f"{server.base_url}/a")
        assert counts(session.rate_limiter) == (1, 0)
    finally:
        await session._mixin_exit(LOG)  # pyright: ignore[reportPrivateUsage]
