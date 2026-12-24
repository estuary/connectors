import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from logging import Logger
from typing import Any, Literal, assert_never

import aiohttp
import pytest
import pytest_asyncio
from aiohttp import web
from pydantic import BaseModel
from typing_extensions import override

from estuary_cdk.capture import (
    BaseCaptureConnector,
    Request,
    Response,
    request,
    response,
)
from estuary_cdk.capture.common import ConnectorState, ResourceConfig, ResourceState
from estuary_cdk.flow import (
    AccessToken,
    ClientCredentialsOAuth2Credentials,
    OAuth2TokenFlowSpec,
)
from estuary_cdk.http import (
    HeadersAndBodyGenerator,
    HTTPMixin,
    ShouldRetryProtocol,
    TokenSource,
)
from estuary_cdk.logger import FlowLogger, init_logger
from estuary_cdk.rate_limiter import AdaptiveDelayRateLimiter, RateLimiter, RequestAttempt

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
    """
    Answers each GET with the next status in `statuses`, then with 200. A POST
    to /token is answered with `token_response`.
    """

    url: str
    statuses: list[int] = field(default_factory=list[int])
    requests: list[web.Request] = field(default_factory=list[web.Request])
    token_response: dict[str, str | int] = field(
        default_factory=lambda: {"access_token": "issued", "expires_in": 3600}
    )


@pytest_asyncio.fixture
async def api() -> AsyncGenerator[FakeAPI, None]:
    async def respond(request: web.Request) -> web.Response:
        api.requests.append(request)
        status = api.statuses.pop(0) if api.statuses else 200

        if status == DROP_CONNECTION:
            assert request.transport is not None
            request.transport.close()

        headers = {"Retry-After": "7"} if status == 429 else {}
        return web.Response(status=status or 200, body=b"ok", headers=headers)

    async def issue_token(request: web.Request) -> web.Response:
        api.requests.append(request)
        return web.json_response(api.token_response)

    app = web.Application()
    app.router.add_post("/token", issue_token)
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

    assert len(api.requests) == 3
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

    assert len(api.requests) == 3
    assert limiter.outcomes == ["raised", "response"]


class VersionHeaderHTTPMixin(HTTPMixin):
    """Adds a header to every request, the way a connector's own session does."""

    @override
    async def _request_stream(
        self,
        log: Logger,
        url: str,
        method: str,
        params: dict[str, Any] | None,
        json: dict[str, Any] | None,
        form: dict[str, Any] | None,
        with_token: bool,
        headers: dict[str, Any] | None = None,
        should_retry: ShouldRetryProtocol | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        *,
        rate_limiter: RateLimiter | None = None,
    ) -> HeadersAndBodyGenerator:
        return await super()._request_stream(
            log,
            url,
            method,
            params,
            json,
            form,
            with_token,
            {**(headers or {}), "API-Version": "2"},
            should_retry,
            timeout,
            rate_limiter=rate_limiter,
        )


@pytest.mark.asyncio
async def test_scoped_session_uses_its_rate_limiter_and_its_parents_headers_and_token(
    api: FakeAPI,
):
    http = VersionHeaderHTTPMixin()
    await http._mixin_enter(LOG)  # pyright: ignore[reportPrivateUsage]
    session_limiter = RecordingRateLimiter()
    http.rate_limiter = session_limiter
    http.token_source = TokenSource(
        oauth_spec=None, credentials=AccessToken(access_token="secret")
    )
    scoped_limiter = RecordingRateLimiter()
    scoped = http.with_rate_limiter(scoped_limiter)
    assert scoped.rate_limiter is scoped_limiter

    try:
        assert await scoped.request(LOG, f"{api.url}/items") == b"ok"
    finally:
        await http._mixin_exit(LOG)  # pyright: ignore[reportPrivateUsage]

    assert scoped_limiter.outcomes == ["response"]
    assert session_limiter.outcomes == []
    assert api.requests[0].headers["API-Version"] == "2"
    assert api.requests[0].headers["Authorization"] == "Bearer secret"


@pytest.mark.asyncio
async def test_scoping_a_scoped_session_replaces_its_rate_limiter(
    api: FakeAPI, http: HTTPMixin
):
    first_limiter = RecordingRateLimiter()
    second_limiter = RecordingRateLimiter()
    scoped = http.with_rate_limiter(first_limiter).with_rate_limiter(second_limiter)

    assert await scoped.request(LOG, f"{api.url}/items") == b"ok"

    assert first_limiter.outcomes == []
    assert second_limiter.outcomes == ["response"]


@pytest.mark.asyncio
async def test_due_token_exchange_happens_before_the_attempt_enters_the_rate_limiter(
    api: FakeAPI, http: HTTPMixin
):
    paths_requested_before_each_attempt: list[list[str]] = []

    class RequestedPathsRateLimiter:
        @asynccontextmanager
        async def limit(
            self, log: Logger, attempt: RequestAttempt
        ) -> AsyncGenerator[None, None]:
            paths_requested_before_each_attempt.append([r.path for r in api.requests])
            yield

    internal_limiter = RecordingRateLimiter()
    http.rate_limiter = RequestedPathsRateLimiter()
    http.internal_rate_limiter = internal_limiter
    http.token_source = TokenSource(
        oauth_spec=OAuth2TokenFlowSpec(
            accessTokenUrlTemplate=f"{api.url}/token", accessTokenResponseMap={}
        ),
        credentials=ClientCredentialsOAuth2Credentials(
            client_id="id", client_secret="secret"
        ),
    )

    assert await http.request(LOG, f"{api.url}/items") == b"ok"

    # Only the /items attempt entered the session's rate limiter, and the token
    # exchange had already reached the API when it did.
    assert paths_requested_before_each_attempt == [["/token"]]
    assert internal_limiter.outcomes == ["response"]
    assert api.requests[1].headers["Authorization"] == "Bearer issued"


@pytest.mark.asyncio
async def test_token_with_no_expires_in_is_exchanged_once_for_each_request(
    api: FakeAPI, http: HTTPMixin
):
    api.token_response = {"access_token": "issued"}
    http.rate_limiter = RecordingRateLimiter()
    http.internal_rate_limiter = RecordingRateLimiter()
    http.token_source = TokenSource(
        oauth_spec=OAuth2TokenFlowSpec(
            accessTokenUrlTemplate=f"{api.url}/token", accessTokenResponseMap={}
        ),
        credentials=ClientCredentialsOAuth2Credentials(
            client_id="id", client_secret="secret"
        ),
    )

    for _ in range(3):
        assert await http.request(LOG, f"{api.url}/items") == b"ok"

    assert [r.path for r in api.requests] == ["/token", "/items"] * 3


class EndpointConfig(BaseModel):
    api_url: str


State = ConnectorState[ResourceState]


class OpenReached(Exception):
    """Stops handle() before it starts capturing."""


class TwoRequestConnector(BaseCaptureConnector[EndpointConfig, ResourceConfig, State]):
    """Sends two requests during a Discover, a Validate, or an Open."""

    def __init__(self, updated_config: EndpointConfig | None = None) -> None:
        super().__init__()
        self.updated_config = updated_config
        self.built_rate_limiters: list[RecordingRateLimiter] = []
        self.configs_built_from: list[EndpointConfig] = []

    @override
    def request_class(self):
        return Request[EndpointConfig, ResourceConfig, State]

    @override
    def build_rate_limiter(
        self, log: FlowLogger, config: EndpointConfig
    ) -> RateLimiter:
        limiter = RecordingRateLimiter()
        self.built_rate_limiters.append(limiter)
        self.configs_built_from.append(config)
        return limiter

    async def send_two_requests(self, log: FlowLogger, config: EndpointConfig) -> None:
        await self.request(log, f"{config.api_url}/accounts")
        await self.request(log, f"{config.api_url}/items")

    @override
    async def spec(self, log: FlowLogger, _: request.Spec):
        raise NotImplementedError

    @override
    async def discover(
        self, log: FlowLogger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[ResourceConfig]:
        await self.send_two_requests(log, discover.config)
        return response.Discovered(bindings=[])

    @override
    async def validate(
        self,
        log: FlowLogger,
        validate: request.Validate[EndpointConfig, ResourceConfig],
    ) -> response.Validated:
        await self.send_two_requests(log, validate.config)
        return response.Validated(bindings=[])

    @override
    async def open(
        self,
        log: FlowLogger,
        open: request.Open[EndpointConfig, ResourceConfig, State],
    ):
        await self.send_two_requests(log, open.capture.config)
        raise OpenReached()

    @override
    async def update_config(
        self, log: FlowLogger, config: EndpointConfig
    ) -> tuple[str, EndpointConfig] | None:
        if self.updated_config is None:
            return None
        return "updating config", self.updated_config

    @override
    async def _encrypt_config(
        self, log: FlowLogger, config: EndpointConfig
    ) -> dict[str, Any]:
        return {}

    @override
    async def _emit(self, response: Response[EndpointConfig, ResourceConfig, State]):
        pass


Rpc = Literal["discover", "validate", "open"]


def rpc_request(
    rpc: Rpc, api_url: str
) -> Request[EndpointConfig, ResourceConfig, State]:
    config = {"api_url": api_url}
    body: dict[str, Any]

    match rpc:
        case "discover":
            body = {"connectorType": "IMAGE", "config": config}
        case "validate":
            body = {
                "name": "acmeCo/capture",
                "connectorType": "IMAGE",
                "config": config,
            }
        case "open":
            capture = {
                "name": "acmeCo/capture",
                "connectorType": "IMAGE",
                "config": config,
                "intervalSeconds": 300,
            }
            body = {"capture": capture, "version": "v1", "range": {}, "state": {}}
        case _ as unreachable:
            assert_never(unreachable)

    return Request[EndpointConfig, ResourceConfig, State].model_validate({rpc: body})


async def handle(
    connector: TwoRequestConnector,
    rpc_request: Request[EndpointConfig, ResourceConfig, State],
) -> None:
    log = FlowLogger("test-http-rate-limiter")

    await connector._mixin_enter(log)  # pyright: ignore[reportPrivateUsage]
    try:
        await connector.handle(log, rpc_request)
    except OpenReached:
        pass
    finally:
        await connector._mixin_exit(log)  # pyright: ignore[reportPrivateUsage]


@pytest.mark.asyncio
@pytest.mark.parametrize("rpc", ["discover", "validate", "open"])
async def test_every_request_of_an_rpc_goes_through_one_built_rate_limiter(
    rpc: Rpc, api: FakeAPI
):
    connector = TwoRequestConnector()

    await handle(connector, rpc_request(rpc, api.url))

    assert len(connector.built_rate_limiters) == 1
    assert connector.built_rate_limiters[0].outcomes == ["response", "response"]


@pytest.mark.asyncio
async def test_open_builds_the_rate_limiter_from_the_updated_config(api: FakeAPI):
    updated_config = EndpointConfig(api_url=f"{api.url}/updated")
    connector = TwoRequestConnector(updated_config=updated_config)

    await handle(connector, rpc_request("open", api.url))

    assert connector.configs_built_from == [updated_config]
