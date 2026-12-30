"""A local server that answers like Marketo, and the connector's own HTTP
session pointed at it. The connector's tests share both."""

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, assert_never

from aiohttp import web
from estuary_cdk.flow import ClientCredentialsOAuth2Credentials, OAuth2TokenFlowSpec
from pydantic import JsonValue
from source_marketo_native import Connector
from source_marketo_native.api.client import IDENTITY_TOKEN_PATH, MarketoTokenSource

LOG = logging.getLogger(__name__)
CLIENT_SECRET = "estuary-client-s3cret"
# The CDK retries some failed requests forever, so a test that would hang
# fails after this long instead.
TEST_TIMEOUT_SECONDS = 10


@dataclass
class HeldBody:
    """A reply body sent in two parts. The server sends `head`, waits until the
    test sets `release`, then sends `tail`."""

    head: bytes
    tail: bytes
    head_sent: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)


# A scripted reply: HTTP status, then a JSON body, a body's raw bytes, or a
# body sent in two parts.
Reply = tuple[int, dict[str, Any] | bytes | HeldBody]


@dataclass
class ReceivedRequest:
    path: str
    query: dict[str, str]
    authorization: str | None
    json_body: dict[str, JsonValue] | None = None


def token(n: int) -> Reply:
    body = {
        "access_token": f"token-{n}",
        "token_type": "bearer",
        "expires_in": 3599,
        "scope": "apis@example.com",
    }
    return 200, body


def failed(code: str, message: str) -> Reply:
    """A failed response as Marketo sends it: HTTP 200 with `success: false`."""
    body = {
        "requestId": "e42b#14272d07d78",
        "success": False,
        "errors": [{"code": code, "message": message}],
    }
    return 200, body


@asynccontextmanager
async def fake_marketo(
    script: Mapping[str, Sequence[Reply]],
) -> AsyncIterator[tuple[str, list[ReceivedRequest]]]:
    """A local server answering each path's replies in order, repeating the
    last. Yields its base URL and the requests it received."""
    received: list[ReceivedRequest] = []
    counts: dict[str, int] = {}

    async def handler(req: web.Request) -> web.StreamResponse:
        json_body: dict[str, JsonValue] | None = None
        if req.can_read_body:
            json_body = await req.json()
        received.append(
            ReceivedRequest(
                req.path, dict(req.query), req.headers.get("Authorization"), json_body
            )
        )
        # The CDK retries a 5xx forever, so an unscripted path answers 404.
        if req.path not in script:
            return web.Response(status=404, text=f"no scripted reply for {req.path}")
        n = counts.get(req.path, 0)
        counts[req.path] = n + 1
        status, body = script[req.path][min(n, len(script[req.path]) - 1)]
        match body:
            case dict():
                return web.json_response(body, status=status)
            case bytes():
                return web.Response(body=body, status=status)
            case HeldBody():
                response = web.StreamResponse(status=status)
                await response.prepare(req)
                await response.write(body.head)
                body.head_sent.set()
                await body.release.wait()
                await response.write(body.tail)
                await response.write_eof()
                return response
            case _ as unreachable:
                assert_never(unreachable)

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0][:2]
    try:
        yield f"http://{host}:{port}", received
    finally:
        # A body still held when a test fails would keep the server open until
        # aiohttp gives up on its handler a minute later.
        for replies in script.values():
            for _, body in replies:
                if isinstance(body, HeldBody):
                    body.release.set()
        await runner.cleanup()


@asynccontextmanager
async def connector_session(base_url: str) -> AsyncIterator[Connector]:
    """The connector's own HTTP session, with a token source pointed at
    `base_url`."""
    connector = Connector()
    await connector._mixin_enter(LOG)  # pyright: ignore[reportPrivateUsage]
    # The CDK's rate limiter would make a test wait between requests.
    connector.rate_limiter.delay = 0.0
    connector.token_source = MarketoTokenSource(
        oauth_spec=OAuth2TokenFlowSpec(
            accessTokenUrlTemplate=f"{base_url}{IDENTITY_TOKEN_PATH}",
            accessTokenResponseMap={"access_token": "/access_token"},
        ),
        credentials=ClientCredentialsOAuth2Credentials(
            client_id="estuary-client-id", client_secret=CLIENT_SECRET
        ),
    )
    try:
        async with asyncio.timeout(TEST_TIMEOUT_SECONDS):
            yield connector
    finally:
        await connector._mixin_exit(LOG)  # pyright: ignore[reportPrivateUsage]
