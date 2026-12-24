import abc
import asyncio
import base64
import functools
import json
import time
from dataclasses import dataclass, field
from logging import Logger
from typing import Any, AsyncGenerator, Awaitable, Callable, Protocol, TypeVar, cast

import aiohttp
from google.auth.credentials import TokenState as GoogleTokenState
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2.service_account import Credentials as GoogleServiceAccountCredentials
from multidict import CIMultiDictProxy
from pydantic import BaseModel

from . import Mixin
from .flow import (
    AccessToken,
    AuthorizationCodeFlowOAuth2Credentials,
    BaseOAuth2Credentials,
    BasicAuth,
    ClientCredentialsOAuth2Credentials,
    GoogleServiceAccount,
    GoogleServiceAccountSpec,
    LongLivedClientCredentialsOAuth2Credentials,
    OAuth2ClientCredentialsPlacement,
    OAuth2Spec,
    OAuth2TokenFlowSpec,
    ResourceOwnerPasswordOAuth2Credentials,
    RotatingOAuth2Credentials,
)
from .rate_limiter import AdaptiveDelayRateLimiter, RateLimiter, RequestAttempt
from .utils import format_error_message

DEFAULT_AUTHORIZATION_HEADER = "Authorization"
DEFAULT_AUTHORIZATION_TOKEN_TYPE = "Bearer"

SERVER_ERROR_INITIAL_BACKOFF = 1.0
SERVER_ERROR_MAX_BACKOFF = 30.0

T = TypeVar("T")

Headers = CIMultiDictProxy[str]

BodyGeneratorFunction = Callable[[], AsyncGenerator[bytes, None]]
HeadersAndBodyGenerator = tuple[Headers, BodyGeneratorFunction]


class ShouldRetryProtocol(Protocol):
    """
    ShouldRetryProtocol defines a callback function signature for custom retry logic.

    Implementations should return True if the HTTP request should be retried, or False
    if the request should fail immediately with an HTTPError. This allows connectors
    to implement custom retry strategies for server errors (5xx status codes) based
    on the response status, headers, body, and current attempt number.

    Parameters:
     * `status` is the HTTP status code of the response
     * `headers` are the HTTP response headers as a CIMultiDict
     * `body` is the response body as bytes
     * `attempt` is the current attempt number (starts at 1)

    Example usage:
        def custom_retry(status: int, headers: Headers, body: bytes, attempt: int) -> bool:
            if status == 503 and attempt > 2:
                return False
            return status >= 500
    """

    def __call__(
        self, status: int, headers: Headers, body: bytes, attempt: int
    ) -> bool: ...


class HTTPError(RuntimeError):
    """
    HTTPError is an custom error class that provides the HTTP status code
    as a distinct attribute.

    `body` is the raw response body, when the error came from a response.
    Read error details from it rather than parsing them out of `message`,
    whose wording may change.
    """

    def __init__(self, message: str, code: int, body: bytes | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.body = body


def format_error_body(body: bytes) -> str:
    """
    Decode a response body for an error message or log field.

    Error bodies aren't guaranteed to be UTF-8, and raising here would destroy
    the error being reported, so undecodable bytes are escaped rather than
    dropped or replaced.
    """
    return body.decode("utf-8", errors="backslashreplace")


class HTTPSession(abc.ABC):
    """
    HTTPSession is an abstract base class for an HTTP client implementation.
    Implementations should manage retries, authorization, and other details.
    Only "success" responses are returned: failures throw an Exception if
    they cannot be retried.

    HTTPSession is implemented by HTTPMixin.

    Common parameters of request methods:
     * `url` to request.
     * `method` to use (GET, POST, DELETE, etc)
     * `params` are encoded as URL parameters of the query
     * `json` is a JSON-encoded request body (if set, `form` cannot be)
     * `form` is a form URL-encoded request body (if set, `json` cannot be)
     * `should_retry` determines whether 5xx errors are retried or bubbled up. If not provided, all 5xx errors are retried.
     * `timeout` is an aiohttp.ClientTimeout for the request. If not provided, the default aiohttp session timeout is used.
    """

    # The rate limiter this session's requests go through.
    rate_limiter: RateLimiter

    async def request(
        self,
        log: Logger,
        url: str,
        method: str = "GET",
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        form: dict[str, Any] | None = None,
        with_token: bool = True,
        headers: dict[str, Any] | None = None,
        should_retry: ShouldRetryProtocol | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> bytes:
        """Request a url and return its body as bytes"""

        max_attempts = 3
        attempt = 1

        while True:
            try:
                chunks: list[bytes] = []
                _, body_generator = await self._request_stream(
                    log,
                    url,
                    method,
                    params,
                    json,
                    form,
                    with_token,
                    headers,
                    should_retry,
                    timeout,
                )

                async for chunk in body_generator():
                    chunks.append(chunk)

                if len(chunks) == 0:
                    return b""
                elif len(chunks) == 1:
                    return chunks[0]
                else:
                    return b"".join(chunks)
            except (
                asyncio.TimeoutError,
                aiohttp.ClientPayloadError,
                aiohttp.ServerDisconnectedError,
                aiohttp.ClientOSError,
                ConnectionResetError,
            ) as e:
                if attempt <= max_attempts:
                    log.warning(
                        "error occurred while reading response body (will retry)",
                        {
                            "url": url,
                            "method": method,
                            "attempt": attempt,
                            "error": format_error_message(e),
                        },
                    )
                    attempt += 1
                else:
                    raise

    async def request_lines(
        self,
        log: Logger,
        url: str,
        method: str = "GET",
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        form: dict[str, Any] | None = None,
        with_token: bool = True,
        delim: bytes = b"\n",
        headers: dict[str, Any] | None = None,
        should_retry: ShouldRetryProtocol | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> tuple[Headers, BodyGeneratorFunction]:
        """Request a url and return its response as streaming lines, as they arrive"""

        resp_headers, body = await self._request_stream(
            log,
            url,
            method,
            params,
            json,
            form,
            with_token,
            headers,
            should_retry,
            timeout,
        )

        async def gen() -> AsyncGenerator[bytes, None]:
            buffer = b""
            async for chunk in body():
                buffer += chunk
                while delim in buffer:
                    line, buffer = buffer.split(delim, 1)
                    yield line

            if buffer:
                yield buffer

        return (resp_headers, gen)

    async def request_stream(
        self,
        log: Logger,
        url: str,
        method: str = "GET",
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        form: dict[str, Any] | None = None,
        with_token: bool = True,
        headers: dict[str, Any] | None = None,
        should_retry: ShouldRetryProtocol | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> tuple[Headers, BodyGeneratorFunction]:
        """Request a url and and return the raw response as a stream of bytes"""

        return await self._request_stream(
            log,
            url,
            method,
            params,
            json,
            form,
            with_token,
            headers,
            should_retry,
            timeout,
        )

    def with_rate_limiter(self, rate_limiter: RateLimiter) -> "HTTPSession":
        """
        Return a scoped session, which sends its requests through `rate_limiter`
        instead of this session's rate limiter. Use one for requests that have
        their own rate limit, such as one endpoint's or one account's.

        A scoped session isn't a second HTTP client. Each request it's given
        still goes out through this session, with this session's connections,
        token, and headers. To use one:
         1. Build the rate limiter once, where the connector builds its
            resources. A rate limiter that's built inside a fetch function
            starts over each time the function is called, so it limits nothing.
         2. Call `with_rate_limiter` with it.
         3. Pass the result to the fetch functions that send those requests, in
            place of this session.

        `rate_limiter` replaces this session's rate limiter for those requests,
        and doesn't add to it. Requests sent through this session itself still
        go through its own rate limiter, which a connector chooses by overriding
        `build_rate_limiter`.

        Example, for an API that limits two groups of endpoints separately:
            heavy_http = http.with_rate_limiter(
                GatedRateLimiter(
                    MaxRequests(10, per=timedelta(minutes=1)),
                    PauseWhenRateLimited(default_pause=timedelta(minutes=1)),
                )
            )
            light_http = http.with_rate_limiter(
                GatedRateLimiter(
                    MaxRequests(50, per=timedelta(minutes=1)),
                    PauseWhenRateLimited(default_pause=timedelta(minutes=1)),
                )
            )

            # Each stream's fetch function gets the session for its group.
            functools.partial(fetch_call_log, heavy_http, ...)
            functools.partial(fetch_extensions, light_http, ...)
        """
        return _ScopedHTTPSession(self, rate_limiter)

    @abc.abstractmethod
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
    ) -> HeadersAndBodyGenerator: ...


class _ScopedHTTPSession(HTTPSession):
    def __init__(self, parent: HTTPSession, rate_limiter: RateLimiter):
        self._parent = parent
        self.rate_limiter = rate_limiter

    def with_rate_limiter(self, rate_limiter: RateLimiter) -> HTTPSession:
        return _ScopedHTTPSession(self._parent, rate_limiter)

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
        return await self._parent._request_stream(
            log,
            url,
            method,
            params,
            json,
            form,
            with_token,
            headers,
            should_retry,
            timeout,
            rate_limiter=self.rate_limiter,
        )


@dataclass
class TokenSource:
    class AccessTokenResponse(BaseModel):
        access_token: str
        token_type: str = ""
        expires_in: int = 0
        refresh_token: str = ""
        scope: str = ""

    oauth_spec: OAuth2Spec | OAuth2TokenFlowSpec | None
    credentials: (
        BaseOAuth2Credentials
        | RotatingOAuth2Credentials
        | ResourceOwnerPasswordOAuth2Credentials
        | ClientCredentialsOAuth2Credentials
        | AuthorizationCodeFlowOAuth2Credentials
        | LongLivedClientCredentialsOAuth2Credentials
        | AccessToken
        | BasicAuth
        | GoogleServiceAccount
    )
    authorization_header: str = DEFAULT_AUTHORIZATION_HEADER
    authorization_token_type: str = DEFAULT_AUTHORIZATION_TOKEN_TYPE
    google_spec: GoogleServiceAccountSpec | None = None
    _access_token: AccessTokenResponse | GoogleServiceAccountCredentials | None = None
    _fetched_at: int = 0
    _has_unused_access_token: bool = False
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def fetch_token(self, log: Logger, session: HTTPSession) -> tuple[str, str]:
        # Serialize token fetches so that concurrent tasks don't race to refresh
        # an expiring token. Without this, multiple tasks can each request a new
        # token from the OAuth2 provider. Some providers revoke the previous token
        # when a new one is issued, causing in-flight requests that used the old
        # token to fail.
        async with self._lock:
            return await self._fetch_token(log, session)

    async def exchange_token_if_due(self, log: Logger, session: HTTPSession) -> None:
        """
        Exchange for a new access token now if `fetch_token` would. The CDK
        calls this before an attempt waits in a rate limiter, so the exchange
        doesn't happen while the attempt holds its place there.

        A token whose response had no `expires_in` is the exception.
        `fetch_token` exchanges such a token every time it's called, so
        exchanging it here as well would double its exchanges. It's left to the
        `fetch_token` call that sends the request.
        """
        if self._is_access_token_lifetime_unknown():
            return

        await self.fetch_token(log, session)

        if self._is_access_token_lifetime_unknown():
            # The token just fetched has no known lifetime. The fetch_token
            # call that sends the request uses it instead of exchanging again.
            self._has_unused_access_token = True

    def _is_access_token_lifetime_unknown(self) -> bool:
        return (
            isinstance(self._access_token, self.AccessTokenResponse)
            and self._access_token.expires_in <= 0
        )

    async def _fetch_token(self, log: Logger, session: HTTPSession) -> tuple[str, str]:
        if isinstance(
            self.credentials,
            (
                AccessToken,
                LongLivedClientCredentialsOAuth2Credentials,
                # RotatingOAuth2Credentials are refreshed _only_ at connector startup.
                # Expired tokens cause a crash, triggering a restart and token exchange.
                # Mid-run exchanges would complicate token management and make it difficult
                # to keep valid tokens in the endpoint config, so we never attempt to
                # exchange tokens in `fetch_token` for `RotatingOAuth2Credentials`.
                RotatingOAuth2Credentials,
            ),
        ):
            return (self.authorization_token_type, self.credentials.access_token)
        elif isinstance(self.credentials, BasicAuth):
            return (
                "Basic",
                base64.b64encode(
                    f"{self.credentials.username}:{self.credentials.password}".encode()
                ).decode(),
            )
        elif isinstance(self.credentials, GoogleServiceAccount):
            assert isinstance(self.google_spec, GoogleServiceAccountSpec)
            if self._access_token is None:
                # google-auth ships py.typed but leaves from_service_account_info,
                # refresh and token unannotated, so each arrives partially unknown.
                self._access_token = (
                    GoogleServiceAccountCredentials.from_service_account_info(  # pyright: ignore[reportUnknownMemberType]
                        json.loads(self.credentials.service_account),
                        scopes=self.google_spec.scopes,
                    )
                )

            assert isinstance(self._access_token, GoogleServiceAccountCredentials)

            match self._access_token.token_state:
                case GoogleTokenState.FRESH:
                    pass
                case GoogleTokenState.STALE | GoogleTokenState.INVALID:
                    self._access_token.refresh(GoogleAuthRequest())  # pyright: ignore[reportUnknownMemberType]
                case _:
                    raise RuntimeError(
                        f"Unknown GoogleTokenState: {self._access_token.token_state}"
                    )

            return (
                self.authorization_token_type,
                cast(str, self._access_token.token),  # pyright: ignore[reportUnknownMemberType]
            )

        assert (
            isinstance(self.credentials, BaseOAuth2Credentials)
            or isinstance(self.credentials, ClientCredentialsOAuth2Credentials)
            or isinstance(self.credentials, AuthorizationCodeFlowOAuth2Credentials)
            or isinstance(self.credentials, ResourceOwnerPasswordOAuth2Credentials)
        )
        current_time = time.time()

        if self._access_token is not None:
            assert isinstance(self._access_token, self.AccessTokenResponse)
            horizon = self._fetched_at + self._access_token.expires_in * 0.75

            if current_time < horizon or self._has_unused_access_token:
                self._has_unused_access_token = False
                return (self.authorization_token_type, self._access_token.access_token)

        self._fetched_at = int(current_time)
        self._access_token = await self._fetch_oauth2_token(
            log, session, self.credentials
        )

        log.debug(
            "fetched OAuth2 access token",
            {"at": self._fetched_at, "expires_in": self._access_token.expires_in},
        )
        return (self.authorization_token_type, self._access_token.access_token)

    async def initialize_oauth2_tokens(
        self,
        log: Logger,
        session: HTTPSession,
    ) -> AccessTokenResponse:
        assert (
            isinstance(self.credentials, BaseOAuth2Credentials)
            or isinstance(self.credentials, ClientCredentialsOAuth2Credentials)
            or isinstance(self.credentials, AuthorizationCodeFlowOAuth2Credentials)
        )

        self._fetched_at = int(time.time())
        response = await self._fetch_oauth2_token(
            log,
            session,
            self.credentials,
        )
        self._access_token = response
        return response

    async def _fetch_oauth2_token(
        self,
        log: Logger,
        session: HTTPSession,
        credentials: (
            BaseOAuth2Credentials
            | ResourceOwnerPasswordOAuth2Credentials
            | ClientCredentialsOAuth2Credentials
            | AuthorizationCodeFlowOAuth2Credentials
            | RotatingOAuth2Credentials
        ),
    ) -> AccessTokenResponse:
        assert self.oauth_spec

        headers: dict[str, str | int] = {}
        form: dict[str, str | int] = {"grant_type": credentials.grant_type}

        match credentials.client_credentials_placement:
            case OAuth2ClientCredentialsPlacement.HEADERS:
                headers["Authorization"] = (
                    "Basic "
                    + base64.b64encode(
                        f"{credentials.client_id}:{credentials.client_secret}".encode()
                    ).decode()
                )
            case OAuth2ClientCredentialsPlacement.FORM:
                form.update(
                    {
                        "client_id": credentials.client_id,
                        "client_secret": credentials.client_secret,
                    }
                )
            case _:
                raise RuntimeError(
                    f"Unknown OAuth client credentials placement: {credentials.client_credentials_placement}"
                )

        # Some providers require additional parameters within the form body, like
        # an `expires_in` to configure how long the access token remains valid.
        form.update(self.oauth_spec.additionalTokenExchangeBody)

        if isinstance(credentials, BaseOAuth2Credentials):
            assert isinstance(self.oauth_spec, OAuth2Spec)
            form["refresh_token"] = credentials.refresh_token

        response = await session.request(
            log,
            self.oauth_spec.accessTokenUrlTemplate,
            method="POST",
            headers=headers,
            form=form,
            with_token=False,
        )
        return self.AccessTokenResponse.model_validate_json(response)


# HTTPMixin is an opinionated implementation of HTTPSession.
class HTTPMixin(Mixin, HTTPSession):
    inner: aiohttp.ClientSession
    rate_limiter: RateLimiter
    token_source: TokenSource | None = None

    @functools.cached_property
    def internal_rate_limiter(self) -> RateLimiter:
        """
        The rate limiter for the CDK's own requests, which are OAuth2 token
        exchanges and config encryption. They're kept out of `rate_limiter`
        because they usually have a separate limit from the API's.

        It's created the first time it's read, so a session that's built
        without `_mixin_enter` has one too.
        """
        return AdaptiveDelayRateLimiter()

    async def _mixin_enter(self, _: Logger):
        self.inner = aiohttp.ClientSession()
        self.rate_limiter = AdaptiveDelayRateLimiter()
        return self

    async def _mixin_exit(self, _: Logger):
        await self.inner.close()
        return self

    async def _establish_connection_and_get_response(
        self,
        log: Logger,
        url: str,
        method: str,
        params: dict[str, Any] | None,
        json: dict[str, Any] | None,
        form: dict[str, Any] | None,
        with_token: bool,
        headers: dict[str, Any],
        timeout: aiohttp.ClientTimeout | None,
    ):
        if with_token and self.token_source is not None:
            token_type, token = await self.token_source.fetch_token(
                log, self.with_rate_limiter(self.internal_rate_limiter)
            )
            if self.token_source.authorization_header == DEFAULT_AUTHORIZATION_HEADER:
                if not token_type:
                    log.warning(
                        "using default Authorization header without a token type prefix",
                    )
                header_value = f"{token_type} {token}" if token_type else token
            else:
                header_value = token
            headers[self.token_source.authorization_header] = header_value

        # Only pass timeout if explicitly provided. Otherwise, omit the
        # timeout argument and rely on the session's default timeout.
        optional_kwargs: dict[str, Any] = {"timeout": timeout} if timeout is not None else {}

        resp = await self.inner.request(
            headers=headers,
            json=json,
            data=form,
            method=method,
            params=params,
            url=url,
            **optional_kwargs,
        )

        return resp

    async def _limit_and_get_response(
        self,
        log: Logger,
        url: str,
        method: str,
        params: dict[str, Any] | None,
        json: dict[str, Any] | None,
        form: dict[str, Any] | None,
        with_token: bool,
        headers: dict[str, Any],
        timeout: aiohttp.ClientTimeout | None,
        rate_limiter: RateLimiter,
    ) -> aiohttp.ClientResponse:
        if with_token and self.token_source is not None:
            # A token exchange that's due happens here, before the attempt takes
            # its place in the rate limiter. _establish_connection_and_get_response
            # fetches the token again in case it went stale while the attempt
            # waited.
            await self.token_source.exchange_token_if_due(
                log, self.with_rate_limiter(self.internal_rate_limiter)
            )

        request_attempt = RequestAttempt(url=url)
        resp: aiohttp.ClientResponse | None = None

        try:
            async with rate_limiter.limit(log, request_attempt):
                resp = await self._establish_connection_and_get_response(
                    log,
                    url,
                    method,
                    params,
                    json,
                    form,
                    with_token,
                    headers,
                    timeout,
                )
                request_attempt.response_headers = resp.headers
                request_attempt.is_rate_limited = resp.status == 429
        except BaseException:
            # The rate limiter can raise after the response has arrived.
            if resp is not None:
                await resp.release()
            raise

        return resp

    async def _retry_on_connection_error(
        self,
        log: Logger,
        url: str,
        method: str,
        operation: Callable[[], Awaitable[T]],
    ) -> T:
        max_attempts = 3
        attempt = 1

        while True:
            try:
                return await operation()
            except (
                asyncio.TimeoutError,  # Connection timeouts
                aiohttp.ClientConnectorError,  # DNS, SSL handshake, connection refused errors
                aiohttp.ClientConnectorDNSError,  # DNS resolution failures
                aiohttp.ConnectionTimeoutError,  # aiohttp connection timeouts (sock_connect, connect)
                ConnectionResetError,  # TCP connection reset
                aiohttp.ClientOSError,  # OS errors (like BrokenPipeError) during request sending
                aiohttp.ClientConnectionResetError,  # Connection reset errors
                aiohttp.ServerDisconnectedError,  # Server disconnections
            ) as e:
                if attempt <= max_attempts:
                    log.warning(
                        f"error occurred while establishing connection (will retry)",
                        {
                            "url": url,
                            "method": method,
                            "attempt": attempt,
                            "error": format_error_message(e),
                        },
                    )
                    attempt += 1
                else:
                    raise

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
        if headers is None:
            headers = {}
        if rate_limiter is None:
            rate_limiter = self.rate_limiter
        attempt = 0
        server_error_backoff = SERVER_ERROR_INITIAL_BACKOFF

        while True:
            attempt += 1
            resp = await self._retry_on_connection_error(
                log,
                url,
                method,
                lambda: self._limit_and_get_response(
                    log,
                    url,
                    method,
                    params,
                    json,
                    form,
                    with_token,
                    headers,
                    timeout,
                    rate_limiter,
                ),
            )

            should_release_response = True
            sleep_for = 0.0
            try:
                if resp.status == 429:
                    # The rate limiter was told this attempt was rate limited,
                    # and the request goes through it again.
                    pass

                elif resp.status >= 500 and resp.status < 600:
                    body = await resp.read()

                    if should_retry is None or should_retry(
                        resp.status, resp.headers, body, attempt
                    ):
                        sleep_for = server_error_backoff
                        server_error_backoff = min(
                            server_error_backoff * 2, SERVER_ERROR_MAX_BACKOFF
                        )
                        log.warning(
                            "server internal error (will retry)",
                            {
                                "status_code": resp.status,
                                "content_type": resp.content_type,
                                "body": format_error_body(body),
                                "sleep_for": sleep_for,
                            },
                        )
                    else:
                        raise HTTPError(
                            f"Encountered HTTP error status {resp.status}.\nURL: {resp.request_info.url}\nResponse:\n{format_error_body(body)}",
                            resp.status,
                            body,
                        )
                elif resp.status >= 400 and resp.status < 500:
                    body = await resp.read()
                    raise HTTPError(
                        f"Encountered HTTP error status {resp.status} which cannot be retried.\nURL: {resp.request_info.url}\nResponse:\n{format_error_body(body)}",
                        resp.status,
                        body,
                    )
                else:
                    resp.raise_for_status()

                    async def body_generator(
                        resp: aiohttp.ClientResponse = resp,
                    ) -> AsyncGenerator[bytes, None]:
                        try:
                            async for chunk in resp.content.iter_any():
                                yield chunk
                        finally:
                            await resp.release()

                    response_headers = resp.headers
                    should_release_response = False
                    return (response_headers, body_generator)

            finally:
                if should_release_response:
                    await resp.release()

            if sleep_for:
                await asyncio.sleep(sleep_for)
