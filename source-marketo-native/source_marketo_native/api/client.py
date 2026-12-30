import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import timedelta
from logging import Logger
from typing import override

import aiohttp
from pydantic import JsonValue

from estuary_cdk.flow import (
    AuthorizationCodeFlowOAuth2Credentials,
    BaseOAuth2Credentials,
    ClientCredentialsOAuth2Credentials,
    ResourceOwnerPasswordOAuth2Credentials,
    RotatingOAuth2Credentials,
)
from estuary_cdk.http import (
    HTTPError,
    HTTPMixin,
    HTTPSession,
    TokenSource,
    format_error_body,
)

from ..models import MarketoResponse, ResponseError

IDENTITY_TOKEN_PATH = "/identity/oauth/token"

# Codes Marketo sends in a failed response's `errors`, from
# https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/error-codes
ACCESS_TOKEN_INVALID = "601"
ACCESS_TOKEN_EXPIRED = "602"
RATE_LIMIT_EXCEEDED = "606"
CONCURRENCY_LIMIT_REACHED = "615"

TOKEN_ERROR_CODES = {ACCESS_TOKEN_INVALID, ACCESS_TOKEN_EXPIRED}
LIMIT_ERROR_CODES = {RATE_LIMIT_EXCEEDED, CONCURRENCY_LIMIT_REACHED}

# A request fails once Marketo has rejected it with this many new tokens.
MAX_TOKEN_RENEWALS = 3

# Adobe: "Each instance is limited to 100 API calls per 20 seconds". Waiting
# 20 seconds before the first retry means none of the calls that used up the
# limit still count.
INITIAL_BACKOFF = timedelta(seconds=20)
MAX_BACKOFF = timedelta(minutes=5)

# The session's default timeout is 5 minutes for a whole request, and a file's
# body is read as its rows are emitted, so a large file would be cut off. The
# hour is a guess at what a large file needs. The read timeout is what catches
# a download that stalls.
FILE_DOWNLOAD_TIMEOUT = aiohttp.ClientTimeout(
    total=60 * 60, sock_connect=30, sock_read=5 * 60
)


def base_url(munchkin_id: str) -> str:
    return f"https://{munchkin_id}.mktorest.com"


class MarketoTokenSource(TokenSource):
    """Gets access tokens from Marketo's Identity endpoint. It takes the client
    ID and secret as query parameters, and the CDK's own token request sends
    them in a form body.

    Marketo answers with its current token and the time that token has left, so
    `expires_in` can be anywhere from an hour down to nearly zero. A token with
    moments left can expire before Marketo reads the request sent with it. When
    Marketo rejects a token, the request discards it with `discard_token` and
    is sent again with a new one.
    """

    @override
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
    ) -> TokenSource.AccessTokenResponse:
        assert self.oauth_spec
        url = self.oauth_spec.accessTokenUrlTemplate

        try:
            response = await session.request(
                log,
                url,
                params={
                    "grant_type": credentials.grant_type,
                    "client_id": credentials.client_id,
                    "client_secret": credentials.client_secret,
                },
                with_token=False,
            )
        except HTTPError as err:
            raise _strip_query_from_http_error(err, url) from None

        return self.AccessTokenResponse.model_validate_json(response)

    async def discard_token(self) -> None:
        """Forgets the cached token, so the next request asks Marketo for one."""
        async with self._lock:
            self._access_token = None


class MarketoError(RuntimeError):
    """A response Marketo marked as failed."""

    def __init__(self, url: str, request_id: str, errors: list[ResponseError]):
        details = "no error details"
        if errors:
            details = "; ".join([f"{error.code}: {error.message}" for error in errors])
        super().__init__(
            f"Marketo returned an error ({details}).\nURL: {url}\nRequest ID: {request_id}"
        )


@dataclass
class _Retries:
    """The retry state of one request. `token_renewals` counts the new tokens
    it has been sent with, and `backoff` is how long it waits after its next
    limit error."""

    token_renewals: int = 0
    backoff: timedelta = INITIAL_BACKOFF


async def _handle_failed_response[ResultT](
    log: Logger,
    http: HTTPMixin,
    url: str,
    response: MarketoResponse[ResultT],
    retries: _Retries,
) -> None:
    """Handles a response Marketo marked as failed. Returns when the request
    should be sent again, and raises `MarketoError` when it shouldn't."""
    codes = {error.code for error in response.errors}

    if codes & TOKEN_ERROR_CODES and retries.token_renewals < MAX_TOKEN_RENEWALS:
        assert isinstance(http.token_source, MarketoTokenSource)
        await http.token_source.discard_token()
        retries.token_renewals += 1
    elif codes & LIMIT_ERROR_CODES:
        log.warning(
            "Marketo rate or concurrency limit reached (will retry)",
            {
                "url": url,
                "codes": sorted(codes),
                "sleep_for": retries.backoff.total_seconds(),
            },
        )
        await asyncio.sleep(retries.backoff.total_seconds())
        retries.backoff = min(retries.backoff * 2, MAX_BACKOFF)
    else:
        raise MarketoError(url, response.requestId, response.errors)


async def request[ResultT](
    log: Logger,
    http: HTTPMixin,
    result_model: type[ResultT],
    url: str,
    method: str = "GET",
    params: dict[str, str | int] | None = None,
    json: dict[str, JsonValue] | None = None,
) -> MarketoResponse[ResultT]:
    """Sends a request to Marketo's REST or bulk API and returns the response
    once Marketo has marked it successful.

    Every JSON request the connector makes goes through here. Marketo reports
    most failures with HTTP 200 and `success: false`, so a response's `result`
    can't be trusted until `success` is checked.

    An invalid or expired access token is retried with a new token, and a rate
    or concurrency limit is retried after a wait. Any other failed response
    raises `MarketoError`. That includes a spent daily quota, which doesn't
    come back until Marketo's daily reset.
    """
    retries = _Retries()

    while True:
        body = await http.request(log, url, method, params, json)
        response = MarketoResponse[result_model].model_validate_json(body)
        if response.success:
            return response

        await _handle_failed_response(log, http, url, response, retries)


async def request_file(
    log: Logger,
    http: HTTPMixin,
    url: str,
) -> AsyncGenerator[bytes, None]:
    """Yields a Bulk Extract file's bytes as they arrive.

    Users report that Marketo can answer with HTTP 200 and its JSON error body
    in place of the file. That body is handled the way `request` handles a
    failed response. An error body starts with `{` and a file starts with a
    column name, so the first byte tells them apart.
    """
    retries = _Retries()

    while True:
        _, body = await http.request_stream(log, url, timeout=FILE_DOWNLOAD_TIMEOUT)
        chunks = body()

        first_chunk = await anext(chunks, b"")
        if not first_chunk.startswith(b"{"):
            if first_chunk:
                yield first_chunk
            async for chunk in chunks:
                yield chunk
            return

        error_body = [first_chunk]
        async for chunk in chunks:
            error_body.append(chunk)
        response = MarketoResponse[JsonValue].model_validate_json(b"".join(error_body))
        await _handle_failed_response(log, http, url, response, retries)


def _strip_query_from_http_error(err: HTTPError, url: str) -> HTTPError:
    """Rebuilds `err` so its message quotes `url` instead of the request's full
    URL, whose query string holds the client secret. Raise the result
    `from None` because a traceback also prints the error it was raised from."""
    message = f"Encountered HTTP error status {err.code}.\nURL: {url}"
    if err.body is not None:
        message += f"\nResponse:\n{format_error_body(err.body)}"
    return HTTPError(message, err.code, err.body)
