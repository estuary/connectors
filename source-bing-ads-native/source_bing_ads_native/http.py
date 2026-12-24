import functools
import time
from datetime import timedelta
from logging import Logger
from typing import Any, override

import aiohttp

from estuary_cdk.http import HTTPMixin, HTTPSession, ShouldRetryProtocol, TokenSource
from estuary_cdk.rate_limiter import RateLimiter

from .errors import should_retry as should_retry_fault
from .models import BingAdsOAuth2Credentials, utc_now

# Replace the stored access token this long before it expires. The CDK uses
# the same margin when it decides whether to rotate tokens at startup.
EXPIRY_MARGIN = timedelta(minutes=5)


class BingAdsTokenSource(TokenSource):
    """Refreshes the hour-long access token in memory while the task runs.

    The CDK exchanges rotating credentials only at startup, because some
    providers revoke a refresh token once it is used. Microsoft does not
    (bruno: Auth/refresh token rotation), so the refresh token saved at
    startup keeps working and the ones returned here can be dropped. The CDK's
    daily restart saves a new one.

    Never change `credentials` here. The CDK reads the expiry there at startup
    to decide whether to save a new refresh token."""

    @override
    async def _fetch_token(self, log: Logger, session: HTTPSession) -> tuple[str, str]:
        assert isinstance(self.credentials, BingAdsOAuth2Credentials)

        if self._access_token is None:
            if utc_now() + EXPIRY_MARGIN <= self.credentials.access_token_expires_at:
                return (self.authorization_token_type, self.credentials.access_token)
        else:
            assert isinstance(self._access_token, self.AccessTokenResponse)
            if time.time() < self._fetched_at + self._access_token.expires_in * 0.75:
                return (self.authorization_token_type, self._access_token.access_token)

        token = await self.initialize_oauth2_tokens(log, session)
        log.info("refreshed the access token", {"expires_in": token.expires_in})
        return (self.authorization_token_type, token.access_token)


def with_developer_token(
    developer_token: str | None, headers: dict[str, Any] | None, with_token: bool
) -> dict[str, Any] | None:
    if not with_token:
        return headers
    if developer_token is None:
        raise RuntimeError("an authenticated request was made before the developer token was set")
    return {**(headers or {}), "DeveloperToken": developer_token}


class BingAdsHTTPMixin(HTTPMixin):
    """Sends the `DeveloperToken` header on every authenticated request, and
    retries its 5xx faults by Microsoft's fault code (see `errors.should_retry`)
    unless the caller passes its own `should_retry`.

    The injection hooks `_request_stream`, the single chokepoint that `request`,
    `request_stream`, and `request_lines` all funnel through. Requests made
    with `with_token=False` (the OAuth token exchange and signed report
    download URLs) are left alone. Every other request needs the developer
    token, so one made before it's set raises rather than reaching Microsoft.

    `CustomerId` and `CustomerAccountId` differ per account, and requests for
    different accounts run concurrently, so callers pass them per request in
    `headers` rather than through this shared mixin."""

    developer_token: str | None = None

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
    ):
        return await super()._request_stream(
            log,
            url,
            method,
            params,
            json,
            form,
            with_token,
            with_developer_token(self.developer_token, headers, with_token),
            should_retry or (functools.partial(should_retry_fault, log) if with_token else None),
            timeout,
            rate_limiter=rate_limiter,
        )
