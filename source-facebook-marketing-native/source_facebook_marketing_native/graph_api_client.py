"""Sends Graph API requests, waits out rate limits, and parses Facebook's errors."""

import asyncio
import random
from logging import Logger
from typing import Any
from urllib.parse import urlsplit

from estuary_cdk.http import HTTPError, HTTPSession
from pydantic import ValidationError

from .constants import BASE_URL
from .models import FacebookError, FacebookErrorEnvelope, FacebookErrorResponse


# Code 613 is "Calls to this api have exceeded the rate limit". Other
# rate-limit codes aren't retried until we know they occur.
RATE_LIMIT_ERROR_CODES: frozenset[int] = frozenset({613})

# Every wait is a random time between half the cap and the cap. The random part
# keeps requests that were throttled together from all retrying at once, and the
# floor keeps a retry from landing right after the rate-limit error. The cap
# doubles on each consecutive rate-limited response.
RATE_LIMIT_INITIAL_CAP_SECONDS: float = 10.0

# A task that is waiting out a rate limit should still log every few minutes,
# or it looks hung.
RATE_LIMIT_MAX_CAP_SECONDS: float = 300.0

# We stop waiting on a request that is still rate limited after this long in
# total, so the task fails where someone can see it instead of sitting in the
# wait loop indefinitely.
RATE_LIMIT_MAX_TOTAL_WAIT_SECONDS: float = 3600.0


class RateLimitWaitExceededError(Exception):
    """
    Raised when a request is still rate limited after waiting
    `RATE_LIMIT_MAX_TOTAL_WAIT_SECONDS` in total.

    This is deliberately not an `HTTPError` or a `FacebookAPIError`. The
    insights job manager treats those as a request Facebook refuses to run and
    splits the job, which would send even more requests while Facebook is
    already limiting them.
    """

    pass


def _is_rate_limit_code(envelope_json: str | bytes) -> bool:
    try:
        envelope = FacebookErrorEnvelope.model_validate_json(envelope_json)
    except ValidationError:
        return False

    return envelope.error is not None and envelope.error.code in RATE_LIMIT_ERROR_CODES


def _is_rate_limit_http_error(error: HTTPError) -> bool:
    if error.body is None:
        return False

    return _is_rate_limit_code(error.body)


def _is_rate_limit_body(body: bytes) -> bool:
    # Facebook can also report an error in the body of a 200 response. Result
    # pages are large, so only parse a body that mentions an error at all.
    if b'"error"' not in body:
        return False

    return _is_rate_limit_code(body)


class FacebookAPIError(Exception):
    def __init__(self, error: FacebookError, status_code: int = 400):
        self.error = error
        self.status_code = status_code
        super().__init__(f"Facebook API Error ({error.code}): {error.message}")


def parse_facebook_error(error: HTTPError) -> FacebookAPIError | None:
    """
    Return the Facebook error in an `HTTPError`'s response body, or None if
    the body doesn't hold one.
    """
    if error.body is None:
        return None

    try:
        response = FacebookErrorResponse.model_validate_json(error.body)
    except ValidationError:
        return None

    if response.error is None:
        return None

    return FacebookAPIError(response.error, error.code)


class GraphAPIClient:
    """Sends requests to Facebook's Graph API, waiting out its rate limit."""

    def __init__(self, http: HTTPSession, base_url: str = BASE_URL):
        self.http = http
        self.base_url = base_url

    async def request(self, log: Logger, url: str, **kwargs: Any) -> bytes:
        """
        Send a request, and send it again after a wait if Facebook rate limits it.

        Takes the same arguments as `HTTPSession.request` and returns its body.
        Any other error is raised, or returned in the body, exactly as `request`
        would. A rate-limited request is never reported as failed, so callers
        can't mistake it for a request Facebook refuses to run. If it stays rate
        limited for `RATE_LIMIT_MAX_TOTAL_WAIT_SECONDS`, this raises
        `RateLimitWaitExceededError`.
        """
        cap = RATE_LIMIT_INITIAL_CAP_SECONDS
        attempt = 0
        waited = 0.0

        while True:
            try:
                body = await self.http.request(log, url, **kwargs)
            except HTTPError as e:
                if not _is_rate_limit_http_error(e):
                    raise
            else:
                if not _is_rate_limit_body(body):
                    return body

            if waited >= RATE_LIMIT_MAX_TOTAL_WAIT_SECONDS:
                raise RateLimitWaitExceededError(
                    f"Facebook was still rate limiting {urlsplit(url).path} after "
                    f"waiting {waited:.0f}s in {attempt} attempts"
                )

            attempt += 1
            delay = random.uniform(cap / 2, cap)
            log.warning(
                f"Facebook rate limited a request (attempt {attempt}), "
                f"waiting {delay:.1f}s before sending it again",
                extra={
                    "path": urlsplit(url).path,
                    "attempt": attempt,
                    "delay_seconds": delay,
                },
            )
            await asyncio.sleep(delay)
            waited += delay
            cap = min(cap * 2, RATE_LIMIT_MAX_CAP_SECONDS)
