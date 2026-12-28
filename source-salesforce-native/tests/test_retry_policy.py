from multidict import CIMultiDict, CIMultiDictProxy

import pytest

from estuary_cdk.http import SERVER_ERROR_INITIAL_BACKOFF, SERVER_ERROR_MAX_BACKOFF

from source_salesforce_native.shared import (
    MAX_SERVER_ERROR_ATTEMPTS,
    MAX_UNAVAILABLE_ERROR_ATTEMPTS,
    ServerErrorRetryPolicy,
)

HEADERS = CIMultiDictProxy(CIMultiDict())
MAINTENANCE_PAGE = (
    b"<html><head><title>Salesforce</title></head>"
    b"<body><h1>We are down for maintenance.</h1></body></html>"
)


def _attempts_until_failure(policy: ServerErrorRetryPolicy, status: int, body: bytes = b"") -> int:
    # Mirrors the CDK: the request is attempted, and on a 5xx the policy decides whether to go again.
    attempt = 0
    while True:
        attempt += 1
        if not policy(status, HEADERS, body, attempt):
            return attempt


def test_500_keeps_five_attempt_cap():
    assert _attempts_until_failure(ServerErrorRetryPolicy(), 500) == MAX_SERVER_ERROR_ATTEMPTS == 5


@pytest.mark.parametrize("status", [502, 503, 504])
def test_gateway_errors_get_longer_budget(status: int):
    assert _attempts_until_failure(ServerErrorRetryPolicy(), status) == MAX_UNAVAILABLE_ERROR_ATTEMPTS


@pytest.mark.parametrize("status", [500, 503])
def test_maintenance_page_gets_longer_budget(status: int):
    assert _attempts_until_failure(ServerErrorRetryPolicy(), status, MAINTENANCE_PAGE) == MAX_UNAVAILABLE_ERROR_ATTEMPTS


def test_429s_do_not_consume_server_error_budget():
    # The CDK's attempt number includes attempts that got a 429, and should_retry is never
    # called for those. Simulate 50 rate limited attempts before the 500s start.
    policy = ServerErrorRetryPolicy()
    results = [policy(500, HEADERS, b"", attempt) for attempt in range(51, 51 + MAX_SERVER_ERROR_ATTEMPTS)]
    assert results == [True] * (MAX_SERVER_ERROR_ATTEMPTS - 1) + [False]


def test_500s_after_gateway_errors_still_capped():
    policy = ServerErrorRetryPolicy()
    for attempt in range(1, 4):
        assert policy(503, HEADERS, b"", attempt)
    # Earlier 503s don't count against the 500 cap.
    results = [policy(500, HEADERS, b"", attempt) for attempt in range(4, 4 + MAX_SERVER_ERROR_ATTEMPTS)]
    assert results == [True] * (MAX_SERVER_ERROR_ATTEMPTS - 1) + [False]


def test_mixed_errors_bounded_by_overall_budget():
    policy = ServerErrorRetryPolicy()
    attempt = 0
    while True:
        attempt += 1
        # Alternate so neither the 500 cap nor any single status is hit first.
        status = 500 if attempt % 5 == 0 else 503
        if not policy(status, HEADERS, b"", attempt):
            break
    assert attempt == MAX_UNAVAILABLE_ERROR_ATTEMPTS


def test_each_request_gets_a_fresh_budget():
    first = ServerErrorRetryPolicy()
    _attempts_until_failure(first, 500)
    assert ServerErrorRetryPolicy()(500, HEADERS, b"", 1)


def test_unavailable_budget_waits_several_minutes():
    # The CDK doubles its sleep after each retried server error, up to a maximum.
    total = 0.0
    backoff = SERVER_ERROR_INITIAL_BACKOFF
    for _ in range(MAX_UNAVAILABLE_ERROR_ATTEMPTS - 1):
        total += backoff
        backoff = min(backoff * 2, SERVER_ERROR_MAX_BACKOFF)

    assert 6 * 60 <= total <= 8 * 60
