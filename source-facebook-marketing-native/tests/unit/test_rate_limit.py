"""
Unit tests for the rate-limit wait-and-retry helper.

The helper must wait out Facebook's rate-limit error, in either of the two ways
Facebook reports it, and leave every other outcome exactly as `request` has it.
"""

import json
import logging

import pytest

from estuary_cdk.http import HTTPError

from source_facebook_marketing_native.rate_limit import (
    RATE_LIMIT_INITIAL_CAP_SECONDS,
    RATE_LIMIT_MAX_CAP_SECONDS,
    RATE_LIMIT_MAX_TOTAL_WAIT_SECONDS,
    RateLimitWaitExceededError,
    request_with_rate_limit_retry,
)

from tests.factories import MockHTTPSession, create_facebook_api_http_error


URL = "https://graph.facebook.com/v21.0/act_123/insights"
RATE_LIMIT_BODY = {
    "error": {
        "message": "(#613) Calls to this api have exceeded the rate limit.",
        "type": "OAuthException",
        "code": 613,
    }
}


def rate_limit_http_error() -> HTTPError:
    return create_facebook_api_http_error(code=613)


class TestRequestWithRateLimitRetry:
    @pytest.mark.asyncio
    async def test_returns_the_body_without_waiting_when_not_rate_limited(
        self, mock_log, mock_sleep
    ):
        http = MockHTTPSession()
        http.add_response({"data": [{"impressions": 1}]})

        body = await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        assert json.loads(body) == {"data": [{"impressions": 1}]}
        mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_waits_and_resends_the_same_request_after_an_http_error(
        self, mock_log, mock_sleep
    ):
        http = MockHTTPSession()
        http.add_response(rate_limit_http_error())
        http.add_response({"report_run_id": "job_1"})

        body = await request_with_rate_limit_retry(
            http, mock_log, URL, method="POST", params={"level": "ad"}  # type: ignore[arg-type]
        )

        assert json.loads(body) == {"report_run_id": "job_1"}
        assert mock_sleep.call_count == 1
        assert http.requests == [
            {"url": URL, "method": "POST", "params": {"level": "ad"}},
            {"url": URL, "method": "POST", "params": {"level": "ad"}},
        ]

    @pytest.mark.asyncio
    async def test_waits_and_resends_after_an_error_in_a_200_body(
        self, mock_log, mock_sleep
    ):
        http = MockHTTPSession()
        http.add_response(RATE_LIMIT_BODY)
        http.add_response({"data": []})

        body = await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        assert json.loads(body) == {"data": []}
        assert mock_sleep.call_count == 1

    @pytest.mark.asyncio
    async def test_other_http_errors_are_raised_unchanged(self, mock_log, mock_sleep):
        http = MockHTTPSession()
        error = create_facebook_api_http_error(code=190)
        http.add_response(error)

        with pytest.raises(HTTPError) as raised:
            await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        assert raised.value is error
        mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_http_errors_that_are_not_facebook_errors_are_raised_unchanged(
        self, mock_log, mock_sleep
    ):
        http = MockHTTPSession()
        http.add_response(HTTPError(message="Bad gateway", code=502))

        with pytest.raises(HTTPError, match="Bad gateway"):
            await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_other_errors_in_a_body_are_returned_for_the_caller(
        self, mock_log, mock_sleep
    ):
        other = {"error": {"message": "Invalid token", "type": "OAuthException", "code": 190}}
        http = MockHTTPSession()
        http.add_response(other)

        body = await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        assert json.loads(body) == other
        mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_field_named_error_in_a_result_page_is_not_a_rate_limit(
        self, mock_log, mock_sleep
    ):
        page = {"data": [{"ad_id": "1", "error": "not an error object"}]}
        http = MockHTTPSession()
        http.add_response(page)

        body = await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        assert json.loads(body) == page
        mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_waits_stay_between_half_the_cap_and_the_cap_and_vary(
        self, mock_log, mock_sleep
    ):
        throttles = 12
        http = MockHTTPSession()
        for _ in range(throttles):
            http.add_response(rate_limit_http_error())
        http.add_response({"data": []})

        await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        delays = [call.args[0] for call in mock_sleep.call_args_list]
        assert len(delays) == throttles

        cap = RATE_LIMIT_INITIAL_CAP_SECONDS
        for delay in delays:
            assert cap / 2 <= delay <= cap
            cap = min(cap * 2, RATE_LIMIT_MAX_CAP_SECONDS)

        assert len(set(delays)) > 1, "waits must be jittered, not fixed"

    @pytest.mark.asyncio
    async def test_gives_up_once_the_total_wait_is_used_up(self, mock_log, mock_sleep):
        http = MockHTTPSession()
        http.add_handler(URL, lambda request: rate_limit_http_error())

        with pytest.raises(RateLimitWaitExceededError):
            await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        waited = sum(call.args[0] for call in mock_sleep.call_args_list)
        assert waited >= RATE_LIMIT_MAX_TOTAL_WAIT_SECONDS
        assert waited < RATE_LIMIT_MAX_TOTAL_WAIT_SECONDS + RATE_LIMIT_MAX_CAP_SECONDS

    @pytest.mark.asyncio
    async def test_each_request_starts_again_from_the_initial_cap(
        self, mock_log, mock_sleep
    ):
        http = MockHTTPSession()
        for _ in range(10):
            http.add_response(rate_limit_http_error())
        http.add_response({"data": []})
        await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]
        mock_sleep.reset_mock()

        http.add_response(rate_limit_http_error())
        http.add_response({"data": []})
        await request_with_rate_limit_retry(http, mock_log, URL)  # type: ignore[arg-type]

        assert mock_sleep.call_args.args[0] <= RATE_LIMIT_INITIAL_CAP_SECONDS

    @pytest.mark.asyncio
    async def test_each_wait_is_logged_with_the_path_and_not_the_query(
        self, mock_sleep, caplog
    ):
        log = logging.getLogger("test.rate_limit")
        http = MockHTTPSession()
        http.add_response(rate_limit_http_error())
        http.add_response({"data": []})

        with caplog.at_level(logging.WARNING):
            await request_with_rate_limit_retry(
                http, log, URL, params={"access_token": "secret"}  # type: ignore[arg-type]
            )

        records = [r for r in caplog.records if "rate limited" in r.getMessage()]
        assert len(records) == 1
        assert records[0].path == "/v21.0/act_123/insights"  # type: ignore[attr-defined]
        assert "secret" not in caplog.text
