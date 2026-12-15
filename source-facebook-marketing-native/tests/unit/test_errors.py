"""Unit tests for the error parsing that decides when a job splits."""

from estuary_cdk.http import HTTPError

from source_facebook_marketing_native.graph_api_client import FacebookAPIError
from source_facebook_marketing_native.insights.errors import (
    DataLimitExceededError,
    try_parse_facebook_api_error,
)


class TestTryParseFacebookApiError:
    """Tests for error parsing that determines split behavior."""

    def test_returns_data_limit_exceeded_for_code_100_subcode_1487534(self):
        """Data limit error (code 100, subcode 1487534) triggers immediate split."""
        body = (
            '{"error": {"message": "Please reduce the amount of data...", '
            '"type": "OAuthException", "code": 100, "error_subcode": 1487534}}'
        )
        # The message doesn't include the body, so this only passes if the error
        # is read from the body.
        error = HTTPError("Request failed", 400, body.encode())
        result = try_parse_facebook_api_error(error)
        assert isinstance(result, DataLimitExceededError)

    def test_returns_facebook_api_error_for_other_errors(self):
        """Other Facebook errors are parsed but don't trigger immediate split."""
        body = (
            '{"error": {"message": "Invalid token", "type": "OAuthException", '
            '"code": 190, "error_subcode": 463}}'
        )
        error = HTTPError(f"Response:\n{body}", 400, body.encode())
        result = try_parse_facebook_api_error(error)
        assert isinstance(result, FacebookAPIError)
        assert result.error.code == 190

    def test_returns_none_for_non_facebook_errors(self):
        """Non-Facebook error formats return None (no special handling)."""
        # No response body
        assert try_parse_facebook_api_error(HTTPError("Network error", 500)) is None
        # Malformed JSON
        assert try_parse_facebook_api_error(HTTPError("Response:\nnot json", 400, b"not json")) is None
        # Missing error key
        assert try_parse_facebook_api_error(HTTPError('Response:\n{"data": []}', 400, b'{"data": []}')) is None
