"""Unit tests for how the permission lookup handles rate limits."""

import pytest

from source_facebook_marketing_native.graph_api_client import (
    GraphAPIClient,
    RateLimitWaitExceededError,
)
from source_facebook_marketing_native.permissions import PermissionManager

from tests.factories import MockHTTPSession, create_facebook_api_http_error


class TestGetAccountPermissions:
    @pytest.mark.asyncio
    async def test_a_rate_limit_that_never_clears_is_not_mistaken_for_no_permissions(
        self, mock_log, mock_sleep
    ):
        """An empty permission set would filter fields out of every later request."""
        http = MockHTTPSession()
        http.add_handler(r"/me/business_users", lambda request: create_facebook_api_http_error(code=613))
        manager = PermissionManager(GraphAPIClient(http, "https://graph.facebook.com/v21.0"))  # type: ignore[arg-type]

        with pytest.raises(RateLimitWaitExceededError):
            await manager.get_account_permissions(mock_log, "123")
