"""Unit tests for how the non-insights client handles rate limits."""

import pytest

from source_facebook_marketing_native.client import FacebookAPIClient
from source_facebook_marketing_native.graph_api_client import GraphAPIClient
from source_facebook_marketing_native.models import Campaigns, FacebookRequestParams

from tests.factories import MockHTTPSession, create_facebook_api_http_error


class TestFetchAllRateLimit:
    @pytest.mark.asyncio
    async def test_a_rate_limited_page_is_sent_again(self, mock_log, mock_sleep):
        """Snapshots like `ad_creatives` must finish in one run, so a 613 can't end it."""
        http = MockHTTPSession()
        http.add_response(create_facebook_api_http_error(code=613))
        http.add_response({"data": [{"id": "1"}]})
        client = FacebookAPIClient(GraphAPIClient(http), mock_log)  # type: ignore[arg-type]

        records = [
            record
            async for record in client.fetch_all(
                Campaigns, FacebookRequestParams(fields=["id"]), include_deleted=False
            )
        ]

        assert [record.model_dump()["id"] for record in records] == ["1"]
        assert len(http.requests) == 2
        assert http.requests[0] == http.requests[1]
