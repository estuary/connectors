"""
Integration tests for `InsightsScheduler.fetch_insights` with mocked HTTP responses.

These tests validate the orchestration logic, splitting behavior, and error
handling using a MockHTTPSession that simulates Facebook's API behavior.
"""

import asyncio
import json
import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest
from estuary_cdk.http import HTTPError

from source_facebook_marketing_native.edge_client import MAX_500_ERROR_RETRY_ATTEMPTS
from source_facebook_marketing_native.insights import InsightsScheduler
from source_facebook_marketing_native.insights.errors import CannotSplitFurtherError
from source_facebook_marketing_native.models import (
    AdsInsights,
    AdsInsightsAgeAndGender,
    FacebookInsightsResource,
)
from source_facebook_marketing_native.graph_api_client import (
    GraphAPIClient,
    RateLimitWaitExceededError,
)
from source_facebook_marketing_native.insights.field_split import MAX_FIELD_LEAF_RETRIES
from source_facebook_marketing_native.insights.job_client import INSIGHTS_PAGE_SIZE
from source_facebook_marketing_native.insights.runner import MAX_RETRIES
from source_facebook_marketing_native.insights.scheduler import RESULT_QUEUE_MAX_SIZE
from source_facebook_marketing_native.insights.types import TimeRange

from tests.factories import (
    MockHTTPSession,
    create_job_submission_response,
    create_job_status_response,
    create_insights_response,
    create_discovery_response,
    create_data_limit_http_error,
    create_facebook_api_http_error,
    create_reduce_data_http_error,
)


def throttle_requests(mock_http, throttled_method: str, times: int = 5) -> dict[str, int]:
    """Answer each distinct request with a 613 `times` times before the real response.

    The default is more than any retry budget in the runner or field split, so a
    613 that counted as a failed attempt would exhaust it. Returns a counter of
    the 613s sent so a test can check the throttling happened.
    """
    real_request = mock_http.request
    sent: dict[str, int] = {}
    throttled = {"count": 0}

    async def request(log, url, method="GET", params=None, **kwargs):
        key = f"{method} {url} {json.dumps(params, sort_keys=True)}"
        if method == throttled_method and sent.get(key, 0) < times:
            sent[key] = sent.get(key, 0) + 1
            throttled["count"] += 1
            raise create_facebook_api_http_error(
                code=613,
                message="(#613) Calls to this api have exceeded the rate limit.",
            )
        return await real_request(log, url, method=method, params=params, **kwargs)

    mock_http.request = request
    return throttled


def descend_to_single_ad(request: dict[str, Any]) -> dict[str, Any]:
    """Discovery responses that walk account -> campaign -> adset -> ad."""
    params = request.get("params", {})
    if params and "filtering" in params:
        filtering = json.loads(params["filtering"])
        field = filtering[0]["field"]
        if field == "campaign.id":
            return create_discovery_response(["single_adset"], "adset_id")
        elif field == "adset.id":
            return create_discovery_response(["single_ad"], "ad_id")
    return create_discovery_response(["single_campaign"], "campaign_id")


# =============================================================================
# TestSuccessfulJob - Happy Path
# =============================================================================


class TestSuccessfulJob:
    """Test jobs that complete without splitting."""

    @pytest.mark.asyncio
    async def test_account_job_succeeds_first_try(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Account-level job succeeds without any splitting."""
        mock_http.add_response(create_job_submission_response("job_123"))
        mock_http.add_response(create_job_status_response("job_123", "Job Completed"))
        mock_http.add_response(
            create_insights_response(
                [
                    {"impressions": 100, "clicks": 10},
                    {"impressions": 200, "clicks": 20},
                ]
            )
        )

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == 2
        assert results[0]["impressions"] == 100
        assert results[0]["account_id"] == "act_123"
        assert len(mock_http.requests) == 3  # submit, status, results

    @pytest.mark.asyncio
    async def test_handles_pagination(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Correctly handles paginated results."""
        mock_http.add_response(create_job_submission_response("job_456"))
        mock_http.add_response(create_job_status_response("job_456", "Job Completed"))
        mock_http.add_response(
            create_insights_response(
                [{"impressions": 100}],
                next_page="https://graph.facebook.com/v21.0/job_456/insights?cursor=abc",
            )
        )
        mock_http.add_response(
            create_insights_response([{"impressions": 200}, {"impressions": 300}])
        )

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == 3
        assert len(mock_http.requests) == 4  # submit, status, page1, page2


# =============================================================================
# TestErrorHandling - Error Propagation and Retry Behavior
# =============================================================================


class TestErrorHandling:
    """Test error handling and propagation."""

    @pytest.mark.asyncio
    async def test_unknown_error_propagates(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Non-Facebook exceptions propagate without retry/split."""
        mock_http.add_response(RuntimeError("Network failure"))

        with pytest.raises(RuntimeError, match="Network failure"):
            async for _ in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                pass

    @pytest.mark.asyncio
    async def test_job_failed_status_triggers_retry_then_split(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Job Failed status retries MAX_RETRIES times, then splits."""
        job_counter = {"account_submits": 0, "campaign_submits": 0}

        def handle_insights_post(request):
            params = request.get("params", {})
            if params and "filtering" in params:
                job_counter["campaign_submits"] += 1
                return create_job_submission_response(
                    f"campaign_job_{job_counter['campaign_submits']}"
                )
            job_counter["account_submits"] += 1
            return create_job_submission_response(
                f"account_job_{job_counter['account_submits']}"
            )

        def handle_insights_get(request):
            return create_discovery_response(["c1"], "campaign_id")

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            if job_id.startswith("account_job"):
                return create_job_status_response(job_id, "Job Failed", percent=0)
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            return create_insights_response([{"impressions": 100}])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_insights_post, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_insights_get, method="GET")
        mock_http.add_handler(r"/(account_job|campaign_job)[^/]*$", handle_status, method="GET")
        mock_http.add_handler(r"/insights$", handle_results, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert job_counter["account_submits"] == MAX_RETRIES
        assert job_counter["campaign_submits"] >= 1
        assert len(results) >= 1


# =============================================================================
# TestDataLimitError - Immediate Split Without Retries
# =============================================================================


class TestDataLimitError:
    """Test immediate split on data limit errors."""

    @pytest.mark.asyncio
    async def test_data_limit_triggers_immediate_split_without_retries(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Data limit error (code 100, subcode 1487534) splits immediately - no retries."""
        call_count = {"account_submits": 0, "campaign_submits": 0}

        def handle_submit(request):
            params = request.get("params", {})
            if params and "filtering" in params:
                call_count["campaign_submits"] += 1
                return create_job_submission_response(f"campaign_job_{call_count['campaign_submits']}")
            call_count["account_submits"] += 1
            return create_job_submission_response(f"account_job_{call_count['account_submits']}")

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            job_id = request["url"].split("/")[-2]
            if job_id.startswith("account_job"):
                raise create_data_limit_http_error()
            return create_insights_response([{"impressions": 50}])

        def handle_discovery(request):
            return create_discovery_response(["c1", "c2"], "campaign_id")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"_job_\d+$", handle_status, method="GET")
        mock_http.add_handler(r"_job_\d+/insights", handle_results, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        # Key assertion: account job was only submitted ONCE (no retries)
        assert call_count["account_submits"] == 1, "Data limit should not retry"
        assert call_count["campaign_submits"] >= 1, "Should have split to campaigns"
        assert len(results) >= 1


# =============================================================================
# TestRefusedDownloads - Downloads Facebook Refuses as Too Much Data
# =============================================================================


class TestRefusedDownloads:
    """A download Facebook refuses as too much data splits the job right away."""

    @pytest.mark.asyncio
    async def test_refused_download_splits_the_job_right_away(
        self,
        scheduler: InsightsScheduler,
        mock_http: MockHTTPSession,
        mock_log: logging.Logger,
        mock_model: type[FacebookInsightsResource],
        time_range: TimeRange,
        mock_sleep: MagicMock,
    ):
        """The refused job is submitted and downloaded once, then split by campaign."""
        submits = {"account": 0, "campaign": 0}
        downloads: Counter[str] = Counter()

        def handle_submit(request: dict[str, Any]) -> dict[str, Any]:
            if "filtering" in request["params"]:
                submits["campaign"] += 1
                return create_job_submission_response(f"campaign_job_{submits['campaign']}")
            submits["account"] += 1
            return create_job_submission_response(f"account_job_{submits['account']}")

        def handle_results(request: dict[str, Any]) -> dict[str, Any] | Exception:
            job_id = request["url"].split("/")[-2]
            downloads[job_id] += 1
            # Only the first request is refused, so a retried download would
            # get rows instead of splitting the job.
            if job_id.startswith("account_job") and downloads[job_id] == 1:
                return create_reduce_data_http_error()
            return create_insights_response([{"impressions": 50}])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/act_[^/]+/insights$",
            lambda _: create_discovery_response(["c1", "c2"], "campaign_id"),
            method="GET",
        )
        mock_http.add_handler(
            r"_job_\d+$",
            lambda request: create_job_status_response(
                request["url"].split("/")[-1], "Job Completed"
            ),
            method="GET",
        )
        mock_http.add_handler(r"_job_\d+/insights", handle_results, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert submits == {"account": 1, "campaign": 2}
        assert downloads["account_job_1"] == 1
        assert len(results) == 2

    @pytest.mark.asyncio
    async def test_other_server_errors_are_retried_without_a_limit(
        self,
        scheduler: InsightsScheduler,
        mock_http: MockHTTPSession,
        mock_log: logging.Logger,
        mock_model: type[FacebookInsightsResource],
        time_range: TimeRange,
        mock_sleep: MagicMock,
    ):
        """A download keeps retrying other server errors past `EdgeClient`'s limit."""
        failures = MAX_500_ERROR_RETRY_ATTEMPTS + 5
        body = json.dumps(
            {"error": {"code": 2, "message": "Service temporarily unavailable"}}
        )
        submits = {"count": 0}
        downloads = {"count": 0}

        def handle_submit(request: dict[str, Any]) -> dict[str, Any]:
            submits["count"] += 1
            return create_job_submission_response("job_456")

        def handle_results(request: dict[str, Any]) -> dict[str, Any] | Exception:
            downloads["count"] += 1
            if downloads["count"] <= failures:
                return HTTPError(message="Encountered HTTP error status 500.", code=500, body=body.encode())
            return create_insights_response([{"impressions": 50}])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/job_456$",
            lambda _: create_job_status_response("job_456", "Job Completed"),
            method="GET",
        )
        mock_http.add_handler(r"/job_456/insights", handle_results, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert [r["impressions"] for r in results] == [50]
        assert submits["count"] == 1
        assert downloads["count"] == failures + 1

    @pytest.mark.asyncio
    async def test_refused_one_ad_one_day_job_splits_its_fields(
        self,
        scheduler: InsightsScheduler,
        mock_http: MockHTTPSession,
        mock_log: logging.Logger,
        mock_model: type[FacebookInsightsResource],
        time_range: TimeRange,
        mock_sleep: MagicMock,
    ):
        """Every field arrives when Facebook only refuses jobs that ask for all of them."""
        all_fields = set(mock_model.fields)
        fields_by_job: dict[str, set[str]] = {}
        downloads: Counter[str] = Counter()

        def handle_submit(request: dict[str, Any]) -> dict[str, Any]:
            job_id = f"job_{len(fields_by_job) + 1}"
            fields_by_job[job_id] = set(request["params"]["fields"].split(","))
            return create_job_submission_response(job_id)

        def handle_results(request: dict[str, Any]) -> dict[str, Any] | Exception:
            job_id = request["url"].split("/")[-2]
            fields = fields_by_job[job_id]
            downloads[job_id] += 1
            # Only the first request is refused, so a retried download would
            # get rows instead of splitting the job's fields.
            if fields == all_fields and downloads[job_id] == 1:
                return create_reduce_data_http_error()
            row: dict[str, Any] = {"ad_id": "single_ad", "date_start": "2024-01-01"}
            for name in fields - {"account_id", "ad_id", "date_start"}:
                row[name] = f"{name}_value"
            return create_insights_response([row])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/act_[^/]+/insights$", descend_to_single_ad, method="GET"
        )
        mock_http.add_handler(
            r"job_\d+$",
            lambda request: create_job_status_response(
                request["url"].split("/")[-1], "Job Completed"
            ),
            method="GET",
        )
        mock_http.add_handler(r"job_\d+/insights", handle_results, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == 1
        assert results[0]["impressions"] == "impressions_value"
        assert results[0]["clicks"] == "clicks_value"
        assert any(fields != all_fields for fields in fields_by_job.values())


# =============================================================================
# TestJobSplitting - Splitting Behavior
# =============================================================================


class TestJobSplitting:
    """Test splitting behavior on job failures."""

    @pytest.mark.asyncio
    async def test_verifies_filtering_params_on_split(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Verify split jobs include correct filtering parameters."""
        submitted_requests = []

        def handle_submit(request):
            submitted_requests.append(request)
            params = request.get("params", {})
            if params and "filtering" in params:
                return create_job_submission_response("campaign_job_1")
            return create_job_submission_response("account_job_1")

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            if job_id == "account_job_1":
                return create_job_status_response(job_id, "Job Failed")
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            return create_insights_response([{"impressions": 100}])

        def handle_discovery(request):
            return create_discovery_response(["campaign_1", "campaign_2"], "campaign_id")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"_job_\d+/insights$", handle_results, method="GET")
        mock_http.add_handler(r"_job_\d+$", handle_status, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        campaign_submissions = [
            r for r in submitted_requests
            if r.get("params") and "filtering" in r["params"]
        ]

        assert len(campaign_submissions) >= 1
        for sub in campaign_submissions:
            filtering = json.loads(sub["params"]["filtering"])
            assert filtering[0]["field"] == "campaign.id"
            assert filtering[0]["operator"] == "IN"

    @pytest.mark.asyncio
    async def test_binary_split_at_campaign_level(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """When account fails and discovers 4 campaigns, binary splits to 2x2."""
        submitted_filters = []
        job_counter = {"value": 0}

        def handle_submit(request):
            job_counter["value"] += 1
            params = request.get("params", {})
            if params and "filtering" in params:
                filtering = json.loads(params["filtering"])
                submitted_filters.append(filtering[0])
                return create_job_submission_response(f"campaign_job_{job_counter['value']}")
            return create_job_submission_response(f"account_job_{job_counter['value']}")

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            if job_id.startswith("account_job"):
                return create_job_status_response(job_id, "Job Failed")
            # All campaign jobs succeed
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            return create_insights_response([{"impressions": 100}])

        def handle_discovery(request):
            return create_discovery_response(["c1", "c2", "c3", "c4"], "campaign_id")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"_job_\d+/insights$", handle_results, method="GET")
        mock_http.add_handler(r"_job_\d+$", handle_status, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        # Account fails, discovers 4 campaigns, immediately binary splits to 2x2
        # (no 4-campaign job is ever submitted - split happens at discovery time)
        two_campaign_filters = [f for f in submitted_filters if len(f["value"]) == 2]
        assert len(two_campaign_filters) == 2, "Should split 4 campaigns into 2 jobs of 2"

        # Verify the split is correct: [c1,c2] and [c3,c4]
        all_campaign_ids = set()
        for f in two_campaign_filters:
            all_campaign_ids.update(f["value"])
        assert all_campaign_ids == {"c1", "c2", "c3", "c4"}, "All campaigns should be covered"

        # Should have results from both split jobs
        assert len(results) == 2

    @pytest.mark.asyncio
    async def test_full_hierarchy_descent(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Test full descent: Account -> Campaign -> AdSet -> Ad (single entities)."""
        discovery_calls = []

        def handle_submit(request):
            return create_job_submission_response(f"job_{len(discovery_calls)}")

        def handle_status(request):
            # All jobs fail to force descent
            job_id = request["url"].split("/")[-1]
            return create_job_status_response(job_id, "Job Failed")

        def handle_discovery(request):
            params = request.get("params", {})
            if params and "filtering" in params:
                filtering = json.loads(params["filtering"])
                field = filtering[0]["field"]
                discovery_calls.append(field)
                if field == "campaign.id":
                    # Single campaign -> descend to adsets
                    return create_discovery_response(["single_adset"], "adset_id")
                elif field == "adset.id":
                    # Single adset -> descend to ads
                    return create_discovery_response(["single_ad"], "ad_id")
            # Account level -> single campaign
            discovery_calls.append("account")
            return create_discovery_response(["single_campaign"], "campaign_id")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"/job_", handle_status, method="GET")

        # Every job fails, so the single ad ends up with no fetchable field and
        # the capture stops rather than advancing past it.
        with pytest.raises(CannotSplitFurtherError):
            async for _ in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                pass

        # Verify we descended through the full hierarchy
        # Note: ad.id level doesn't call discovery - a single ad is split by
        # field set instead.
        assert "account" in discovery_calls, "Should discover campaigns at account level"
        assert "campaign.id" in discovery_calls, "Should discover adsets for campaign"
        assert "adset.id" in discovery_calls, "Should discover ads for adset"


# =============================================================================
# TestAtomicFailure - Terminal Failure Cases
# =============================================================================


class TestAtomicFailure:
    """Test behavior when splitting is no longer possible."""

    @pytest.mark.asyncio
    async def test_entity_unfetchable_at_any_granularity_fails_the_capture(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """An entity that yields no field at all must stop the capture.

        Dropping some fields is expected. Facebook refusing every field of a
        single entity is not something splitting explains, so the cursor must
        not advance past data we never obtained.
        """

        def handle_submit(request):
            return create_job_submission_response("job_1")

        def handle_status(request):
            return create_job_status_response("job_1", "Job Failed")

        def handle_discovery(request):
            params = request.get("params", {})
            if params and "filtering" in params:
                filtering = json.loads(params["filtering"])
                field = filtering[0]["field"]
                if field == "campaign.id":
                    return create_discovery_response(["single_adset"], "adset_id")
                elif field == "adset.id":
                    return create_discovery_response(["single_ad"], "ad_id")
            return create_discovery_response(["single_campaign"], "campaign_id")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"/job_", handle_status, method="GET")

        # Every request fails, so every field is dropped and nothing is left to
        # emit. That is a broken entity, not degradation.
        with pytest.raises(CannotSplitFurtherError):
            async for _ in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                pass

    @pytest.mark.asyncio
    async def test_empty_discovery_results(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Account job fails, campaign discovery returns empty list - completes gracefully."""

        def handle_submit(request):
            return create_job_submission_response("job_1")

        def handle_status(request):
            return create_job_status_response("job_1", "Job Failed")

        def handle_discovery(request):
            return create_discovery_response([], "campaign_id")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"/job_", handle_status, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "bad_row",
        [{}, {"campaign_id": None}, {"campaign_id": ""}],
        ids=["missing", "null", "empty"],
    )
    async def test_lookup_row_without_an_id_fails(
        self,
        bad_row: dict[str, str | None],
        scheduler,
        mock_http,
        mock_log,
        mock_model,
        time_range,
        mock_sleep,
    ):
        """A lookup row without the entity's ID fails the fetch before any of the lookup's entities get a job."""
        child_filters: list[str] = []

        def handle_submit(request):
            params = request.get("params") or {}
            if "filtering" in params:
                child_filters.append(params["filtering"])
            return create_job_submission_response("job_1")

        def handle_status(request):
            return create_job_status_response("job_1", "Job Failed")

        def handle_discovery(request):
            row = {"date_start": "2024-01-01", "date_stop": "2024-01-01"}
            return {"data": [{**row, "campaign_id": "c1"}, {**row, **bad_row}]}

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"/job_", handle_status, method="GET")

        with pytest.raises(RuntimeError, match="campaign_id"):
            async for _ in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                pass

        assert child_filters == []


# =============================================================================
# TestFieldSplitting - Recovering Atomic Jobs By Splitting Their Field Set
# =============================================================================


class TestFieldSplitting:
    """A single ad that fails is retried with progressively fewer fields."""

    def _wire(
        self,
        mock_http,
        failing_fields: set[str],
        submits: dict,
        segments: list[dict[str, str]] | None = None,
    ):
        """Fail any job requesting one of `failing_fields`; succeed otherwise.

        Rows carry the primary key columns so merged records can be checked.
        `segments` stands in for Facebook's breakdown columns: each entry
        becomes one more row per job, carrying its own metric values, the way
        a breakdown stream returns one row per age/gender combination.
        """

        def handle_submit(request):
            params = request.get("params", {})
            requested = set(params.get("fields", "").split(","))
            submits["count"] += 1
            submits.setdefault("field_sets", []).append(requested)
            job_id = f"job_{submits['count']}"
            submits[job_id] = requested
            return create_job_submission_response(job_id)

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            if submits.get(job_id, set()) & failing_fields:
                return create_job_status_response(
                    job_id, "Job Failed", percent=0,
                    error_code=2, error_subcode=1504044,
                )
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            job_id = request["url"].split("/")[-2]
            requested = submits.get(job_id, set())
            metrics = sorted(requested - {"account_id", "ad_id", "date_start"})
            rows = []
            for index, segment in enumerate(segments or [{}]):
                row = {"ad_id": "single_ad", "date_start": "2024-01-01", **segment}
                for name in metrics:
                    row[name] = f"{name}_value_{index}"
                rows.append(row)
            return create_insights_response(rows)

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/act_[^/]+/insights$", descend_to_single_ad, method="GET"
        )
        mock_http.add_handler(r"job_\d+$", handle_status, method="GET")
        mock_http.add_handler(r"job_\d+/insights", handle_results, method="GET")

    @pytest.mark.asyncio
    async def test_recovers_every_field_that_can_be_fetched(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Only the offending field is lost; the rest are merged into one record.

        This is the whole point of field splitting: a single ad whose `actions`
        array explodes should cost that one field, not the entire ad-day.
        """
        submits = {"count": 0}
        self._wire(mock_http, failing_fields={"impressions"}, submits=submits)

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == 1, "parts must re-join into a single record"
        record = results[0]
        assert record["clicks"] == "clicks_value_0", "fetchable field survives"
        assert "impressions" not in record, "unfetchable field is dropped"
        # Primary keys ride along in every part, so they are always present.
        assert record["ad_id"] == "single_ad"
        assert record["date_start"] == "2024-01-01"
        assert record["account_id"] == "act_123"

    @pytest.mark.asyncio
    async def test_runs_with_one_download_slot(
        self, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """A field split never waits for a download slot while it holds one."""
        scheduler = InsightsScheduler(
            graph_api=GraphAPIClient(mock_http, base_url="https://graph.facebook.com/v21.0"),
            max_concurrent_downloads=1,
        )
        submits = {"count": 0}
        self._wire(mock_http, failing_fields={"impressions"}, submits=submits)

        async def consume() -> list[dict[str, Any]]:
            return [
                record
                async for record in scheduler.fetch_insights(
                    mock_log, mock_model, "act_123", time_range
                )
            ]

        # The timeout fails the test instead of letting it hang if the split
        # waits for the only slot while holding it.
        results = await asyncio.wait_for(consume(), timeout=5)

        assert len(results) == 1

    @pytest.mark.asyncio
    async def test_rate_limited_submissions_do_not_cost_a_field(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """A rate limit is waited out, so it never counts as a failed field set.

        Every submission gets several 613s before it succeeds. If a 613 counted
        as a failure, the retries would run out and the fetchable fields would
        be dropped along with `impressions`.
        """
        submits = {"count": 0}
        self._wire(mock_http, failing_fields={"impressions"}, submits=submits)
        throttled = throttle_requests(mock_http, "POST")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert throttled["count"] > 0
        assert len(results) == 1
        assert results[0]["clicks"] == "clicks_value_0"
        assert "impressions" not in results[0], "a real field failure is still dropped"

    @pytest.mark.asyncio
    async def test_leaf_retries_before_declaring_a_field_unfetchable(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Dropping a field is irreversible, so the leaf gets a second chance."""
        submits = {"count": 0}
        self._wire(mock_http, failing_fields={"impressions"}, submits=submits)

        async for _ in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            pass

        single_field_attempts = [
            fields
            for fields in submits["field_sets"]
            if fields - {"account_id", "ad_id", "date_start"} == {"impressions"}
        ]
        assert len(single_field_attempts) == MAX_FIELD_LEAF_RETRIES

    @pytest.mark.asyncio
    async def test_reproduces_measured_behaviour_for_the_real_model(
        self, scheduler, mock_http, mock_log, time_range, mock_sleep
    ):
        """Pin the algorithm to what was measured against the live API.

        Probing ad 6947535033445 (account 174802123, 2026-01-11) with the real
        AdsInsights field set recovered 47 of 48 fields, with `actions` alone
        irreducibly unfetchable.
        """
        submits = {"count": 0}
        self._wire(mock_http, failing_fields={"actions"}, submits=submits)

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, AdsInsights, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == 1
        record = results[0]

        assert "actions" not in record, "the one unfetchable field is dropped"
        recovered = {f for f in AdsInsights.fields if f in record}
        assert len(recovered) == len(AdsInsights.fields) - 1
        assert set(AdsInsights.fields) - recovered == {"actions"}

    @pytest.mark.asyncio
    async def test_breakdown_rows_survive_field_splitting(
        self, scheduler, mock_http, mock_log, time_range, mock_sleep
    ):
        """A breakdown stream keeps one record per segment, not one per ad-day.

        Parts are joined on the model's whole primary key, which for
        ads_insights_age_and_gender includes the `age` and `gender` breakdown
        columns. Those never appear in `fields` - Facebook rejects them there,
        and returns them because `breakdowns` is set - so joining on only the
        requestable keys would collapse every segment of an ad-day into one
        record and let the cursor advance past the rest.
        """
        segments = [
            {"age": "25-34", "gender": "male"},
            {"age": "25-34", "gender": "female"},
            {"age": "35-44", "gender": "male"},
        ]
        submits = {"count": 0}
        self._wire(
            mock_http,
            failing_fields={"actions"},
            submits=submits,
            segments=segments,
        )

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, AdsInsightsAgeAndGender, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == len(segments), "every segment must survive the join"
        by_segment = {(r["age"], r["gender"]): r for r in results}
        assert set(by_segment) == {(s["age"], s["gender"]) for s in segments}

        # Each segment keeps its own values rather than another segment's, and
        # loses only the field Facebook refused.
        for index, segment in enumerate(segments):
            record = by_segment[(segment["age"], segment["gender"])]
            assert record["impressions"] == f"impressions_value_{index}"
            assert record["clicks"] == f"clicks_value_{index}"
            assert "actions" not in record

        # The breakdown columns must never be requested as fields.
        for field_set in submits["field_sets"]:
            assert not field_set & {"age", "gender"}

    @pytest.mark.asyncio
    async def test_rows_missing_a_key_column_fail_rather_than_collapse(
        self, scheduler, mock_http, mock_log, time_range, mock_sleep
    ):
        """Facebook omitting a key column must fail the day, not merge blindly.

        Rows that do not carry `gender` cannot be told apart, so merging them
        would collapse unrelated segments into one record and report success.
        A custom insights model would not even reject the result downstream,
        because its breakdown columns are optional.
        """
        submits = {"count": 0}
        self._wire(
            mock_http,
            # Forces the descent to a single ad and then the field split, which
            # is the only path that merges parts and so the only one that joins.
            failing_fields={"actions"},
            submits=submits,
            # The second segment's rows come back without `gender`.
            segments=[{"age": "25-34", "gender": "male"}, {"age": "35-44"}],
        )

        with pytest.raises(CannotSplitFurtherError, match=r"\['gender'\]"):
            async for _ in scheduler.fetch_insights(
                mock_log, AdsInsightsAgeAndGender, "act_123", time_range
            ):
                pass

    @pytest.mark.asyncio
    async def test_chunk_that_returns_no_rows_is_reported_as_degraded(
        self,
        scheduler,
        mock_http,
        mock_log,
        mock_model,
        time_range,
        mock_sleep,
        caplog,
    ):
        """A chunk that succeeds with no rows still lost its fields.

        The bisect only recurses on failure, so a chunk that comes back empty is
        terminal: its fields are simply absent from the merged records. That is
        the same loss as a field Facebook refused to report on, and has to be
        counted the same way - otherwise the capture claims complete data for
        the window while quietly missing columns.
        """
        submits = {"count": 0}

        def handle_submit(request):
            params = request.get("params", {})
            submits["count"] += 1
            job_id = f"job_{submits['count']}"
            submits[job_id] = set(params.get("fields", "").split(","))
            return create_job_submission_response(job_id)

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            # Only the full field set fails, forcing the split into halves.
            if len(submits.get(job_id, set())) == len(mock_model.fields):
                return create_job_status_response(
                    job_id, "Job Failed", percent=0,
                    error_code=2, error_subcode=1504044,
                )
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            job_id = request["url"].split("/")[-2]
            requested = submits.get(job_id, set())
            # The clicks half succeeds but returns nothing at all.
            if "clicks" in requested:
                return create_insights_response([])
            return create_insights_response(
                [{"ad_id": "single_ad", "date_start": "2024-01-01", "impressions": 100}]
            )

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/act_[^/]+/insights$", descend_to_single_ad, method="GET"
        )
        mock_http.add_handler(r"job_\d+$", handle_status, method="GET")
        mock_http.add_handler(r"job_\d+/insights", handle_results, method="GET")

        with caplog.at_level(logging.WARNING):
            results = []
            async for record in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                results.append(record)

        # The fetchable half is still delivered; only `clicks` is missing.
        assert len(results) == 1
        assert results[0]["impressions"] == 100
        assert "clicks" not in results[0]

        degraded = [
            record
            for record in caplog.records
            if record.getMessage().startswith("Incomplete data")
        ]
        assert len(degraded) == 1, "the loss must be reported once for the window"
        assert degraded[0].unfetched_fields == ["clicks"]

    @pytest.mark.asyncio
    async def test_entity_with_no_activity_is_not_treated_as_broken(
        self,
        scheduler,
        mock_http,
        mock_log,
        mock_model,
        time_range,
        mock_sleep,
        caplog,
    ):
        """Zero records is legitimate when every field was fetchable.

        The failure condition is "no field could be fetched", not "no records
        came back" - an ad that simply had no activity in the window returns
        nothing, and must not be mistaken for one Facebook refuses to report on.
        """
        submits = {"count": 0}

        def handle_submit(request):
            params = request.get("params", {})
            submits["count"] += 1
            job_id = f"job_{submits['count']}"
            submits[job_id] = set(params.get("fields", "").split(","))
            return create_job_submission_response(job_id)

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            # Only the full field set fails, forcing a split; halves succeed.
            if len(submits.get(job_id, set())) == len(mock_model.fields):
                return create_job_status_response(
                    job_id, "Job Failed", percent=0,
                    error_code=2, error_subcode=1504044,
                )
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            return create_insights_response([])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/act_[^/]+/insights$", descend_to_single_ad, method="GET"
        )
        mock_http.add_handler(r"job_\d+$", handle_status, method="GET")
        mock_http.add_handler(r"job_\d+/insights", handle_results, method="GET")

        with caplog.at_level(logging.WARNING):
            results = []
            async for record in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                results.append(record)

        assert results == []

        # Every chunk was empty, so there is no asymmetry to report: the ad had
        # no activity, which is not the same as data we failed to obtain.
        assert not [
            record
            for record in caplog.records
            if record.getMessage().startswith("Incomplete data")
        ]

    @pytest.mark.asyncio
    async def test_all_fields_fetchable_after_split_loses_nothing(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """When only the full field set is too large, no data is lost at all."""
        submits = {"count": 0}
        # Fails only when both metrics are requested together.
        original_add = mock_http.add_handler

        def handle_submit(request):
            params = request.get("params", {})
            requested = set(params.get("fields", "").split(","))
            submits["count"] += 1
            job_id = f"job_{submits['count']}"
            submits[job_id] = requested
            return create_job_submission_response(job_id)

        def handle_status(request):
            job_id = request["url"].split("/")[-1]
            requested = submits.get(job_id, set())
            if {"impressions", "clicks"} <= requested:
                return create_job_status_response(
                    job_id, "Job Failed", percent=0,
                    error_code=2, error_subcode=1504044,
                )
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request):
            job_id = request["url"].split("/")[-2]
            requested = submits.get(job_id, set())
            row = {"ad_id": "single_ad", "date_start": "2024-01-01"}
            for name in requested - {"account_id", "ad_id", "date_start"}:
                row[name] = f"{name}_value"
            return create_insights_response([row])

        original_add(r"/act_[^/]+/insights$", handle_submit, method="POST")
        original_add(r"/act_[^/]+/insights$", descend_to_single_ad, method="GET")
        original_add(r"job_\d+$", handle_status, method="GET")
        original_add(r"job_\d+/insights", handle_results, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert len(results) == 1
        assert results[0]["impressions"] == "impressions_value"
        assert results[0]["clicks"] == "clicks_value"


# =============================================================================
# TestDateSplitting - Splitting A Single Ad's Job By Date Before Its Fields
# =============================================================================


@dataclass
class SubmittedJob:
    """What one job submission asked Facebook for."""

    fields: set[str]
    since: str
    until: str
    filtering: str | None

    def days(self) -> int:
        return (date.fromisoformat(self.until) - date.fromisoformat(self.since)).days + 1


class TestDateSplitting:
    """A single ad whose job keeps failing is split by date before its fields."""

    @staticmethod
    def _wire(
        mock_http: MockHTTPSession,
        fails: Callable[[SubmittedJob], bool],
        failure: str,
    ) -> list[SubmittedJob]:
        """Fail any job for which `fails(job)` is true, and succeed otherwise.

        `failure` picks how the job fails: "job_failed" fails it while it's
        polled, and "data_limit" rejects its submission with the data-limit
        error. A job that succeeds returns one row per day of its range, with
        a value for every field it asked for. Returns every job submitted.
        """
        submitted: list[SubmittedJob] = []

        def handle_submit(request: dict[str, Any]) -> dict[str, str] | HTTPError:
            params = request["params"]
            time_range = json.loads(params["time_range"])
            job = SubmittedJob(
                fields=set(params["fields"].split(",")),
                since=time_range["since"],
                until=time_range["until"],
                filtering=params.get("filtering"),
            )
            submitted.append(job)
            if failure == "data_limit" and fails(job):
                return create_data_limit_http_error()
            return create_job_submission_response(f"job_{len(submitted)}")

        def job_for(job_id: str) -> SubmittedJob:
            return submitted[int(job_id.removeprefix("job_")) - 1]

        def handle_status(request: dict[str, Any]) -> dict[str, Any]:
            job_id = request["url"].split("/")[-1]
            if fails(job_for(job_id)):
                return create_job_status_response(
                    job_id, "Job Failed", percent=0,
                    error_code=2, error_subcode=1504044,
                )
            return create_job_status_response(job_id, "Job Completed")

        def handle_results(request: dict[str, Any]) -> dict[str, Any]:
            job = job_for(request["url"].split("/")[-2])
            metrics = sorted(job.fields - {"account_id", "ad_id", "date_start"})
            start = date.fromisoformat(job.since)
            rows: list[dict[str, Any]] = []
            for offset in range(job.days()):
                day = (start + timedelta(days=offset)).isoformat()
                row = {"ad_id": "single_ad", "date_start": day}
                for name in metrics:
                    row[name] = f"{name}_{day}"
                rows.append(row)
            return create_insights_response(rows)

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/act_[^/]+/insights$", descend_to_single_ad, method="GET"
        )
        mock_http.add_handler(r"job_\d+$", handle_status, method="GET")
        mock_http.add_handler(r"job_\d+/insights", handle_results, method="GET")
        return submitted

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "failure, attempts",
        [("job_failed", MAX_RETRIES), ("data_limit", 1)],
    )
    async def test_long_single_ad_job_splits_by_date_until_it_succeeds(
        self,
        failure: str,
        attempts: int,
        scheduler: InsightsScheduler,
        mock_http: MockHTTPSession,
        mock_log: logging.Logger,
        mock_model: type[FacebookInsightsResource],
        mock_sleep: MagicMock,
    ):
        """Every day arrives once with every field, and no field split runs."""
        submitted = self._wire(mock_http, lambda job: job.days() > 3, failure)

        results: list[dict[str, Any]] = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", {"since": "2024-01-01", "until": "2024-01-10"}
        ):
            results.append(record)

        assert sorted(r["date_start"] for r in results) == [
            f"2024-01-{day:02d}" for day in range(1, 11)
        ]
        for record in results:
            assert set(mock_model.fields) <= set(record), record["date_start"]

        assert all(job.fields == set(mock_model.fields) for job in submitted)

        # Each job that kept failing, including each half of a date split, used
        # its whole retry budget before it split.
        failed = Counter(
            (job.filtering, job.since, job.until) for job in submitted if job.days() > 3
        )
        ad_ranges = {key[1:] for key in failed if key[0] and "ad.id" in key[0]}
        assert ad_ranges == {
            ("2024-01-01", "2024-01-10"),
            ("2024-01-01", "2024-01-05"),
            ("2024-01-06", "2024-01-10"),
        }
        assert set(failed.values()) == {attempts}

    @pytest.mark.asyncio
    async def test_one_day_job_that_still_fails_splits_its_fields(
        self,
        scheduler: InsightsScheduler,
        mock_http: MockHTTPSession,
        mock_log: logging.Logger,
        mock_model: type[FacebookInsightsResource],
        mock_sleep: MagicMock,
    ):
        """A field Facebook can't report on one day is dropped from that day only."""
        submitted = self._wire(
            mock_http,
            lambda job: "impressions" in job.fields and job.since <= "2024-01-03" <= job.until,
            "job_failed",
        )

        results: list[dict[str, Any]] = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", {"since": "2024-01-01", "until": "2024-01-04"}
        ):
            results.append(record)

        by_day = {record["date_start"]: record for record in results}
        assert len(results) == 4
        assert sorted(by_day) == ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"]

        assert "impressions" not in by_day["2024-01-03"]
        assert by_day["2024-01-03"]["clicks"] == "clicks_2024-01-03"
        for day in ["2024-01-01", "2024-01-02", "2024-01-04"]:
            assert by_day[day]["impressions"] == f"impressions_{day}"

        field_split_jobs = [
            job for job in submitted if job.fields != set(mock_model.fields)
        ]
        assert field_split_jobs
        assert all(
            (job.since, job.until) == ("2024-01-03", "2024-01-03")
            for job in field_split_jobs
        )


# =============================================================================
# TestRateLimitedRequests - Wait and retry on error 613
# =============================================================================


class TestRateLimitedRequests:
    """A request Facebook rate limits is sent again instead of failing the job."""

    @pytest.mark.asyncio
    async def test_throttled_job_does_not_use_up_its_attempts(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Waiting out a 613 leaves the retry budget alone, so the job is not split."""
        mock_http.add_response(create_job_submission_response("job_123"))
        mock_http.add_response(create_job_status_response("job_123", "Job Completed"))
        mock_http.add_response(create_insights_response([{"impressions": 100}]))
        throttled = throttle_requests(mock_http, "POST")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert throttled["count"] == 5
        assert len(results) == 1
        assert not any(
            (r["params"] or {}).get("filtering") for r in mock_http.requests
        ), "a throttled job must not be split"

    @pytest.mark.asyncio
    async def test_giving_up_fails_the_task_instead_of_splitting_the_job(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """A request throttled for too long ends the task, not the field set."""
        throttle_requests(mock_http, "POST", times=10**6)

        with pytest.raises(RateLimitWaitExceededError):
            async for _ in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                pass

    @pytest.mark.asyncio
    async def test_throttled_entity_discovery_is_retried(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Splitting a job lists its entities, and a 613 there must not end the task."""

        def handle_submit(request):
            params = request.get("params", {})
            kind = "child" if params and "filtering" in params else "account"
            return create_job_submission_response(f"{kind}_job")

        def handle_status(request):
            if request["url"].endswith("account_job"):
                return create_job_status_response("account_job", "Job Failed", percent=0)
            return create_job_status_response("child_job", "Job Completed")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(
            r"/act_[^/]+/insights$",
            lambda request: create_discovery_response(["c1"], "campaign_id"),
            method="GET",
        )
        mock_http.add_handler(
            r"/child_job/insights",
            lambda request: create_insights_response([{"impressions": 100}]),
            method="GET",
        )
        mock_http.add_handler(r"/(account|child)_job$", handle_status, method="GET")
        throttled = throttle_requests(mock_http, "GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert throttled["count"] > 0
        assert len(results) == 1


# =============================================================================
# TestConcurrency - Semaphore and Multi-Account
# =============================================================================


class TestConcurrency:
    """Test concurrent job execution and account isolation."""

    @pytest.mark.asyncio
    async def test_respects_semaphore_limit(
        self, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Verify concurrent jobs don't exceed semaphore limit."""
        test_max_concurrent = 5
        scheduler = InsightsScheduler(
            graph_api=GraphAPIClient(mock_http, base_url="https://graph.facebook.com/v21.0"),
            max_concurrent_jobs=test_max_concurrent,
        )
        semaphore = scheduler._account_semaphore("act_123")

        many_campaigns = [f"c{i}" for i in range(20)]
        jobs = {"started": 0, "running": 0, "max_running": 0}
        # Each job's status check waits until no more jobs can start, which
        # happens once every slot holds a running job or every job has started.
        # So jobs overlap as much as the limit allows. Without the limit, all of
        # them would run at once.
        no_more_can_start = asyncio.Event()

        def handle_submit(request):
            params = request.get("params") or {}
            campaigns = json.loads(params["filtering"])[0]["value"] if "filtering" in params else []
            if len(campaigns) != 1:
                # Splitting down to one campaign per job makes more jobs than the limit.
                return create_data_limit_http_error()
            jobs["started"] += 1
            jobs["running"] += 1
            jobs["max_running"] = max(jobs["max_running"], jobs["running"])
            slots_full = jobs["running"] >= test_max_concurrent and semaphore.locked()
            if slots_full or jobs["started"] == len(many_campaigns):
                no_more_can_start.set()
            return create_job_submission_response(f"campaign_job_{jobs['started']}")

        async def handle_status(request):
            # The timeout fails the test instead of letting it hang if fewer
            # jobs than the limit ever run at once.
            await asyncio.wait_for(no_more_can_start.wait(), timeout=5)
            return create_job_status_response(request["url"].split("/")[-1], "Job Completed")

        def handle_results(request):
            jobs["running"] -= 1
            return create_insights_response([{"impressions": 1}])

        def handle_discovery(request):
            return create_discovery_response(many_campaigns, "campaign_id")

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"_job_\d+/insights$", handle_results, method="GET")
        mock_http.add_handler(r"/campaign_job_\d+$", handle_status, method="GET")

        results = []
        async for record in scheduler.fetch_insights(
            mock_log, mock_model, "act_123", time_range
        ):
            results.append(record)

        assert jobs["max_running"] == test_max_concurrent
        assert len(results) == len(many_campaigns)

    @pytest.mark.asyncio
    async def test_limits_downloads_across_accounts(
        self, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Jobs for different accounts share the capture's download limit."""
        max_downloads = 2
        accounts = ["1", "2", "3", "4"]
        scheduler = InsightsScheduler(
            graph_api=GraphAPIClient(mock_http, base_url="https://graph.facebook.com/v21.0"),
            max_concurrent_downloads=max_downloads,
        )
        polled = {"count": 0}
        downloads = {"running": 0, "max_running": 0}
        # A job polls before it asks for a download slot. So once every job has
        # polled, each one is either downloading or waiting for a slot, and
        # downloads overlap as much as the limit allows. Without the limit,
        # every job would download at once.
        all_polled = asyncio.Event()

        def handle_submit(request):
            account = request["url"].split("/")[-2]
            return create_job_submission_response(f"job_{account}")

        def handle_status(request):
            polled["count"] += 1
            if polled["count"] == len(accounts):
                all_polled.set()
            return create_job_status_response(request["url"].split("/")[-1], "Job Completed")

        async def handle_results(request):
            downloads["running"] += 1
            downloads["max_running"] = max(downloads["max_running"], downloads["running"])
            await asyncio.wait_for(all_polled.wait(), timeout=5)
            downloads["running"] -= 1
            return create_insights_response([{"impressions": 1}])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/job_act_\d+/insights$", handle_results, method="GET")
        mock_http.add_handler(r"/job_act_\d+$", handle_status, method="GET")

        async def consume(account_id: str) -> list[dict[str, Any]]:
            return [
                record
                async for record in scheduler.fetch_insights(
                    mock_log, mock_model, account_id, time_range
                )
            ]

        results = await asyncio.gather(*(consume(a) for a in accounts))

        assert downloads["max_running"] == max_downloads
        assert [len(r) for r in results] == [1] * len(accounts)

    @pytest.mark.asyncio
    async def test_limits_rows_waiting_to_be_emitted(
        self, scheduler, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """A job downloads its next page only once the caller has taken enough rows."""
        pages = 10
        served = {"rows": 0}

        def handle_results(request: dict[str, Any]):
            url = request["url"]
            page = int(url.split("page=")[1]) if "page=" in url else 0
            served["rows"] += INSIGHTS_PAGE_SIZE
            next_page = None
            if page + 1 < pages:
                next_page = f"https://graph.facebook.com/v21.0/job_456/insights?page={page + 1}"
            return create_insights_response(
                [{"impressions": 1}] * INSIGHTS_PAGE_SIZE, next_page=next_page
            )

        mock_http.add_handler(
            r"/act_[^/]+/insights$",
            lambda _: create_job_submission_response("job_456"),
            method="POST",
        )
        mock_http.add_handler(r"/job_456/insights", handle_results, method="GET")
        mock_http.add_handler(
            r"/job_456$",
            lambda _: create_job_status_response("job_456", "Job Completed"),
            method="GET",
        )

        async def consume() -> int:
            received = 0
            async for _ in scheduler.fetch_insights(
                mock_log, mock_model, "act_123", time_range
            ):
                received += 1
                waiting = served["rows"] - received
                assert waiting <= RESULT_QUEUE_MAX_SIZE + INSIGHTS_PAGE_SIZE
            return received

        # The timeout fails the test instead of letting it hang if a job waiting
        # for room in the queue keeps the generator from waking.
        received = await asyncio.wait_for(consume(), timeout=5)

        assert received == pages * INSIGHTS_PAGE_SIZE

    @pytest.mark.asyncio
    async def test_multiple_accounts_independent_execution(
        self, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """Each account has its own limit, so one account's jobs don't wait on another's."""
        scheduler = InsightsScheduler(
            graph_api=GraphAPIClient(mock_http, base_url="https://graph.facebook.com/v21.0"),
            max_concurrent_jobs=1,
        )
        impressions = {"111": 1000, "222": 2000}
        submitted: set[str] = set()
        both_submitted = asyncio.Event()

        def handle_submit(request: dict[str, Any]):
            account = request["url"].split("/")[-2].rsplit("_", 1)[-1]
            submitted.add(account)
            if len(submitted) == len(impressions):
                both_submitted.set()
            return create_job_submission_response(f"job_{account}")

        async def handle_status(request: dict[str, Any]):
            # Each account's job only finishes once the other account's job has
            # started. If the accounts shared one slot, the second job couldn't
            # start, and this would time out.
            await asyncio.wait_for(both_submitted.wait(), timeout=5)
            return create_job_status_response(request["url"].split("/")[-1], "Job Completed")

        def handle_results(request: dict[str, Any]):
            account = request["url"].split("/")[-2].removeprefix("job_")
            return create_insights_response([{"impressions": impressions[account]}])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/job_\d+/insights$", handle_results, method="GET")
        mock_http.add_handler(r"/job_\d+$", handle_status, method="GET")

        async def fetch(account_id):
            results = []
            async for record in scheduler.fetch_insights(mock_log, mock_model, account_id, time_range):
                results.append(record)
            return results

        r1, r2 = await asyncio.gather(fetch("act_111"), fetch("act_222"))

        assert r1[0]["impressions"] == 1000
        assert r1[0]["account_id"] == "act_111"
        assert r2[0]["impressions"] == 2000
        assert r2[0]["account_id"] == "act_222"


class TestStopping:
    """Jobs stop when their fetch_insights call stops."""

    @pytest.mark.asyncio
    async def test_closing_early_cancels_running_jobs(
        self, scheduler, mock_http, mock_log, mock_model, time_range
    ):
        """A job still running when the caller closes the generator is cancelled."""
        never_set = asyncio.Event()

        def handle_submit(request: dict[str, Any]):
            params = request.get("params") or {}
            if "filtering" not in params:
                return create_data_limit_http_error()
            campaign = json.loads(params["filtering"])[0]["value"][0]
            return create_job_submission_response(f"job_{campaign}")

        async def handle_status(request: dict[str, Any]):
            job_id = request["url"].split("/")[-1]
            if job_id == "job_c2":
                await never_set.wait()
            return create_job_status_response(job_id, "Job Completed")

        def handle_discovery(request: dict[str, Any]):
            return create_discovery_response(["c1", "c2"], "campaign_id")

        def handle_results(request: dict[str, Any]):
            return create_insights_response([{"impressions": 1}])

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/act_[^/]+/insights$", handle_discovery, method="GET")
        mock_http.add_handler(r"/job_c\d+/insights$", handle_results, method="GET")
        mock_http.add_handler(r"/job_c\d+$", handle_status, method="GET")

        insights = scheduler.fetch_insights(mock_log, mock_model, "act_123", time_range)
        await anext(insights)
        await insights.aclose()

        assert asyncio.all_tasks() - {asyncio.current_task()} == set()

    @pytest.mark.asyncio
    async def test_closing_early_frees_a_waiting_jobs_download_slot(
        self, mock_http, mock_log, mock_model, time_range, mock_sleep
    ):
        """A job waiting for room in the results queue gives up its download slot when the caller closes the generator."""
        scheduler = InsightsScheduler(
            graph_api=GraphAPIClient(mock_http, base_url="https://graph.facebook.com/v21.0"),
            max_concurrent_downloads=1,
        )

        def handle_submit(request: dict[str, Any]):
            account = request["url"].split("/")[-2]
            return create_job_submission_response(f"job_{account}")

        def handle_status(request: dict[str, Any]):
            return create_job_status_response(request["url"].split("/")[-1], "Job Completed")

        def handle_results(request: dict[str, Any]):
            job_id = request["url"].split("/")[-2]
            # Account 1's job always has another page, so it fills the queue
            # and waits for room while holding the only download slot.
            next_page = None
            if job_id == "job_act_1":
                next_page = f"https://graph.facebook.com/v21.0/{job_id}/insights?page=next"
            return create_insights_response(
                [{"impressions": 1}] * INSIGHTS_PAGE_SIZE, next_page=next_page
            )

        mock_http.add_handler(r"/act_\d+/insights$", handle_submit, method="POST")
        mock_http.add_handler(r"/job_act_\d+/insights", handle_results, method="GET")
        mock_http.add_handler(r"/job_act_\d+$", handle_status, method="GET")

        first = scheduler.fetch_insights(mock_log, mock_model, "1", time_range)
        await anext(first)
        await first.aclose()

        async def consume() -> int:
            return len([
                record async for record in scheduler.fetch_insights(
                    mock_log, mock_model, "2", time_range
                )
            ])

        # The timeout fails the test instead of letting it hang if account 1's
        # job still holds the download slot.
        assert await asyncio.wait_for(consume(), timeout=5) == INSIGHTS_PAGE_SIZE

    @pytest.mark.asyncio
    async def test_cancelled_error_from_inside_a_job_fails_the_fetch(
        self, scheduler, mock_http, mock_log, mock_model, time_range
    ):
        """A CancelledError from inside a job fails the fetch instead of leaving it waiting for the job's message."""

        async def handle_submit(request: dict[str, Any]):
            # Awaiting a future that was cancelled elsewhere raises
            # CancelledError in a task that nothing cancelled.
            future = asyncio.get_running_loop().create_future()
            future.cancel()
            return await future

        mock_http.add_handler(r"/act_[^/]+/insights$", handle_submit, method="POST")

        insights = scheduler.fetch_insights(mock_log, mock_model, "act_123", time_range)

        # The timeout fails the test instead of letting it hang if the fetch
        # waits for the job's message.
        with pytest.raises(RuntimeError, match="cancelled unexpectedly"):
            await asyncio.wait_for(anext(insights), timeout=5)

        assert asyncio.all_tasks() - {asyncio.current_task()} == set()
