"""Unit tests for when an insights job can split and how many days it covers."""

from source_facebook_marketing_native.insights.types import (
    JobScope,
    InsightsJob,
    TimeRange,
)

TIME_RANGE: TimeRange = {"since": "2024-01-01", "until": "2024-01-01"}


class TestInsightsJobCanSplit:
    """Tests for InsightsJob.can_split_by_entity() - the core splitting decision logic."""

    def test_account_job_can_always_split(self):
        """Account-level jobs can always split (discover campaigns)."""
        job = InsightsJob(scope=JobScope.ACCOUNT, time_range=TIME_RANGE)
        assert job.can_split_by_entity() is True

    def test_single_campaign_can_split(self):
        """Single campaign can descend to adsets."""
        job = InsightsJob(scope=JobScope.CAMPAIGNS, time_range=TIME_RANGE, entity_ids=["1"])
        assert job.can_split_by_entity() is True

    def test_single_adset_can_split(self):
        """Single adset can descend to ads."""
        job = InsightsJob(scope=JobScope.ADSETS, time_range=TIME_RANGE, entity_ids=["1"])
        assert job.can_split_by_entity() is True

    def test_multiple_ads_can_split(self):
        """Multiple ads can binary split."""
        job = InsightsJob(scope=JobScope.ADS, time_range=TIME_RANGE, entity_ids=["1", "2"])
        assert job.can_split_by_entity() is True

    def test_single_ad_cannot_split(self):
        """Single ad is atomic - the terminal condition for splitting by entity."""
        job = InsightsJob(scope=JobScope.ADS, time_range=TIME_RANGE, entity_ids=["1"])
        assert job.can_split_by_entity() is False

    def test_ads_with_empty_entity_ids_cannot_split(self):
        """ADS scope with empty entity_ids cannot split."""
        job = InsightsJob(scope=JobScope.ADS, time_range=TIME_RANGE, entity_ids=[])
        assert job.can_split_by_entity() is False


class TestInsightsJobDays:
    """Tests for InsightsJob.days()."""

    def test_until_is_inclusive(self):
        """Facebook reads `until` as the end of that day, so since == until is one day."""
        job = InsightsJob(scope=JobScope.ADS, time_range=TIME_RANGE, entity_ids=["1"])
        assert job.days() == 1
