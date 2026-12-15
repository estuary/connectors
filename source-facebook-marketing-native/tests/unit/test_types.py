"""Unit tests for when an insights job can split."""

from source_facebook_marketing_native.insights.types import (
    JobScope,
    InsightsJob,
)


class TestInsightsJobCanSplit:
    """Tests for InsightsJob.can_split() - the core splitting decision logic."""

    def test_account_job_can_always_split(self):
        """Account-level jobs can always split (discover campaigns)."""
        job = InsightsJob(scope=JobScope.ACCOUNT)
        assert job.can_split() is True

    def test_single_campaign_can_split(self):
        """Single campaign can descend to adsets."""
        job = InsightsJob(scope=JobScope.CAMPAIGNS, entity_ids=["1"])
        assert job.can_split() is True

    def test_single_adset_can_split(self):
        """Single adset can descend to ads."""
        job = InsightsJob(scope=JobScope.ADSETS, entity_ids=["1"])
        assert job.can_split() is True

    def test_multiple_ads_can_split(self):
        """Multiple ads can binary split."""
        job = InsightsJob(scope=JobScope.ADS, entity_ids=["1", "2"])
        assert job.can_split() is True

    def test_single_ad_cannot_split(self):
        """Single ad is atomic - the terminal condition for splitting."""
        job = InsightsJob(scope=JobScope.ADS, entity_ids=["1"])
        assert job.can_split() is False

    def test_ads_with_empty_entity_ids_cannot_split(self):
        """ADS scope with empty entity_ids cannot split."""
        job = InsightsJob(scope=JobScope.ADS, entity_ids=[])
        assert job.can_split() is False
