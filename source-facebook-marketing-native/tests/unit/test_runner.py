"""Unit tests for how the job runner splits a job's entities."""

from source_facebook_marketing_native.insights.runner import binary_split
from source_facebook_marketing_native.insights.types import JobScope, TimeRange

TIME_RANGE: TimeRange = {"since": "2024-01-01", "until": "2024-01-10"}


class TestBinarySplit:
    """Tests for binary_split - how entity lists are divided."""

    def test_empty_list_returns_empty(self):
        """Empty entity list returns empty job list."""
        result = binary_split(
            [], JobScope.CAMPAIGNS, depth=1, parent_scope=JobScope.ACCOUNT,
            time_range=TIME_RANGE,
        )
        assert result == []

    def test_single_entity_returns_single_job(self):
        """Single entity returns one job (no split possible)."""
        result = binary_split(
            ["1"], JobScope.CAMPAIGNS, depth=1, parent_scope=JobScope.ACCOUNT,
            time_range=TIME_RANGE,
        )
        assert len(result) == 1
        assert result[0].entity_ids == ["1"]
        assert result[0].depth == 1
        assert result[0].parent_scope == JobScope.ACCOUNT

    def test_two_entities_split_evenly(self):
        """Two entities split into two jobs with one each."""
        result = binary_split(
            ["1", "2"], JobScope.CAMPAIGNS, depth=1, parent_scope=JobScope.ACCOUNT,
            time_range=TIME_RANGE,
        )
        assert len(result) == 2
        assert result[0].entity_ids == ["1"]
        assert result[1].entity_ids == ["2"]
        # Verify depth, parent_scope, and the parent's dates are propagated
        for job in result:
            assert job.depth == 1
            assert job.parent_scope == JobScope.ACCOUNT
            assert job.time_range == TIME_RANGE

    def test_odd_number_split(self):
        """Odd counts: first half gets floor(n/2), second gets ceil(n/2)."""
        result = binary_split(
            ["a", "b", "c", "d", "e"], JobScope.CAMPAIGNS, depth=2, parent_scope=JobScope.CAMPAIGNS,
            time_range=TIME_RANGE,
        )
        assert len(result) == 2
        assert result[0].entity_ids == ["a", "b"]
        assert result[1].entity_ids == ["c", "d", "e"]

    def test_large_list_splits_evenly(self):
        """Large list splits into two equal halves."""
        ids = [str(i) for i in range(1000)]
        result = binary_split(
            ids, JobScope.ADS, depth=3, parent_scope=JobScope.ADSETS,
            time_range=TIME_RANGE,
        )
        assert len(result) == 2
        assert len(result[0].entity_ids or []) == 500
        assert len(result[1].entity_ids or []) == 500
        # Verify depth tracking on large splits
        assert result[0].depth == 3
        assert result[1].depth == 3
