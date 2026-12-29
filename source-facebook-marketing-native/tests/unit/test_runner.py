"""Unit tests for how the job runner splits a job's entities and dates."""

from datetime import date, timedelta

from source_facebook_marketing_native.insights.runner import binary_split, date_split
from source_facebook_marketing_native.insights.types import InsightsJob, JobScope, TimeRange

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


class TestDateSplit:
    """Tests for date_split - how a single ad's date range is divided."""

    def test_halves_cover_every_day_exactly_once(self):
        """Every length from 2 to 140 days, across a month end, a year end, and February."""
        since = date(2024, 12, 20)
        for days in range(2, 141):
            until = since + timedelta(days=days - 1)
            job = InsightsJob(
                scope=JobScope.ADS,
                time_range={"since": since.isoformat(), "until": until.isoformat()},
                entity_ids=["1"],
            )

            first, second = date_split(job)

            assert first.time_range["since"] == since.isoformat(), days
            assert second.time_range["until"] == until.isoformat(), days
            assert (
                date.fromisoformat(first.time_range["until"]) + timedelta(days=1)
                == date.fromisoformat(second.time_range["since"])
            ), days
            assert first.days() == days // 2, days
            assert second.days() == days - days // 2, days

    def test_children_keep_the_ad(self):
        """Both halves are jobs for the same ad, one level deeper."""
        job = InsightsJob(
            scope=JobScope.ADS,
            time_range={"since": "2024-01-01", "until": "2024-01-02"},
            entity_ids=["1"],
            depth=4,
            parent_scope=JobScope.ADSETS,
        )

        children = date_split(job)

        assert [child.time_range for child in children] == [
            {"since": "2024-01-01", "until": "2024-01-01"},
            {"since": "2024-01-02", "until": "2024-01-02"},
        ]
        for child in children:
            assert child.scope == JobScope.ADS
            assert child.entity_ids == ["1"]
            assert child.depth == 5
            assert child.parent_scope == JobScope.ADS
