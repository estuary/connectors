import logging
from datetime import UTC, datetime

import pytest

from source_gong import api
from source_gong.models import Scorecard

LOG = logging.getLogger(__name__)


def at(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)  # type: ignore[misc]


def review(answered_id: int, review_time: str) -> Scorecard:
    return Scorecard.model_validate(
        {"answeredScorecardId": answered_id, "reviewTime": review_time}
    )


class FakeScorecards:
    """
    Stands in for `api._request_items`: records each request's window and page
    cursor, and answers from `pages` in order.
    """

    def __init__(self, *pages: tuple[list[Scorecard], str | None]):
        self.pages = list(pages)
        self.requests: list[tuple[str, str, str | None]] = []

    async def __call__(
        self, cls, http, rate_limiter, base_url, from_val, to_val, log, cursor
    ):
        self.requests.append((from_val, to_val, cursor))
        return self.pages.pop(0) if self.pages else ([], None)


@pytest.fixture
def frozen_now(monkeypatch):
    """Sets what `datetime.now` returns inside `api`."""

    def freeze(now: datetime) -> None:
        class Frozen(datetime):
            @classmethod
            def now(cls, tz=None):
                return now

        monkeypatch.setattr(api, "datetime", Frozen)

    return freeze


async def changes_by_day(log_cursor: int) -> list:
    return [
        item
        async for item in api.fetch_changes_by_day(
            Scorecard, None, None, "https://gong", LOG, log_cursor
        )
    ]


class TestFetchChangesByDay:
    @pytest.mark.asyncio
    async def test_cursor_inside_a_day_refetches_the_whole_day(
        self, monkeypatch, frozen_now
    ):
        # A cursor committed partway through 2026-09-02 must not hide reviews
        # from earlier that day.
        early = review(1, "2026-09-02T02:16:00+00:00")
        fake = FakeScorecards(([early], None))
        monkeypatch.setattr(api, "_request_items", fake)
        frozen_now(at(2026, 9, 3, 13))

        out = await changes_by_day(int(at(2026, 9, 2, 10, 50).timestamp()))

        assert fake.requests == [("2026-09-02", "2026-09-03", None)]
        assert out == [early, int(at(2026, 9, 3).timestamp())]

    @pytest.mark.asyncio
    async def test_waits_until_the_date_is_over_in_every_time_zone(
        self, monkeypatch, frozen_now
    ):
        fake = FakeScorecards()
        monkeypatch.setattr(api, "_request_items", fake)
        cursor = int(at(2026, 9, 3).timestamp())

        # 2026-09-03 is over in UTC, but not yet at UTC-12.
        frozen_now(at(2026, 9, 4, 12, 4))
        assert await changes_by_day(cursor) == []
        assert fake.requests == []

        frozen_now(at(2026, 9, 4, 12, 6))
        assert await changes_by_day(cursor) == [int(at(2026, 9, 4).timestamp())]
        assert fake.requests == [("2026-09-03", "2026-09-04", None)]

    @pytest.mark.asyncio
    async def test_pages_through_the_date_before_checkpointing(
        self, monkeypatch, frozen_now
    ):
        first, second = (
            review(1, "2026-09-02T01:00:00Z"),
            review(2, "2026-09-02T23:00:00Z"),
        )
        fake = FakeScorecards(([first], "page-2"), ([second], None))
        monkeypatch.setattr(api, "_request_items", fake)
        frozen_now(at(2026, 9, 10))

        out = await changes_by_day(int(at(2026, 9, 2).timestamp()))

        assert [req[2] for req in fake.requests] == [None, "page-2"]
        assert out == [first, second, int(at(2026, 9, 3).timestamp())]

    @pytest.mark.asyncio
    async def test_backfill_ends_where_the_first_window_starts(
        self, monkeypatch, frozen_now
    ):
        fake = FakeScorecards()
        monkeypatch.setattr(api, "_request_items", fake)
        cutoff = at(2026, 9, 2, 10, 50, 30)

        _ = [
            item
            async for item in api.fetch_page(
                Scorecard, None, None, "https://gong", at(2026, 8, 1), LOG, None, cutoff
            )
        ]
        # Frozen only now: fetch_page checks `isinstance(cutoff, datetime)`.
        frozen_now(at(2026, 9, 10))
        await changes_by_day(int(cutoff.timestamp()))

        (_, backfill_to, _), (incremental_from, _, _) = fake.requests
        assert backfill_to == incremental_from == "2026-09-02"
