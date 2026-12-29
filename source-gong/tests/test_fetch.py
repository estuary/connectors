import logging
from collections.abc import Callable
from datetime import UTC, datetime, tzinfo
from typing import cast

import pytest
from estuary_cdk.http import HTTPSession

from source_gong import api
from source_gong.models import (
    EXTENSIVE_CONTENT_SELECTOR,
    ExtensiveCall,
    FilteredGongResource,
    AnsweredScorecard,
)

LOG = logging.getLogger(__name__)

# Where `_request_items` is replaced, the session and rate limiter handed to
# it are never used.
NO_HTTP = cast(HTTPSession, None)
NO_LIMITER = cast(api.GongRateLimiter, None)

type Freeze = Callable[[datetime], None]


def at(
    year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0
) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=UTC)


def review(answered_id: int, review_time: str) -> AnsweredScorecard:
    return AnsweredScorecard.model_validate(
        {"answeredScorecardId": answered_id, "reviewTime": review_time}
    )


class FakeScorecards:
    """
    Stands in for `api._request_items`: records each request's window and page
    cursor, and answers from `pages` in order.
    """

    def __init__(self, *pages: tuple[list[AnsweredScorecard], str | None]):
        self.pages = list(pages)
        self.requests: list[tuple[str, str, str | None]] = []

    async def __call__(
        self,
        cls: type[FilteredGongResource],
        http: HTTPSession,
        rate_limiter: api.GongRateLimiter,
        base_url: str,
        from_val: str,
        to_val: str,
        log: logging.Logger,
        cursor: str | None,
    ) -> tuple[list[AnsweredScorecard], str | None]:
        self.requests.append((from_val, to_val, cursor))
        return self.pages.pop(0) if self.pages else ([], None)


@pytest.fixture
def frozen_now(monkeypatch: pytest.MonkeyPatch) -> Freeze:
    """Sets what `datetime.now` returns inside `api`."""

    def freeze(now: datetime) -> None:
        class Frozen(datetime):
            @classmethod
            def now(cls, tz: tzinfo | None = None) -> datetime:
                return now

        monkeypatch.setattr(api, "datetime", Frozen)

    return freeze


async def changes_by_day(log_cursor: int) -> list[object]:
    return [
        item
        async for item in api.fetch_changes_by_day(
            AnsweredScorecard, NO_HTTP, NO_LIMITER, "https://gong", LOG, log_cursor
        )
    ]


class TestFetchChangesByDay:
    @pytest.mark.asyncio
    async def test_cursor_inside_a_day_refetches_the_whole_day(
        self, monkeypatch: pytest.MonkeyPatch, frozen_now: Freeze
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
        self, monkeypatch: pytest.MonkeyPatch, frozen_now: Freeze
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
        self, monkeypatch: pytest.MonkeyPatch, frozen_now: Freeze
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
        self, monkeypatch: pytest.MonkeyPatch, frozen_now: Freeze
    ):
        fake = FakeScorecards()
        monkeypatch.setattr(api, "_request_items", fake)
        cutoff = at(2026, 9, 2, 10, 50, 30)

        _ = [
            item
            async for item in api.fetch_page(
                AnsweredScorecard,
                NO_HTTP,
                NO_LIMITER,
                "https://gong",
                at(2026, 8, 1),
                LOG,
                None,
                cutoff,
            )
        ]
        # Frozen only now: fetch_page checks `isinstance(cutoff, datetime)`.
        frozen_now(at(2026, 9, 10))
        await changes_by_day(int(cutoff.timestamp()))

        (_, backfill_to, _), (incremental_from, _, _) = fake.requests
        assert backfill_to == incremental_from == "2026-09-02"


class RecordingHTTP:
    """Stands in for `HTTPSession`: records the JSON body of each request."""

    def __init__(self):
        self.bodies: list[object] = []

    async def request(
        self,
        log: logging.Logger,
        url: str,
        method: str = "GET",
        params: dict[str, str] | None = None,
        json: object = None,
    ) -> bytes:
        self.bodies.append(json)
        return b"{}"


async def post_body(
    cls: type[FilteredGongResource], from_val: str, to_val: str
) -> object:
    http = RecordingHTTP()
    await api._make_request(  # pyright: ignore[reportPrivateUsage]
        cls,
        cast(HTTPSession, http),
        api.GongRateLimiter(),
        "https://gong",
        from_val,
        to_val,
        LOG,
        None,
    )
    return http.bodies[0]


class TestRequestBody:
    @pytest.mark.asyncio
    async def test_answered_scorecards_ask_for_every_review_method_inside_the_filter(self):
        assert await post_body(AnsweredScorecard, "2026-09-02", "2026-09-03") == {
            "filter": {
                "reviewFromDate": "2026-09-02",
                "reviewToDate": "2026-09-03",
                "reviewMethod": "BOTH",
            }
        }

    @pytest.mark.asyncio
    async def test_extensive_calls_keep_the_content_selector_beside_the_filter(self):
        assert await post_body(
            ExtensiveCall, "2026-09-02T00:00:00Z", "2026-09-03T00:00:00Z"
        ) == {
            "filter": {
                "fromDateTime": "2026-09-02T00:00:00Z",
                "toDateTime": "2026-09-03T00:00:00Z",
            },
            "contentSelector": EXTENSIVE_CONTENT_SELECTOR,
        }
