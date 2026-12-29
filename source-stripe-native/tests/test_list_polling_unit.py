"""Unit tests for the window of list-polled incremental streams: records are
emitted when created in [cursor, horizon), and the next cursor is the horizon."""

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest

from source_stripe_native import api
from source_stripe_native.models import BalanceTransactions, ValueListItems, ValueLists

HORIZON = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
CURSOR = HORIZON - timedelta(minutes=10)


def _ts(dt: datetime) -> int:
    return int(dt.timestamp())


def _list_body(created: list[int], has_more: bool = False) -> bytes:
    return json.dumps(
        {
            "object": "list",
            "url": "/v1/balance_transactions",
            "has_more": has_more,
            "data": [
                {"id": f"txn_{c}", "object": "balance_transaction", "created": c}
                for c in created
            ],
        }
    ).encode()


def _http_listing(*pages: bytes) -> MagicMock:
    def body_of(page: bytes):
        async def body():
            yield page

        return body

    http = MagicMock()
    http.request_stream = AsyncMock(side_effect=[(None, body_of(p)) for p in pages])
    return http


async def _no_events_sweep(http: MagicMock, cursor: datetime) -> list:
    return [
        item
        async for item in api.fetch_incremental_no_events(
            BalanceTransactions, None, None, http, MagicMock(), cursor
        )
    ]


@pytest.fixture
def horizon(monkeypatch: pytest.MonkeyPatch):
    def set_horizon(value: datetime):
        monkeypatch.setattr(api, "_list_polling_horizon", lambda: value)

    set_horizon(HORIZON)
    return set_horizon


class TestFetchIncrementalNoEvents:
    @pytest.mark.asyncio
    async def test_emits_created_in_cursor_to_horizon_and_yields_horizon(self, horizon):
        newest_first = [
            _ts(HORIZON),
            _ts(HORIZON - timedelta(seconds=1)),
            _ts(CURSOR),
            _ts(CURSOR - timedelta(seconds=1)),
        ]
        # A second page exists, but the walk must stop at the first record
        # older than the cursor without requesting it.
        http = _http_listing(_list_body(newest_first, has_more=True))

        items = await _no_events_sweep(http, CURSOR)

        assert [d.created for d in items[:-1]] == newest_first[1:3]
        assert items[-1] == HORIZON
        assert http.request_stream.await_count == 1

    @pytest.mark.asyncio
    async def test_record_at_the_horizon_is_emitted_once_by_the_next_sweep(self, horizon):
        at_horizon = _ts(HORIZON)
        first = await _no_events_sweep(_http_listing(_list_body([at_horizon])), CURSOR)
        assert first == [HORIZON]

        horizon(HORIZON + timedelta(minutes=5))
        second = await _no_events_sweep(_http_listing(_list_body([at_horizon])), first[-1])
        assert [d.created for d in second[:-1]] == [at_horizon]
        assert second[-1] == HORIZON + timedelta(minutes=5)

    @pytest.mark.asyncio
    async def test_millisecond_cursor_does_not_re_emit_its_floor_second(self, horizon):
        legacy_cursor = CURSOR + timedelta(milliseconds=1)
        http = _http_listing(_list_body([_ts(CURSOR + timedelta(seconds=1)), _ts(CURSOR)]))

        items = await _no_events_sweep(http, legacy_cursor)

        assert [d.created for d in items[:-1]] == [_ts(CURSOR + timedelta(seconds=1))]

    @pytest.mark.asyncio
    async def test_returns_without_request_when_window_is_under_minimum(self, horizon):
        http = _http_listing()

        items = await _no_events_sweep(
            http, HORIZON - api.MIN_INCREMENTAL_INTERVAL + timedelta(seconds=1)
        )

        assert items == []
        http.request_stream.assert_not_awaited()


class TestFetchIncrementalListItems:
    @pytest.mark.asyncio
    async def test_emits_items_created_in_cursor_to_horizon_and_yields_horizon(self, horizon):
        created = [_ts(HORIZON), _ts(HORIZON - timedelta(seconds=1)), _ts(CURSOR), _ts(CURSOR - timedelta(seconds=1))]
        parents = {
            "object": "list",
            "url": "/v1/radar/value_lists",
            "has_more": False,
            "data": [
                {
                    "id": "rsl_1",
                    "object": "radar.value_list",
                    "created": _ts(CURSOR - timedelta(days=1)),
                    "list_items": {
                        "object": "list",
                        "url": "/v1/radar/value_list_items",
                        "has_more": False,
                        "data": [
                            {"id": f"rsli_{c}", "object": "radar.value_list_item", "created": c}
                            for c in created
                        ],
                    },
                }
            ],
        }
        http = MagicMock()
        http.request = AsyncMock(return_value=json.dumps(parents).encode())

        items = [
            item
            async for item in api.fetch_incremental_list_items(
                ValueLists, ValueListItems, None, None, http, MagicMock(), CURSOR
            )
        ]

        assert [d.created for d in items[:-1]] == created[1:3]
        assert items[-1] == HORIZON

    @pytest.mark.asyncio
    async def test_returns_without_request_when_window_is_under_minimum(self, horizon):
        http = MagicMock()
        http.request = AsyncMock()

        items = [
            item
            async for item in api.fetch_incremental_list_items(
                ValueLists, ValueListItems, None, None, http, MagicMock(), HORIZON
            )
        ]

        assert items == []
        http.request.assert_not_awaited()
