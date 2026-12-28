"""Unit tests for IssuingTokens: tokens are listed per issuing card, and
network_data is retrieved only for tokens created less than 24 hours ago."""

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest
from estuary_cdk.http import HTTPError

from source_stripe_native import api
from source_stripe_native.models import IssuingCards, IssuingTokens

ACCOUNT = "acct_1"


def _ts(age: timedelta) -> int:
    return int((datetime.now(tz=UTC) - age).timestamp())


def _token(id: str, age: timedelta, **extra) -> dict:
    return {"id": id, "object": "issuing.token", "created": _ts(age), **extra}


def _stream(payload: dict):
    async def body():
        yield json.dumps(payload).encode()

    return (None, body)


def _expanded(token: dict) -> bytes:
    return json.dumps({**token, "network_data": {"type": "visa"}}).encode()


@pytest.mark.asyncio
async def test_fresh_token_is_retrieved_with_network_data():
    token = _token("itok_new", timedelta(hours=1))
    http = MagicMock()
    http.request = AsyncMock(return_value=_expanded(token))

    doc = await api._with_network_data(
        IssuingTokens.model_validate(token), ACCOUNT, http, MagicMock()
    )

    assert doc.model_dump()["network_data"] == {"type": "visa"}
    _, kwargs = http.request.call_args
    assert http.request.call_args.args[1] == f"{api.API}/issuing/tokens/itok_new"
    assert kwargs["params"] == {"expand[]": "network_data"}
    assert kwargs["headers"] == {"Stripe-Account": ACCOUNT}


@pytest.mark.asyncio
async def test_old_token_is_not_retrieved():
    token = _token("itok_old", timedelta(hours=25))
    http = MagicMock()
    http.request = AsyncMock()

    doc = await api._with_network_data(
        IssuingTokens.model_validate(token), ACCOUNT, http, MagicMock()
    )

    http.request.assert_not_called()
    assert "network_data" not in doc.model_dump()


@pytest.mark.asyncio
async def test_token_past_the_margin_is_not_retrieved():
    token = _token("itok_edge", timedelta(hours=23, minutes=30))
    http = MagicMock()
    http.request = AsyncMock()

    await api._with_network_data(
        IssuingTokens.model_validate(token), ACCOUNT, http, MagicMock()
    )

    http.request.assert_not_called()


@pytest.mark.asyncio
async def test_retrieve_errors_are_raised():
    token = _token("itok_err", timedelta(hours=1))
    http = MagicMock()
    http.request = AsyncMock(side_effect=HTTPError("boom", 400))

    with pytest.raises(HTTPError):
        await api._with_network_data(
            IssuingTokens.model_validate(token), ACCOUNT, http, MagicMock()
        )


@pytest.mark.asyncio
async def test_backfill_lists_tokens_by_card_and_expands_fresh_ones():
    card = {"id": "ic_1", "object": "issuing.card", "created": _ts(timedelta(days=2))}
    fresh = _token("itok_fresh", timedelta(hours=2))
    old = _token("itok_old", timedelta(days=3))

    http = MagicMock()
    http.request = AsyncMock(
        side_effect=[
            json.dumps(
                {"object": "list", "url": "/v1/issuing/cards", "has_more": False, "data": [card]}
            ).encode(),
            _expanded(fresh),
        ]
    )
    http.request_stream = AsyncMock(
        return_value=_stream(
            {"object": "list", "url": "/v1/issuing/tokens", "has_more": False, "data": [fresh, old]}
        )
    )

    docs = [
        item
        async for item in api.fetch_backfill_substreams(
            IssuingCards,
            IssuingTokens,
            datetime(2020, 1, 1, tzinfo=UTC),
            ACCOUNT,
            None,
            http,
            MagicMock(),
            None,
            datetime.now(tz=UTC),
        )
    ]

    assert [d.id for d in docs] == ["itok_fresh", "itok_old"]
    assert docs[0].model_dump()["network_data"] == {"type": "visa"}
    assert "network_data" not in docs[1].model_dump()
    assert all(d.account_id == ACCOUNT for d in docs)

    list_url = http.request_stream.call_args.args[1]
    assert list_url == f"{api.API}/issuing/tokens"
    assert http.request_stream.call_args.kwargs["params"]["card"] == "ic_1"


@pytest.mark.asyncio
async def test_incremental_expands_each_fresh_token_once():
    fresh = _token("itok_fresh", timedelta(minutes=10))
    created_ts = fresh["created"]

    def event(id: str, type: str, ts: int) -> dict:
        return {
            "id": id,
            "object": "event",
            "api_version": "2024-06-20",
            "created": ts,
            "type": type,
            "data": {"object": fresh},
        }

    http = MagicMock()
    http.request = AsyncMock(return_value=_expanded(fresh))
    http.request_stream = AsyncMock(
        return_value=_stream(
            {
                "object": "list",
                "url": "/v1/events",
                "has_more": False,
                "data": [
                    event("evt_2", "issuing_token.updated", created_ts + 5),
                    event("evt_1", "issuing_token.created", created_ts),
                ],
            }
        )
    )

    out = [
        item
        async for item in api.fetch_incremental(
            IssuingTokens,
            ACCOUNT,
            None,
            http,
            timedelta(days=1),
            MagicMock(),
            datetime.now(tz=UTC) - timedelta(hours=1),
        )
    ]

    docs = [o for o in out if isinstance(o, IssuingTokens)]
    assert len(docs) == 1
    assert docs[0].meta_.op == "u"
    assert docs[0].model_dump()["network_data"] == {"type": "visa"}
    assert http.request.call_count == 1
    params = http.request_stream.call_args.kwargs["params"]
    assert set(v for k, v in params.items() if k.startswith("types[")) == {
        "issuing_token.created",
        "issuing_token.updated",
    }
