"""Offline tests for the access token refresh while a task runs."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from logging import getLogger
from types import SimpleNamespace
from typing import Any

import pytest
from source_bing_ads_native import Connector
from source_bing_ads_native.http import BingAdsTokenSource
from source_bing_ads_native.models import OAUTH2_SPEC, EndpointConfig

LOG = getLogger(__name__)


class StubTokenEndpoint:
    """Issues a new access token and refresh token for every exchange."""

    def __init__(self):
        self.refresh_tokens_used: list[str] = []

    async def request(self, log: Any, url: str, *, form: dict[str, Any], **kwargs: Any) -> bytes:
        assert url == OAUTH2_SPEC.accessTokenUrlTemplate
        self.refresh_tokens_used.append(form["refresh_token"])
        # Let other callers run, so concurrent fetches overlap.
        await asyncio.sleep(0)
        n = len(self.refresh_tokens_used)
        return json.dumps(
            {"access_token": f"access-{n}", "refresh_token": f"refresh-{n}", "expires_in": 3599}
        ).encode()


def _config(expires_in: timedelta) -> EndpointConfig:
    return EndpointConfig.model_validate(
        {
            "credentials": {
                "credentials_title": "OAuth Credentials",
                "client_id": "id",
                "client_secret": "secret",
                "refresh_token": "stored-refresh",
                "developer_token": "token",
                "access_token": "stored-access",
                "access_token_expires_at": (datetime.now(tz=UTC) + expires_in).isoformat(),
            }
        }
    )


def _source(config: EndpointConfig) -> BingAdsTokenSource:
    return BingAdsTokenSource(oauth_spec=OAUTH2_SPEC, credentials=config.credentials)


@pytest.mark.asyncio
async def test_a_valid_stored_token_is_not_refreshed():
    endpoint: Any = StubTokenEndpoint()
    source = _source(_config(timedelta(minutes=30)))

    assert await source.fetch_token(LOG, endpoint) == ("Bearer", "stored-access")
    assert endpoint.refresh_tokens_used == []


@pytest.mark.asyncio
async def test_concurrent_streams_share_one_refresh_and_leave_the_credentials_alone():
    endpoint: Any = StubTokenEndpoint()
    config = _config(timedelta(minutes=4))
    before = config.model_dump()
    source = _source(config)

    tokens = await asyncio.gather(*(source.fetch_token(LOG, endpoint) for _ in range(5)))

    assert set(tokens) == {("Bearer", "access-1")}
    assert endpoint.refresh_tokens_used == ["stored-refresh"]
    assert config.model_dump() == before


@pytest.mark.asyncio
async def test_a_refreshed_token_is_replaced_before_it_expires():
    endpoint: Any = StubTokenEndpoint()
    source = _source(_config(timedelta(hours=-1)))
    await source.fetch_token(LOG, endpoint)

    source._fetched_at -= 40 * 60
    assert await source.fetch_token(LOG, endpoint) == ("Bearer", "access-1")

    source._fetched_at -= 10 * 60
    assert await source.fetch_token(LOG, endpoint) == ("Bearer", "access-2")
    # Every refresh reuses the saved refresh token.
    assert endpoint.refresh_tokens_used == ["stored-refresh"] * 2


@pytest.mark.asyncio
async def test_startup_still_saves_the_new_refresh_token(monkeypatch: pytest.MonkeyPatch):
    endpoint = StubTokenEndpoint()
    config = _config(timedelta(hours=-1))
    connector = Connector()
    connector.token_source = _source(config)
    saved: list[dict[str, Any]] = []

    async def encrypt(log: Any, config: EndpointConfig) -> dict[str, Any]:
        return config.model_dump()

    monkeypatch.setattr(connector, "request", endpoint.request)
    # The CDK sends its own token exchange through a scoped session.
    monkeypatch.setattr(connector, "with_rate_limiter", lambda rate_limiter: endpoint)
    monkeypatch.setattr(connector, "_encrypt_config", encrypt)
    log: Any = SimpleNamespace(
        info=LOG.info,
        event=SimpleNamespace(config_update=lambda message, config: saved.append(config)),
    )
    open: Any = SimpleNamespace(capture=SimpleNamespace(config=config))

    await connector._rotate_oauth2_tokens(log, open)

    assert [c["credentials"]["refresh_token"] for c in saved] == ["refresh-1"]
    # The streams start with the token from that exchange.
    assert await connector.token_source.fetch_token(LOG, connector) == ("Bearer", "access-1")
    assert endpoint.refresh_tokens_used == ["stored-refresh"]
