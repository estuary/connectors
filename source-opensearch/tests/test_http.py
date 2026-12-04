import base64
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, Mock

import aiohttp
import pytest

from estuary_cdk.capture import request
from estuary_cdk.logger import init_logger

from source_opensearch import Connector
from source_opensearch.models import EndpointConfig
from source_opensearch.resources import configure_http


@pytest.mark.asyncio
async def test_basic_auth_through_http_client(
    connector: Connector, config: EndpointConfig, monkeypatch: pytest.MonkeyPatch
):
    async def chunks() -> AsyncIterator[bytes]:
        yield b'{"orders": {"settings": {}, "mappings": {}}}'

    response = Mock(status=200, headers={})
    response.content.iter_any = chunks
    response.release = AsyncMock()
    http = AsyncMock(return_value=response)
    monkeypatch.setattr(aiohttp.ClientSession, "_request", http)
    connector.rate_limiter.delay = 0

    discovered = await connector.discover(
        init_logger(), request.Discover(config=config, connectorType="IMAGE")
    )
    assert [binding.recommendedName for binding in discovered.bindings] == ["orders"]
    assert http.call_args.args == ("GET", "https://opensearch.example:9200/*")
    assert http.call_args.kwargs["params"] == {"expand_wildcards": "open"}
    expected = base64.b64encode(b"offline-user:offline-password").decode()
    assert http.call_args.kwargs["headers"]["Authorization"] == f"Basic {expected}"
    response.release.assert_awaited_once()


@pytest.mark.asyncio
async def test_tls_is_verified_by_default_and_restored(
    connector: Connector, config: EndpointConfig, monkeypatch: pytest.MonkeyPatch
):
    transport = Mock(wraps=aiohttp.TCPConnector)
    monkeypatch.setattr(aiohttp, "TCPConnector", transport)
    for skip_verify in (False, True, False):
        config.insecure_skip_verify = skip_verify
        previous = connector.inner
        await configure_http(connector, config)
        assert previous.closed
        transport.assert_called_with(ssl=not skip_verify)
        assert not connector.inner.closed
