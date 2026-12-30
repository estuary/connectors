import asyncio
import json
from logging import getLogger
from pathlib import Path
from types import SimpleNamespace

import source_rivo
from source_rivo.models import EndpointConfig

SNAPSHOT = (
    Path(__file__).parent / "snapshots" / "snapshots__discover__capture.stdout.json"
)


def test_discover_matches_the_snapshot_without_a_key(monkeypatch):
    """Covers `test_snapshots.test_discover` in CI, where there is no key to check."""

    async def accept_the_key(*_, **__) -> bytes:
        return b"{}"

    connector = source_rivo.Connector()
    monkeypatch.setattr(connector, "request", accept_the_key)
    config = EndpointConfig.model_validate(
        {"credentials": {"credentials_title": "API Key", "access_token": "x"}}
    )
    found = asyncio.run(
        connector.discover(getLogger("test"), SimpleNamespace(config=config))
    )
    # `flowctl` leaves out false fields when it prints them.
    bindings = [
        {k: v for k, v in b.items() if v is not False}
        for b in (
            b.model_dump(mode="json", by_alias=True, exclude_unset=True)
            for b in found.bindings
        )
    ]
    assert bindings == json.loads(SNAPSHOT.read_text())
