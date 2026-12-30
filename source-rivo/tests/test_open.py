import asyncio
from logging import getLogger
from types import SimpleNamespace
from typing import Any

import source_rivo
from source_rivo.models import ConnectorState, EndpointConfig, ResourceConfig

from .fake_rivo import FakeRivo

STATE_KEY = "customers.v1"


def open_capture(
    monkeypatch, rivo: FakeRivo, names: list[str], state: dict[str, Any] | None = None
):
    """Open a capture of `names` and return each one's binding and resource."""
    connector = source_rivo.Connector()
    monkeypatch.setattr(connector, "request", rivo.request)
    monkeypatch.setattr(source_rivo.common, "open", lambda _, resolved: resolved)

    bindings = [
        SimpleNamespace(
            resourceConfig=ResourceConfig(name=name, schedule="0 0 * * *"),
            stateKey=f"{name}.v1",
            collection=SimpleNamespace(
                name=name, key=["/_meta/row_id"] if name == "rewards" else ["/id"]
            ),
        )
        for name in names
    ]
    config = EndpointConfig.model_validate(
        {"credentials": {"credentials_title": "API Key", "access_token": "x"}}
    )
    request = SimpleNamespace(
        capture=SimpleNamespace(config=config, bindings=bindings),
        state=ConnectorState.model_validate({"bindingStateV1": state or {}}),
    )
    return asyncio.run(connector.open(getLogger("test"), request))


def test_open_places_cursors_and_drops_snapshot_schedules(monkeypatch):
    rivo = FakeRivo({"customers": {7: {}, 9: {}}, "rewards": {1: {}}})
    (customers, customers_resource), (rewards, _) = open_capture(
        monkeypatch, rivo, ["customers", "rewards"]
    )

    assert customers.resourceConfig.schedule == "0 0 * * *"
    assert rewards.resourceConfig.schedule == ""

    # New rows start right where the backfill stops.
    state = customers_resource.initial_state
    assert state.inc["realtime"].cursor == state.backfill.cutoff == 9
    # Streams without a binding aren't asked for.
    assert [path for path, _ in rivo.requests] == ["customers"]


def test_a_restart_keeps_the_saved_cursor_and_asks_rivo_nothing(monkeypatch):
    # Rows 8 and 9 were made while the capture was down. Starting from 9 would leave
    # them to the end of the full read, and asking for it can hang on an outage.
    rivo = FakeRivo({"customers": {7: {}, 8: {}, 9: {}}})
    saved = {STATE_KEY: {"inc": {"realtime": {"cursor": 7}}}}
    [(_, resource)] = open_capture(monkeypatch, rivo, ["customers"], saved)

    state = resource.initial_state
    assert state.inc["realtime"].cursor == state.backfill.cutoff == 7
    assert rivo.requests == []


def test_a_saved_cursor_of_zero_counts_as_saved(monkeypatch):
    rivo = FakeRivo({"customers": {7: {}}})
    saved = {STATE_KEY: {"inc": {"realtime": {"cursor": 0}}}}
    [(_, resource)] = open_capture(monkeypatch, rivo, ["customers"], saved)
    assert resource.initial_state.inc["realtime"].cursor == 0
    assert rivo.requests == []


def test_every_request_goes_through_the_pacer(monkeypatch):
    # `_establish_connection_and_get_response` is private to the CDK. If it is ever
    # renamed, the override stops running and nothing else would notice.
    connector = source_rivo.Connector()
    paced = []

    async def wait() -> float:
        paced.append("wait")
        raise ConnectionAbortedError

    monkeypatch.setattr(connector._pacer, "wait", wait)

    async def run() -> None:
        await connector._mixin_enter(getLogger("test"))
        connector.rate_limiter.delay = 0
        try:
            await connector.request(getLogger("test"), "http://127.0.0.1:1/")
        except OSError:
            pass
        finally:
            await connector._mixin_exit(getLogger("test"))

    asyncio.run(run())
    assert paced
