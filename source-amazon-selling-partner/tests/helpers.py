"""Shared test fixtures: a fixed now, a fake clock, and config and client builders."""

import logging
from datetime import UTC, datetime, tzinfo
from typing import Any, AsyncIterator

from source_amazon_selling_partner.client import SPAPIClient
from source_amazon_selling_partner.models import ConnectorState, EndpointConfig, ResourceState

from .fake_amazon import FakeAmazon

LOG = logging.getLogger("test")
NOW = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)
MARKETPLACES = ["ATVPDKIKX0DER"]


class FakeTime:
    def __init__(self) -> None:
        self.t = 0.0
        self.slept: list[float] = []

    def clock(self) -> float:
        return self.t

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.t += max(seconds, 1e-3)


def client_for(fake: FakeAmazon) -> SPAPIClient:
    time = FakeTime()
    return SPAPIClient(http=fake, base_url="https://fake", clock=time.clock, sleep=time.sleep)  # type: ignore[arg-type]


async def collect(gen: AsyncIterator[Any]):
    return [item async for item in gen]


class FrozenDatetime:
    """Stands in for the `datetime` class in resources, freezing now()."""

    def __init__(self, at: datetime) -> None:
        self.at = at

    def now(self, tz: tzinfo | None = None):
        return self.at

    fromisoformat = staticmethod(datetime.fromisoformat)


def make_config(marketplaces: list[str], **extra: Any) -> EndpointConfig:
    return EndpointConfig.model_validate(
        {
            "credentials": {"credentials_title": "Login with Amazon", "client_id": "x", "client_secret": "y", "refresh_token": "z"},
            "region": "North America",
            "marketplace_ids": marketplaces,
            **extra,
        }
    )


def _merge_patch(target: Any, patch: Any):
    """RFC 7396 JSON merge patch."""
    if not isinstance(patch, dict):
        return patch
    merged = dict(target) if isinstance(target, dict) else {}
    for key, value in patch.items():
        if value is None:
            merged.pop(key, None)
        else:
            merged[key] = _merge_patch(merged.get(key), value)
    return merged


class Binding:
    stateKey = "binding"


class CheckpointingTask:
    """
    Stands in for the CDK task, merge-patching each checkpoint into the
    persisted state the way the runtime does, so a later open can resume
    from what was saved.
    """

    def __init__(self, persisted: ResourceState) -> None:
        self.persisted = persisted
        self.checkpoints = 0

    async def checkpoint(self, state: ConnectorState, merge_patch: bool = True) -> None:
        assert merge_patch
        binding_state = state.bindingStateV1[Binding.stateKey]
        assert binding_state is not None
        patch = binding_state.model_dump(mode="json", exclude_unset=True)
        self.persisted = ResourceState.model_validate(
            _merge_patch(self.persisted.model_dump(mode="json", exclude_unset=True), patch)
        )
        self.checkpoints += 1
