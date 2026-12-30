import asyncio
from datetime import timedelta
from logging import getLogger
from typing import Any

import aiohttp
import pytest
from estuary_cdk.flow import ValidationError as FlowValidationError
from pydantic import ValidationError

import source_rivo
from source_rivo import resources
from source_rivo.api import RivoClient
from source_rivo.models import EndpointConfig, ResourceConfig
from source_rivo.resources import INTERVAL, validate_credentials

LOG = getLogger("test")


def endpoint(key: str = "x", **settings: Any) -> EndpointConfig:
    return EndpointConfig.model_validate(
        {
            "credentials": {"credentials_title": "API Key", "access_token": key},
            **settings,
        }
    )


@pytest.mark.parametrize(
    "settings",
    [
        {"advanced": {"capture_discount_code": False}},
        {"capture_discount_codes": False},
        # Indented one level too far in a hand-written spec.
        {
            "credentials": {
                "credentials_title": "API Key",
                "access_token": "x",
                "advanced": {"capture_discount_codes": False},
            }
        },
    ],
)
def test_a_misspelled_or_misplaced_setting_is_refused(settings):
    # Ignoring it would keep capturing codes the customer meant to turn off.
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        endpoint(**settings)


def test_a_key_pasted_with_a_line_break_works():
    assert endpoint(" key\n").credentials.access_token == "key"


def test_interval_defaults_to_the_documented_one():
    # The CDK's own default is zero, which polls without pause.
    assert ResourceConfig(name="customers").interval == INTERVAL == timedelta(minutes=5)


@pytest.mark.parametrize("interval", ["PT0S", "-PT5M"])
def test_an_interval_that_polls_without_pause_is_refused(interval):
    with pytest.raises(ValidationError, match="more than zero"):
        ResourceConfig.model_validate({"name": "customers", "interval": interval})


@pytest.mark.parametrize(
    ("given", "used"),
    [
        ("", ""),
        ("0 0 * * *", "0 0 * * *"),
        ("0  0 *\t* *", "0 0 * * *"),
        (" 0 0 * * *\n", "0 0 * * *"),
        ("*/05 5-5 9-10 * *", "*/05 5-5 9-10 * *"),
        ("*/30 1-5 * * 0", "*/30 1-5 * * 0"),
    ],
)
def test_schedules_that_can_run(given, used):
    assert ResourceConfig(name="customers", schedule=given).schedule == used


@pytest.mark.parametrize(
    "schedule", ["*/0 * * * *", "0 */00 * * *", "0 22-2 * * *", "0 0 * * 5-1"]
)
def test_schedules_that_would_crash_or_never_run_are_refused(schedule):
    with pytest.raises(ValidationError, match="schedule"):
        ResourceConfig(name="customers", schedule=schedule)


class Unreachable:
    """Fails the way `aiohttp` does, or never answers."""

    def __init__(self, error: Exception | None):
        self.error = error

    async def request(self, *_: Any, **__: Any) -> bytes:
        if self.error:
            raise self.error
        await asyncio.sleep(60)
        raise AssertionError("the check should have given up")


@pytest.mark.parametrize(
    "error", [None, aiohttp.ServerDisconnectedError(), ConnectionResetError()]
)
def test_checking_the_key_gives_up_with_a_clear_message(error, monkeypatch):
    monkeypatch.setattr(resources, "CREDENTIALS_TIMEOUT", 0.05)
    with pytest.raises(FlowValidationError) as err:
        asyncio.run(validate_credentials(LOG, RivoClient(Unreachable(error), True)))
    assert "Rivo didn't confirm the API key" in err.value.errors[0]


def test_the_cdk_delay_after_429s_is_capped():
    async def run() -> float:
        connector = source_rivo.Connector()
        await connector._mixin_enter(LOG)
        try:
            for _ in range(2000):
                connector.rate_limiter.update(
                    LOG, connector.rate_limiter.delay, failed=True
                )
            return connector.rate_limiter.delay
        finally:
            await connector._mixin_exit(LOG)

    assert asyncio.run(run()) == source_rivo.MAX_CDK_DELAY
