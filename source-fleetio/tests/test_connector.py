"""Spec and discovery tests with a fake transport; no server or credentials."""

import asyncio
import json
import logging
import subprocess
import sys
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from pydantic import ValidationError
from estuary_cdk.capture import Response, common, request
from estuary_cdk.capture.task import serialize_response
from estuary_cdk.http import HTTPError
from estuary_cdk.flow import ValidationError as CredentialError

import source_fleetio.api as api
from source_fleetio.models import EndpointConfig, RESOURCE_MODELS
from source_fleetio.resources import all_resources, validate_credentials
from .fakes import (
    API_BASE_URL,
    INCREMENTAL_NAMES,
    NAMES,
    FakeFleetio,
    FakeResponse,
    config,
    connector,
    parse,
)

LOG = logging.getLogger(__name__)


def test_entry_point_returns_valid_spec():
    """Guards the spec from `python -m source_fleetio`: fields, secrets and defaults."""
    result = subprocess.run(
        [sys.executable, "-m", "source_fleetio"],
        input='{"spec": {}}\n',
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    [message] = [json.loads(line) for line in result.stdout.splitlines()]
    spec = message["spec"]
    assert spec["protocol"] == 3032023
    assert spec["resourcePathPointers"] == ["/name"]
    assert spec["resourceConfigSchema"]["properties"]["interval"]["default"] == "PT5M"
    assert spec["documentationUrl"] == "https://go.estuary.dev/source-fleetio"
    schema = spec["configSchema"]
    Draft202012Validator.check_schema(schema)
    Draft202012Validator.check_schema(spec["resourceConfigSchema"])
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(
        config().model_dump(mode="json")
    )
    assert set(schema["required"]) == {"account_token", "credentials"}
    fields = schema["properties"]
    assert fields["account_token"]["type"] == "string"
    assert fields["account_token"]["secret"] is True
    assert fields["start_date"]["format"] == "date-time"
    assert fields["start_date"]["default"] == "2010-01-01T00:00:00Z"
    assert fields["api_base_url"]["default"] == "https://secure.fleetio.com/api"
    credentials = schema["$defs"]["AccessToken"]
    assert credentials["required"] == ["access_token"]
    assert credentials["properties"]["access_token"]["secret"] is True
    assert credentials["properties"]["access_token"]["type"] == "string"
    assert (
        credentials["properties"]["credentials_title"]["default"]
        == "Private App Credentials"
    )


@pytest.mark.parametrize(
    "invalid",
    [
        {},
        {"account_token": "acct"},
        {"credentials": {"access_token": "key"}},
        {"account_token": "acct", "credentials": {}},
        {"account_token": 123, "credentials": {"access_token": "key"}},
        {"account_token": "acct", "credentials": {"access_token": 123}},
        {
            "account_token": "acct",
            "credentials": {"access_token": "key"},
            "start_date": "2020-01-01T00:00:00",
        },
    ],
)
def test_config_rejects_missing_credentials_and_naive_dates(invalid):
    """Guards config validation: both credentials are required and start_date needs a zone."""
    with pytest.raises(ValidationError):
        EndpointConfig.model_validate(invalid)


def test_default_list_url():
    cfg = EndpointConfig.model_validate(
        {"account_token": "acct", "credentials": {"access_token": "key"}}
    )
    instance = connector(FakeResponse())
    asyncio.run(validate_credentials(LOG, instance, cfg))
    assert (
        instance.inner.request.call_args.kwargs["url"]
        == "https://secure.fleetio.com/api/accidents"
    )


def test_discover(snapshot: Any):
    """Keep the CDK wire response, including false flags omitted by flowctl."""
    instance = connector(*(FakeResponse() for _ in NAMES))
    found = asyncio.run(
        instance.discover(LOG, request.Discover(connectorType="IMAGE", config=config()))
    )
    message = json.loads(serialize_response(Response(discovered=found)))
    assert snapshot("capture.stdout.json") == [message["discovered"]]


@pytest.mark.parametrize("trailing_slash", [False, True])
def test_discovery_uses_configured_base_and_headers(trailing_slash):
    """Guards discovery's bindings, URLs and auth headers, with or without a trailing slash."""
    instance = connector(*(FakeResponse() for _ in NAMES))
    cfg = config()
    if trailing_slash:
        cfg.api_base_url += "/"
    found = asyncio.run(
        instance.discover(LOG, request.Discover(connectorType="IMAGE", config=cfg))
    )
    bindings = found.model_dump(mode="json", by_alias=True, exclude_unset=True)[
        "bindings"
    ]
    assert [b["recommendedName"] for b in bindings] == NAMES
    assert [b["key"] for b in bindings] == [["/id"]] * 8 + [["/_meta/row_id"]] * 3
    assert [b["resourceConfig"] for b in bindings] == [
        {"name": name, "interval": "PT5M"} for name in NAMES
    ]
    for binding in bindings:
        assert binding["disable"] is False
        assert binding["isFallbackKey"] is False
        Draft202012Validator.check_schema(binding["documentSchema"])
    for binding in bindings[:8]:
        schema = binding["documentSchema"]
        assert schema["properties"]["id"]["type"] == "integer"
        assert schema["required"] == ["id"]
        assert schema["additionalProperties"] is True

    calls = instance.inner.request.call_args_list
    assert [call.kwargs["url"] for call in calls] == [
        f"{API_BASE_URL}/{name}" for name in NAMES
    ]
    for call in calls:
        assert call.kwargs["method"] == "GET"
        assert call.kwargs["params"] == {"per_page": 1}
        assert call.kwargs["headers"] == {
            "Authorization": "Token key",
            "Account-Token": "acct",
            "X-Api-Version": "2025-05-05",
            "Accept": "application/json",
        }


@pytest.mark.parametrize("forbidden", NAMES)
def test_discovery_omits_each_forbidden_endpoint(forbidden):
    """Guards that a 403 on one endpoint drops only that stream from discovery."""
    instance = connector(
        *(FakeResponse(status=403 if name == forbidden else 200) for name in NAMES)
    )
    found = asyncio.run(
        instance.discover(LOG, request.Discover(connectorType="IMAGE", config=config()))
    )
    assert [b.recommendedName for b in found.bindings] == [
        name for name in NAMES if name != forbidden
    ]
    assert instance.inner.request.call_count == len(NAMES)


@pytest.mark.parametrize("unauthorized", NAMES)
def test_discovery_fails_on_401(unauthorized):
    """Guards that a 401 on any endpoint fails discovery."""
    instance = connector(
        *(FakeResponse(status=401 if name == unauthorized else 200) for name in NAMES)
    )
    if unauthorized == "accidents":
        with pytest.raises(CredentialError, match="Invalid API key") as err:
            asyncio.run(
                instance.discover(
                    LOG, request.Discover(connectorType="IMAGE", config=config())
                )
            )
        assert err.value.__cause__.code == 401
        assert instance.inner.request.call_count == 1
        return
    with pytest.raises(HTTPError) as err:
        asyncio.run(
            instance.discover(
                LOG, request.Discover(connectorType="IMAGE", config=config())
            )
        )
    assert err.value.code == 401


def test_resources_use_snapshot_defaults():
    """Guards stream order and the CDK snapshot defaults on the three snapshot streams."""
    found = asyncio.run(all_resources(LOG, FakeFleetio([]), config()))
    assert [r.name for r in found] == NAMES
    assert [m.NAME for m in RESOURCE_MODELS] == NAMES
    for resource in found[: len(INCREMENTAL_NAMES)]:
        assert resource.initial_state.inc is not None
        assert resource.initial_state.backfill is not None
        assert resource.key == ["/id"]
    for resource in found[len(INCREMENTAL_NAMES) :]:
        assert isinstance(resource, common.SnapshotResource)
        assert resource.key == ["/_meta/row_id"]
        assert resource.model is common.BaseDocument
        assert resource.initial_state.inc is None
        assert resource.initial_state.backfill is None


def test_credential_validation_allows_stream_specific_403():
    """Guards that a 403 on accidents alone passes the credential check."""
    asyncio.run(
        validate_credentials(LOG, FakeFleetio([], forbidden={"accidents"}), config())
    )


@pytest.mark.parametrize("code", [401, 400, 500])
def test_credential_errors_include_fleetio_message(code):
    instance = connector()
    instance.request = AsyncMock(side_effect=HTTPError("Fleetio error details", code))
    with pytest.raises(CredentialError) as err:
        asyncio.run(validate_credentials(LOG, instance, config()))
    [message] = err.value.args[0]
    if code == 401:
        assert message.startswith("Invalid API key or account token.")
    else:
        assert message.startswith("Encountered error validating credentials.")
    assert message.endswith("\n\nFleetio error details")


@pytest.mark.parametrize(
    "header,minimum",
    [
        ("7", 7),
        ("Tue, 15 Dec 2026 19:10:22 GMT", 7),
        ("malformed", 0),
        ("Sun, 06 Nov 99999999999999999999 08:49:37 GMT", 0),
    ],
)
def test_retry_after_delays_the_next_attempt(
    monkeypatch: pytest.MonkeyPatch, header: str, minimum: int
):
    """The CDK retries and releases every 429, even with an invalid header."""
    now = [100.0]
    sent_at = []
    responses = [FakeResponse(429, {"Retry-After": header}), FakeResponse()]

    async def sleep(seconds: float):
        now[0] += seconds

    async def send(**kwargs: Any):
        sent_at.append(now[0])
        return responses[len(sent_at) - 1]

    clock = SimpleNamespace(
        monotonic=lambda: now[0], time=lambda: parse("2026-12-15T19:10:15Z").timestamp()
    )
    monkeypatch.setattr(api, "time", clock)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    instance = connector()
    monkeypatch.setattr(instance.inner, "request", send)
    asyncio.run(validate_credentials(LOG, instance, config()))
    assert len(sent_at) == 2
    assert minimum <= sent_at[1] - sent_at[0] < minimum + 1
    assert instance.rate_limiter.failed == 1
    assert all(response.release.await_count == 1 for response in responses)


@pytest.mark.parametrize("extension", [5, 20])
@pytest.mark.asyncio
async def test_concurrent_retries_share_deadline_and_spacing(
    monkeypatch: pytest.MonkeyPatch, extension: int
):
    """An in-flight 429 can extend the deadline while another retry waits."""
    now = 0.0
    waiting = asyncio.Event()
    sent = []
    sleep = asyncio.sleep

    async def advance(seconds: float):
        nonlocal now
        wake = now + seconds
        if seconds >= 4:
            waiting.set()
            await sleep(0)
        now = max(now, wake)

    async def send(url: str, **kwargs: Any):
        sent.append((url, now))
        if len(sent) == 1:
            await waiting.wait()
            return FakeResponse(429, {"Retry-After": str(extension)})
        if len(sent) == 2:
            return FakeResponse(429, {"Retry-After": "5"})
        return FakeResponse()

    clock = SimpleNamespace(monotonic=lambda: now)
    monkeypatch.setattr(api, "time", clock)
    monkeypatch.setattr(api, "PACER", api.RequestPacer(api.REQUESTS_PER_MINUTE))
    monkeypatch.setattr(asyncio, "sleep", advance)
    instance = connector()
    monkeypatch.setattr(instance.inner, "request", send)
    async with asyncio.timeout(2):
        await asyncio.gather(
            *(
                api.can_read(instance, API_BASE_URL, "acct", model, LOG)
                for model in RESOURCE_MODELS[:2]
            )
        )

    assert len(sent) == 4
    assert sorted(url for url, _ in sent[:2]) == sorted(url for url, _ in sent[2:])
    assert sent[2][1] >= sent[1][1] + extension
    assert all(b - a >= 1.5 for (_, a), (_, b) in zip(sent, sent[1:]))
