import json
import subprocess
import sys
from datetime import timedelta

import pytest
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from source_opensearch.models import EndpointConfig, ResourceConfig


def test_spec_entrypoint():
    result = subprocess.run(
        [sys.executable, "-m", "source_opensearch"],
        input='{"spec": {}}\n',
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stderr
    [response] = [json.loads(line) for line in result.stdout.splitlines()]
    spec = response["spec"]
    assert spec["protocol"] == 3032023
    assert spec["resourcePathPointers"] == ["/index"]
    assert spec["documentationUrl"] == "https://go.estuary.dev/source-opensearch"

    endpoint = spec["configSchema"]
    resource = spec["resourceConfigSchema"]
    Draft202012Validator.check_schema(endpoint)
    Draft202012Validator.check_schema(resource)
    assert set(endpoint["required"]) == {"url", "username", "password"}
    assert endpoint["properties"]["password"]["secret"] is True
    assert endpoint["properties"]["password"]["type"] == "string"
    assert "format" not in endpoint["properties"]["password"]
    assert endpoint["properties"]["insecure_skip_verify"]["default"] is False
    page_size = endpoint["$defs"]["Advanced"]["properties"]["page_size"]
    assert page_size["default"] == 1000
    assert page_size["minimum"] == 1
    assert page_size["maximum"] == 10000
    lookback = endpoint["$defs"]["Advanced"]["properties"]["lookback"]
    assert lookback["default"] == "PT5M"
    assert lookback["title"] == "Look-back Window"
    assert resource["properties"]["cursor_field"]["default"] == "updated_at"
    assert resource["properties"]["interval"]["default"] == "PT5M"
    assert "index" in resource["required"]


def test_defaults_and_fixture_config(config: EndpointConfig):
    assert config.url == "https://opensearch.example:9200"
    assert config.advanced.page_size == 1000
    assert not config.insecure_skip_verify
    assert "offline-password" not in repr(config)
    configured = EndpointConfig.model_validate({
        "url": "https://factory-opensearch:9200",
        "username": "offline-user",
        "password": "offline-password",
        "insecure_skip_verify": True,
        "advanced": {"page_size": 2},
    })
    assert configured.insecure_skip_verify
    assert configured.advanced.page_size == 2
    binding = ResourceConfig.model_validate({
        "name": "events",
        "index": "events",
        "cursor_field": "ingested_at",
        "interval": "PT5M",
    })
    assert binding.path() == ["events"]
    assert binding.interval.total_seconds() == 300


@pytest.mark.parametrize("size", [0, 10001, 1.5])
def test_invalid_page_sizes(size: int | float):
    with pytest.raises(ValidationError):
        EndpointConfig.Advanced(page_size=size)


def test_negative_lookback():
    with pytest.raises(ValidationError):
        EndpointConfig.Advanced(lookback=timedelta(milliseconds=-1))


@pytest.mark.parametrize("size", [1, 10000])
def test_page_size_limits(size: int):
    assert EndpointConfig.Advanced(page_size=size).page_size == size


@pytest.mark.parametrize("url", [
    "http://opensearch.example:9200",
    "https:///",
    "https://user:pass@opensearch.example",
    "https://opensearch.example?secret=value",
    "https://opensearch.example#fragment",
])
def test_invalid_urls(config: EndpointConfig, url: str):
    with pytest.raises(ValidationError):
        EndpointConfig.model_validate({**config.model_dump(), "url": url})


@pytest.mark.parametrize("resource", [
    {"name": "orders"},
    {"name": "alias", "index": "orders"},
    {"name": "orders", "index": "orders", "cursor_field": ""},
    {"name": "orders", "index": "orders", "interval": "PT0S"},
])
def test_invalid_resource_configs(resource: dict):
    with pytest.raises(ValidationError):
        ResourceConfig.model_validate(resource)
