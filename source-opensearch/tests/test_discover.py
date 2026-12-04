import json
from io import BytesIO
from typing import Any
from unittest.mock import AsyncMock

import pytest
from jsonschema import Draft202012Validator, ValidationError as SchemaValidationError
from pydantic import ValidationError as ModelValidationError

from estuary_cdk.capture import request
from estuary_cdk.http import HTTPError
from estuary_cdk.logger import init_logger

from source_opensearch import Connector
from source_opensearch.models import EndpointConfig, IndexMappings
from source_opensearch.resources import document_schema


@pytest.mark.asyncio
async def test_discover(
    connector: Connector,
    config: EndpointConfig,
    indices: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
):
    indices["orders"]["mappings"]["properties"].update({
        "message": {"type": "text"},
        "flag": {"type": "keyword"},
        "pattern": {"type": "wildcard"},
        "raw": {"type": "object", "enabled": False},
    })
    http = AsyncMock(return_value=json.dumps(indices).encode())
    monkeypatch.setattr(connector, "request", http)
    discovered = await connector.discover(
        init_logger(), request.Discover(config=config, connectorType="IMAGE")
    )
    assert [binding.recommendedName for binding in discovered.bindings] == ["events", "orders"]
    assert http.await_count == 1
    assert http.call_args.args[1] == "https://opensearch.example:9200/*"
    assert http.call_args.kwargs == {"params": {"expand_wildcards": "open"}}

    for binding in discovered.bindings:
        assert binding.resourcePath == [binding.recommendedName]
        assert binding.key == ["/_meta/id"]
        assert not binding.disable
        assert binding.resourceConfig.model_dump(mode="json", exclude_none=True) == {
            "name": binding.recommendedName,
            "index": binding.recommendedName,
            "cursor_field": "updated_at",
            "interval": "PT5M",
        }
        assert binding.documentSchema["x-infer-schema"]
        Draft202012Validator.check_schema(binding.documentSchema)
        if binding.recommendedName == "orders":
            Draft202012Validator(binding.documentSchema).validate({
                "_meta": {"id": "o1", "index": "orders"},
                "message": 404, "flag": True, "tags": [["a"], "b"], "pattern": 12, "raw": "opaque",
            })


@pytest.mark.asyncio
@pytest.mark.parametrize("settings", [
    {"index": {"mapping": {"ignore_malformed": "true"}}},
    {"index.mapping.ignore_malformed": "true"},
])
async def test_discover_ignore_malformed(connector, config, indices, monkeypatch, settings):
    indices["orders"]["settings"] = settings
    indices["orders"]["mappings"]["properties"]["updated_at"]["ignore_malformed"] = False
    indices["events"]["mappings"]["properties"]["ingested_at"]["ignore_malformed"] = True
    monkeypatch.setattr(connector, "request", AsyncMock(return_value=json.dumps(indices).encode()))
    discovered = await connector.discover(
        init_logger(), request.Discover(config=config, connectorType="IMAGE")
    )
    events, orders = [binding.documentSchema["properties"] for binding in discovered.bindings]
    assert events["ingested_at"] == {}
    assert orders["amount"] == {}
    # The index-level setting covers numbers, dates, IPs and geo types only.
    assert "type" in orders["canary"]
    assert "type" in orders["updated_at"]


@pytest.mark.asyncio
async def test_discover_protocol_response(
    connector: Connector,
    config: EndpointConfig,
    indices: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(connector, "request", AsyncMock(return_value=json.dumps(indices).encode()))
    output = BytesIO()
    connector.output = output
    discover = connector.request_class().model_validate_json(json.dumps({
        "discover": {
            "config": config.model_dump(mode="json"),
            "connectorType": "IMAGE",
        },
    }))

    await connector.handle(init_logger(), discover)

    [response] = [json.loads(line) for line in output.getvalue().splitlines()]
    bindings = response["discovered"]["bindings"]
    assert [binding["recommendedName"] for binding in bindings] == ["events", "orders"]
    for binding in bindings:
        assert binding["resourceConfig"] == {
            "name": binding["recommendedName"],
            "index": binding["recommendedName"],
            "cursor_field": "updated_at",
            "interval": "PT5M",
        }
        assert binding["resourcePath"] == [binding["recommendedName"]]
        assert binding["key"] == ["/_meta/id"]


@pytest.mark.asyncio
async def test_empty_cluster(
    connector: Connector, config: EndpointConfig, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(connector, "request", AsyncMock(return_value=b"{}"))
    discovered = await connector.discover(
        init_logger(), request.Discover(config=config, connectorType="IMAGE")
    )
    assert discovered.bindings == []


@pytest.mark.asyncio
async def test_cursorless_index_is_discovered(
    connector: Connector, config: EndpointConfig, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(connector, "request", AsyncMock(
        return_value=b'{"empty": {"settings": {}, "mappings": {}}}'
    ))
    discovered = await connector.discover(
        init_logger(), request.Discover(config=config, connectorType="IMAGE")
    )
    assert [binding.recommendedName for binding in discovered.bindings] == ["empty"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403, 404, 503])
async def test_discovery_errors_are_visible(
    connector: Connector, config: EndpointConfig, monkeypatch: pytest.MonkeyPatch, status: int
):
    monkeypatch.setattr(connector, "request", AsyncMock(side_effect=HTTPError("API failed", status)))
    with pytest.raises(HTTPError) as caught:
        await connector.discover(
            init_logger(), request.Discover(config=config, connectorType="IMAGE")
        )
    assert caught.value.code == status


@pytest.mark.asyncio
async def test_malformed_index_metadata_is_rejected(
    connector: Connector, config: EndpointConfig, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(connector, "request", AsyncMock(return_value=b'{"orders": {}}'))
    with pytest.raises(ModelValidationError):
        await connector.discover(
            init_logger(), request.Discover(config=config, connectorType="IMAGE")
        )


def test_loose_mapping_schema(indices: dict[str, Any]):
    schema = document_schema(IndexMappings.model_validate(indices["orders"]["mappings"]))
    validator = Draft202012Validator(schema)
    validator.check_schema(schema)
    meta = {"id": "o1", "index": "orders"}
    validator.validate({
        "_meta": meta,
        "updated_at": "2024-01-01T00:01:00Z",
        "canary": "order-one-a",
        "amount": 11,
        "customer": {"name": "Canary Ada", "address": {"city": "Cloud Cove"}},
        "tags": ["blue", "trial"],
    })
    validator.validate({"_meta": meta})
    validator.validate({
        "_meta": meta,
        "updated_at": [None, "2024/01/01", 1704067200000],
        "amount": [11, "22", None],
        "customer": [{"address": [{"city": ["Cloud Cove", None]}]}, None],
        "tags": "single",
        "location": {"lat": 1.0, "lon": 2.0},
        "new_field": {"anything": [True, 1, None]},
    })
    validator.validate({"_meta": meta, **{
        name: None for name in indices["orders"]["mappings"]["properties"] if name != "_meta"
    }})

    customer = schema["properties"]["customer"]
    assert customer["properties"]["address"]["properties"]["city"]["type"] == ["string", "number", "boolean", "null", "array"]
    assert "required" not in customer
    assert schema["required"] == ["_meta"]
    assert schema["additionalProperties"] is True

    for invalid in [{}, {"_meta": {}}, {"_meta": {"id": 42, "index": "orders"}}, {"_meta": {"id": "o1"}}]:
        with pytest.raises(SchemaValidationError):
            validator.validate(invalid)


@pytest.mark.parametrize("value", [None, True, False, [True, False, None]])
def test_boolean_mapping_schema(indices: dict[str, Any], value: Any):
    schema = document_schema(IndexMappings.model_validate(indices["events"]["mappings"]))
    Draft202012Validator(schema).validate({"_meta": {"id": "e1", "index": "events"}, "ok": value})
