import json
from typing import Any
from unittest.mock import AsyncMock

import pytest

from estuary_cdk.capture import request
from estuary_cdk.flow import ValidationError
from estuary_cdk.logger import init_logger

from source_opensearch import Connector
from source_opensearch.models import EndpointConfig, IndexMappings, ResourceConfig
from source_opensearch.resources import validate_resource


def validate_request(config: EndpointConfig, index: str, cursor_field: str):
    return request.Validate[EndpointConfig, ResourceConfig].model_validate({
        "name": "offline/capture",
        "connectorType": "IMAGE",
        "config": config,
        "bindings": [{
            "resourceConfig": {"name": index, "index": index, "cursor_field": cursor_field},
            "collection": {"name": f"offline/{index}", "key": ["/_meta/id"], "writeSchema": {}},
        }],
    })


@pytest.mark.asyncio
@pytest.mark.parametrize("index,cursor", [("orders", "updated_at"), ("events", "ingested_at")])
async def test_validate_resource_path(
    connector: Connector,
    config: EndpointConfig,
    indices: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    index: str,
    cursor: str,
):
    monkeypatch.setattr(connector, "request", AsyncMock(return_value=json.dumps(indices).encode()))
    result = await connector.validate(init_logger(), validate_request(config, index, cursor))
    assert result.model_dump() == {"bindings": [{"resourcePath": [index]}]}


@pytest.mark.asyncio
@pytest.mark.parametrize("index", ["orders-alias", "hidden-index", ".factory-canary", "missing"])
async def test_validate_requires_an_eligible_concrete_index(
    connector: Connector,
    config: EndpointConfig,
    indices: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    index: str,
):
    monkeypatch.setattr(connector, "request", AsyncMock(return_value=json.dumps(indices).encode()))
    with pytest.raises(ValidationError, match="was not found"):
        await connector.validate(init_logger(), validate_request(config, index, "updated_at"))


@pytest.mark.parametrize("mapping", [
    {},
    {"properties": {"updated_at": {"type": "keyword"}}},
    {"properties": {"updated_at": {"type": "date_nanos"}}},
    {"properties": {"updated_at": {"type": "date", "doc_values": False}}},
])
def test_invalid_cursor_mappings(mapping: dict[str, Any]):
    with pytest.raises(ValidationError, match="sortable date field with doc values"):
        validate_resource(
            ResourceConfig(name="orders", index="orders"), IndexMappings.model_validate(mapping)
        )


def test_disabled_source():
    with pytest.raises(ValidationError, match="_source enabled"):
        validate_resource(
            ResourceConfig(name="orders", index="orders"),
            IndexMappings.model_validate({"_source": {"enabled": False}}),
        )


@pytest.mark.asyncio
async def test_validate_rejects_required_routing(connector, config, indices, monkeypatch):
    indices["orders"]["mappings"]["_routing"] = {"required": True}
    http = AsyncMock(return_value=json.dumps(indices).encode())
    monkeypatch.setattr(connector, "request", http)
    with pytest.raises(ValidationError, match="Index 'orders' requires custom routing"):
        await connector.validate(init_logger(), validate_request(config, "orders", "updated_at"))
    http.assert_awaited_once()


def test_cursor_in_object():
    config = ResourceConfig(name="orders", index="orders", cursor_field="audit.updated_at")
    mappings = IndexMappings.model_validate({
        "properties": {"audit": {"properties": {"updated_at": {"type": "date"}}}},
    })
    validate_resource(config, mappings)

    mappings.properties["audit"].type = "nested"
    with pytest.raises(ValidationError, match="sortable date"):
        validate_resource(config, mappings)
