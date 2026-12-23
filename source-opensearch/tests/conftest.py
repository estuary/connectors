from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

from estuary_cdk.logger import init_logger

from source_opensearch import Connector
from source_opensearch.models import EndpointConfig


@pytest.fixture
def config() -> EndpointConfig:
    return EndpointConfig(
        url="https://opensearch.example:9200/",
        username="offline-user",
        password="offline-password",
    )


@pytest_asyncio.fixture
async def connector() -> AsyncIterator[Connector]:
    instance = Connector()
    await instance._mixin_enter(init_logger())
    try:
        yield instance
    finally:
        await instance._mixin_exit(init_logger())


@pytest.fixture
def indices() -> dict[str, Any]:
    return {
        "orders": {
            "aliases": {"orders-alias": {}},
            "settings": {"index": {"number_of_shards": "1"}},
            "mappings": {
                "properties": {
                    "updated_at": {"type": "date"},
                    "canary": {"type": "keyword"},
                    "amount": {"type": "integer"},
                    "customer": {
                        "properties": {
                            "name": {"type": "keyword"},
                            "address": {"properties": {"city": {"type": "keyword"}}},
                        }
                    },
                    "tags": {"type": "keyword"},
                    "_meta": {"type": "keyword"},
                    "location": {"type": "geo_point"},
                }
            },
        },
        "events": {
            "aliases": {},
            "settings": {"index": {"hidden": "false"}},
            "mappings": {
                "properties": {
                    "ingested_at": {"type": "date"},
                    "canary": {"type": "keyword"},
                    "ok": {"type": "boolean"},
                }
            },
        },
        ".factory-canary": {
            "settings": {"index": {"hidden": "true"}},
            "mappings": {},
        },
        ".opendistro_security": {"settings": {}, "mappings": {}},
        "hidden-index": {
            "settings": {"index": {"hidden": True}},
            "mappings": {},
        },
        "flat-hidden-index": {
            "settings": {"index.hidden": "true"},
            "mappings": {},
        },
    }


@pytest.fixture
def seed_hits() -> dict[str, list[dict[str, Any]]]:
    return {
        "orders": [
            {
                "_index": "orders", "_id": "o1",
                "_source": {
                    "updated_at": "2024-01-01T00:01:00Z", "canary": "order-one-a",
                    "amount": 11, "customer": {"name": "Canary Ada", "address": {"city": "Cloud Cove"}},
                    "tags": ["blue", "trial"], "_meta": "reserved source metadata",
                },
                "sort": [1704067260000, "o1"],
                "fields": {"updated_at": ["1704067260000"]},
            },
            {
                "_index": "orders", "_id": "o2",
                "_source": {"updated_at": "2024-01-01T00:02:00Z", "canary": "order-two", "amount": 22, "tags": ["green"]},
                "sort": [1704067320000, "o2"],
                "fields": {"updated_at": ["1704067320000"]},
            },
            {
                "_index": "orders", "_id": "o3",
                "_source": {"updated_at": "2024-01-01T00:02:00Z", "canary": "order-three", "amount": 33, "tags": []},
                "sort": [1704067320000, "o3"],
                "fields": {"updated_at": ["1704067320000"]},
            },
        ],
        "events": [
            {
                "_index": "events", "_id": "e1",
                "_source": {"ingested_at": "2024-01-01T00:00:00Z", "canary": "event-one", "ok": True},
                "sort": [1704067200000, "e1"],
                "fields": {"ingested_at": ["1704067200000"]},
            },
            {
                "_index": "events", "_id": "e2",
                "_source": {"ingested_at": "2024-01-01T00:00:30Z", "canary": "event-two", "ok": False},
                "sort": [1704067230000, "e2"],
                "fields": {"ingested_at": ["1704067230000"]},
            },
        ],
    }
