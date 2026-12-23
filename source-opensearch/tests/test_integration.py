import base64
import json
import logging
import os
import shutil
import ssl
import subprocess
from pathlib import Path
from urllib.request import Request, urlopen

import pytest

from estuary_cdk.capture import request
from estuary_cdk.logger import init_logger

from source_opensearch.models import EndpointConfig
from .test_capture import captured_documents, committed_cursors, committed_state, run_capture


@pytest.fixture(scope="module")
def cluster():
    if os.environ.get("SKIP_OPENSEARCH_INTEGRATION") == "1":
        pytest.skip("SKIP_OPENSEARCH_INTEGRATION=1")
    if not shutil.which("docker"):
        pytest.skip("Docker is unavailable")
    try:
        subprocess.run(["docker", "info"], capture_output=True, check=True, timeout=15)
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        pytest.skip("Docker daemon is unavailable")

    config = EndpointConfig(
        url="https://localhost:9207", username="admin", password="Canary-Only-7Qv!9mR#2xL",
        insecure_skip_verify=True, advanced=EndpointConfig.Advanced(page_size=2),
    )
    compose = [
        "docker", "compose", "-p", "source-opensearch-pytest",
        "-f", str(Path(__file__).resolve().parents[1] / "docker-compose.yaml"),
    ]
    context = ssl._create_unverified_context()
    credentials = base64.b64encode(f"{config.username}:{config.password}".encode()).decode()

    def put(path, body):
        req = Request(
            f"{config.url}/{path}", data=json.dumps(body).encode(), method="PUT",
            headers={"Content-Type": "application/json", "Authorization": f"Basic {credentials}"},
        )
        with urlopen(req, context=context, timeout=30):
            pass

    network = ["docker", "network"]
    networks = subprocess.run(
        [*network, "ls", "--format", "{{.Name}}"],
        capture_output=True, text=True, check=True,
    )
    created_network = None
    if "flow-test" not in networks.stdout.splitlines():
        created_network = subprocess.run(
            [*network, "create", "flow-test"], capture_output=True, text=True, check=True,
        ).stdout.strip()
    try:
        subprocess.run([*compose, "up", "-d", "--wait", "--wait-timeout", "360"], check=True)
        settings = {"number_of_shards": 1, "number_of_replicas": 0}
        put("orders", {
            "settings": settings, "aliases": {"orders-alias": {}},
            "mappings": {"properties": {
                "id": {"type": "keyword"}, "updated_at": {"type": "date"},
                "canary": {"type": "keyword"}, "amount": {"type": "integer"},
                "customer": {"properties": {
                    "name": {"type": "keyword"},
                    "address": {"properties": {"city": {"type": "keyword"}}},
                }},
                "tags": {"type": "keyword"},
            }},
        })
        put("events", {
            "settings": settings, "mappings": {"properties": {
                "ingested_at": {"type": "date"}, "canary": {"type": "keyword"}, "ok": {"type": "boolean"},
            }},
        })
        put(".factory-canary", {
            "settings": {**settings, "index.hidden": True},
            "mappings": {"properties": {"updated_at": {"type": "date"}, "canary": {"type": "keyword"}}},
        })
        put("orders/_doc/o1?refresh=true", {
            "id": "o1", "updated_at": "2024-01-01T00:01:00Z", "canary": "order-one-a", "amount": 11,
            "customer": {"name": "Canary Ada", "address": {"city": "Cloud Cove"}}, "tags": ["blue", "trial"],
        })
        put("orders/_doc/o2?refresh=true", {
            "id": "o2", "updated_at": "2024-01-01T00:02:00Z", "canary": "order-two", "amount": 22, "tags": ["green"],
        })
        put("orders/_doc/o3?refresh=true", {
            "id": "o3", "updated_at": "2024-01-01T00:02:00Z", "canary": "order-three", "amount": 33, "tags": [],
        })
        put("events/_doc/e1?refresh=true", {
            "ingested_at": "2024-01-01T00:00:00Z", "canary": "event-one", "ok": True,
        })
        put("events/_doc/e2?refresh=true", {
            "ingested_at": "2024-01-01T00:00:30Z", "canary": "event-two", "ok": False,
        })
        put(".factory-canary/_doc/hidden-1?refresh=true", {
            "updated_at": "2024-01-01T00:09:00Z", "canary": "must-not-capture",
        })
        put("routed", {"settings": settings, "mappings": {"properties": {"updated_at": {"type": "date"}}}})
        put("routed/_doc/r1?routing=x&refresh=true", {"updated_at": "2024-01-01T00:01:00Z"})
        yield config
    finally:
        if subprocess.run([*compose, "down", "-v"], check=False).returncode:
            logging.warning("Failed to tear down the OpenSearch test project.")
        if created_network and subprocess.run([*network, "rm", created_network], check=False).returncode:
            logging.warning("Failed to remove the flow-test network.")


@pytest.mark.asyncio
async def test_discover_and_capture_orders(connector, cluster, monkeypatch):
    discovered = await connector.discover(
        init_logger(), request.Discover(config=cluster, connectorType="IMAGE")
    )
    names = {binding.recommendedName for binding in discovered.bindings}
    assert {"orders", "events", "routed"} <= names
    assert ".factory-canary" not in names
    messages, error, _ = await run_capture(connector, cluster, monkeypatch, bindings=["orders"], timeout=60)
    assert error is None
    docs = captured_documents(messages)
    assert [doc["_meta"]["id"] for doc in docs] == ["o1", "o2", "o3"]
    assert all(doc["id"] == doc["_meta"]["id"] for doc in docs)
    assert docs[1]["updated_at"] == docs[2]["updated_at"] == "2024-01-01T00:02:00Z"
    state = committed_state(messages)["bindingStateV1"]["orders"]
    assert state["cursor"] == 1704067320000
    assert state["cursor_field"] == "updated_at"


@pytest.mark.asyncio
async def test_routed_index(connector, cluster, monkeypatch):
    messages, error, _ = await run_capture(connector, cluster, monkeypatch, bindings=["routed"], timeout=60)
    assert isinstance(error, ValueError)
    assert "Index 'routed' document 'r1' has custom routing" in str(error)
    assert captured_documents(messages) == []
    assert committed_cursors(messages) == {}
