import asyncio
import base64
import json
from collections import deque
from collections.abc import AsyncIterator
from copy import deepcopy
from datetime import timedelta
from io import BytesIO
from typing import Any
from unittest.mock import AsyncMock, Mock

import aiohttp
import pytest
from jsonschema import Draft202012Validator

from estuary_cdk.capture import Task, request
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.flow import ValidationError
from estuary_cdk.http import HTTPError
from estuary_cdk.logger import init_logger
from estuary_cdk.utils import json_merge_patch

from source_opensearch import Connector, resources
from source_opensearch.api import SweepFailed, _check_sort_error, fetch_documents
from source_opensearch.models import ConnectorState, EndpointConfig, ResourceConfig


def search_page(hits: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
    return {
        "timed_out": False,
        "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
        "hits": {"hits": hits},
        **extra,
    }


class OpenSearchAPI:
    def __init__(self, indices: dict[str, Any], sweeps: dict[str, list[list[Any]]]):
        self.indices = indices
        self.sweeps = {index: deque(pages) for index, pages in sweeps.items()}
        self.pages: dict[str, deque] = {}
        self.requests: list[tuple[str, str, dict[str, Any]]] = []
        self.created: list[str] = []
        self.deleted: list[str] = []

    async def request(self, log, url, method="GET", **kwargs):
        self.requests.append((method, url, deepcopy(kwargs)))
        if method == "GET":
            assert url.endswith("/*")
            return json.dumps(self.indices).encode()
        if method == "POST" and url.endswith("/_search/point_in_time"):
            index = url.split("/")[-3]
            assert kwargs["params"] == {"keep_alive": "10m", "allow_partial_pit_creation": "false"}
            pit_id = f"pit-{index}-{len(self.created)}"
            self.created.append(pit_id)
            self.pages[pit_id] = deque(self.sweeps[index].popleft())
            return json.dumps({
                "pit_id": pit_id,
                "_shards": {"total": 1, "successful": 1, "failed": 0},
            }).encode()
        if method == "DELETE":
            assert url.endswith("/_search/point_in_time")
            [pit_id] = kwargs["json"]["pit_id"]
            assert pit_id in self.pages
            self.deleted.append(pit_id)
            return json.dumps({"pits": [{"pit_id": pit_id, "successful": True}]}).encode()
        assert method == "POST" and url.endswith("/_search")
        body = kwargs["json"]
        assert body["pit"]["keep_alive"] == "10m"
        pit_id = body["pit"]["id"]
        cursor_field = next(iter(body["sort"][0]))
        if "bool" in body["query"]:
            assert body["query"] == {"bool": {"must_not": {"exists": {"field": cursor_field}}}}
            hits = [
                hit for page in self.pages[pit_id] if isinstance(page, dict)
                for hit in page["hits"]["hits"] if not hit.get("fields", {}).get(cursor_field)
            ]
            return json.dumps(search_page(hits[:body["size"]])).encode()
        if body["query"] == {"exists": {"field": "_routing"}}:
            assert body["size"] == 1
            hits = [
                hit for page in self.pages[pit_id] if isinstance(page, dict)
                for hit in page["hits"]["hits"] if "_routing" in hit
            ]
            return json.dumps(search_page(hits[:1])).encode()
        page = self.pages[pit_id].popleft()
        if isinstance(page, Exception):
            raise page
        if "range" in body["query"]:
            bound = body["query"]["range"][cursor_field]["gte"]
            page = {**page, "hits": {"hits": [
                hit for hit in page["hits"]["hits"]
                if any(int(value) >= bound for value in hit.get("fields", {}).get(cursor_field, []))
            ]}}
        return json.dumps(page).encode()


def open_request(config: EndpointConfig, state: dict[str, Any], bindings: list[str]):
    return request.Open[EndpointConfig, ResourceConfig, ConnectorState].model_validate({
        "capture": {
            "name": "offline/capture", "connectorType": "IMAGE", "config": config,
            "intervalSeconds": 0,
            "bindings": [{
                "resourceConfig": {
                    "name": index, "index": index,
                    "cursor_field": "ingested_at" if index == "events" else "updated_at",
                    "interval": "PT5M",
                },
                "resourcePath": [index], "stateKey": index,
                "collection": {"name": f"offline/{index}", "key": ["/_meta/id"], "writeSchema": {}},
            } for index in bindings],
        },
        "state": state, "version": "test", "range": {},
    })


async def run_capture(
    connector: Connector,
    config: EndpointConfig,
    monkeypatch: pytest.MonkeyPatch,
    state: dict[str, Any] | None = None,
    bindings: list[str] | None = None,
    timeout: float = 2,
):
    bindings = bindings if bindings is not None else ["orders", "events"]
    opened, capture = await connector.open(init_logger(), open_request(config, state or {}, bindings))
    assert opened.explicitAcknowledgements is False
    stopping = Task.Stopping()
    output = BytesIO()
    status = Mock()
    polls = []
    wait_for_poll = resources._wait_for_poll

    async def stop_after_sweeps(task: Task, delay: float):
        if delay == resources.SWEEP_RETRY_DELAY:
            return
        polls.append(delay)
        if len(polls) == len(bindings):
            stopping.event.set()
        await wait_for_poll(task, delay)

    monkeypatch.setattr(resources, "_wait_for_poll", stop_after_sweeps)
    try:
        async with asyncio.timeout(timeout), asyncio.TaskGroup() as group:
            task = Task(
                init_logger(), status, "capture", output, stopping, group,
                Transactor(output), "offline/capture",
            )
            await capture(task)
    finally:
        monkeypatch.setattr(resources, "_wait_for_poll", wait_for_poll)

    messages = [json.loads(line) for line in output.getvalue().splitlines()]
    return messages, stopping.first_error, polls


def captured_documents(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [message["captured"]["doc"] for message in messages if "captured" in message]


def committed_cursors(messages: list[dict[str, Any]]) -> dict[str, int | None]:
    result = {}
    for message in messages:
        if "checkpoint" in message:
            state = message["checkpoint"]["state"]
            assert state["mergePatch"] is True
            for index, value in state["updated"].get("bindingStateV1", {}).items():
                if "cursor" in value:
                    result[index] = value["cursor"]
    return result


def committed_state(messages: list[dict[str, Any]]) -> dict[str, Any]:
    result = {}
    for message in messages:
        if "checkpoint" in message:
            state = message["checkpoint"]["state"]
            assert state["mergePatch"] is True
            json_merge_patch(result, state["updated"])
    return result


@pytest.mark.asyncio
async def test_backfill_capture_lifecycle(
    connector, config, indices, seed_hits, monkeypatch,
):
    config.advanced.page_size = 2
    api = OpenSearchAPI(indices, {
        "orders": [[search_page(seed_hits["orders"][:2]), search_page(seed_hits["orders"][2:]), search_page([])]],
        "events": [[search_page(seed_hits["events"]), search_page([])]],
    })
    # Exercise the real CDK HTTP client, including authentication and JSON bodies.
    async def transport(session, method, url, **kwargs):
        authorization = base64.b64encode(b"offline-user:offline-password").decode()
        assert kwargs["headers"]["Authorization"] == f"Basic {authorization}"
        body = await api.request(init_logger(), url, method, json=kwargs["json"], params=kwargs["params"])

        async def chunks() -> AsyncIterator[bytes]:
            yield body

        response = Mock(status=200, headers={})
        response.content.iter_any = chunks
        response.release = AsyncMock()
        return response

    monkeypatch.setattr(aiohttp.ClientSession, "_request", transport)
    connector.rate_limiter.delay = 0
    messages, error, polls = await run_capture(connector, config, monkeypatch)

    assert error is None
    assert polls == [300, 300]
    docs = captured_documents(messages)
    expected = [
        {**hit["_source"], "_meta": {"id": hit["_id"], "index": hit["_index"]}}
        for hits in seed_hits.values() for hit in hits
    ]
    assert sorted(docs, key=lambda doc: doc["_meta"]["id"]) == sorted(expected, key=lambda doc: doc["_meta"]["id"])
    assert len(docs) == 5
    assert len({(doc["_meta"]["index"], doc["_meta"]["id"]) for doc in docs}) == 5
    assert committed_cursors(messages) == {"orders": 1704067320000, "events": 1704067230000}
    assert len(api.created) == 2
    assert sorted(api.deleted) == sorted(api.created)

    for index, cursor_field in [("orders", "updated_at"), ("events", "ingested_at")]:
        probe, routing, *pages = [
            kwargs["json"] for method, url, kwargs in api.requests
            if method == "POST" and url.endswith("/_search") and index in kwargs["json"]["pit"]["id"]
        ]
        first = pages[0]
        assert routing == {**first, "size": 1, "query": {"exists": {"field": "_routing"}}}
        assert probe == {
            **first, "size": 1,
            "query": {"bool": {"must_not": {"exists": {"field": cursor_field}}}},
        }
        assert first["size"] == 2
        assert first["sort"] == [{cursor_field: "asc"}, {"_id": "asc"}]
        assert first["query"] == {"match_all": {}}
        assert first["docvalue_fields"] == [{"field": cursor_field, "format": "epoch_millis"}]
        assert "search_after" not in first
        for page in pages[1:]:
            assert {k: v for k, v in page.items() if k != "search_after"} == first
        assert pages[1]["search_after"] == seed_hits[index][1]["sort"]
        assert pages[-1]["search_after"] == seed_hits[index][-1]["sort"]

    buffered = []
    for message in messages:
        if "captured" in message:
            buffered.append(message["captured"])
        elif "checkpoint" in message:
            updated = message["checkpoint"]["state"]["updated"]["bindingStateV1"]
            if buffered:
                index = buffered[0]["doc"]["_meta"]["index"]
                assert len(buffered) == len(seed_hits[index])
                assert all(doc["doc"]["_meta"]["index"] == index for doc in buffered)
                assert updated[index]["cursor"] == seed_hits[index][-1]["sort"][0]
                assert updated[index]["cursor_field"] == ("ingested_at" if index == "events" else "updated_at")
                buffered.clear()
    assert not buffered


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    HTTPError("search_context_missing_exception", 404),
    HTTPError("all shards failed", 503),
    search_page([], timed_out=True),
    search_page([], _shards={"total": 2, "successful": 1, "failed": 1, "failures": [{"reason": "lost shard"}]}),
])
async def test_failed_sweep_discards_pages_and_restarts_with_fresh_pit(
    connector, config, indices, seed_hits, monkeypatch, failure,
):
    api = OpenSearchAPI(indices, {"orders": [
        [search_page(seed_hits["orders"][:2]), failure],
        [search_page(seed_hits["orders"][:2]), search_page(seed_hits["orders"][2:]), search_page([])],
    ]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, polls = await run_capture(connector, config, monkeypatch, bindings=["orders"])

    assert error is None
    assert polls == [300]
    assert [doc["_meta"]["id"] for doc in captured_documents(messages)] == ["o1", "o2", "o3"]
    assert committed_cursors(messages) == {"orders": 1704067320000}
    assert len(api.created) == 2
    assert api.deleted == api.created
    for pit_id in api.created:
        [probe, routing, first, *_] = [
            kwargs["json"] for method, url, kwargs in api.requests
            if method == "POST" and url.endswith("/_search") and kwargs["json"]["pit"]["id"] == pit_id
        ]
        assert routing["query"] == {"exists": {"field": "_routing"}}
        assert "search_after" not in probe
        assert probe["query"] == {"bool": {"must_not": {"exists": {"field": "updated_at"}}}}
        assert "search_after" not in first
        assert first["query"] == {"match_all": {}}


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    HTTPError("search_context_missing_exception", 404),
    HTTPError("all shards failed", 503),
    search_page([], timed_out=True),
    search_page([], _shards={"total": 2, "successful": 1, "failed": 1, "failures": [{"reason": "lost shard"}]}),
])
async def test_cursor_check_failure_restarts_with_fresh_pit(
    connector, config, indices, seed_hits, monkeypatch, failure,
):
    api = OpenSearchAPI(indices, {"orders": [
        [search_page(seed_hits["orders"][1:]), search_page([])] for _ in range(2)
    ]})
    checks = []

    async def request(log, url, **kwargs):
        body = kwargs.get("json", {})
        if "bool" in body.get("query", {}):
            checks.append(body["pit"]["id"])
            assert "search_after" not in body
            if len(checks) == 1:
                if isinstance(failure, Exception):
                    raise failure
                return json.dumps(failure).encode()
        return await api.request(log, url, **kwargs)

    monkeypatch.setattr(connector, "request", request)
    cursor = 1704067320000
    messages, error, polls = await run_capture(
        connector, config, monkeypatch,
        state={"bindingStateV1": {"orders": {"cursor": cursor}}}, bindings=["orders"],
    )
    assert error is None
    assert polls == [300]
    assert [doc["_meta"]["id"] for doc in captured_documents(messages)] == ["o2", "o3"]
    assert committed_cursors(messages) == {"orders": cursor}
    assert len(api.created) == 2
    assert checks == api.created
    assert api.deleted == api.created


@pytest.mark.asyncio
async def test_repeated_failures_are_visible_and_do_not_commit_documents(
    connector, config, indices, seed_hits, monkeypatch,
):
    api = OpenSearchAPI(indices, {"orders": [
        [search_page(seed_hits["orders"][:2]), search_page([], timed_out=True)]
        for _ in range(3)
    ]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])

    assert isinstance(error, SweepFailed)
    assert captured_documents(messages) == []
    assert committed_cursors(messages) == {}
    assert len(api.created) == 3
    assert api.deleted == api.created


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", [None, 1704067320000])
async def test_empty_sweep_keeps_cursor_and_waits(connector, config, indices, monkeypatch, cursor):
    api = OpenSearchAPI(indices, {"orders": [[search_page([])]]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, polls = await run_capture(
        connector, config, monkeypatch,
        state={"bindingStateV1": {"orders": {"cursor": cursor}}}, bindings=["orders"],
    )
    assert error is None
    assert polls == [300]
    assert captured_documents(messages) == []
    assert committed_cursors(messages) == {"orders": cursor}
    assert len(api.created) == 1
    assert api.deleted == api.created


@pytest.mark.asyncio
async def test_open_validates_mapping_before_starting_capture(connector, config, indices, monkeypatch):
    indices["orders"]["mappings"]["_source"] = {"enabled": False}
    http = AsyncMock(return_value=json.dumps(indices).encode())
    monkeypatch.setattr(connector, "request", http)
    with pytest.raises(ValidationError, match="_source enabled"):
        await connector.open(init_logger(), open_request(config, {}, ["orders"]))
    http.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("source,fields", [
    ({}, {}),
    ({"updated_at": None}, {}),
    ({"updated_at": []}, {}),
    ({"updated_at": ["2024-01-01T00:02:00Z"]}, {"updated_at": ["1704067320000"]}),
    ({"updated_at": ["2024-01-01T00:01:00Z", "2024-01-01T00:02:00Z"]}, {"updated_at": ["1704067260000", "1704067320000"]}),
    ({"updated_at": "invalid date"}, {}),
    ({"updated_at": True}, {"updated_at": ["1704067320000"]}),
    ({"updated_at": "2024-01-01T00:02:00Z"}, {"updated_at": [None]}),
])
async def test_invalid_document_cursor_rejects_entire_sweep(
    connector, config, indices, seed_hits, monkeypatch, source, fields,
):
    invalid = {**seed_hits["orders"][-1], "_source": source, "fields": fields}
    api = OpenSearchAPI(indices, {"orders": [[
        search_page(seed_hits["orders"][:2]), search_page([invalid]),
    ]]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert isinstance(error, ValueError)
    assert "non-null, single-valued date with doc values" in str(error)
    assert captured_documents(messages) == []
    assert committed_cursors(messages) == {}
    assert len(api.created) == 1
    assert api.deleted == api.created


@pytest.mark.asyncio
@pytest.mark.parametrize("shard_response", [False, True])
async def test_disabled_id_sorting_has_actionable_error(
    connector, config, indices, monkeypatch, shard_response,
):
    message = "Fielddata access on the _id field is disallowed; set indices.id_field_data.enabled"
    reason = {"type": "illegal_argument_exception", "reason": message}
    failure = search_page([], _shards={
        "total": 1, "successful": 0, "failed": 1,
        "failures": [{"reason": reason}],
    }) if shard_response else HTTPError(message, 400, json.dumps({
        "error": {
            "type": "search_phase_execution_exception", "reason": "all shards failed",
            "root_cause": [reason], "failed_shards": [{"reason": reason}],
        },
        "status": 400,
    }).encode())
    api = OpenSearchAPI(indices, {"orders": [[failure]]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert isinstance(error, ValidationError)
    assert "indices.id_field_data.enabled=true" in str(error)
    assert "deprecated" in str(error) and "heap" in str(error)
    assert captured_documents(messages) == []
    assert api.deleted == api.created
    assert all("/_settings" not in url for _, url, _ in api.requests)


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [
    b"Fielddata access on the _id field is disallowed",
    b'{"error":{"type":"unrelated_exception","reason":"Fielddata access on the _id field is disallowed"}}',
    b'{"error":{"type":"illegal_argument_exception","reason":"Unknown _id fielddata option"}}',
])
async def test_unrelated_sort_errors_preserve_http_error(connector, config, indices, monkeypatch, body):
    failure = HTTPError(body.decode(), 400, body)
    api = OpenSearchAPI(indices, {"orders": [[failure]]})
    monkeypatch.setattr(connector, "request", api.request)
    _, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert error is failure


@pytest.mark.asyncio
@pytest.mark.parametrize("shard_response", [False, True])
async def test_id_sort_fielddata_breaker(connector, config, indices, monkeypatch, shard_response):
    breaker = {
        "type": "circuit_breaking_exception",
        "reason": "[fielddata] Data too large, data for [_id] would be [680/680b], "
                  "which is larger than the limit of [1/1b]",
    }
    shards = [{"reason": breaker}]
    failure = search_page([], _shards={
        "total": 1, "successful": 0, "failed": 1, "failures": shards,
    }) if shard_response else HTTPError(breaker["reason"], 500, json.dumps({
        "error": {
            "type": "search_phase_execution_exception", "reason": "all shards failed",
            "failed_shards": shards,
        },
        "status": 500,
    }).encode())
    api = OpenSearchAPI(indices, {"orders": [[failure] for _ in range(3)]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert isinstance(error, SweepFailed)
    assert "fielddata circuit breaker tripped while sorting on _id" in str(error)
    assert committed_cursors(messages) == {}
    assert len(api.created) == 3
    assert api.deleted == api.created


@pytest.mark.parametrize("reason", [
    "[parent] Data too large, data for [_id] would exceed the limit",
    "[fielddata] Data too large, data for [amount] would exceed the limit",
])
def test_other_circuit_breakers_preserve_reason(reason):
    with pytest.raises(SweepFailed) as caught:
        _check_sort_error({"type": "circuit_breaking_exception", "reason": reason})
    assert reason in str(caught.value)
    assert "indices.breaker.fielddata.limit" not in str(caught.value)


@pytest.mark.asyncio
async def test_duplicate_page_is_rejected_without_checkpoint(
    connector, config, indices, seed_hits, monkeypatch,
):
    api = OpenSearchAPI(indices, {"orders": [[
        search_page(seed_hits["orders"][:2]), search_page(seed_hits["orders"][:2]),
    ]]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert isinstance(error, ValueError)
    assert "did not advance" in str(error)
    assert captured_documents(messages) == []
    assert committed_cursors(messages) == {}
    assert api.deleted == api.created


@pytest.mark.asyncio
async def test_zero_lookback_retries_from_saved_cursor_and_replays_equal_timestamps(
    connector, config, indices, seed_hits, monkeypatch,
):
    config.advanced.lookback = timedelta()
    api = OpenSearchAPI(indices, {"orders": [
        [search_page(seed_hits["orders"][:2]), HTTPError("PIT expired", 404)],
        [search_page(seed_hits["orders"][:2]), search_page(seed_hits["orders"][2:]), search_page([])],
    ]})
    monkeypatch.setattr(connector, "request", api.request)
    cursor = 1704067320000
    messages, error, polls = await run_capture(
        connector, config, monkeypatch,
        state={"bindingStateV1": {"orders": {"cursor": cursor}}}, bindings=["orders"],
    )
    assert error is None
    assert polls == [300]
    assert [doc["_meta"]["id"] for doc in captured_documents(messages)] == ["o2", "o3"]
    assert committed_cursors(messages) == {"orders": cursor}
    assert len(api.created) == 2
    assert api.deleted == api.created
    for pit_id in api.created:
        probe, routing, *pages = [
            kwargs["json"] for method, url, kwargs in api.requests
            if method == "POST" and url.endswith("/_search") and kwargs["json"]["pit"]["id"] == pit_id
        ]
        assert probe["query"] == {"bool": {"must_not": {"exists": {"field": "updated_at"}}}}
        assert routing["query"] == {"exists": {"field": "_routing"}}
        assert "search_after" not in probe
        assert "search_after" not in pages[0]
        for page in pages:
            assert page["query"] == {"range": {"updated_at": {"gte": cursor, "format": "epoch_millis"}}}


@pytest.mark.asyncio
async def test_lookback_replays_older_documents_without_lowering_checkpoint(
    connector, config, indices, seed_hits, monkeypatch,
):
    config.advanced.lookback = timedelta(seconds=90)
    api = OpenSearchAPI(indices, {"orders": [[search_page(seed_hits["orders"]), search_page([])]]})
    monkeypatch.setattr(connector, "request", api.request)
    cursor = seed_hits["orders"][0]["sort"][0] + 90000
    messages, error, _ = await run_capture(
        connector, config, monkeypatch,
        state={"bindingStateV1": {"orders": {"cursor": cursor}}}, bindings=["orders"],
    )
    assert error is None
    assert [doc["_meta"]["id"] for doc in captured_documents(messages)] == ["o1", "o2", "o3"]
    assert committed_cursors(messages) == {"orders": cursor}
    queries = [
        kwargs["json"]["query"] for _, url, kwargs in api.requests
        if url.endswith("/_search") and "range" in kwargs["json"]["query"]
    ]
    assert queries == [{"range": {"updated_at": {"gte": cursor - 90000, "format": "epoch_millis"}}}] * 2


@pytest.mark.asyncio
async def test_changed_cursor_field_starts_full_sweep(connector, config, indices, seed_hits, monkeypatch):
    api = OpenSearchAPI(indices, {"orders": [[search_page(seed_hits["orders"]), search_page([])]]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(
        connector, config, monkeypatch, bindings=["orders"],
        state={"bindingStateV1": {"orders": {"cursor": 1800000000000, "cursor_field": "expires_at"}}},
    )
    assert error is None
    assert all(
        "range" not in kwargs["json"]["query"]
        for _, url, kwargs in api.requests if url.endswith("/_search")
    )
    assert [doc["_meta"]["id"] for doc in captured_documents(messages)] == ["o1", "o2", "o3"]
    state = committed_state(messages)["bindingStateV1"]["orders"]
    assert state["cursor"] == 1704067320000
    assert state["cursor_field"] == "updated_at"


@pytest.mark.asyncio
@pytest.mark.parametrize("date_format,source_cursor", [
    ("epoch_second", 1704067320),
    ("yyyy/MM/dd HH:mm:ss", "2024/01/01 00:02:00"),
])
async def test_resume_uses_epoch_millis_for_custom_date_mappings(
    connector, config, indices, seed_hits, monkeypatch, date_format, source_cursor,
):
    indices["orders"]["mappings"]["properties"]["updated_at"]["format"] = date_format
    hit = deepcopy(seed_hits["orders"][-1])
    hit["_source"]["updated_at"] = source_cursor
    api = OpenSearchAPI(indices, {"orders": [
        [search_page([hit]), search_page([])],
        [search_page([hit]), search_page([])],
    ]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert error is None
    cursor = committed_cursors(messages)["orders"]
    assert cursor == 1704067320000

    messages, error, _ = await run_capture(
        connector, config, monkeypatch,
        state=committed_state(messages), bindings=["orders"],
    )
    assert error is None
    assert captured_documents(messages)[0]["updated_at"] == source_cursor
    assert committed_cursors(messages) == {"orders": cursor}
    pages = [
        kwargs["json"] for method, url, kwargs in api.requests
        if method == "POST" and url.endswith("/_search") and "range" in kwargs["json"]["query"]
    ]
    assert len(pages) == 2
    for page in pages:
        assert page["query"] == {"range": {"updated_at": {"gte": cursor - 300000, "format": "epoch_millis"}}}
    assert len(api.created) == 2
    assert api.deleted == api.created


@pytest.mark.asyncio
@pytest.mark.parametrize("index,cursor_field", [("orders", "updated_at"), ("events", "ingested_at")])
@pytest.mark.parametrize("missing", [False, True])
async def test_incremental_sweep_rejects_unindexed_cursors(
    connector, config, indices, seed_hits, monkeypatch, index, cursor_field, missing,
):
    invalid = {
        "_index": index, "_id": "invalid",
        "_source": {} if missing else {cursor_field: None},
        "sort": [9223372036854775807, "invalid"], "fields": {},
    }
    api = OpenSearchAPI(indices, {index: [
        [search_page(seed_hits[index]), search_page([])],
        *[[search_page([seed_hits[index][-1], invalid]), search_page([])] for _ in range(2)],
    ]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=[index])
    assert error is None
    cursor = committed_cursors(messages)[index]
    assert cursor == seed_hits[index][-1]["sort"][0]
    state = committed_state(messages)

    for _ in range(2):
        messages, error, polls = await run_capture(
            connector, config, monkeypatch, state=state, bindings=[index],
        )
        assert isinstance(error, ValueError)
        assert cursor_field in str(error)
        assert "non-null, single-valued date with doc values" in str(error)
        assert captured_documents(messages) == []
        assert committed_cursors(messages) == {}
        assert not any("checkpoint" in message for message in messages)
        assert polls == []

    assert len(api.created) == 3
    assert api.deleted == api.created


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", [None, 1704067320000])
async def test_custom_routing_rejects_index_before_paging(
    connector, config, indices, seed_hits, monkeypatch, cursor,
):
    hit = {**seed_hits["orders"][0], "_routing": "x"}
    api = OpenSearchAPI(indices, {"orders": [[search_page([hit])]]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(
        connector, config, monkeypatch, bindings=["orders"],
        state={"bindingStateV1": {"orders": {"cursor": cursor, "last_initialized": "2024-01-01T00:00:00Z"}}},
    )
    assert isinstance(error, ValueError)
    assert "Index 'orders' document 'o1'" in str(error)
    assert "custom routing" in str(error) and "_id values may repeat across shards" in str(error)
    assert captured_documents(messages) == []
    assert committed_cursors(messages) == {}
    assert len(api.pages[api.created[0]]) == 1
    assert api.deleted == api.created


@pytest.mark.asyncio
@pytest.mark.parametrize("field_type,value", [
    ("byte", 12.5),
    ("short", 12.5),
    ("integer", 12.5),
    ("long", 12.5),
    ("unsigned_long", 12.5),
    ("keyword", 42),
])
@pytest.mark.parametrize("array", [False, True])
async def test_discovered_schema_accepts_preserved_coerced_values(
    connector, config, indices, seed_hits, monkeypatch, field_type, value, array,
):
    indices["orders"]["mappings"]["properties"]["amount"] = {"type": field_type}
    source_value = [value, str(value), None] if array else value
    hit = deepcopy(seed_hits["orders"][0])
    hit["_source"]["amount"] = source_value
    api = OpenSearchAPI(indices, {"orders": [[search_page([hit]), search_page([])]]})
    monkeypatch.setattr(connector, "request", api.request)
    discovered = await connector.discover(
        init_logger(), request.Discover(config=config, connectorType="IMAGE")
    )
    schema = next(binding.documentSchema for binding in discovered.bindings if binding.recommendedName == "orders")
    Draft202012Validator.check_schema(schema)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert error is None
    [doc] = captured_documents(messages)
    assert doc["amount"] == source_value
    Draft202012Validator(schema).validate(doc)


@pytest.mark.asyncio
async def test_complete_sort_array_is_forwarded(connector, config, indices, seed_hits, monkeypatch):
    seed_hits["orders"][0]["sort"].append(987)
    api = OpenSearchAPI(indices, {"orders": [[search_page(seed_hits["orders"][:1]), search_page([])]]})
    monkeypatch.setattr(connector, "request", api.request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert error is None
    assert len(captured_documents(messages)) == 1
    [probe, routing, first, last] = [
        kwargs["json"] for method, url, kwargs in api.requests
        if method == "POST" and url.endswith("/_search")
    ]
    assert routing["query"] == {"exists": {"field": "_routing"}}
    assert "search_after" not in probe
    assert "search_after" not in first
    assert last["search_after"] == [1704067260000, "o1", 987]


@pytest.mark.asyncio
async def test_hit_below_lookback_window_fails(connector, config, indices, seed_hits, monkeypatch):
    api = OpenSearchAPI(indices, {"orders": [[search_page(seed_hits["orders"][:1]), search_page([])]]})

    async def request(log, url, **kwargs):
        # Return hits the range query should have excluded.
        if "range" in kwargs.get("json", {}).get("query", {}):
            kwargs = {**kwargs, "json": {**kwargs["json"], "query": {"match_all": {}}}}
        return await api.request(log, url, **kwargs)

    monkeypatch.setattr(connector, "request", request)
    sweep = fetch_documents(
        connector, config.url, "orders", "updated_at", 2, init_logger(), 1704067320000, timedelta(),
    )
    with pytest.raises(ValueError, match="below the look-back window"):
        [item async for item in sweep]
    assert api.deleted == api.created


@pytest.mark.asyncio
async def test_cancelled_search_deletes_pit(connector, config, indices, seed_hits, monkeypatch):
    api = OpenSearchAPI(indices, {"orders": [[search_page(seed_hits["orders"][:2])]]})
    searching = asyncio.Event()

    async def request(log, url, **kwargs):
        if "search_after" in kwargs.get("json", {}):
            searching.set()
            await asyncio.Event().wait()
        return await api.request(log, url, **kwargs)

    monkeypatch.setattr(connector, "request", request)
    sweep = fetch_documents(
        connector, config.url, "orders", "updated_at", 2, init_logger(), None, config.advanced.lookback,
    )

    async def consume():
        return [item async for item in sweep]

    task = asyncio.create_task(consume())
    await asyncio.wait_for(searching.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(api.created) == 1
    assert api.deleted == api.created


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/_search/point_in_time", "/_search"])
async def test_unanswered_request_fails_after_three_attempts(connector, config, indices, monkeypatch, path):
    api = OpenSearchAPI(indices, {"orders": [[] for _ in range(3)]})
    attempts = 0

    async def request(log, url, **kwargs):
        nonlocal attempts
        if kwargs.get("method") == "POST" and url.endswith(path):
            attempts += 1
            await asyncio.Event().wait()
        return await api.request(log, url, **kwargs)

    monkeypatch.setattr("source_opensearch.api.REQUEST_TIMEOUT", 0.01)
    monkeypatch.setattr(connector, "request", request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert isinstance(error, SweepFailed)
    assert "within 7 minutes" in str(error) and "HTTP 429" in str(error)
    assert attempts == 3
    assert committed_cursors(messages) == {}
    assert api.deleted == api.created


@pytest.mark.asyncio
async def test_cleanup_failure_preserves_search_error(
    connector, config, indices, monkeypatch,
):
    api = OpenSearchAPI(indices, {"orders": [[HTTPError("search access denied", 403)]]})

    async def request(log, url, **kwargs):
        if kwargs.get("method") == "DELETE":
            raise HTTPError("cleanup access denied", 403)
        return await api.request(log, url, **kwargs)

    monkeypatch.setattr(connector, "request", request)
    messages, error, _ = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert isinstance(error, HTTPError)
    assert error.message == "search access denied"
    assert captured_documents(messages) == []
    assert committed_cursors(messages) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("partial", [False, True])
async def test_pit_creation_failure_retries_without_losing_data(
    connector, config, indices, seed_hits, monkeypatch, partial,
):
    api = OpenSearchAPI(indices, {"orders": [
        [search_page(seed_hits["orders"]), search_page([])],
        [search_page(seed_hits["orders"]), search_page([])],
    ]})
    attempts = 0

    async def request(log, url, **kwargs):
        nonlocal attempts
        if kwargs.get("method") == "POST" and url.endswith("/_search/point_in_time"):
            attempts += 1
            if attempts == 1:
                if not partial:
                    raise HTTPError("node unavailable", 503)
                body = json.loads(await api.request(log, url, **kwargs))
                body["_shards"] = {"total": 2, "successful": 1, "failed": 1}
                return json.dumps(body).encode()
        return await api.request(log, url, **kwargs)

    monkeypatch.setattr(connector, "request", request)
    messages, error, polls = await run_capture(connector, config, monkeypatch, bindings=["orders"])
    assert error is None
    assert polls == [300]
    assert attempts == 2
    assert [doc["_meta"]["id"] for doc in captured_documents(messages)] == ["o1", "o2", "o3"]
    assert committed_cursors(messages) == {"orders": 1704067320000}
    assert api.deleted == api.created
