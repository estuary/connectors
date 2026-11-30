"""Offline protocol and HTTP tests; all credentials and records are synthetic."""

import asyncio
import base64
import io
import json
import subprocess
import sys
from collections.abc import AsyncGenerator, Coroutine
from datetime import UTC, datetime, timedelta
from logging import getLogger
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import aiohttp
import pytest
from estuary_cdk.capture import Task, common, request
from estuary_cdk.capture.common import ResourceConfig
from estuary_cdk.capture.document import BaseDocument
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.flow import BasicAuth, CaptureBinding
from estuary_cdk.http import HTTPError, RateLimiter, TokenSource
from freezegun import freeze_time
from jsonschema import Draft202012Validator
from multidict import CIMultiDict, CIMultiDictProxy
from pydantic import ValidationError

from source_lob import Connector, api
from source_lob.models import (
    INCREMENTAL_STREAMS,
    SNAPSHOT_STREAMS,
    ApiKey,
    EndpointConfig,
    MailPiece,
)
from source_lob.resources import all_resources

LOG = getLogger(__name__)
BASE_URL = "http://lob-test:8000/v1"
API_KEY = "test_synthetic_key"
NAMES = (*INCREMENTAL_STREAMS, *SNAPSHOT_STREAMS)
DENIED = {"self_mailers": 404, "booklets": 403, "buckslips": 422, "billing_groups": 403}
NOW = datetime(2026, 11, 30, 12, tzinfo=UTC)


def config(**kwargs: Any) -> EndpointConfig:
    return EndpointConfig(
        credentials=ApiKey(api_key=API_KEY), api_base_url=BASE_URL, **kwargs
    )


def page(
    *documents: dict[str, Any], next_url: str | None = None, **kwargs: Any
) -> dict[str, Any]:
    return {
        "object": "list",
        "data": list(documents),
        "count": len(documents),
        "next_url": next_url,
        "previous_url": None,
        **kwargs,
    }


def response(
    body: dict[str, Any] | list[dict[str, Any]],
    status: int = 200,
    headers: dict[str, str] | None = None,
) -> Any:
    encoded = json.dumps(body).encode()

    async def chunks() -> AsyncGenerator[bytes, None]:
        for position in range(0, len(encoded), 17):
            yield encoded[position : position + 17]

    return SimpleNamespace(
        status=status,
        headers=CIMultiDictProxy(CIMultiDict(headers or {})),
        content=SimpleNamespace(iter_any=chunks),
        content_type="application/json",
        request_info=SimpleNamespace(url=BASE_URL),
        read=AsyncMock(return_value=encoded),
        release=AsyncMock(),
        raise_for_status=Mock(),
    )


def connector(*responses: Any) -> tuple[Connector, AsyncMock]:
    c = Connector()
    transport = AsyncMock(side_effect=responses)
    c.inner = cast(aiohttp.ClientSession, SimpleNamespace(request=transport))
    c.rate_limiter = RateLimiter()
    c.rate_limiter.delay = 0
    c.token_source = TokenSource(
        oauth_spec=None, credentials=BasicAuth(username=API_KEY, password="")
    )
    return c, transport


def denied_response(name: str, status: int) -> Any:
    code = (
        "buckslip_not_allowed"
        if name == "buckslips" and status == 422
        else "unauthorized"
    )
    return response({"error": {"code": code, "status_code": status}}, status)


def probe_responses(denied: dict[str, int] = DENIED) -> list[Any]:
    return [
        denied_response(name, denied[name])
        if name in denied
        else response([{"id": "synthetic_uploads"}])
        if name == "uploads"
        else response(
            page(
                {"id": f"synthetic_{name}"}, next_url=f"{BASE_URL}/{name}?after=opaque"
            )
        )
        for name in NAMES
    ]


def test_config_defaults_and_api_key_schema():
    raw = {"credentials": {"api_key": API_KEY}}
    endpoint = EndpointConfig.model_validate(raw)
    assert endpoint.credentials.credentials_title == "API Key"
    assert endpoint.credentials.access_token == API_KEY
    assert endpoint.start_date == datetime(2010, 1, 1, tzinfo=UTC)
    assert endpoint.lookback_days == 30
    assert endpoint.api_base_url == "https://api.lob.com/v1"
    schema = EndpointConfig.model_json_schema()
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(raw)
    credentials = schema["$defs"]["ApiKey"]
    assert credentials["required"] == ["api_key"]
    assert "access_token" not in credentials["properties"]
    assert credentials["properties"]["api_key"]["type"] == "string"
    assert credentials["properties"]["api_key"]["secret"] is True
    assert "format" not in credentials["properties"]["api_key"]
    assert schema["properties"]["start_date"]["default"] == "2010-01-01T00:00:00Z"
    assert schema["properties"]["start_date"]["format"] == "date-time"
    assert schema["properties"]["lookback_days"]["exclusiveMinimum"] == 0


@pytest.mark.parametrize(
    "credentials", [{}, {"api_key": None}, {"api_key": 7}, {"api_key": ""}]
)
def test_api_key_is_required(credentials: dict[str, Any]):
    with pytest.raises(ValidationError):
        EndpointConfig.model_validate({"credentials": credentials})


@pytest.mark.parametrize("value", [0, -1, 1.5, True, "30"])
def test_lookback_requires_positive_integer(value: Any):
    with pytest.raises(ValidationError):
        config(lookback_days=value)


@pytest.mark.parametrize("value", ["2026-11-30", "2026-11-30T12:00:00", "invalid"])
def test_start_date_requires_timezone(value: str):
    with pytest.raises(ValidationError):
        config(start_date=value)


@pytest.mark.parametrize(
    "url",
    [
        "lob-test:8000/v1",
        "ftp://lob-test/v1",
        "http:///v1",
        "http://user:password@lob-test/v1",
        f"{BASE_URL}?key=value",
        f"{BASE_URL}#fragment",
        f"{BASE_URL}/../v2",
        f"{BASE_URL}/%2e%2e",
        "http://lob-test:invalid/v1",
        "http://lob-test /v1",
    ],
)
def test_api_base_url_validation(url: str):
    with pytest.raises(ValidationError):
        EndpointConfig(credentials=ApiKey(api_key=API_KEY), api_base_url=url)


def test_api_base_url_trailing_slash():
    endpoint = EndpointConfig(
        credentials=ApiKey(api_key=API_KEY), api_base_url=f"{BASE_URL}/"
    )
    assert endpoint.api_base_url == BASE_URL


def test_spec_entrypoint():
    result = subprocess.run(
        [sys.executable, "-m", "source_lob"],
        input='{"spec": {}}\n',
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    spec = json.loads(result.stdout)["spec"]
    assert spec["protocol"] == 3032023
    assert spec["resourcePathPointers"] == ["/name"]
    assert spec["documentationUrl"] == "https://go.estuary.dev/source-lob"
    Draft202012Validator.check_schema(spec["configSchema"])
    Draft202012Validator(spec["resourceConfigSchema"]).validate(
        {"name": "letters", "interval": "PT1M"}
    )


@pytest.mark.asyncio
async def test_discovery_protocol_probes_every_resource_with_basic_auth():
    c, transport = connector(*probe_responses())
    output = io.BytesIO()
    c.output = output
    discover = c.request_class().model_validate(
        {
            "discover": {
                "connectorType": "IMAGE",
                "config": config().model_dump(mode="json", by_alias=True),
            }
        }
    )
    await c.handle(LOG, discover)
    bindings = json.loads(output.getvalue())["discovered"]["bindings"]
    assert len(bindings) == 9
    assert [b["recommendedName"] for b in bindings] == [
        n for n in NAMES if n not in DENIED
    ]
    for binding in bindings:
        name = binding["recommendedName"]
        assert binding["resourceConfig"]["name"] == name
        assert binding["resourceConfig"]["interval"] == (
            "PT30M" if name in INCREMENTAL_STREAMS else "PT1H"
        )
        assert binding["resourcePath"] == [name]
        assert binding["key"] == (
            ["/id"] if name in INCREMENTAL_STREAMS else ["/_meta/row_id"]
        )
        schema = binding["documentSchema"]
        Draft202012Validator.check_schema(schema)
        assert schema["x-infer-schema"] is True
        if name in INCREMENTAL_STREAMS:
            assert schema["properties"]["id"]["type"] == "string"
            assert "id" in schema["required"]
        else:
            Draft202012Validator(schema).validate({"_meta": {"row_id": 0, "op": "d"}})

    assert transport.await_count == 13
    for name, call in zip(NAMES, transport.await_args_list, strict=True):
        assert str(call.kwargs["url"]) == f"{BASE_URL}/{name}"
        assert call.kwargs["method"] == "GET"
        assert call.kwargs["params"] == (None if name == "uploads" else {"limit": 1})
        assert call.kwargs["allow_redirects"] is False
        authorization = call.kwargs["headers"]["Authorization"]
        scheme, token = authorization.split(" ")
        assert scheme == "Basic"
        assert base64.b64decode(token).decode() == f"{API_KEY}:"


@pytest.mark.asyncio
@freeze_time(NOW)
async def test_snapshot_resources_use_cdk_defaults():
    c, _ = connector(*probe_responses({}))
    resources = await all_resources(LOG, c, config())
    assert len(resources) == 13
    snapshots = [r for r in resources if isinstance(r, common.SnapshotResource)]
    assert [r.name for r in snapshots] == list(SNAPSHOT_STREAMS)
    assert all(r.model is BaseDocument for r in snapshots)
    assert all(r.initial_config.interval == timedelta(hours=1) for r in snapshots)
    for resource in resources:
        if resource.name in INCREMENTAL_STREAMS:
            assert resource.initial_config.interval == timedelta(minutes=30)
            state = resource.initial_state
            assert isinstance(state.inc, common.ResourceState.Incremental)
            assert isinstance(state.backfill, common.ResourceState.Backfill)
            assert state.inc.cursor == NOW
            assert state.backfill.cutoff == NOW - api.LAG


@pytest.mark.asyncio
@pytest.mark.parametrize("name, status", [("letters", 403), ("addresses", 404)])
async def test_resource_omissions_are_based_on_probe_response(name: str, status: int):
    c, _ = connector(*probe_responses({name: status}))
    resources = await all_resources(LOG, c, config())
    assert [r.name for r in resources] == [n for n in NAMES if n != name]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 401, 405, 422])
@pytest.mark.parametrize("name", ["letters", "uploads"])
async def test_permanent_probe_failures_fail_discovery(status: int, name: str):
    replies = probe_responses({name: status})
    c, transport = connector(*replies)
    with pytest.raises(HTTPError) as caught:
        await c.discover(LOG, request.Discover(connectorType="IMAGE", config=config()))
    assert caught.value.code == status
    assert transport.await_count == NAMES.index(name) + 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name, code", [("buckslips", "buckslip_not_allowed"), ("cards", "card_not_allowed")]
)
async def test_discovery_omits_not_allowed_422(name: str, code: str):
    replies = probe_responses({})
    replies[NAMES.index(name)] = response(
        {
            "error": {
                "message": f"{name} is not available for your account",
                "status_code": 422,
                "code": code,
            }
        },
        422,
    )
    c, transport = connector(*replies)
    resources = await all_resources(LOG, c, config())
    assert [r.name for r in resources] == [n for n in NAMES if n != name]
    assert transport.await_count == len(NAMES)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"error": {"code": "invalid_parameter"}},
        {"error": {"code": "card_not_allowed_extra"}},
        {"code": "card_not_allowed"},
        {"error": {"code": None}},
        {"error": "card_not_allowed"},
    ],
)
async def test_other_422_errors_fail_discovery(body: dict[str, Any]):
    replies = probe_responses({})
    replies[NAMES.index("cards")] = response(body, 422)
    c, transport = connector(*replies)
    with pytest.raises(HTTPError) as caught:
        await all_resources(LOG, c, config())
    assert caught.value.code == 422
    assert caught.value.body == json.dumps(body).encode()
    assert transport.await_count == NAMES.index("cards") + 1


@pytest.mark.asyncio
async def test_invalid_key_401_fails_validation():
    c, _ = connector(response({"message": "Invalid API key"}, 401))
    with pytest.raises(HTTPError) as caught:
        await c.validate(
            LOG,
            request.Validate[EndpointConfig, ResourceConfig](
                name="test/capture", connectorType="IMAGE", config=config(), bindings=[]
            ),
        )
    assert caught.value.code == 401


@pytest.mark.asyncio
async def test_malformed_list_response_fails_discovery():
    c, _ = connector(response({"data": []}))
    with pytest.raises(ValidationError):
        await all_resources(LOG, c, config())


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [301, 302, 307, 308])
async def test_redirect_is_not_followed(status: int):
    redirect = response(
        {}, status, {"Location": "https://unexpected.invalid/v1/letters"}
    )
    c, transport = connector(redirect)
    with pytest.raises(HTTPError, match="redirect"):
        await all_resources(LOG, c, config())
    assert transport.await_count == 1
    assert transport.await_args.kwargs["allow_redirects"] is False
    redirect.release.assert_awaited_once()


@pytest.mark.asyncio
@freeze_time(NOW)
@pytest.mark.parametrize(
    "headers, expected_delay",
    [
        ({"Retry-After": "2", "ratelimit-reset": str(NOW.timestamp() + 20)}, 2),
        ({"Retry-After": "Mon, 30 Nov 2026 12:00:03 GMT"}, 3),
        ({"ratelimit-reset": str(NOW.timestamp() + 4)}, 4),
        ({"ratelimit-reset": str(NOW.timestamp() - 1)}, 0),
        ({}, 1),
    ],
)
async def test_rate_limit_retries_same_url(
    monkeypatch: pytest.MonkeyPatch, headers: dict[str, str], expected_delay: float
):
    sleep = AsyncMock()
    monkeypatch.setattr(api.asyncio, "sleep", sleep)
    throttled = response({"message": "Rate limited"}, 429, headers)
    c, transport = connector(throttled, response(page()))
    url = f"{BASE_URL}/letters?limit=100&after=opaque%2f%2B%3D&date_created=%7b%7d"
    await c.request(LOG, url)
    assert transport.await_count == 2
    assert str(transport.await_args_list[0].kwargs["url"]) == url
    assert transport.await_args_list[0] == transport.await_args_list[1]
    assert sleep.await_args_list[-1].args == (expected_delay,)
    throttled.release.assert_awaited_once()


@pytest.mark.asyncio
async def test_pages_follow_verbatim_next_url_and_preserve_json_types():
    next_url = (
        f"{BASE_URL}/checks?limit=100&after=opaque%2f%2B%3d&include%5B%5D=total_count"
    )
    first = {
        "id": "chk_synthetic_1",
        "date_created": "2026-11-01T00:00:00Z",
        "amount": 12.34,
        "check_number": 1001,
        "tracking_events": [],
        "expected_delivery_date": None,
        "to": {"address_city": "SAN FRANCISCO", "address_line2": None},
        "metadata": {"reference": "50"},
    }
    second = {
        "id": "chk_synthetic_2",
        "date_created": "2026-11-02T00:00:00Z",
        "canary": "page-two",
    }
    c, transport = connector(
        response(page(first, next_url=next_url, total_count=2)), response(page(second))
    )
    documents = [
        d async for d in api.LobClient(c, BASE_URL).pages(LOG, "checks", MailPiece)
    ]
    assert [
        d.model_dump(mode="json", by_alias=True, exclude={"meta_"}) for d in documents
    ] == [first, second]
    assert transport.await_args_list[0].kwargs["params"] == {"limit": 100}
    assert str(transport.await_args_list[1].kwargs["url"]) == next_url
    assert transport.await_args_list[1].kwargs["params"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    [
        "https://unexpected.invalid/v1/letters?after=x",
        "http://lob-test:8001/v1/letters?after=x",
        "http://lob-test:8000/v2/letters?after=x",
        "http://lob-test:8000/v10/letters?after=x",
        "http://lob-test:8000/v1/../letters?after=x",
        "http://lob-test:8000/v1/%2e%2e/letters?after=x",
        "http://user@lob-test:8000/v1/letters?after=x",
        "/v1/letters?after=x",
    ],
)
async def test_unexpected_next_url_rejected_before_request(url: str):
    c, transport = connector(response(page(next_url=url)))
    with pytest.raises(ValueError, match="configured API"):
        _ = [
            d async for d in api.LobClient(c, BASE_URL).pages(LOG, "letters", MailPiece)
        ]
    assert transport.await_count == 1


@pytest.mark.asyncio
async def test_repeated_next_url_fails_without_reusing_token():
    next_url = f"{BASE_URL}/letters?after=single-use"
    c, transport = connector(
        response(page(next_url=next_url)), response(page(next_url=next_url))
    )
    with pytest.raises(RuntimeError, match="Repeated"):
        _ = [
            d async for d in api.LobClient(c, BASE_URL).pages(LOG, "letters", MailPiece)
        ]
    assert transport.await_count == 2


@pytest.mark.asyncio
async def test_full_page_with_null_next_url_completes():
    c, transport = connector(
        response(
            page(
                *(
                    {"id": f"ltr_{i}", "date_created": NOW.isoformat()}
                    for i in range(100)
                )
            )
        )
    )
    documents = [
        d async for d in api.LobClient(c, BASE_URL).pages(LOG, "letters", MailPiece)
    ]
    assert len(documents) == 100
    assert transport.await_count == 1


@pytest.mark.asyncio
async def test_backfill_drains_timestamp_ties_before_completing():
    created = (NOW - timedelta(days=2)).isoformat()
    documents = [{"id": f"ltr_{i}", "date_created": created} for i in range(101)]
    next_url = f"{BASE_URL}/letters?limit=100&after=opaque-tie"
    c, transport = connector(
        response(page(*documents[:100], next_url=next_url)),
        response(page(documents[100])),
    )
    start = datetime(2010, 1, 1, tzinfo=UTC)
    output = [
        d
        async for d in api.backfill_mail(
            api.LobClient(c, BASE_URL), "letters", start, LOG, None, NOW
        )
    ]
    assert [d.id for d in output] == [d["id"] for d in documents]
    params = transport.await_args_list[0].kwargs["params"]
    assert set(params) == {"limit", "date_created", "sort_by"}
    assert params["limit"] == 100
    assert json.loads(params["date_created"]) == {
        "gte": start.isoformat(),
        "lt": NOW.isoformat(),
    }
    assert json.loads(params["sort_by"]) == {"date_created": "asc"}


@pytest.mark.asyncio
@freeze_time(NOW)
@pytest.mark.parametrize("incremental", [False, True])
async def test_interrupted_window_restarts_without_consumed_token(incremental: bool):
    start = datetime(2010, 1, 1, tzinfo=UTC)
    cutoff = NOW - api.LAG - timedelta(minutes=2)
    state = common.ResourceState(
        inc=common.ResourceState.Incremental(cursor=cutoff),
        backfill=common.ResourceState.Backfill(cutoff=cutoff, next_page=None),
    )
    committed = state.model_dump_json()
    created = (cutoff - timedelta(days=1)).isoformat()
    first = {"id": "ltr_first", "date_created": created}
    second = {"id": "ltr_second", "date_created": created}
    consumed = f"{BASE_URL}/letters?after=consumed"
    c, _ = connector(
        response(page(first, next_url=consumed)), RuntimeError("interrupted")
    )

    def window(http: Connector) -> AsyncGenerator[Any, None]:
        restored = common.ResourceState.model_validate_json(committed)
        client = api.LobClient(http, BASE_URL)
        if incremental:
            assert isinstance(restored.inc, common.ResourceState.Incremental)
            return api.fetch_mail(
                client,
                "letters",
                start,
                30,
                timedelta(minutes=1),
                LOG,
                restored.inc.cursor,
            )
        assert isinstance(restored.backfill, common.ResourceState.Backfill)
        return api.backfill_mail(
            client,
            "letters",
            start,
            LOG,
            restored.backfill.next_page,
            restored.backfill.cutoff,
        )

    before_crash: list[Any] = []
    with pytest.raises(RuntimeError, match="interrupted"):
        async for item in window(c):
            before_crash.append(item)
    assert [d.id for d in before_crash] == ["ltr_first"]
    assert all(isinstance(d, MailPiece) for d in before_crash)
    assert state.model_dump_json() == committed

    fresh = f"{BASE_URL}/letters?after=fresh"
    resumed, transport = connector(
        response(page(first, next_url=fresh)), response(page(second))
    )
    output = [item async for item in window(resumed)]
    assert [d.id for d in output if isinstance(d, MailPiece)] == [
        "ltr_first",
        "ltr_second",
    ]
    assert str(transport.await_args_list[0].kwargs["url"]) == f"{BASE_URL}/letters"
    assert str(transport.await_args_list[1].kwargs["url"]) == fresh
    if incremental:
        assert output[-1] == NOW
    else:
        assert all(isinstance(d, MailPiece) for d in output)


@pytest.mark.asyncio
@freeze_time(NOW + timedelta(microseconds=123456))
async def test_poll_reads_recent_creation_window_and_then_waits():
    now = NOW + timedelta(microseconds=123456)
    c, transport = connector(
        response(
            page(
                {
                    "id": "ltr_recent",
                    "date_created": (NOW - timedelta(days=1)).isoformat(),
                    "tracking_events": [],
                }
            )
        )
    )
    client = api.LobClient(c, BASE_URL)
    start = datetime(2010, 1, 1, tzinfo=UTC)
    cursor = NOW - api.LAG - timedelta(minutes=1)
    output = [
        d
        async for d in api.fetch_mail(
            client, "letters", start, 30, timedelta(minutes=1), LOG, cursor
        )
    ]
    assert output[0].id == "ltr_recent"
    assert output[-1] == now
    params = transport.await_args.kwargs["params"]
    assert set(params) == {"limit", "date_created", "sort_by"}
    assert json.loads(params["date_created"]) == {
        "gte": (cursor - api.LAG - timedelta(days=30)).isoformat(),
        "lt": (NOW - api.LAG).isoformat(),
    }
    assert [
        d
        async for d in api.fetch_mail(
            client, "letters", start, 30, timedelta(minutes=1), LOG, output[-1]
        )
    ] == []
    assert transport.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "interval", [timedelta(minutes=30), timedelta(hours=18), timedelta(days=2)]
)
async def test_cdk_scheduler_polls_without_gaps(
    monkeypatch: pytest.MonkeyPatch, interval: timedelta
):
    c, transport = connector(*probe_responses())
    resources = await all_resources(LOG, c, config(lookback_days=1))
    resource = next(r for r in resources if r.name == "letters")
    binding = CaptureBinding[ResourceConfig].model_validate(
        {
            "resourceConfig": {"name": "letters", "interval": interval},
            "resourcePath": ["letters"],
            "stateKey": "letters",
            "collection": {"name": "test/letters", "writeSchema": {}, "key": ["/id"]},
        }
    )
    state = common.ResourceState(
        inc=common.ResourceState.Incremental(cursor=NOW - interval - api.LAG)
    )
    created = NOW + min(timedelta(hours=1), interval / 2)
    document = {"id": "ltr_between_polls", "date_created": created.isoformat()}
    polls: list[datetime] = []
    windows: list[tuple[datetime, datetime]] = []
    output = io.BytesIO()
    stopping = Task.Stopping()

    def mail_response(**kwargs: Any) -> Any:
        assert str(kwargs["url"]) == f"{BASE_URL}/letters"
        bounds = json.loads(kwargs["params"]["date_created"])
        lower, upper = (
            datetime.fromisoformat(bounds["gte"]),
            datetime.fromisoformat(bounds["lt"]),
        )
        polls.append(datetime.now(tz=UTC))
        windows.append((lower, upper))
        if len(polls) == 3:
            stopping.event.set()
        return response(page(*([document] if lower <= created < upper else [])))

    transport.side_effect = mail_response
    waits = 0
    with freeze_time(NOW, real_asyncio=True) as frozen:

        async def advance_time(awaitable: Coroutine[Any, Any, Any], timeout: float):
            nonlocal waits
            awaitable.close()
            waits += 1
            assert waits < 10
            frozen.tick(timedelta(seconds=timeout))
            raise TimeoutError

        monkeypatch.setattr(common.asyncio, "wait_for", advance_time)
        async with asyncio.timeout(10), asyncio.TaskGroup() as tg:
            resource.open(
                binding,
                0,
                state,
                Task(
                    log=LOG,
                    connector_status=Mock(),
                    name="capture",
                    output=output,
                    stopping=stopping,
                    tg=tg,
                    transactor=Transactor(output),
                    catalog_task_name="test/source-lob",
                ),
                [],
            )

    assert stopping.first_error is None
    messages = [json.loads(line) for line in output.getvalue().splitlines()]
    captured = [m["captured"]["doc"]["id"] for m in messages if "captured" in m]
    checkpoints = [
        datetime.fromisoformat(
            m["checkpoint"]["state"]["updated"]["bindingStateV1"]["letters"]["inc"][
                "cursor"
            ]
        )
        for m in messages
        if "checkpoint" in m
    ]
    assert "ltr_between_polls" in captured
    assert polls == [NOW + i * interval for i in range(3)]
    assert checkpoints == polls
    assert all(
        lower <= previous_upper
        for (_, previous_upper), (lower, _) in zip(windows, windows[1:])
    )


@pytest.mark.asyncio
@freeze_time(NOW)
@pytest.mark.parametrize(
    "previous_poll, start, expected_lower",
    [
        (
            NOW - timedelta(hours=18),
            NOW - timedelta(days=60),
            NOW - timedelta(days=1, hours=18) - api.LAG,
        ),
        (
            NOW - timedelta(days=3),
            NOW - timedelta(days=60),
            NOW - timedelta(days=4) - api.LAG,
        ),
        (
            NOW - timedelta(days=3) + timedelta(microseconds=123456),
            NOW - timedelta(days=60),
            NOW - timedelta(days=4) - api.LAG,
        ),
        (NOW - timedelta(days=3), NOW - timedelta(days=2), NOW - timedelta(days=2)),
        (NOW - timedelta(hours=18), NOW - timedelta(hours=6), NOW - timedelta(hours=6)),
    ],
)
async def test_poll_window_covers_previous_lookback(
    previous_poll: datetime, start: datetime, expected_lower: datetime
):
    c, transport = connector(response(page()))
    output = [
        item
        async for item in api.fetch_mail(
            api.LobClient(c, BASE_URL),
            "letters",
            start,
            1,
            timedelta(minutes=30),
            LOG,
            previous_poll,
        )
    ]
    bounds = json.loads(transport.await_args.kwargs["params"]["date_created"])
    assert bounds == {
        "gte": expected_lower.isoformat(),
        "lt": (NOW - api.LAG).isoformat(),
    }
    assert output == [NOW]


@pytest.mark.asyncio
@pytest.mark.parametrize("empty", [False, True])
async def test_uploads_probe_and_snapshot_use_plain_get(empty: bool):
    rows = (
        []
        if empty
        else [
            {
                "id": "upl_first",
                "dateCreated": "2026-11-01T00:00:00Z",
                "dateModified": "2026-11-02T00:00:00Z",
                "totalMailpieces": 2,
                "optionalAddressColumnMapping": {"address_line2": None},
                "errors": [],
            },
            {"id": "upl_second", "unchanged": True},
        ]
    )
    c, transport = connector(response(rows), response(rows))
    client = api.LobClient(c, BASE_URL)
    await client.probe(LOG, "uploads")
    documents = [d async for d in api.snapshot_resources(client, "uploads", LOG)]
    assert [d.model_dump(mode="json", exclude={"meta_"}) for d in documents] == rows
    assert transport.await_count == 2
    for call in transport.await_args_list:
        assert str(call.kwargs["url"]) == f"{BASE_URL}/uploads"
        assert call.kwargs["method"] == "GET"
        assert call.kwargs["params"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("name", [n for n in SNAPSHOT_STREAMS if n != "uploads"])
async def test_snapshot_reads_all_pages_without_date_filters(name: str):
    first = {
        "id": f"{name}_first",
        "description": None,
        "metadata": {"reference": "50"},
        "tags": [],
    }
    second = {"id": f"{name}_second", "unchanged": True}
    next_url = f"{BASE_URL}/{name}?limit=100&after=snapshot-page-2"
    c, transport = connector(
        response(page(first, next_url=next_url)), response(page(second))
    )
    output = [
        d async for d in api.snapshot_resources(api.LobClient(c, BASE_URL), name, LOG)
    ]
    assert [d.model_dump(mode="json", exclude={"meta_"}) for d in output] == [
        first,
        second,
    ]
    assert transport.await_args_list[0].kwargs["params"] == {"limit": 100}
    assert transport.await_args_list[1].kwargs["params"] is None
