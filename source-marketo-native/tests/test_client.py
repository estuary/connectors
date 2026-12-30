"""Tests for the function that sends the connector's Marketo requests and for
how the connector gets its access tokens.

Marketo reports most failures with HTTP 200, keeps handing out one access token
until it expires, and takes the client secret in the Identity endpoint's query
string. Handling those depends on the CDK's `HTTPMixin` session, so these tests
run the real connector class and the CDK's real request loop against a local
server answering like Marketo. The responses are adapted from the examples in
Adobe's documentation.
"""

import asyncio
import logging
from typing import Any

import aiohttp
import pytest
from estuary_cdk.http import HTTPError
from pydantic import BaseModel
from source_marketo_native.api.client import (
    IDENTITY_TOKEN_PATH,
    MAX_TOKEN_RENEWALS,
    MarketoError,
    request,
    request_file,
)

from .harness import (
    CLIENT_SECRET,
    ReceivedRequest,
    Reply,
    connector_session,
    failed,
    fake_marketo,
    token,
)

LOG = logging.getLogger(__name__)
ACTIVITY_TYPES_PATH = "/rest/v1/activities/types.json"
FILE_PATH = "/bulk/v1/activities/export/ce45a7a1-f19d-4ce2-882c-a3c795940a7d/file.json"


class ActivityType(BaseModel, extra="allow"):
    id: int
    name: str


ACTIVITY_TYPES: Reply = (
    200,
    {
        "requestId": "6e78#148ad3b76f1",
        "success": True,
        "result": [
            {
                "id": 2,
                "name": "Fill Out Form",
                "description": "User fills out and submits form on web page",
                "primaryAttribute": {"name": "Webform ID", "dataType": "integer"},
                "attributes": [{"name": "Client IP Address", "dataType": "string"}],
            }
        ],
    },
)

# The header and first row of Adobe's example of a Bulk Activity Extract file,
# without the row's `Reason` attribute.
FILE = b"""marketoGUID,leadId,activityDate,activityTypeId,campaignId,primaryAttributeValueId,primaryAttributeValue,attributes
783957693,5414087,2022-02-13T14:06:20Z,104,8497,1670,MembershipTest1,"{""Program Member ID"":3240303,""Acquired By"":true,""Old Status"":""Not in Program"",""New Status ID"":21,""Success"":false,""New Status"":""On List"",""Old Status ID"":20}"
"""


def _authorizations(received: list[ReceivedRequest], path: str) -> list[str | None]:
    return [r.authorization for r in received if r.path == path]


@pytest.mark.parametrize(
    "code,message",
    [("603", "Access denied"), ("607", "Daily quota reached")],
)
@pytest.mark.asyncio
async def test_a_failed_response_raises_marketos_code_and_message_without_a_retry(
    code: str, message: str, waits: list[float]
):
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        ACTIVITY_TYPES_PATH: [failed(code, message)],
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        with pytest.raises(MarketoError) as err:
            await request(
                LOG, connector, ActivityType, f"{base_url}{ACTIVITY_TYPES_PATH}"
            )

    assert f"{code}: {message}" in str(err.value)
    assert len(_authorizations(received, ACTIVITY_TYPES_PATH)) == 1
    assert waits == []


@pytest.mark.parametrize("code", ["601", "602"])
@pytest.mark.asyncio
async def test_a_rejected_access_token_is_replaced_and_the_request_retried(code: str):
    script = {
        IDENTITY_TOKEN_PATH: [token(1), token(2)],
        ACTIVITY_TYPES_PATH: [failed(code, "Access token rejected"), ACTIVITY_TYPES],
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        response = await request(
            LOG, connector, ActivityType, f"{base_url}{ACTIVITY_TYPES_PATH}"
        )

    assert response.success
    assert _authorizations(received, ACTIVITY_TYPES_PATH) == [
        "Bearer token-1",
        "Bearer token-2",
    ]


@pytest.mark.asyncio
async def test_a_request_marketo_rejects_with_every_new_token_fails():
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        ACTIVITY_TYPES_PATH: [failed("601", "Access token invalid")],
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        with pytest.raises(MarketoError) as err:
            await request(
                LOG, connector, ActivityType, f"{base_url}{ACTIVITY_TYPES_PATH}"
            )

    assert "601:" in str(err.value)
    assert len(_authorizations(received, ACTIVITY_TYPES_PATH)) == 1 + MAX_TOKEN_RENEWALS


@pytest.mark.parametrize(
    "code,message",
    [
        ("606", "Max rate limit '100' exceeded with in '20' secs"),
        ("615", "Concurrent access limit reached"),
    ],
)
@pytest.mark.asyncio
async def test_a_rate_or_concurrency_limit_is_retried_after_a_wait(
    code: str, message: str, waits: list[float]
):
    limited = failed(code, message)
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        ACTIVITY_TYPES_PATH: [limited, limited, ACTIVITY_TYPES],
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        response = await request(
            LOG, connector, ActivityType, f"{base_url}{ACTIVITY_TYPES_PATH}"
        )

    assert response.success
    assert len(_authorizations(received, ACTIVITY_TYPES_PATH)) == 3
    assert waits == [20.0, 40.0]


@pytest.mark.asyncio
async def test_a_failed_response_sent_in_place_of_a_file_raises_marketos_code():
    # If the connector read this JSON body as a CSV file, it would see a header
    # and no rows, and the failure would go unnoticed.
    script = {
        IDENTITY_TOKEN_PATH: [token(1)],
        FILE_PATH: [failed("603", "Access denied")],
    }
    async with (
        fake_marketo(script) as (base_url, _),
        connector_session(base_url) as connector,
    ):
        with pytest.raises(MarketoError) as err:
            [
                chunk
                async for chunk in request_file(
                    LOG, connector, f"{base_url}{FILE_PATH}"
                )
            ]

    assert "603:" in str(err.value)


@pytest.mark.asyncio
async def test_a_file_request_is_retried_on_a_rejected_token_and_on_a_limit(
    waits: list[float],
):
    script = {
        IDENTITY_TOKEN_PATH: [token(1), token(2)],
        FILE_PATH: [
            failed("602", "Access token expired"),
            failed("606", "Max rate limit '100' exceeded with in '20' secs"),
            (200, FILE),
        ],
    }
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        chunks = [
            chunk
            async for chunk in request_file(LOG, connector, f"{base_url}{FILE_PATH}")
        ]

    assert b"".join(chunks) == FILE
    assert _authorizations(received, FILE_PATH) == [
        "Bearer token-1",
        "Bearer token-2",
        "Bearer token-2",
    ]
    assert waits == [20.0]


@pytest.mark.asyncio
async def test_the_client_secret_is_sent_as_a_query_parameter_and_an_http_error_never_carries_it():
    # The request URL carries the client secret, and the CDK quotes that URL in
    # its error.
    unauthorized = {
        "error": "unauthorized",
        "error_description": "Bad client credentials",
    }
    script = {IDENTITY_TOKEN_PATH: [(401, unauthorized)]}
    async with (
        fake_marketo(script) as (base_url, received),
        connector_session(base_url) as connector,
    ):
        assert connector.token_source is not None
        with pytest.raises(HTTPError) as err:
            await connector.token_source.fetch_token(LOG, connector)

    assert [r.query for r in received] == [
        {
            "grant_type": "client_credentials",
            "client_id": "estuary-client-id",
            "client_secret": CLIENT_SECRET,
        }
    ]
    assert err.value.code == 401
    assert "Bad client credentials" in str(err.value)
    assert CLIENT_SECRET not in str(err.value)


@pytest.mark.asyncio
async def test_a_connect_timeout_getting_a_token_never_carries_the_client_secret(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    # The request URL carries the client secret. aiohttp quotes that URL in a
    # connect timeout, and the CDK logs the timeout's message before each retry.
    async def times_out(*args: Any, **kwargs: Any) -> Any:
        raise asyncio.TimeoutError()

    async with connector_session("http://marketo.invalid") as connector:
        assert connector.inner.connector is not None
        assert connector.token_source is not None
        monkeypatch.setattr(connector.inner.connector, "connect", times_out)
        with (
            caplog.at_level(logging.INFO, logger=LOG.name),
            pytest.raises(aiohttp.ConnectionTimeoutError) as err,
        ):
            await connector.token_source.fetch_token(LOG, connector)

    connector_records = [r for r in caplog.records if r.name == LOG.name]
    assert CLIENT_SECRET not in str(err.value)
    assert [r for r in connector_records if "will retry" in r.getMessage()]
    assert not [
        r for r in connector_records if CLIENT_SECRET in f"{r.getMessage()} {r.args}"
    ]
