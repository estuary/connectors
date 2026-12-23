"""Unit tests for the contact_list_memberships incremental stream."""

import json
from datetime import UTC, datetime, timedelta
from logging import Logger, getLogger
from typing import Any

import estuary_cdk.emitted_changes_cache as cache
import pytest
from estuary_cdk.http import HTTPError, ShouldRetryProtocol
from multidict import CIMultiDict, CIMultiDictProxy
from source_hubspot_native.api.contact_list_memberships import (
    MAX_JOIN_ORDER_ATTEMPTS,
    fetch_contact_list_memberships,
    fetch_contact_list_memberships_page,
)
from source_hubspot_native.models import ContactListMembership, Names

log = getLogger("test_contact_list_memberships")

LIST_ID = 100
LOG_CURSOR = datetime.now(tz=UTC) - timedelta(hours=1)
JOINED_AT = LOG_CURSOR + timedelta(minutes=10, milliseconds=123)


class FakeHTTP:
    """Returns canned response bodies in FIFO order."""

    def __init__(self, responses: list[bytes]):
        self._responses = list(responses)

    async def request(
        self, log, url, method="GET", params=None, json=None, **kwargs
    ) -> bytes:
        assert self._responses, f"unexpected request: {url}"
        return self._responses.pop(0)


def _list_search_page(lists: dict[int, str] | None = None) -> bytes:
    """`lists` maps list id to processing type."""
    if lists is None:
        lists = {LIST_ID: "DYNAMIC"}
    last_modified_ms = int(JOINED_AT.timestamp() * 1000)
    return json.dumps(
        {
            "lists": [
                {
                    "listId": list_id,
                    "objectTypeId": "0-1",
                    "processingType": processing_type,
                    "updatedAt": JOINED_AT.isoformat(),
                    "additionalProperties": {
                        "hs_lastmodifieddate": str(last_modified_ms)
                    },
                }
                for list_id, processing_type in lists.items()
            ],
            "hasMore": False,
            "offset": 1,
        }
    ).encode()


def _memberships_page(record_ids: list[str]) -> bytes:
    body: dict[str, Any] = {
        "results": [
            {"recordId": record_id, "membershipTimestamp": JOINED_AT.isoformat()}
            for record_id in record_ids
        ],
    }
    return json.dumps(body).encode()


@pytest.mark.asyncio
async def test_memberships_joining_one_list_in_the_same_millisecond_are_all_emitted():
    cache.emitted_cache.pop(Names.contact_list_memberships, None)
    http = FakeHTTP([_list_search_page(), _memberships_page(["1", "2"])])

    emitted = [
        item
        async for item in fetch_contact_list_memberships(http, log, LOG_CURSOR)  # type: ignore[arg-type]
        if isinstance(item, ContactListMembership)
    ]

    assert sorted(m.recordId for m in emitted) == ["1", "2"]


@pytest.mark.asyncio
async def test_adhoc_lists_are_not_requested():
    cache.emitted_cache.pop(Names.contact_list_memberships, None)
    # Only one memberships page is queued; requesting the ADHOC list would
    # exhaust the fake and fail the test.
    http = FakeHTTP(
        [
            _list_search_page({LIST_ID: "DYNAMIC", LIST_ID + 1: "ADHOC"}),
            _memberships_page(["1"]),
        ]
    )

    emitted = [
        item
        async for item in fetch_contact_list_memberships(http, log, LOG_CURSOR)  # type: ignore[arg-type]
        if isinstance(item, ContactListMembership)
    ]

    assert [(m.listId, m.recordId) for m in emitted] == [(LIST_ID, "1")]


@pytest.mark.asyncio
async def test_only_memberships_the_next_run_can_refetch_are_cached():
    cache.emitted_cache.pop(Names.contact_list_memberships, None)

    # Inside this run's window but before the next run's lower bound.
    joined_long_ago = LOG_CURSOR - timedelta(minutes=30)
    memberships = json.dumps(
        {
            "results": [
                {"recordId": "1", "membershipTimestamp": JOINED_AT.isoformat()},
                {"recordId": "2", "membershipTimestamp": joined_long_ago.isoformat()},
            ],
        }
    ).encode()
    http = FakeHTTP([_list_search_page(), memberships])

    items = [
        item
        async for item in fetch_contact_list_memberships(http, log, LOG_CURSOR)  # type: ignore[arg-type]
    ]
    next_cursor = items[-1]
    assert isinstance(next_cursor, datetime)

    assert sorted(
        m.recordId for m in items if isinstance(m, ContactListMembership)
    ) == ["1", "2"]
    assert list(cache.emitted_cache[Names.contact_list_memberships]) == [f"{LIST_ID}:1"]

    # The next run refetches the recent membership and must not re-emit it.
    http = FakeHTTP([_list_search_page(), _memberships_page(["1"])])
    emitted = [
        item
        async for item in fetch_contact_list_memberships(http, log, next_cursor)  # type: ignore[arg-type]
        if isinstance(item, ContactListMembership)
    ]

    assert emitted == []


BEFORE_WINDOW = LOG_CURSOR - timedelta(days=7)


def _encode(body: dict[str, Any]) -> bytes:
    return json.dumps(body).encode()


class FakeHubSpot:
    """Serves one list, one membership per page. `join_order` and `by_id` hold the
    statuses each endpoint responds with, in order, before it starts succeeding. Like
    the CDK's client, server errors are retried unless `should_retry` says otherwise."""

    def __init__(
        self,
        memberships: dict[str, datetime],
        join_order: list[int] | None = None,
        by_id: list[int] | None = None,
    ):
        self.memberships = memberships
        self.join_order = join_order or []
        self.by_id = by_id or []
        self.endpoints_used: set[str] = set()

    async def request(
        self,
        log: Logger,
        url: str,
        method: str = "GET",
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        should_retry: ShouldRetryProtocol | None = None,
    ) -> bytes:
        if url.endswith("/lists/search"):
            return _list_search_page()

        endpoint = url.rsplit("/", 1)[1]
        self.endpoints_used.add(endpoint)
        is_join_order = endpoint == "join-order"

        statuses = self.join_order if is_join_order else self.by_id
        attempt = 0
        while statuses and (status := statuses.pop(0)) != 200:
            attempt += 1
            headers = CIMultiDictProxy(CIMultiDict[str]())
            if status < 500 or (
                should_retry and not should_retry(status, headers, b"", attempt)
            ):
                raise HTTPError("failed", status)

        ordered = sorted(
            self.memberships.items(),
            key=lambda kv: kv[1] if is_join_order else kv[0],
            reverse=is_join_order,
        )
        index = int((params or {}).get("after", 0))
        record_id, joined_at = ordered[index]
        body: dict[str, Any] = {
            "results": [
                {"recordId": record_id, "membershipTimestamp": joined_at.isoformat()}
            ]
        }
        if index + 1 < len(ordered):
            body["paging"] = {"next": {"after": str(index + 1)}}
        return _encode(body)


async def _sweep(http: FakeHubSpot) -> set[str]:
    cache.emitted_cache.pop(Names.contact_list_memberships, None)
    return {
        item.recordId
        async for item in fetch_contact_list_memberships(http, log, LOG_CURSOR)  # type: ignore[arg-type]
        if isinstance(item, ContactListMembership)
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "join_order",
    [
        pytest.param([500] * MAX_JOIN_ORDER_ATTEMPTS, id="500"),
        pytest.param([504] * MAX_JOIN_ORDER_ATTEMPTS, id="504"),
        pytest.param([200] + [500] * MAX_JOIN_ORDER_ATTEMPTS, id="second page"),
    ],
)
async def test_a_list_that_fails_in_join_order_is_read_by_record_id(
    join_order: list[int], caplog: pytest.LogCaptureFixture
):
    # The old membership is between the new ones when sorted by record id.
    http = FakeHubSpot(
        {"1": JOINED_AT, "2": BEFORE_WINDOW, "3": JOINED_AT + timedelta(minutes=1)},
        join_order=join_order,
        # The fallback has nothing to fall back to, so it's retried until it works.
        by_id=[500] * 10,
    )

    assert await _sweep(http) == {"1", "3"}
    assert [
        r.list_id  # type: ignore[attr-defined]
        for r in caplog.records
        if "failed to return contact list in join order" in r.message
    ] == [LIST_ID]


@pytest.mark.asyncio
async def test_join_order_is_retried_before_falling_back():
    http = FakeHubSpot(
        {"1": JOINED_AT}, join_order=[500] * (MAX_JOIN_ORDER_ATTEMPTS - 1)
    )

    assert await _sweep(http) == {"1"}
    assert http.endpoints_used == {"join-order"}


@pytest.mark.asyncio
async def test_a_client_error_fails_the_sweep():
    http = FakeHubSpot({"1": JOINED_AT}, join_order=[403])

    with pytest.raises(ExceptionGroup) as exc_info:
        await _sweep(http)

    assert exc_info.group_contains(HTTPError)
    assert http.endpoints_used == {"join-order"}


@pytest.mark.asyncio
async def test_the_backfill_falls_back_too():
    http = FakeHubSpot(
        {"1": JOINED_AT, "2": BEFORE_WINDOW},
        join_order=[500] * MAX_JOIN_ORDER_ATTEMPTS,
    )

    *memberships, next_page = [
        item
        async for item in fetch_contact_list_memberships_page(
            http,  # type: ignore[arg-type]
            log,
            None,
            LOG_CURSOR,
        )
    ]

    assert [
        m.recordId for m in memberships if isinstance(m, ContactListMembership)
    ] == ["1", "2"]
    assert next_page == LIST_ID
