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
    MAX_UNREACHABLE_LIST_ATTEMPTS,
    UNREACHABLE_LIST_STATUSES,
    fetch_contact_list_memberships,
    fetch_contact_list_memberships_page,
)
from source_hubspot_native.models import ContactListMembership, Names

log = getLogger("test_contact_list_memberships")

LIST_ID = 100
UNREACHABLE_LIST_ID = 200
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
        async for item in fetch_contact_list_memberships(http, False, log, LOG_CURSOR)  # type: ignore[arg-type]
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
        async for item in fetch_contact_list_memberships(http, False, log, LOG_CURSOR)  # type: ignore[arg-type]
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
        async for item in fetch_contact_list_memberships(http, False, log, LOG_CURSOR)  # type: ignore[arg-type]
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
        async for item in fetch_contact_list_memberships(http, False, log, next_cursor)  # type: ignore[arg-type]
        if isinstance(item, ContactListMembership)
    ]

    assert emitted == []


class FakeHubSpot:
    """Serves one membership for each of two lists. Requests for the unreachable
    list get `statuses` in order, then its membership. Like the CDK's client, it
    asks `should_retry` only about server errors but counts rate limited responses
    as attempts too."""

    def __init__(self, statuses: list[int]):
        self.statuses = statuses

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
            return _list_search_page(
                {UNREACHABLE_LIST_ID: "DYNAMIC", LIST_ID: "DYNAMIC"}
            )
        if f"/lists/{LIST_ID}/" in url:
            return _memberships_page(["1"])

        attempt = 0
        while self.statuses:
            attempt += 1
            status = self.statuses.pop(0)
            if status == 429:
                continue
            headers = CIMultiDictProxy(CIMultiDict[str]())
            if status < 500 or not (
                should_retry is None or should_retry(status, headers, b"", attempt)
            ):
                raise HTTPError("failed", status)
        return _memberships_page(["2"])


async def _sweep(
    http: FakeHubSpot, skip_unreachable_lists: bool
) -> tuple[list[int], datetime]:
    """Returns the lists memberships were emitted for, and the new cursor."""
    cache.emitted_cache.pop(Names.contact_list_memberships, None)
    *memberships, cursor = [
        item
        async for item in fetch_contact_list_memberships(
            http,  # type: ignore[arg-type]
            skip_unreachable_lists,
            log,
            LOG_CURSOR,
        )
    ]
    assert isinstance(cursor, datetime)
    return sorted(
        m.listId for m in memberships if isinstance(m, ContactListMembership)
    ), cursor


@pytest.mark.asyncio
@pytest.mark.parametrize("status", UNREACHABLE_LIST_STATUSES)
async def test_an_unreachable_list_is_skipped_with_a_warning(
    status: int, caplog: pytest.LogCaptureFixture
):
    http = FakeHubSpot([status] * MAX_UNREACHABLE_LIST_ATTEMPTS)
    before = datetime.now(tz=UTC)

    list_ids, cursor = await _sweep(http, True)

    assert list_ids == [LIST_ID]
    assert cursor >= before
    assert [
        (r.list_id, r.status_code)  # type: ignore[attr-defined]
        for r in caplog.records
        if "can't be reached" in r.message
    ] == [(UNREACHABLE_LIST_ID, status)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "skip_unreachable_lists, statuses",
    [
        pytest.param(False, [500] * 20, id="flag off"),
        pytest.param(True, [500] * (MAX_UNREACHABLE_LIST_ATTEMPTS - 1), id="blip"),
        pytest.param(True, [429] * 20 + [500], id="rate limited"),
        pytest.param(True, [503] * 20, id="other server error"),
    ],
)
async def test_a_list_is_retried_until_it_is_returned(
    skip_unreachable_lists: bool, statuses: list[int]
):
    list_ids, _ = await _sweep(FakeHubSpot(statuses), skip_unreachable_lists)

    assert list_ids == [LIST_ID, UNREACHABLE_LIST_ID]


@pytest.mark.asyncio
async def test_a_client_error_still_fails_the_sweep():
    with pytest.raises(ExceptionGroup) as exc_info:
        await _sweep(FakeHubSpot([403]), True)

    assert exc_info.group_contains(HTTPError)


@pytest.mark.asyncio
async def test_the_backfill_moves_past_an_unreachable_list():
    items = [
        item
        async for item in fetch_contact_list_memberships_page(
            FakeHubSpot([500] * MAX_UNREACHABLE_LIST_ATTEMPTS),  # type: ignore[arg-type]
            True,
            log,
            LIST_ID,
            LOG_CURSOR,
        )
    ]

    assert items == [UNREACHABLE_LIST_ID]
