"""Unit tests for the conversation_threads and conversation_messages streams."""

import json
from datetime import UTC, datetime, timedelta
from logging import getLogger
from typing import Any

import estuary_cdk.emitted_changes_cache as cache
import pytest
from source_hubspot_native.api.conversations import (
    ARCHIVED_THREADS,
    MESSAGES_READ_THROUGH,
    backfill_conversation_messages,
    backfill_conversation_threads,
    fetch_conversation_messages,
    fetch_conversation_threads,
)
from source_hubspot_native.models import (
    ConversationMessage,
    ConversationThread,
    Names,
)

log = getLogger("test_conversations")

LOG_CURSOR = datetime.now(tz=UTC) - timedelta(minutes=10)
RECENT = LOG_CURSOR + timedelta(minutes=1)
STALE = LOG_CURSOR - timedelta(days=1)


class FakeHTTP:
    """Returns canned response bodies in FIFO order, recording each request."""

    def __init__(self, responses: list[bytes]):
        self._responses = list(responses)
        self.requests: list[tuple[str, dict[str, Any]]] = []

    async def request(
        self, log, url, method="GET", params=None, json=None, **kwargs
    ) -> bytes:
        assert self._responses, f"unexpected request: {url}"
        self.requests.append((url, dict(params or {})))
        return self._responses.pop(0)


@pytest.fixture(autouse=True)
def _clear_cache():
    for name in (
        Names.conversation_threads,
        Names.conversation_messages,
        MESSAGES_READ_THROUGH,
    ):
        cache.emitted_cache.pop(name, None)


def _page(results: list[dict[str, Any]], after: str | None = None) -> bytes:
    body: dict[str, Any] = {"results": results}
    if after is not None:
        body["paging"] = {"next": {"after": after}}
    return json.dumps(body).encode()


def _thread(id: str, latest: datetime | None) -> dict[str, Any]:
    thread: dict[str, Any] = {
        "id": id,
        "archived": False,
        "status": "OPEN",
        "originalChannelId": "1000",
    }
    if latest is not None:
        thread["latestMessageTimestamp"] = latest.isoformat()
    return thread


def _message(id: str, created: datetime, type: str = "MESSAGE") -> dict[str, Any]:
    return {
        "id": id,
        "type": type,
        "createdAt": created.isoformat(),
        "direction": "INCOMING",
        "senders": [{"actorId": "V-1"}],
    }


async def _collect(gen) -> list:
    return [item async for item in gen]


@pytest.mark.asyncio
async def test_threads_are_emitted_once_per_latest_message():
    http = FakeHTTP(
        [
            _page([_thread("1", RECENT)], after="next"),
            _page([_thread("2", RECENT), _thread("3", STALE)]),
            _page([_thread("1", RECENT), _thread("2", RECENT)]),
        ]
    )

    first = await _collect(fetch_conversation_threads(http, log, LOG_CURSOR))  # type: ignore[arg-type]
    second = await _collect(fetch_conversation_threads(http, log, LOG_CURSOR))  # type: ignore[arg-type]

    assert [d.id for d in first if isinstance(d, ConversationThread)] == ["1", "2"]
    assert isinstance(first[-1], datetime)
    assert [d for d in second if isinstance(d, ConversationThread)] == []

    _, params = http.requests[0]
    assert params["sort"] == "latestMessageTimestamp"
    assert "latestMessageTimestampAfter" in params
    assert http.requests[1][1]["after"] == "next"


@pytest.mark.asyncio
async def test_threads_backfill_walks_active_then_archived_threads():
    http = FakeHTTP([_page([_thread("1", RECENT)]), _page([_thread("2", None)])])

    active = await _collect(backfill_conversation_threads(http, log, None, LOG_CURSOR))  # type: ignore[arg-type]
    archived = await _collect(
        backfill_conversation_threads(http, log, ARCHIVED_THREADS, LOG_CURSOR)  # type: ignore[arg-type]
    )

    assert [d.id for d in active[:-1]] == ["1"]
    assert active[-1] == ARCHIVED_THREADS
    assert [d.id for d in archived] == ["2"]
    assert [p["archived"] for _, p in http.requests] == ["false", "true"]


@pytest.mark.asyncio
async def test_messages_are_stamped_with_their_thread_and_filtered_to_the_window():
    http = FakeHTTP(
        [
            _page([_thread("7", RECENT)]),
            _page(
                [
                    _message("old", STALE),
                    _message("new", RECENT),
                    _message("note", RECENT, type="COMMENT"),
                ]
            ),
        ]
    )

    emitted = await _collect(fetch_conversation_messages(http, log, LOG_CURSOR))  # type: ignore[arg-type]
    messages = [d for d in emitted if isinstance(d, ConversationMessage)]

    assert [(m.threadId, m.id) for m in messages] == [("7", "new"), ("7", "note")]
    assert http.requests[1][0].endswith("/threads/7/messages")
    assert isinstance(emitted[-1], datetime)


@pytest.mark.asyncio
async def test_messages_of_an_unchanged_thread_are_not_read_again():
    http = FakeHTTP(
        [
            _page([_thread("7", RECENT)]),
            _page([_message("new", RECENT)]),
            _page([_thread("7", RECENT)]),
        ]
    )

    await _collect(fetch_conversation_messages(http, log, LOG_CURSOR))  # type: ignore[arg-type]
    await _collect(fetch_conversation_messages(http, log, LOG_CURSOR))  # type: ignore[arg-type]

    assert len(http.requests) == 3


@pytest.mark.asyncio
async def test_messages_backfill_checkpoints_each_page_of_threads():
    first_page = _page([_thread("1", RECENT)], after="next")
    second_page = _page([_thread("2", RECENT)])
    http = FakeHTTP([first_page, _page([_message("a", STALE)])])

    emitted = await _collect(
        backfill_conversation_messages(http, log, None, LOG_CURSOR)  # type: ignore[arg-type]
    )

    assert [d if isinstance(d, str) else d.id for d in emitted] == ["a", "1"]

    resumed_http = FakeHTTP([first_page, second_page, _page([_message("b", STALE)])])
    resumed = await _collect(
        backfill_conversation_messages(resumed_http, log, "1", LOG_CURSOR)  # type: ignore[arg-type]
    )

    # The last page ends the backfill without a checkpoint.
    assert [d.id for d in resumed] == ["b"]


@pytest.mark.asyncio
async def test_thread_listings_ask_for_ticket_associations():
    http = FakeHTTP([_page([]), _page([])])

    await _collect(fetch_conversation_threads(http, log, LOG_CURSOR))  # type: ignore[arg-type]
    await _collect(backfill_conversation_threads(http, log, None, LOG_CURSOR))  # type: ignore[arg-type]

    assert [p["association"] for _, p in http.requests] == ["TICKET", "TICKET"]


@pytest.mark.asyncio
async def test_threads_after_the_last_elapsed_tick_wait_for_the_next_poll():
    future = datetime.now(tz=UTC) + timedelta(minutes=1)
    http = FakeHTTP([_page([_thread("1", RECENT), _thread("2", future)])])

    emitted = await _collect(fetch_conversation_threads(http, log, LOG_CURSOR))  # type: ignore[arg-type]

    assert [d.id for d in emitted if isinstance(d, ConversationThread)] == ["1"]
    assert emitted[-1] < future


@pytest.mark.asyncio
async def test_messages_name_the_kind_of_each_actor():
    message = _message("m", RECENT)
    message["createdBy"] = "A-123"
    message["senders"] = [{"actorId": "A-123"}, {"actorId": "X-9"}]
    message["recipients"] = [{"actorId": "V-55"}]
    http = FakeHTTP([_page([_thread("7", RECENT)]), _page([message])])

    emitted = await _collect(fetch_conversation_messages(http, log, LOG_CURSOR))  # type: ignore[arg-type]
    doc = next(d for d in emitted if isinstance(d, ConversationMessage)).model_dump()

    assert doc["createdByActorType"] == "AGENT"
    assert [s["actorType"] for s in doc["senders"]] == ["AGENT", None]
    assert [r["actorType"] for r in doc["recipients"]] == ["VISITOR"]
