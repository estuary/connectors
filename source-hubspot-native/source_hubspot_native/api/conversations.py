from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from logging import Logger
from typing import Any

import estuary_cdk.emitted_changes_cache as cache
from estuary_cdk.capture.common import (
    LogCursor,
    PageCursor,
)
from estuary_cdk.http import HTTPSession

from ..models import (
    ConversationChannel,
    ConversationChannelAccount,
    ConversationInbox,
    ConversationMessage,
    ConversationMessagesPage,
    ConversationsPage,
    ConversationThread,
    Names,
)
from .shared import (
    DELAYED_LAG,
    HUB,
    dt_to_str,
)

CONVERSATIONS = f"{HUB}/conversations/conversations/2026-09"

# The documented maximum for threads. The other listings document none, so
# they ask for HubSpot's usual v3 maximum.
THREADS_PAGE_SIZE = 500
PAGE_SIZE = 100

# The backfill of conversation_threads walks active threads first, then
# checkpoints this page cursor and walks the archived (trashed) ones.
ARCHIVED_THREADS = "archived"

# emitted_changes_cache namespace recording, per thread, the latest message
# whose thread conversation_messages has already read in full.
MESSAGES_READ_THROUGH = f"{Names.conversation_messages}_read_through"


async def check_conversations_access(
    http: HTTPSession, log: Logger
) -> AsyncGenerator[ConversationInbox, None]:
    response = ConversationsPage[ConversationInbox].model_validate_json(
        await http.request(log, f"{CONVERSATIONS}/inboxes", params={"limit": 1})
    )

    for inbox in response.results:
        yield inbox


async def _request_all[ItemT](
    http: HTTPSession,
    log: Logger,
    url: str,
    model: type[ConversationsPage[ItemT]],
    request_params: dict[str, Any],
) -> AsyncGenerator[ItemT, None]:
    params = dict(request_params)

    while True:
        response = model.model_validate_json(
            await http.request(log, url, params=params)
        )

        for item in response.results:
            yield item

        next_cursor = response.get_next_cursor()
        if next_cursor is None:
            return

        params["after"] = next_cursor


async def snapshot_conversation_inboxes(
    http: HTTPSession, log: Logger
) -> AsyncGenerator[ConversationInbox, None]:
    # `archived=true` returns only archived inboxes, so they get a pass of
    # their own; threads can still point at them.
    for archived in ("false", "true"):
        async for inbox in _request_all(
            http,
            log,
            f"{CONVERSATIONS}/inboxes",
            ConversationsPage[ConversationInbox],
            {"limit": PAGE_SIZE, "archived": archived},
        ):
            yield inbox


async def snapshot_conversation_channels(
    http: HTTPSession, log: Logger
) -> AsyncGenerator[ConversationChannel, None]:
    async for channel in _request_all(
        http,
        log,
        f"{CONVERSATIONS}/channels",
        ConversationsPage[ConversationChannel],
        {"limit": PAGE_SIZE},
    ):
        yield channel


async def snapshot_conversation_channel_accounts(
    http: HTTPSession, log: Logger
) -> AsyncGenerator[ConversationChannelAccount, None]:
    # Like inboxes, archived channel accounts need a pass of their own.
    for archived in ("false", "true"):
        async for account in _request_all(
            http,
            log,
            f"{CONVERSATIONS}/channel-accounts",
            ConversationsPage[ConversationChannelAccount],
            {"limit": PAGE_SIZE, "archived": archived},
        ):
            yield account


async def _request_threads_by_id(
    http: HTTPSession, log: Logger, archived: bool
) -> AsyncGenerator[ConversationThread, None]:
    """
    Yields every active thread, or every archived one, in ascending id order.
    """
    async for thread in _request_all(
        http,
        log,
        f"{CONVERSATIONS}/threads",
        ConversationsPage[ConversationThread],
        {
            "limit": THREADS_PAGE_SIZE,
            "sort": "id",
            "archived": "true" if archived else "false",
        },
    ):
        yield thread


async def _request_threads_with_messages_since(
    http: HTTPSession, log: Logger, start: datetime
) -> AsyncGenerator[ConversationThread, None]:
    """
    Yields the active threads whose latest message is at or after `start`, in
    ascending order of that message's timestamp.

    Whether `latestMessageTimestampAfter` includes its bound is undocumented,
    so the bound is also applied here.
    """
    async for thread in _request_all(
        http,
        log,
        f"{CONVERSATIONS}/threads",
        ConversationsPage[ConversationThread],
        {
            "limit": THREADS_PAGE_SIZE,
            "sort": "latestMessageTimestamp",
            "latestMessageTimestampAfter": dt_to_str(start),
        },
    ):
        if (
            thread.latestMessageTimestamp is None
            or thread.latestMessageTimestamp < start
        ):
            continue

        yield thread


async def _request_thread_messages(
    http: HTTPSession, log: Logger, thread_id: str
) -> AsyncGenerator[ConversationMessage, None]:
    url = f"{CONVERSATIONS}/threads/{thread_id}/messages"
    params: dict[str, Any] = {"limit": PAGE_SIZE}

    while True:
        response = ConversationMessagesPage.model_validate_json(
            await http.request(log, url, params=params),
            context=thread_id,
        )

        for message in response.results:
            yield message

        next_cursor = response.get_next_cursor()
        if next_cursor is None:
            return

        params["after"] = next_cursor


async def fetch_conversation_threads(
    http: HTTPSession, log: Logger, log_cursor: LogCursor
) -> AsyncGenerator[ConversationThread | LogCursor, None]:
    """
    Emits the active threads that received or sent a message since the
    cursor, looking back by DELAYED_LAG for messages HubSpot indexes late.

                   start = cursor − DELAYED_LAG   cursor        now
    ──────────────────────────┼─────────────────────┼────────────┼──▶ time
                              │                     │            │
    latestMessageTimestamp ───[═════════════════════╪════════════╪══▶
    emitted ──────────────────[═════════════════════╪════════════]
                              │                     │            └─ next cursor
                              └─ re-read every poll; the emitted-changes
                                 cache drops threads already emitted

    A thread moves forward only when a message is added to it, so changes
    to its status or assignee alone are picked up with its next message.
    """
    assert isinstance(log_cursor, datetime)

    start = log_cursor - DELAYED_LAG
    now = datetime.now(tz=UTC)

    async for thread in _request_threads_with_messages_since(http, log, start):
        assert thread.latestMessageTimestamp is not None
        if cache.should_yield(
            Names.conversation_threads, thread.id, thread.latestMessageTimestamp
        ):
            yield thread

    yield now


async def backfill_conversation_threads(
    http: HTTPSession,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ConversationThread | PageCursor, None]:
    """
    Emits every thread as it is now, active ones and then archived ones.
    Threads that changed after the cutoff are emitted again by the
    incremental task, which the collection key collapses.
    """
    assert page is None or page == ARCHIVED_THREADS

    archived = page == ARCHIVED_THREADS

    async for thread in _request_threads_by_id(http, log, archived):
        yield thread

    if not archived:
        yield ARCHIVED_THREADS


async def fetch_conversation_messages(
    http: HTTPSession, log: Logger, log_cursor: LogCursor
) -> AsyncGenerator[ConversationMessage | LogCursor, None]:
    """
    Emits the messages of active threads that were created or updated since
    the cursor, looking back by DELAYED_LAG like fetch_conversation_threads.

                   start = cursor − DELAYED_LAG   cursor        now
    ──────────────────────────┼─────────────────────┼────────────┼──▶ time
                              │                     │            │
    latestMessageTimestamp ───[═════════════════════╪════════════╪══▶
    message updated/created ──[═════════════════════╪════════════╪══▶
    emitted ──────────────────[═════════════════════╪════════════]
                              │                     │            └─ next cursor
                              └─ a thread's messages are re-read only when
                                 its latest message is newer than the
                                 last read

    Messages can't be filtered by time, so a thread's messages are read in
    full whenever a new message lands in it. An update to an older message
    (such as its delivery status) is picked up only with the thread's next
    message.
    """
    assert isinstance(log_cursor, datetime)

    start = log_cursor - DELAYED_LAG
    now = datetime.now(tz=UTC)

    async for thread in _request_threads_with_messages_since(http, log, start):
        assert thread.latestMessageTimestamp is not None
        if not cache.should_yield(
            MESSAGES_READ_THROUGH, thread.id, thread.latestMessageTimestamp
        ):
            continue

        async for message in _request_thread_messages(http, log, thread.id):
            changed_at = message.updatedAt or message.createdAt
            if changed_at >= start and cache.should_yield(
                Names.conversation_messages, message.id, changed_at
            ):
                yield message

    yield now


async def backfill_conversation_messages(
    http: HTTPSession,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ConversationMessage | PageCursor, None]:
    """
    Emits the messages of every active thread, walking threads in ascending
    id order. The page cursor is the id of the last thread whose messages
    were all emitted; a resumed backfill skips that thread and every earlier
    one.

    Messages created after the cutoff are emitted again by the incremental
    task, which the collection key collapses.
    """
    assert page is None or isinstance(page, str)

    watermark = int(page) if page is not None else None
    drained: str | None = None

    async for thread in _request_threads_by_id(http, log, False):
        if watermark is not None and int(thread.id) <= watermark:
            continue

        # The previous thread is drained, so checkpoint it now. The last
        # thread is never checkpointed: the backfill ends with it.
        if drained is not None:
            yield drained

        async for message in _request_thread_messages(http, log, thread.id):
            yield message

        drained = thread.id
