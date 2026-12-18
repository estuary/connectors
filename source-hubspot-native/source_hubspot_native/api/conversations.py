from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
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

# The resolution of latestMessageTimestamp, createdAt and updatedAt.
TICK = timedelta(milliseconds=1)

# The backfill of conversation_threads walks active threads first, then
# checkpoints this page cursor and walks the archived (trashed) ones.
ARCHIVED_THREADS = "archived"

# emitted_changes_cache namespace recording, per thread, the latest message
# whose thread conversation_messages has already read in full.
MESSAGES_READ_THROUGH = f"{Names.conversation_messages}_read_through"


def _last_elapsed_tick() -> datetime:
    now = datetime.now(tz=UTC)
    return now.replace(microsecond=now.microsecond // 1000 * 1000) - TICK


async def check_conversations_access(
    http: HTTPSession, log: Logger
) -> AsyncGenerator[ConversationInbox, None]:
    response = ConversationsPage[ConversationInbox].model_validate_json(
        await http.request(
            log, f"{CONVERSATIONS}/{ConversationInbox.PATH}", params={"limit": 1}
        )
    )

    for inbox in response.results:
        yield inbox


async def _request_pages[ItemT](
    http: HTTPSession,
    log: Logger,
    model: type[ConversationsPage[ItemT]],
    path: str,
    request_params: dict[str, Any],
) -> AsyncGenerator[tuple[list[ItemT], bool], None]:
    """
    Yields each page of a listing as its results and whether it's the last.
    """
    params = dict(request_params)

    while True:
        response = model.model_validate_json(
            await http.request(log, f"{CONVERSATIONS}/{path}", params=params)
        )
        next_cursor = response.get_next_cursor()

        yield response.results, next_cursor is None

        if next_cursor is None:
            return

        params["after"] = next_cursor


async def _request_all[ItemT](
    http: HTTPSession,
    log: Logger,
    model: type[ConversationsPage[ItemT]],
    path: str,
    request_params: dict[str, Any],
) -> AsyncGenerator[ItemT, None]:
    async for results, _ in _request_pages(http, log, model, path, request_params):
        for item in results:
            yield item


async def snapshot_conversation_inboxes(
    http: HTTPSession, log: Logger
) -> AsyncGenerator[ConversationInbox, None]:
    # `archived=true` returns only archived inboxes, so they get a pass of
    # their own; threads can still point at them.
    for archived in ("false", "true"):
        async for inbox in _request_all(
            http,
            log,
            ConversationsPage[ConversationInbox],
            ConversationInbox.PATH,
            {"limit": PAGE_SIZE, "archived": archived},
        ):
            yield inbox


async def snapshot_conversation_channels(
    http: HTTPSession, log: Logger
) -> AsyncGenerator[ConversationChannel, None]:
    async for channel in _request_all(
        http,
        log,
        ConversationsPage[ConversationChannel],
        ConversationChannel.PATH,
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
            ConversationsPage[ConversationChannelAccount],
            ConversationChannelAccount.PATH,
            {"limit": PAGE_SIZE, "archived": archived},
        ):
            yield account


def _request_thread_pages_by_id(
    http: HTTPSession, log: Logger, archived: bool
) -> AsyncGenerator[tuple[list[ConversationThread], bool], None]:
    """
    Yields the pages of every active thread, or every archived one, in
    ascending id order.
    """
    return _request_pages(
        http,
        log,
        ConversationsPage[ConversationThread],
        ConversationThread.PATH,
        {
            "limit": THREADS_PAGE_SIZE,
            "sort": "id",
            "archived": "true" if archived else "false",
            "association": ConversationThread.ASSOCIATION,
        },
    )


async def _request_threads_with_messages_between(
    http: HTTPSession, log: Logger, start: datetime, end: datetime
) -> AsyncGenerator[ConversationThread, None]:
    """
    Yields the active threads whose latest message is in [start, end], in
    ascending order of that message's timestamp.

    Whether `latestMessageTimestampAfter` includes its bound is undocumented,
    so both bounds are applied here.
    """
    async for thread in _request_all(
        http,
        log,
        ConversationsPage[ConversationThread],
        ConversationThread.PATH,
        {
            "limit": THREADS_PAGE_SIZE,
            "sort": "latestMessageTimestamp",
            ConversationThread.SINCE_PARAM: dt_to_str(start),
            "association": ConversationThread.ASSOCIATION,
        },
    ):
        latest = thread.latestMessageTimestamp
        if latest is None or latest < start:
            continue
        if latest > end:
            return

        yield thread


async def _request_thread_messages(
    http: HTTPSession, log: Logger, thread_id: str
) -> AsyncGenerator[ConversationMessage, None]:
    path = ConversationMessage.PATH.format(thread_id=thread_id)
    params: dict[str, Any] = {"limit": PAGE_SIZE}

    while True:
        response = ConversationMessagesPage.model_validate_json(
            await http.request(log, f"{CONVERSATIONS}/{path}", params=params),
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
    Emits the active threads that received or sent a message after the
    cursor, looking back by DELAYED_LAG for messages HubSpot indexes late.
    Like fetch_campaigns, it drops threads already emitted with the
    emitted-changes cache.

            start = cursor − DELAYED_LAG     cursor     horizon
    ───────────────────┼──────────────────────┼────────────┼─────▶ time
                       │                      │            │      (1ms)
    SINCE_PARAM ───────[══════════════════════╪════════════╪═════▶
    emitted ───────────[══════════════════════╪════════════]
                       │                      │            └─ last elapsed
                       │                      │               ms: next cursor
                       └─ re-read every poll; the cache drops threads
                          already emitted

    A thread moves forward only when a message is added to it, so changes
    to its status or assignee alone are picked up with its next message.
    """
    assert isinstance(log_cursor, datetime)

    horizon = _last_elapsed_tick()
    if horizon <= log_cursor:
        return

    start = log_cursor - DELAYED_LAG

    async for thread in _request_threads_with_messages_between(
        http, log, start, horizon
    ):
        assert thread.latestMessageTimestamp is not None
        if cache.should_yield(
            Names.conversation_threads, thread.id, thread.latestMessageTimestamp
        ):
            yield thread

    yield horizon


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

    async for threads, _ in _request_thread_pages_by_id(http, log, archived):
        for thread in threads:
            yield thread

    if not archived:
        yield ARCHIVED_THREADS


async def fetch_conversation_messages(
    http: HTTPSession, log: Logger, log_cursor: LogCursor
) -> AsyncGenerator[ConversationMessage | LogCursor, None]:
    """
    Emits the messages of active threads that were created or updated after
    the cursor, over the same window as fetch_conversation_threads.

            start = cursor − DELAYED_LAG     cursor     horizon
    ───────────────────┼──────────────────────┼────────────┼─────▶ time
                       │                      │            │      (1ms)
    SINCE_PARAM ───────[══════════════════════╪════════════╪═════▶
    emitted ───────────[══════════════════════╪════════════]
                       │                      │            └─ last elapsed
                       │                      │               ms: next cursor
                       └─ a thread's messages are re-read only when
                          its latest message is newer than the last read

    Messages can't be filtered by time, so a thread's messages are read in
    full whenever a new message lands in it. An update to an older message
    (such as its delivery status) is picked up only with the thread's next
    message.
    """
    assert isinstance(log_cursor, datetime)

    horizon = _last_elapsed_tick()
    if horizon <= log_cursor:
        return

    start = log_cursor - DELAYED_LAG

    async for thread in _request_threads_with_messages_between(
        http, log, start, horizon
    ):
        assert thread.latestMessageTimestamp is not None
        if not cache.should_yield(
            MESSAGES_READ_THROUGH, thread.id, thread.latestMessageTimestamp
        ):
            continue

        async for message in _request_thread_messages(http, log, thread.id):
            changed_at = message.updatedAt or message.createdAt
            if start <= changed_at <= horizon and cache.should_yield(
                Names.conversation_messages, message.id, changed_at
            ):
                yield message

    yield horizon


async def backfill_conversation_messages(
    http: HTTPSession,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ConversationMessage | PageCursor, None]:
    """
    Emits the messages of every active thread, a page of threads at a time
    in ascending id order. The page cursor is the id of the last thread
    whose messages were all emitted; a resumed backfill emits the messages
    of the threads after it.

    Messages created after the cutoff are emitted again by the incremental
    task, which the collection key collapses.
    """
    assert page is None or isinstance(page, str)

    watermark = int(page) if page is not None else None

    async for threads, is_last_page in _request_thread_pages_by_id(http, log, False):
        pending = [t for t in threads if watermark is None or int(t.id) > watermark]
        if not pending:
            continue

        for thread in pending:
            async for message in _request_thread_messages(http, log, thread.id):
                yield message

        # The backfill ends with the last page, which needs no checkpoint.
        if not is_last_page:
            yield pending[-1].id

        return
