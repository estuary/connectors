import asyncio
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import AsyncGenerator

from estuary_cdk.capture.common import LogCursor
from estuary_cdk.http import HTTPSession

from ..models import ArchivedCRMObject, DeletionsCursor, PageResult
from .shared import HUB, dt_to_str, str_to_dt

# HubSpot can take several seconds to list a record after it's archived. Reading
# 30 minutes behind the present also gives an update to the same record that was
# already being read time to be emitted before the deletion.
DELETION_LAG = timedelta(minutes=30)

# Each sweep reads every page of archived records, which can take thousands of
# requests. So a sweep only starts once its window covers a day.
MIN_DELETION_WINDOW = timedelta(days=1)

# A capture can't stop until its fetch functions return, so the wait for the
# next sweep is split into short sleeps.
MAX_DELETION_SLEEP = timedelta(seconds=30)


async def fetch_deletions(
    object_name: str,
    http: HTTPSession,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[ArchivedCRMObject | LogCursor, None]:
    """
    Reads one page of a sweep. Yields a deletion document for each record on it
    archived after `since` and at or before `until`, then the cursor for the
    next page. After the last page, `until` becomes the next sweep's `since`.

                since   first ms after since       until
    ──────────────┼──────────────┼───────────────────┼──────▶ time (1ms ticks)
                  │              │                   │
    listed ═══════╪══════════════╪═══════════════════╪══════▶
    emitted ──────┼──────────────[═══════════════════]
                  │              │                   └─ 30 minutes before the
                  │              │                      sweep started. Later
                  │              │                      deletions wait for the
                  │              │                      next sweep
                  │              └─ first millisecond emitted
                  └─ deletions at or before this time
                     were emitted by earlier sweeps

    HubSpot lists archived records by id and can't filter or sort them by
    `archivedAt`. A record archived during a sweep can land on a page that was
    already read, so `until` stays fixed for the whole sweep and the next sweep
    emits that record.

    We assume HubSpot lists archived records for the 90 days that it lets users
    restore them, so a sweep whose window starts earlier than that misses the
    older ones.
    """
    assert isinstance(log_cursor, tuple)
    cursor = DeletionsCursor(*(str(value) for value in log_cursor))
    since = str_to_dt(cursor.since)

    if cursor.until:
        until = str_to_dt(cursor.until)
    else:
        until = datetime.now(tz=UTC) - DELETION_LAG

        window = until - since
        if window < MIN_DELETION_WINDOW:
            remaining = MIN_DELETION_WINDOW - window
            await asyncio.sleep(min(remaining, MAX_DELETION_SLEEP).total_seconds())
            return

        log.info(
            "started reading archived records",
            {"object_name": object_name, "since": since, "until": until},
        )

    url = f"{HUB}/crm/v3/objects/{object_name}"

    # Deletion documents are merged into the record's earlier documents, so
    # requesting a single property leaves the rest at their last captured values.
    params: dict[str, str | int] = {
        "archived": "true",
        "limit": 100,
        "properties": "hs_object_id",
    }
    if cursor.next_page_token:
        params["after"] = cursor.next_page_token

    page = PageResult[ArchivedCRMObject].model_validate_json(
        await http.request(log, url, params=params)
    )

    for record in page.results:
        if since < record.archivedAt <= until:
            record.meta_ = ArchivedCRMObject.Meta(op="d")
            yield record

    if page.paging is not None:
        yield DeletionsCursor(
            since=cursor.since,
            until=dt_to_str(until),
            next_page_token=page.paging.next.after,
        )
        return

    log.info(
        "finished reading archived records",
        {"object_name": object_name, "since": since, "until": until},
    )
    yield DeletionsCursor(since=dt_to_str(until), until="", next_page_token="")
