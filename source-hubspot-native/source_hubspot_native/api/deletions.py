import asyncio
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import AsyncGenerator

from estuary_cdk.capture.common import LogCursor
from estuary_cdk.http import HTTPSession

from ..models import ArchivedCRMObject, PageResult
from .shared import HUB, dt_to_ms, ms_to_dt

# HubSpot can take several seconds to list a record after it's archived. Reading
# 30 minutes behind the present also gives an update to the same record that was
# already being read time to be emitted before the deletion.
DELETION_LAG = timedelta(minutes=30)

# Each run reads every page of archived records, which can take thousands of
# requests. So a run only happens once its window covers a day.
MIN_DELETION_WINDOW = timedelta(days=1)

# A capture can't stop until its fetch functions return, so the wait for the
# next run is split into short sleeps.
MAX_DELETION_SLEEP = timedelta(seconds=30)


async def fetch_deletions(
    object_name: str,
    http: HTTPSession,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[ArchivedCRMObject | LogCursor, None]:
    """
    Yields a deletion document for each record archived after `log_cursor` and
    at or before the horizon, then the horizon. Both are epoch milliseconds.

              log_cursor     log_cursor + 1ms       horizon
    ───────────────┼─────────────────┼──────────────────┼──────▶ time (1ms ticks)
                   │                 │                  │
    listed ════════╪═════════════════╪══════════════════╪══════▶
    emitted ───────┼─────────────────[══════════════════]
                   │                 │                  └─ now - 30 minutes.
                   │                 │                     Later deletions wait
                   │                 │                     for a later run
                   │                 └─ first millisecond emitted
                   └─ deletions at or before this millisecond
                      were emitted by an earlier run

    HubSpot can't filter or sort archived records by `archivedAt`, so each run
    lists every archived record and filters here. We assume HubSpot lists them
    for the 90 days that it lets users restore them, so a run whose window
    starts earlier than that misses the older ones.
    """
    assert isinstance(log_cursor, int)

    horizon = dt_to_ms(datetime.now(tz=UTC) - DELETION_LAG)

    window = timedelta(milliseconds=horizon - log_cursor)
    if window < MIN_DELETION_WINDOW:
        remaining = MIN_DELETION_WINDOW - window
        await asyncio.sleep(min(remaining, MAX_DELETION_SLEEP).total_seconds())
        return

    url = f"{HUB}/crm/v3/objects/{object_name}"

    # Deletion documents are merged into the record's earlier documents, so
    # requesting a single property leaves the rest at their last captured values.
    params: dict[str, str | int] = {
        "archived": "true",
        "limit": 100,
        "properties": "hs_object_id",
    }

    listed = 0
    emitted = 0

    while True:
        page = PageResult[ArchivedCRMObject].model_validate_json(
            await http.request(log, url, params=params)
        )

        for record in page.results:
            listed += 1

            if log_cursor < dt_to_ms(record.archivedAt) <= horizon:
                record.meta_ = ArchivedCRMObject.Meta(op="d")
                yield record
                emitted += 1

        if page.paging is None:
            break

        params["after"] = page.paging.next.after

    log.info(
        "listed archived records",
        {
            "object_name": object_name,
            "since": ms_to_dt(log_cursor),
            "until": ms_to_dt(horizon),
            "listed": listed,
            "emitted": emitted,
        },
    )

    yield horizon
