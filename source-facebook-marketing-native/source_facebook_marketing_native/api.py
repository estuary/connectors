from datetime import datetime, timedelta, UTC
from logging import Logger
from typing import AsyncGenerator

from estuary_cdk.capture.common import (
    PageCursor,
    LogCursor,
)

from .edge_client import EdgeClient
from .insights import InsightsScheduler, TimeRange
from .models import (
    FacebookCursor,
    FacebookInsightsResource,
    FacebookRequestParams,
    FacebookResource,
    Images,
)

# An insights cursor more than this many days old is caught up this many days
# per incremental call, and each call saves its progress. Smaller chunks mean
# smaller jobs, and a restart repeats at most one chunk. The CDK lets a cursor
# age up to the binding's `interval` between calls, so a binding whose
# `interval` is at most this many days still gets the first pass of the day.
INSIGHTS_CATCH_UP_DAYS = 7


async def snapshot_resource(
    client: EdgeClient,
    resource_model: type[FacebookResource],
    accounts: list[str],
    log: Logger,
    include_deleted: bool,
) -> AsyncGenerator[FacebookResource, None]:
    params = FacebookRequestParams(fields=resource_model.fields)

    # We tried using the CDK's buffer_ordered to improve throughput when fetching
    # resources for multiple accounts, but that caused too many documents to
    # be buffered in memory & caused captures to OOM. So, we go through each
    # account one at a time to reduce memory usage.
    for account_id in accounts:
        async for item in client.fetch_all(
            log, resource_model, params, include_deleted, account_id=account_id
        ):
            yield item


async def snapshot_ad_creatives(
    client: EdgeClient,
    resource_model: type[FacebookResource],
    accounts: list[str],
    log: Logger,
    include_deleted: bool,
    fetch_thumbnail_images: bool,
) -> AsyncGenerator[FacebookResource, None]:
    params = FacebookRequestParams(fields=resource_model.fields)

    async def fetch_ad_creatives(
        account_id: str,
    ) -> AsyncGenerator[FacebookResource, None]:
        async for creative in client.fetch_all(
            log,
            resource_model,
            params,
            include_deleted,
            account_id=account_id,
        ):
            if not fetch_thumbnail_images:
                yield creative
                continue

            thumbnail_url = getattr(creative, "thumbnail_url", None)

            if thumbnail_url:
                thumbnail_data_url = await client.fetch_thumbnail_data_url(
                    log, thumbnail_url
                )
                creative = creative.model_copy(
                    update={
                        "thumbnail_data_url": thumbnail_data_url,
                    }
                )
            else:
                creative = creative.model_copy(
                    update={
                        "thumbnail_data_url": None,
                    }
                )

            yield creative

    # One account at a time, for the same reason as snapshot_resource.
    for account_id in accounts:
        async for creative in fetch_ad_creatives(account_id):
            yield creative


async def fetch_page(
    client: EdgeClient,
    model: type[FacebookResource],
    account_id: str,
    start_date: datetime,
    include_deleted: bool,
    log: Logger,
    page_cursor: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[FacebookResource | PageCursor, None]:
    """
    Fetch page function for standard incremental Facebook resources for a single account.

    Resources with an entity_prefix are bounded on both ends server-side via
    `filtering`. Resources with supports_since_param are bounded below
    server-side by `since` and above by the client-side cutoff check:

               start_date                          cutoff
    ───────────────┼──────────────────────────────────┼─────▶ time (1s ticks)
                   │                                  │
    since ═════════[══════════════════════════════════╪═════▶
    emitted ───────[══════════════════════════════════]
                   │                                  └─ records after the
                   │                                     cutoff belong to
                   │                                     the incremental task
                   └─ start_date floored to the second

    Whether `since` is inclusive at its bound is unknown. The start of a
    backfill window does not need to be exact.
    """
    assert isinstance(cutoff, datetime), f"Expected datetime cutoff, got {type(cutoff)}"
    assert isinstance(page_cursor, (str, type(None))), (
        f"Expected str or None for page_cursor, got {type(page_cursor)}"
    )

    params = FacebookRequestParams(fields=model.fields)

    # Only certain resources can be filtered by the API
    if model.entity_prefix:
        params.filtering = [
            {
                "field": f"{model.entity_prefix}.{model.cursor_field}",
                "operator": "GREATER_THAN",
                "value": int(start_date.timestamp()),
            },
            {
                "field": f"{model.entity_prefix}.{model.cursor_field}",
                "operator": "LESS_THAN",
                "value": int(cutoff.timestamp()),
            },
        ]
    elif model.supports_since_param:
        params.since = int(start_date.timestamp())

    if page_cursor:
        params.after_cursor = page_cursor

    async for doc in client.fetch_page(
        log, model, params, include_deleted, account_id=account_id
    ):
        if isinstance(doc, FacebookCursor):
            if doc.cursor:
                yield doc.cursor
        else:
            try:
                cursor_value_str = getattr(doc, model.cursor_field, "")
                if cursor_value_str:
                    doc_cursor = datetime.fromisoformat(
                        cursor_value_str.replace("Z", "+00:00")
                    )
                    if doc_cursor <= cutoff:
                        yield doc
                else:
                    # Raise if no cursor field value in case the document is emitted after an incremental document
                    # for the same resource, which would cause the older document to be the latest one in the collection.
                    raise RuntimeError(
                        f"No cursor field value for {model.name} (ID: {getattr(doc, 'id', 'unknown')}). Cannot ensure correct ordering."
                    )
            except (ValueError, AttributeError) as e:
                raise RuntimeError(
                    f"Could not parse {model.cursor_field} for item {getattr(doc, 'id', 'unknown')} for resource {model.name}: {e}"
                )


async def fetch_changes(
    client: EdgeClient,
    model: type[FacebookResource],
    account_id: str,
    include_deleted: bool,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[FacebookResource | LogCursor, None]:
    """
    Fetch changes for standard incremental Facebook resources for a single account.

    Resources with an entity_prefix are bounded below server-side via
    `filtering`. Resources with supports_since_param send the cursor floored
    to the second as `since`. The client-side `> log_cursor` check then
    filters out records from the cursor's second which an earlier pass
    emitted:

                 floor(cursor)  cursor                    now
    ──────────────────┼───────────┼────────────────────────┼──▶ time (1s ticks)
                      │           │                        │
    since ════════════[═══════════╪════════════════════════╪══▶
    emitted ──────────┼───────────(════════════════════════]
                      │           └─ records at or before the cursor were
                      │              emitted by an earlier pass
                      └─ `since` is a whole-second Unix timestamp, so the
                         cursor's second is re-fetched and re-filtered

    Whether `since` is inclusive at its bound is unknown. The client-side
    check is correct either way.
    """
    assert isinstance(log_cursor, datetime), (
        f"Expected datetime log_cursor, got {type(log_cursor)}"
    )

    params = FacebookRequestParams(fields=model.fields)

    if model.entity_prefix:
        params.filtering = [
            {
                "field": f"{model.entity_prefix}.{model.cursor_field}",
                "operator": "GREATER_THAN",
                "value": int(log_cursor.timestamp()),
            }
        ]
    elif model.supports_since_param:
        params.since = int(log_cursor.timestamp())
    max_updated_at = log_cursor
    has_results = False

    async for doc in client.fetch_all(
        log, model, params, include_deleted, account_id=account_id
    ):
        try:
            cursor_value_str = getattr(doc, model.cursor_field, "")
            if cursor_value_str:
                doc_cursor = datetime.fromisoformat(
                    cursor_value_str.replace("Z", "+00:00")
                )

                if doc_cursor > log_cursor:
                    has_results = True
                    max_updated_at = max(max_updated_at, doc_cursor)
                    yield doc
            else:
                raise RuntimeError(
                    f"No cursor field value for {model.name} (ID: {getattr(doc, 'id', 'unknown')}). Cannot ensure correct ordering."
                )
        except (ValueError, AttributeError) as e:
            raise RuntimeError(
                f"Could not parse {model.cursor_field} for item {getattr(doc, 'id', 'unknown')} for resource {model.name}: {e}"
            )

    if has_results:
        yield max_updated_at


async def fetch_page_reverse_order(
    client: EdgeClient,
    resource_model: type[FacebookResource],
    account_id: str,
    start_date: datetime,
    include_deleted: bool,
    log: Logger,
    page_cursor: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[FacebookResource | PageCursor, None]:
    assert isinstance(cutoff, datetime), f"Expected datetime cutoff, got {type(cutoff)}"
    assert isinstance(page_cursor, (str, type(None))), (
        f"Expected str or None for page_cursor, got {type(page_cursor)}"
    )

    params = FacebookRequestParams(fields=resource_model.fields)

    if page_cursor:
        params.after_cursor = page_cursor

    async for doc in client.fetch_page(
        log, resource_model, params, include_deleted, account_id=account_id
    ):
        if isinstance(doc, FacebookCursor):
            if doc.cursor:
                yield doc.cursor
        else:
            try:
                cursor_value_str = getattr(doc, resource_model.cursor_field, "")
                if cursor_value_str:
                    doc_cursor = datetime.fromisoformat(
                        cursor_value_str.replace("Z", "+00:00")
                    )
                    if doc_cursor <= cutoff and doc_cursor >= start_date:
                        yield doc
                else:
                    raise RuntimeError(
                        f"No cursor field value for {resource_model.name} (ID: {getattr(doc, 'id', 'unknown')}). Cannot ensure correct ordering."
                    )
            except (ValueError, AttributeError) as e:
                raise RuntimeError(
                    f"Could not parse {resource_model.cursor_field} for item {getattr(doc, 'id', 'unknown')} for resource {resource_model.name}: {e}"
                )


async def fetch_changes_reverse_order(
    client: EdgeClient,
    model: type[FacebookResource],
    account_id: str,
    include_deleted: bool,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[FacebookResource | LogCursor, None]:
    assert isinstance(log_cursor, datetime), (
        f"Expected datetime log_cursor, got {type(log_cursor)}"
    )

    params = FacebookRequestParams(fields=model.fields)
    max_updated_at = log_cursor
    has_results = False

    async for doc in client.fetch_all(
        log, model, params, include_deleted, account_id=account_id
    ):
        # Facebook's API returns deleted images regardless of filtering, so filter them
        # client-side if the include_deleted flag is not set
        if model is Images and not include_deleted:
            status = getattr(doc, "status", None)
            if status == "deleted" or status == "DELETED":
                log.debug(
                    f"Skipping deleted image with ID {getattr(doc, 'id', 'unknown')}",
                    {"model": model},
                )
                continue

        try:
            cursor_value_str = getattr(doc, model.cursor_field, "")
            if cursor_value_str:
                doc_cursor = datetime.fromisoformat(
                    cursor_value_str.replace("Z", "+00:00")
                )

                # Since data is in DESC order, stop when we reach items older than cursor
                if doc_cursor <= log_cursor:
                    break

                has_results = True
                max_updated_at = max(max_updated_at, doc_cursor)
                yield doc
            else:
                raise RuntimeError(
                    f"No cursor field value for {model.name} (ID: {getattr(doc, 'id', 'unknown')}). Cannot ensure correct ordering."
                )
        except (ValueError, AttributeError) as e:
            raise RuntimeError(
                f"Could not parse {model.cursor_field} for item {getattr(doc, 'id', 'unknown')} for resource {model.name}: {e}"
            )

    if has_results:
        yield max_updated_at


async def fetch_page_insights(
    scheduler: InsightsScheduler,
    model: type[FacebookInsightsResource],
    account_id: str,
    start_date: datetime,
    log: Logger,
    page_cursor: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[FacebookResource | PageCursor, None]:
    assert isinstance(cutoff, datetime), f"Expected datetime cutoff, got {type(cutoff)}"
    assert page_cursor is None or isinstance(page_cursor, str), (
        f"Expected None or str for page_cursor, got {type(page_cursor)}"
    )

    if page_cursor:
        start = datetime.fromisoformat(page_cursor).replace(tzinfo=UTC)
    else:
        start = start_date

    if start >= cutoff:
        return

    end = min(start + timedelta(days=1), cutoff)
    date_range: TimeRange = {
        "since": start.strftime("%Y-%m-%d"),
        "until": end.strftime("%Y-%m-%d"),
    }

    try:
        async for result in scheduler.fetch_insights(
            log=log,
            model=model,
            account_id=account_id,
            time_range=date_range,
        ):
            insight = model.model_validate(result)
            yield insight

        next_start = start + timedelta(days=1)

        if next_start < cutoff:
            yield next_start.isoformat()

    except Exception as e:
        log.error(f"Failed to fetch insights page for account {account_id}: {e}")
        raise


async def fetch_changes_insights(
    scheduler: InsightsScheduler,
    model: type[FacebookInsightsResource],
    account_id: str,
    log: Logger,
    log_cursor: LogCursor,
    lookback_window: int = 28,
) -> AsyncGenerator[FacebookResource | LogCursor, None]:
    """
    Fetch the insights rows for the next dates `next_insights_window` picks.

    While the cursor is more than 7 days old, each call reads one catch-up
    chunk, made of the 7 oldest days that the first pass of the day would read.

             cursor − lookback   since + 6 days
    ─────────────────┼──────────────────┼───────────────▶ days
                     │                  │
    since ───────────[══════════════════╪═══════════════▶
    until ═══════════╪══════════════════]
    read ────────────[══════════════════]
                     │                  └─ 7 days, ending by
                     │                     today − lookback − 2, so every
                     │                     day it reads is past the lookback
                     └─ every earlier day was read after it left
                        the lookback

    The chunk then saves a cursor 7 days later and returns. Once the cursor is
    7 days old or newer, the first pass of the day reads from
    `cursor − lookback` through today and saves now.

             cursor − lookback               today
    ─────────────────┼─────────────────────────┼────▶ days
                     │                         │
    since ───────────[═════════════════════════╪════▶
    until ═══════════╪═════════════════════════]
    read ────────────[═════════════════════════]
                     │                         └─ later polls the same
                     │                            day read today again
                     └─ every earlier day was read after it left
                        the lookback

    Later polls the same day read today only. Facebook's `until` is inclusive.
    Its Ad Account Insights reference
    (https://developers.facebook.com/docs/marketing-api/reference/ad-account/insights/)
    defines `until` as "to the beginning midnight of the following day".
    """
    assert isinstance(log_cursor, datetime), (
        f"Expected datetime log_cursor, got {type(log_cursor)}"
    )

    time_range, next_cursor = next_insights_window(
        log_cursor, datetime.now(UTC), lookback_window
    )

    async for result in scheduler.fetch_insights(
        log=log,
        model=model,
        account_id=account_id,
        time_range=time_range,
    ):
        insight = model.model_validate(result)
        yield insight

    yield next_cursor


def next_insights_window(
    log_cursor: datetime,
    now: datetime,
    lookback_window: int,
) -> tuple[TimeRange, datetime]:
    """
    Return the dates `fetch_changes_insights` reads next, and the cursor it
    saves after reading them.
    """
    today = now.date()
    cursor_date = log_cursor.date()

    if cursor_date >= today:
        return {"since": today.isoformat(), "until": today.isoformat()}, now

    since = cursor_date - timedelta(days=lookback_window)

    if (today - cursor_date).days <= INSIGHTS_CATCH_UP_DAYS:
        return {"since": since.isoformat(), "until": today.isoformat()}, now

    until = since + timedelta(days=INSIGHTS_CATCH_UP_DAYS - 1)
    return (
        {"since": since.isoformat(), "until": until.isoformat()},
        log_cursor + timedelta(days=INSIGHTS_CATCH_UP_DAYS),
    )
