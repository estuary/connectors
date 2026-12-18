import functools
import json
from collections.abc import AsyncGenerator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from logging import Logger
from zoneinfo import ZoneInfo

from async_lru import alru_cache
from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPError, HTTPSession
from estuary_cdk.incremental_json_processor import IncrementalJsonProcessor
from pydantic import BaseModel

from .models import (
    SALES_METRICS_FIRST_DAY,
    AccountTimezone,
    Ad,
    AdAccount,
    AdGroup,
    AttributionTimeBasis,
    AuditLogPage,
    Campaign,
    ChildEntity,
    ConversionEventSetting,
    ConversionInsightsBody,
    ConversionPixel,
    ConversionRow,
    CustomAudience,
    EntityRef,
    Feed,
    InsightRow,
    InventoryType,
    ListedItem,
    ListRemainder,
    OpenAIAdsEntity,
    ProviderDenial,
    ReportedEntity,
    SpendLimitWindows,
    Stamp,
)

API = "https://api.ads.openai.com/v1"

# A parent-filtered listing whose parent was removed after the parents were
# listed. UNOBSERVABLE: no Bruno probe has captured a 404 for a missing parent
# or a missing entity by id, so this assumes the provider answers 404 as it
# does for other missing resources.
PARENT_NOT_FOUND = 404

# An insights segment the account isn't enabled for. Segments are documented
# as available "for enabled ad accounts"
# (https://developers.openai.com/ads/api-reference/insights, Segment rules).
# UNOBSERVABLE: the test account has every segment enabled, so this assumes
# the 403 "... is not enabled for this ad account." the provider gives for
# other account-gated insights features (Bruno: Insights / view time fields
# gated).
FEATURE_NOT_ENABLED = ProviderDenial(status=403, message="not enabled", substring=True)

# Margin taken off the present before deciding the account-local today, so a
# local clock running slightly ahead of the provider's never asks for a day
# the provider considers future (Bruno: Insights / until tomorrow).
CLOCK_SKEW_MARGIN = timedelta(minutes=5)

# A conversions request whose result would exceed the row limit; the endpoint
# returns no partial result and has no pagination
# (https://developers.openai.com/ads/reference/resources/conversions/methods/post_conversion_insights).
ROW_LIMIT_EXCEEDED = 413
DAY = timedelta(days=1)


async def _list_pages[T: BaseModel](
    http: HTTPSession,
    log: Logger,
    path: str,
    model: type[T],
    request_params: Mapping[str, str | int | Sequence[str]],
    validation_context: object | None = None,
) -> AsyncGenerator[list[T], None]:
    """Yield every page of a list endpoint in listing order.

    Each page is read in full before it is yielded, so no response stays open
    while the caller makes other requests. Fails on a non-advancing cursor.
    """
    params: dict[str, str | int | Sequence[str]] = dict(request_params)
    seen_cursors: set[str] = set()

    while True:
        _, body = await http.request_stream(log, f"{API}{path}", params=params)
        processor = IncrementalJsonProcessor(
            body(),
            "data.item",
            model,
            remainder_cls=ListRemainder,
            validation_context=validation_context,
        )
        yield [item async for item in processor]

        remainder = processor.get_remainder()
        if not remainder.has_more:
            return
        if remainder.last_id is None or remainder.last_id in seen_cursors:
            raise RuntimeError(f"Missing or repeated pagination cursor on {path}")
        seen_cursors.add(remainder.last_id)
        params["after"] = remainder.last_id


async def _list_all[T: BaseModel](
    http: HTTPSession,
    log: Logger,
    path: str,
    model: type[T],
    request_params: dict[str, str | int],
    validation_context: object | None = None,
) -> AsyncGenerator[T, None]:
    """Yield every item of a list endpoint in listing order."""
    async for page in _list_pages(
        http, log, path, model, request_params, validation_context
    ):
        for item in page:
            yield item


async def _snapshot_object(
    model: type[OpenAIAdsEntity], http: HTTPSession, log: Logger
) -> AsyncGenerator[OpenAIAdsEntity, None]:
    yield model.model_validate_json(await http.request(log, f"{API}{model.path}"))


async def _snapshot_list(
    model: type[OpenAIAdsEntity], http: HTTPSession, log: Logger
) -> AsyncGenerator[OpenAIAdsEntity, None]:
    async for item in _list_all(http, log, model.path, model, model.list_params()):
        yield item


async def snapshot_feeds(
    http: HTTPSession, inventory_types: list[InventoryType], log: Logger
) -> AsyncGenerator[Feed, None]:
    """Every feed of each given inventory type, stamped with that type."""
    for inventory_type in inventory_types:
        async for feed in _list_all(
            http,
            log,
            Feed.path,
            Feed,
            {**Feed.list_params(), "inventory_type": inventory_type},
            Stamp({"inventory_type": inventory_type}),
        ):
            yield feed


async def _list_children_of[T: BaseModel](
    child: type[ChildEntity],
    model: type[T],
    http: HTTPSession,
    log: Logger,
    parent_id: str,
    validation_context: object | None = None,
) -> list[T] | None:
    """Every child listed under a parent, or None if the parent no longer
    exists."""
    try:
        return [
            item
            async for item in _list_all(
                http,
                log,
                child.path,
                model,
                {**child.list_params(), child.parent_filter_param: parent_id},
                validation_context,
            )
        ]
    except HTTPError as err:
        if err.code != PARENT_NOT_FOUND:
            raise
        log.info(
            "parent disappeared while listing its children",
            {"stream": child.name, "parent_id": parent_id},
        )
        return None


async def _audit_log_parent(
    child: type[ChildEntity], http: HTTPSession, log: Logger, child_id: str
) -> str | None:
    """The parent the child's audit history names, if any is retained."""
    body = await http.request(
        log,
        f"{API}{AuditLogPage.path}",
        params={
            child.audit_filter_param: child_id,
            "order": "asc",
            "limit": AuditLogPage.page_size,
        },
    )
    for entry in AuditLogPage.model_validate_json(body).data:
        if (parent_id := child.parent_in(entry)) is not None:
            return parent_id
    return None


async def _snapshot_children(
    child: type[ChildEntity], http: HTTPSession, log: Logger
) -> AsyncGenerator[ChildEntity, None]:
    """Every listed child exactly once, with its parent id when resolvable,
    else null.

    Children are emitted in the account-wide listing's creation order. A child
    that its parent's listing shows but the account-wide listing doesn't yet
    is emitted after them.

    A child of an archived parent is listed account-wide but under no listed
    parent; its parent comes from its audit history, so it is null only once
    that history has aged out. A child emitted with a null parent keeps it for
    that run, even if a later sibling resolves the same parent.

    Requests run one at a time: about one per listed parent plus two per
    archived parent with live children, roughly 5k at the documented caps of
    5,000 campaigns and 5,000 ad groups. Request latency keeps that well under
    the 600 requests/minute per-endpoint limit, and the hourly interval leaves
    the 1,200 requests/minute account-wide budget to the other streams.
    """
    parent_of: dict[str, str | None] = {}

    parent_ids = [
        parent.id
        async for parent in _list_all(
            http,
            log,
            child.parent_entity.path,
            EntityRef,
            child.parent_entity.list_params(),
        )
    ]
    for parent_id in parent_ids:
        listed = await _list_children_of(child, EntityRef, http, log, parent_id)
        for ref in listed or []:
            parent_of[ref.id] = parent_id

    emitted: set[str] = set()
    unresolved = 0
    async for page in _list_pages(
        http, log, child.path, ListedItem, child.list_params()
    ):
        for item in page:
            if item.id in parent_of:
                continue
            parent_id = await _audit_log_parent(child, http, log, item.id)
            parent_of[item.id] = parent_id
            if parent_id is None:
                continue
            # One listing of the resolved parent resolves every sibling not
            # yet emitted, including one still holding a null parent. An
            # emitted child keeps the parent it was emitted with.
            siblings = await _list_children_of(child, EntityRef, http, log, parent_id)
            for ref in siblings or []:
                if ref.id not in emitted and parent_of.get(ref.id) is None:
                    parent_of[ref.id] = parent_id

        for item in page:
            if item.id in emitted:
                continue
            parent_id = parent_of[item.id]
            if parent_id is None:
                unresolved += 1
            emitted.add(item.id)
            yield child.model_validate(
                item.model_dump(), context=Stamp({child.parent_field: parent_id})
            )

    lagging: dict[str, set[str]] = {}
    for child_id, parent_id in parent_of.items():
        if child_id not in emitted and parent_id is not None:
            lagging.setdefault(parent_id, set()).add(child_id)
    for parent_id, child_ids in lagging.items():
        listed = await _list_children_of(
            child,
            child,
            http,
            log,
            parent_id,
            Stamp({child.parent_field: parent_id}),
        )
        for doc in listed or []:
            if doc.id in child_ids and doc.id not in emitted:
                emitted.add(doc.id)
                yield doc

    if unresolved:
        log.warning(
            "children emitted with a null parent: their parent is archived and their audit history is no longer retained",
            {"stream": child.name, "unresolved_count": unresolved},
        )


# Each takes (http, log).
snapshot_ad_account = functools.partial(_snapshot_object, AdAccount)
snapshot_campaigns = functools.partial(_snapshot_list, Campaign)
snapshot_ad_groups = functools.partial(_snapshot_children, AdGroup)
snapshot_ads = functools.partial(_snapshot_children, Ad)
snapshot_custom_audiences = functools.partial(_snapshot_list, CustomAudience)
snapshot_conversion_pixels = functools.partial(_snapshot_list, ConversionPixel)
snapshot_conversion_event_settings = functools.partial(
    _snapshot_list, ConversionEventSetting
)
snapshot_spend_limit_windows = functools.partial(_snapshot_object, SpendLimitWindows)


# Keyed on (http, log), and every binding's backfill and incremental subtask
# logs through its own child logger, so size the cache for one entry per
# subtask across all 15 reporting streams.
@alru_cache(maxsize=64, ttl=15 * 60)
async def fetch_account_timezone(http: HTTPSession, log: Logger) -> ZoneInfo:
    """The ad account's reporting timezone, which buckets every report day."""
    body = await http.request(log, f"{API}{AdAccount.path}")
    return ZoneInfo(AccountTimezone.model_validate_json(body).timezone)


@dataclass(frozen=True)
class InsightsSettings:
    """The configuration every insights request depends on."""

    start_date: datetime
    # Whether start_date was configured rather than defaulted. A defaulted one
    # moves forward on every restart, so it doesn't bound incremental sweeps.
    start_date_configured: bool
    lookback_days: int
    hourly_lookback_days: int
    attribution_window_days: int
    view_through_attribution_window_days: int
    attribution_time_basis: AttributionTimeBasis

    def lookback_for(self, model: type[InsightRow]) -> timedelta:
        days = self.hourly_lookback_days if model.is_hourly() else self.lookback_days
        return days * DAY

    def conversions_lookback(self) -> timedelta:
        """The configured lookback, raised to cover the click attribution
        window, processing and a day of margin, so lowering it can't drop late
        conversions."""
        return max(self.lookback_days, self.attribution_window_days + 2) * DAY


def _account_today(now: datetime, tz: ZoneInfo) -> date:
    return (now - CLOCK_SKEW_MARGIN).astimezone(tz).date()


def _sweep_first_day(
    settings: InsightsSettings, log_cursor: datetime, lookback: timedelta, tz: ZoneInfo
) -> date:
    """The first day an incremental sweep re-reads: the lookback behind the
    cursor's day, but never before a configured start date."""
    first_day = log_cursor.astimezone(tz).date() - lookback
    if settings.start_date_configured:
        first_day = max(first_day, settings.start_date.astimezone(tz).date())
    return first_day


def _local_midnight(day: date, tz: ZoneInfo) -> datetime:
    return datetime.combine(day, time(), tzinfo=tz).astimezone(UTC)


def _earliest_retained_day(
    log: Logger, model: type[InsightRow] | type[ConversionRow], today: date, day: date
) -> date:
    """Move `day` up to the earliest day the provider still serves for this
    report, if it's older."""
    earliest = today - (model.retention_days - 1) * DAY
    if day >= earliest:
        return day
    log.debug(
        "report window starts before the history the provider serves, starting from the earliest day it does",
        {
            "stream": model.name,
            "requested_first_day": day.isoformat(),
            "first_day": earliest.isoformat(),
        },
    )
    return earliest


def _segment_not_enabled(log: Logger, model: type[InsightRow], err: HTTPError) -> bool:
    """Whether `err` says the account isn't enabled for this segment report,
    logging it once for the caller if so."""
    if model.segment is None or not FEATURE_NOT_ENABLED.matches(err):
        return False
    log.warning(
        "insights segment is not enabled for this ad account; capturing no rows for it",
        {"stream": model.name, "segment": model.segment, "error": err.message},
    )
    return True


async def _fetch_insights_window(
    http: HTTPSession,
    log: Logger,
    model: type[InsightRow],
    settings: InsightsSettings,
    first_day: date,
    last_day: date,
) -> AsyncGenerator[InsightRow, None]:
    """Every row of the report over account-local days `first_day` through
    `last_day`, both inclusive.

    Rows for days before the provider serves sales metrics lack them.
    """
    if model.has_sales_metrics() and first_day < SALES_METRICS_FIRST_DAY:
        before_sales = min(last_day, SALES_METRICS_FIRST_DAY - DAY)
        async for row in _fetch_insights_range(
            http, log, model, settings, first_day, before_sales, False
        ):
            yield row
        first_day = before_sales + DAY
        if first_day > last_day:
            return

    async for row in _fetch_insights_range(
        http, log, model, settings, first_day, last_day, True
    ):
        yield row


async def _fetch_insights_range(
    http: HTTPSession,
    log: Logger,
    model: type[InsightRow],
    settings: InsightsSettings,
    first_day: date,
    last_day: date,
    with_sales: bool,
) -> AsyncGenerator[InsightRow, None]:
    time_range = {
        "type": "date_range",
        "since": first_day.isoformat(),
        "until": last_day.isoformat(),
    }
    request_params: dict[str, str | int | Sequence[str]] = {
        "aggregation_level": model.aggregation_level,
        "time_granularity": model.time_granularity,
        "time_ranges[]": json.dumps(time_range, separators=(",", ":")),
        "fields[]": model.request_fields(with_sales),
        "attribution_window_days": settings.attribution_window_days,
        "view_through_attribution_window_days": settings.view_through_attribution_window_days,
        "attribution_time_basis": settings.attribution_time_basis,
        "limit": model.page_size,
    }
    if model.segment is not None:
        request_params["segments[]"] = model.segment

    log.debug(
        "fetching insights window",
        {
            "stream": model.name,
            "since": time_range["since"],
            "until": time_range["until"],
            "with_sales": with_sales,
        },
    )
    async for page in _list_pages(http, log, model.path, model, request_params):
        for row in page:
            yield row


async def backfill_insights(
    http: HTTPSession,
    model: type[InsightRow],
    settings: InsightsSettings,
    log: Logger,
    page_cursor: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[InsightRow | PageCursor, None]:
    """Walk historical report days up to (not including) the cutoff's
    account-local day, one window per invocation.

        start_day page_cursor window_end cutoff_day - 1d cutoff_day
    ─────────┼──────────┼──────────┼─────────────┼──────────┼──▶ local days
             │          │          │             │          │
    since ───┼──────────[══════════╪═════════════╪══▶       │
    until ═══╪══════════╪══════════]             │          │
    window ──┼──────────[══════════]             │          │
             │          │          │             │          └─ owned by
             │          │          │             │             fetch_insights
             │          │          │             └─ last window ends here
             │          │          │                at the latest
             │          │          └─ page_cursor + window_days - 1d
             │          └─ resume point; the window fetched now
             └─ first window starts here

    Both bounds are inclusive account-local days. `start_day` is the start
    date's local day, moved up to the earliest day the report still serves.
    The cursor is the ISO date of the next window's first day. A segment
    report the account isn't enabled for ends its backfill without rows.
    """
    assert isinstance(cutoff, datetime)

    tz = await fetch_account_timezone(http, log)
    today = _account_today(datetime.now(tz=UTC), tz)
    final_day = cutoff.astimezone(tz).date() - DAY

    if page_cursor is None:
        window_start = settings.start_date.astimezone(tz).date()
    else:
        assert isinstance(page_cursor, str)
        window_start = date.fromisoformat(page_cursor)

    window_start = _earliest_retained_day(log, model, today, window_start)
    if window_start > final_day:
        return

    window_end = min(window_start + (model.window_days - 1) * DAY, final_day)
    try:
        async for row in _fetch_insights_window(
            http, log, model, settings, window_start, window_end
        ):
            yield row
    except HTTPError as err:
        if _segment_not_enabled(log, model, err):
            return
        raise

    next_window_start = window_end + DAY
    if next_window_start <= final_day:
        yield next_window_start.isoformat()


async def fetch_insights(
    http: HTTPSession,
    model: type[InsightRow],
    settings: InsightsSettings,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[InsightRow | LogCursor, None]:
    """Re-read recent report days, ending at the present instant.

      cursor_day - lookback   cursor_day        today          now
    ────────────┼──────────────────┼───────────────┼─────────────┼──▶ days
                │                  │               │             │
    since ──────[══════════════════╪═══════════════╪══▶          │
    until ══════╪══════════════════╪═══════════════]             │
    emitted ────[══════════════════╪═══════════════]             │
                │                  │               └─ still accruing; re-read
                │                  │                  by every later sweep
                │                  └─ already captured, re-read anyway
                └─ clamped to a configured start_date and the
                   report's retention

    Both bounds are inclusive account-local days. Rows restate for weeks as
    conversions attribute and spend finalizes, so the cursor is the instant
    the sweep began: it records how far time has advanced, not that any day
    is closed. Checkpoints taken mid-sweep are account-local midnights, and a
    sweep resumed from one re-reads from that day minus the lookback. A
    segment report the account isn't enabled for ends its sweep without rows.
    """
    assert isinstance(log_cursor, datetime)

    now = datetime.now(tz=UTC)
    if now <= log_cursor:
        return

    tz = await fetch_account_timezone(http, log)
    today = _account_today(now, tz)
    first_day = _earliest_retained_day(
        log,
        model,
        today,
        _sweep_first_day(settings, log_cursor, settings.lookback_for(model), tz),
    )

    window_start = first_day
    cursor = log_cursor
    while window_start <= today:
        window_end = min(window_start + (model.window_days - 1) * DAY, today)

        try:
            async for row in _fetch_insights_window(
                http, log, model, settings, window_start, window_end
            ):
                yield row
        except HTTPError as err:
            if _segment_not_enabled(log, model, err):
                break
            raise

        window_start = window_end + DAY

        # Checkpoint between windows so a long sweep doesn't restart from the
        # beginning. Cursors stay below `now` so the final one is always greater.
        boundary = _local_midnight(window_start, tz)
        if cursor < boundary < now:
            cursor = boundary
            yield cursor

    yield now


async def _reported_entity_ids(
    http: HTTPSession,
    log: Logger,
    model: type[ConversionRow],
    first_day: date,
    last_day: date,
) -> list[str]:
    """Sorted ids of every entity at the model's level that the reporting
    layer covers over the days, archived and never-delivered ones included."""
    time_range = {
        "type": "date_range",
        "since": first_day.isoformat(),
        "until": last_day.isoformat(),
    }
    request_params: dict[str, str | int | Sequence[str]] = {
        **ReportedEntity.request_params,
        "aggregation_level": model.aggregation_level,
        "time_ranges[]": json.dumps(time_range, separators=(",", ":")),
        "fields[]": [model.id_field()],
        "limit": ReportedEntity.page_size,
    }
    ids: set[str] = set()
    async for page in _list_pages(
        http, log, ReportedEntity.path, ReportedEntity, request_params
    ):
        ids.update(row.entity_id(model.id_key()) for row in page)
    return sorted(ids)


async def _fetch_conversions_batch(
    http: HTTPSession,
    log: Logger,
    model: type[ConversionRow],
    settings: InsightsSettings,
    entity_ids: list[str],
    first_day: date,
    last_day: date,
) -> AsyncGenerator[ConversionRow, None]:
    """Exactly one row per entity per day, both days inclusive, or raises.

    An entity the endpoint returns no rows for at all yields nothing, with a
    warning.
    """
    days = (last_day - first_day).days + 1
    expected = len(entity_ids) * days
    time_range = {
        "type": "date_range",
        "since": first_day.isoformat(),
        "until": last_day.isoformat(),
    }
    body = ConversionInsightsBody(
        aggregation_level=model.aggregation_level,
        time_ranges=[json.dumps(time_range, separators=(",", ":"))],
        entity_ids=entity_ids,
        attribution_time_basis=settings.attribution_time_basis,
        attribution_window_days=settings.attribution_window_days,
        view_through_attribution_window_days=settings.view_through_attribution_window_days,
    )

    rows: list[ConversionRow] = []
    limit_error: HTTPError | None = None
    try:
        _, response = await http.request_stream(
            log, f"{API}{model.path}", method="POST", json=body.model_dump()
        )
        rows = [
            row
            async for row in IncrementalJsonProcessor(response(), "data.item", model)
        ]
    except HTTPError as err:
        if err.code != ROW_LIMIT_EXCEEDED:
            raise
        limit_error = err

    if len(rows) == expected and len(rows) < model.row_limit:
        for row in rows:
            yield row
        return

    if len(entity_ids) == 1:
        # One entity over one window is far below the row limit, so an empty
        # response can't be truncation: the endpoint doesn't know the entity,
        # e.g. one the reporting layer still lists after it was removed.
        if not rows and limit_error is None:
            log.warning(
                "conversions endpoint returned no rows for an entity the insights report lists; skipping it",
                {
                    "stream": model.name,
                    "entity_id": entity_ids[0],
                    "since": first_day.isoformat(),
                    "until": last_day.isoformat(),
                },
            )
            return
        raise RuntimeError(
            f"{model.name}: expected {expected} rows for {entity_ids[0]} from {first_day} through {last_day}, got {len(rows)}"
        ) from limit_error
    log.info(
        "conversions response hit the row limit or came back short, re-requesting its ids in halves",
        {
            "stream": model.name,
            "entity_ids": len(entity_ids),
            "expected_rows": expected,
            "rows": len(rows),
        },
    )
    half = len(entity_ids) // 2
    for part in (entity_ids[:half], entity_ids[half:]):
        async for row in _fetch_conversions_batch(
            http, log, model, settings, part, first_day, last_day
        ):
            yield row


async def _fetch_conversions_window(
    http: HTTPSession,
    log: Logger,
    model: type[ConversionRow],
    settings: InsightsSettings,
    first_day: date,
    last_day: date,
) -> AsyncGenerator[ConversionRow, None]:
    """Every entity's row for every account-local day from `first_day`
    through `last_day`, both inclusive."""
    entity_ids = await _reported_entity_ids(http, log, model, first_day, last_day)
    days = (last_day - first_day).days + 1
    # Strictly under the row limit, so a full response is never ambiguous.
    batch_size = max(1, min(model.max_batch_ids, (model.row_limit - 1) // days))

    log.debug(
        "fetching conversions window",
        {
            "stream": model.name,
            "since": first_day.isoformat(),
            "until": last_day.isoformat(),
            "entity_ids": len(entity_ids),
        },
    )
    for i in range(0, len(entity_ids), batch_size):
        async for row in _fetch_conversions_batch(
            http,
            log,
            model,
            settings,
            entity_ids[i : i + batch_size],
            first_day,
            last_day,
        ):
            yield row


async def backfill_conversions(
    http: HTTPSession,
    model: type[ConversionRow],
    settings: InsightsSettings,
    log: Logger,
    page_cursor: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[ConversionRow | PageCursor, None]:
    """Walk historical conversion days up to (not including) the cutoff's
    account-local day, one window per invocation.

        start_day page_cursor window_end cutoff_day - 1d cutoff_day
    ─────────┼──────────┼──────────┼─────────────┼──────────┼──▶ local days
             │          │          │             │          │
    since ───┼──────────[══════════╪═════════════╪══▶       │
    until ═══╪══════════╪══════════]             │          │
    window ──┼──────────[══════════]             │          │
             │          │          │             │          └─ owned by the
             │          │          │             │             incremental
             │          │          │             └─ last window ends here
             │          │          │                at the latest
             │          │          └─ page_cursor + window_days - 1d
             │          └─ resume point; the window fetched now
             └─ first window starts here

    Both bounds are inclusive account-local days. `start_day` is the start
    date's local day, moved up to the earliest day the insights report still
    lists entities for. The cursor is the ISO date of the next window's first
    day.
    """
    assert isinstance(cutoff, datetime)

    tz = await fetch_account_timezone(http, log)
    today = _account_today(datetime.now(tz=UTC), tz)
    final_day = cutoff.astimezone(tz).date() - DAY

    if page_cursor is None:
        window_start = settings.start_date.astimezone(tz).date()
    else:
        assert isinstance(page_cursor, str)
        window_start = date.fromisoformat(page_cursor)

    window_start = _earliest_retained_day(log, model, today, window_start)
    if window_start > final_day:
        return

    window_end = min(window_start + (model.window_days - 1) * DAY, final_day)
    async for row in _fetch_conversions_window(
        http, log, model, settings, window_start, window_end
    ):
        yield row

    next_window_start = window_end + DAY
    if next_window_start <= final_day:
        yield next_window_start.isoformat()


async def fetch_conversions(
    http: HTTPSession,
    model: type[ConversionRow],
    settings: InsightsSettings,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[ConversionRow | LogCursor, None]:
    """Re-read recent conversion days, ending at the present instant.

      cursor_day - lookback   cursor_day        today          now
    ────────────┼──────────────────┼───────────────┼─────────────┼──▶ days
                │                  │               │             │
    since ──────[══════════════════╪═══════════════╪══▶          │
    until ══════╪══════════════════╪═══════════════]             │
    emitted ────[══════════════════╪═══════════════]             │
                │                  │               └─ still accruing; re-read
                │                  │                  by every later sweep
                │                  └─ already captured, re-read anyway
                └─ clamped to a configured start_date; lookback
                   covers the click window + processing + 1d margin

    Both bounds are inclusive account-local days. Conversions attribute to a
    day for as long as its click window stays open, so the cursor is the
    instant the sweep began: it records how far time has advanced, not that
    any day is closed. Checkpoints taken mid-sweep are account-local
    midnights, and a sweep resumed from one re-reads from that day minus the
    lookback.
    """
    assert isinstance(log_cursor, datetime)

    now = datetime.now(tz=UTC)
    if now <= log_cursor:
        return

    tz = await fetch_account_timezone(http, log)
    today = _account_today(now, tz)
    window_start = _earliest_retained_day(
        log,
        model,
        today,
        _sweep_first_day(settings, log_cursor, settings.conversions_lookback(), tz),
    )

    cursor = log_cursor
    while window_start <= today:
        window_end = min(window_start + (model.window_days - 1) * DAY, today)
        async for row in _fetch_conversions_window(
            http, log, model, settings, window_start, window_end
        ):
            yield row

        window_start = window_end + DAY

        # Checkpoint between windows so a long sweep doesn't restart from the
        # beginning. Cursors stay below `now` so the final one is always greater.
        boundary = _local_midnight(window_start, tz)
        if cursor < boundary < now:
            cursor = boundary
            yield cursor

    yield now
