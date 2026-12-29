import asyncio
import re
import time
from collections import deque
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import AsyncGenerator, assert_never

from estuary_cdk.capture.common import (
    LogCursor,
    PageCursor,
)
from estuary_cdk.http import HTTPError, HTTPSession

from source_gong.models import (
    DateFormat,
    FilteredGongResource,
    GongResource,
    GongResponseEnvelope,
    HttpMethod,
    IncrementalGongResource,
    ResponseContext,
)

# Minimum interval between start and end dates for incremental queries.
MIN_INCREMENTAL_INTERVAL = timedelta(minutes=1)

# Lag to account for Gong API eventual consistency.
LAG = timedelta(minutes=5)

# Date filters match dates in the company's Gong time zone, which can be as
# far behind UTC as UTC-12. A date is over in every time zone this long after
# it is over in UTC.
DATE_END_SPREAD = timedelta(hours=12)

# Gong returns HTTP 404 with a body like
#   {"errors":["No calls found corresponding to the provided filters"]}
# when a filtered list query matches zero records, instead of the conventional
# 200 with an empty array. This pattern matches the known error strings so we
# can treat those 404s as empty results while still surfacing genuine 404s
# (e.g. wrong region/URL) as fatal errors.
_NO_RESULTS_404_PATTERN = re.compile(
    r'"No [^"]*found[^"]*provided filters', re.IGNORECASE
)


def _dt_to_ts(dt: datetime) -> int:
    return int(dt.timestamp())


def _ts_to_dt(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=UTC)


def _start_of_day(dt: datetime) -> datetime:
    return dt.replace(hour=0, minute=0, second=0, microsecond=0)


def _format_date(dt: datetime, fmt: DateFormat) -> str:
    if fmt == DateFormat.DATE:
        return dt.strftime("%Y-%m-%d")
    return dt.isoformat().replace("+00:00", "Z")


def _parse_response[T: GongResource](
    cls: type[T], items_key: str, response: bytes
) -> tuple[list[T], str | None]:
    """Parse Gong API response in a single pass via model_validate_json with context."""
    envelope: GongResponseEnvelope[T] = GongResponseEnvelope[T].model_validate_json(
        response,
        context=ResponseContext(item_cls=cls, items_key=items_key),
    )
    return envelope.items, envelope.next_cursor


class GongRateLimiter:
    """
    Sliding window rate limiter for Gong API.

    Gong API has a rate limit of approximately 3 requests/second.
    We use 170 requests per 60 seconds for safety margin.
    """

    def __init__(self, max_requests: int = 170, window_seconds: float = 60.0):
        self._timestamps: deque[float] = deque()
        self._max_requests = max_requests
        self._window = window_seconds
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()

                while self._timestamps and (now - self._timestamps[0]) > self._window:
                    self._timestamps.popleft()

                if len(self._timestamps) < self._max_requests:
                    self._timestamps.append(now)
                    return

                sleep_time = self._window - (now - self._timestamps[0])

            if sleep_time > 0:
                await asyncio.sleep(sleep_time)


async def _make_request(
    cls: type[FilteredGongResource],
    http: HTTPSession,
    rate_limiter: GongRateLimiter,
    base_url: str,
    from_val: str,
    to_val: str,
    log: Logger,
    cursor: str | None,
) -> bytes:
    """Make a single API request using the model's ClassVars for endpoint config."""
    url = f"{base_url}{cls.URL_PATH}"

    match cls.METHOD:
        case HttpMethod.GET:
            params: dict[str, str] = {
                cls.FROM_PARAM: from_val,
                cls.TO_PARAM: to_val,
            }
            if cursor:
                params["cursor"] = cursor
            await rate_limiter.acquire()
            return await http.request(log, url, params=params)

        case HttpMethod.POST:
            body: dict[str, object] = {
                cls.FROM_PARAM: from_val,
                cls.TO_PARAM: to_val,
                **cls.FILTER_EXTRA,
            }
            if cls.FILTER_WRAPPER:
                body = {"filter": body}
            body = {**body, **cls.BODY_EXTRA}
            if cursor:
                body["cursor"] = cursor
            await rate_limiter.acquire()
            return await http.request(log, url, method="POST", json=body)

        case _ as unreachable:
            assert_never(unreachable)


async def _request_items[T: FilteredGongResource](
    cls: type[T],
    http: HTTPSession,
    rate_limiter: GongRateLimiter,
    base_url: str,
    from_val: str,
    to_val: str,
    log: Logger,
    cursor: str | None,
) -> tuple[list[T], str | None]:
    """
    Fetch and parse a page of items, treating Gong's 404-on-empty-filter
    responses as an empty page. Any 404 whose body does not match the
    documented "No ... found ... provided filters" shape is re-raised.
    """
    try:
        response = await _make_request(
            cls, http, rate_limiter, base_url, from_val, to_val, log, cursor
        )
    except HTTPError as err:
        if err.code == 404 and _NO_RESULTS_404_PATTERN.search(err.message):
            return [], None
        raise
    return _parse_response(cls, cls.ITEMS_KEY, response)


async def snapshot_resource(
    cls: type[GongResource],
    url_path: str,
    items_key: str,
    http: HTTPSession,
    rate_limiter: GongRateLimiter,
    base_url: str,
    log: Logger,
) -> AsyncGenerator[GongResource, None]:
    url = f"{base_url}{url_path}"
    cursor: str | None = None

    while True:
        await rate_limiter.acquire()

        params: dict[str, str] = {}
        if cursor:
            params["cursor"] = cursor

        response = await http.request(log, url, params=params if params else None)
        items, cursor = _parse_response(cls, items_key, response)

        for item in items:
            yield item

        if not cursor:
            break


async def fetch_page(
    cls: type[FilteredGongResource],
    http: HTTPSession,
    rate_limiter: GongRateLimiter,
    base_url: str,
    start_date: datetime,
    log: Logger,
    page: PageCursor | None,
    cutoff: LogCursor,
) -> AsyncGenerator[FilteredGongResource | PageCursor, None]:
    assert isinstance(cutoff, datetime)
    assert isinstance(page, str | None)

    from_val = _format_date(start_date, cls.DATE_FORMAT)
    to_val = _format_date(cutoff, cls.DATE_FORMAT)

    items, next_cursor = await _request_items(
        cls, http, rate_limiter, base_url, from_val, to_val, log, page
    )

    for item in items:
        yield item

    if next_cursor:
        yield next_cursor


async def fetch_changes_with_lookback(
    cls: type[FilteredGongResource],
    http: HTTPSession,
    rate_limiter: GongRateLimiter,
    base_url: str,
    lookback_window: int,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[FilteredGongResource | LogCursor, None]:
    """
    Fetch call changes with a lookback window to capture post-call enrichment.

    On the first run of each day, queries from cursor - lookback_window to now,
    re-emitting documents that may have been enriched since last seen.
    Deduplication happens via the primary key at the Flow runtime level. On
    subsequent same-day runs, only fetches from the cursor forward.
    """
    assert isinstance(log_cursor, int)

    cursor_dt = _ts_to_dt(log_cursor)
    now = datetime.now(tz=UTC) - LAG

    if now <= cursor_dt:
        return

    # Apply lookback on first run of each day to catch post-call enrichment.
    if cursor_dt.date() < now.date():
        start_date = cursor_dt - timedelta(days=lookback_window)
    else:
        start_date = cursor_dt

    end_date = now

    if (end_date - start_date) < MIN_INCREMENTAL_INTERVAL:
        return

    page_cursor: str | None = None

    while True:
        from_val = _format_date(start_date, cls.DATE_FORMAT)
        to_val = _format_date(end_date, cls.DATE_FORMAT)

        items, page_cursor = await _request_items(
            cls, http, rate_limiter, base_url, from_val, to_val, log, page_cursor
        )

        if not items:
            break

        for doc in items:
            yield doc

        if not page_cursor:
            break

    yield _dt_to_ts(end_date)


async def fetch_changes(
    cls: type[IncrementalGongResource],
    http: HTTPSession,
    rate_limiter: GongRateLimiter,
    base_url: str,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[IncrementalGongResource | LogCursor, None]:
    assert isinstance(log_cursor, int)

    start_date = _ts_to_dt(log_cursor)
    now = datetime.now(tz=UTC) - LAG
    end_date = min(start_date + timedelta(days=1), now)

    if end_date < start_date or (end_date - start_date) < MIN_INCREMENTAL_INTERVAL:
        return

    cursor: str | None = None
    max_cursor_value = start_date
    has_results = False

    while True:
        from_val = _format_date(start_date, cls.DATE_FORMAT)
        to_val = _format_date(end_date, cls.DATE_FORMAT)

        items, cursor = await _request_items(
            cls, http, rate_limiter, base_url, from_val, to_val, log, cursor
        )

        if not items:
            break

        has_results = True

        for doc in items:
            if doc.cursor_value < log_cursor or doc.cursor_value > end_date.timestamp():
                continue
            max_cursor_value = max(max_cursor_value, _ts_to_dt(doc.cursor_value))
            yield doc

        if not cursor:
            break

    if has_results:
        yield _dt_to_ts(max_cursor_value + timedelta(seconds=1))
    else:
        yield _dt_to_ts(end_date)


async def fetch_changes_by_day(
    cls: type[IncrementalGongResource],
    http: HTTPSession,
    rate_limiter: GongRateLimiter,
    base_url: str,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[IncrementalGongResource | LogCursor, None]:
    """
    Fetch changes from a resource whose filter takes whole dates, one
    complete date per checkpoint.

    Emits every document the provider files under the date, so none is lost
    to the difference between the filter's dates, which are in the company's
    Gong time zone, and the documents' own timestamps. A date is fetched only
    once it is over in every time zone.

                   start               end              horizon
    ─────────────────┼──────────────────┼──────────────────┼────▶ date
                     │                  │                  │
    FROM_PARAM ──────[══════════════════╪══════════════════╪════▶
    TO_PARAM ════════╪══════════════════)                  │
    emitted ─────────[══════════════════)                  │
                     │                  │                  └─ first date not
                     │                  │                     yet over in every
                     │                  │                     time zone
                     │                  └─ yielded as the next cursor
                     └─ the cursor's date; a cursor partway
                        through a date counts from its midnight

    FROM_PARAM is inclusive and TO_PARAM exclusive. The backfill's exclusive
    TO_PARAM is the cutoff's date, where the first window here starts.
    """
    assert isinstance(log_cursor, int)

    start = _start_of_day(_ts_to_dt(log_cursor))
    horizon = _start_of_day(datetime.now(tz=UTC) - LAG - DATE_END_SPREAD)

    if start >= horizon:
        return

    end = start + timedelta(days=1)
    from_val = _format_date(start, cls.DATE_FORMAT)
    to_val = _format_date(end, cls.DATE_FORMAT)

    cursor: str | None = None

    while True:
        items, cursor = await _request_items(
            cls, http, rate_limiter, base_url, from_val, to_val, log, cursor
        )

        for doc in items:
            yield doc

        if not cursor:
            break

    yield _dt_to_ts(end)
