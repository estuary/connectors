import asyncio
import functools
import math
import time
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from logging import Logger
from typing import AsyncGenerator

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPError, HTTPSession

from .models import (
    Contact,
    FleetioResource,
    IncrementalResource,
    ListResponse,
    Part,
    Vehicle,
)
from .shared import API_VERSION, dt_to_str, now

# Fleetio's maximum page size (https://developer.fleetio.com/docs/overview/pagination).
PER_PAGE = 100
ONE_SECOND = timedelta(seconds=1)
# Leave time for updates that are still committing to become readable.
UPDATE_LAG = timedelta(minutes=1)
# A long catch-up checkpoints after every 30 days of updates instead of only
# at the end, so a failure rereads at most one window.
MAX_INCREMENTAL_WINDOW = timedelta(days=30)
# Fleetio's limit depends on the account's plan (developer.fleetio.com/docs/
# overview/rate-limiting). Pacing avoids 429s; the CDK only slows after one.
REQUESTS_PER_MINUTE = 40


class RequestPacer:
    """Spaces requests evenly so the connector never exceeds a request rate."""

    def __init__(self, per_minute: float):
        self.interval = 60 / per_minute
        self.next_at = 0.0
        self.lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self.lock:
            # An in-flight response can extend the deadline while we sleep.
            while True:
                current = time.monotonic()
                if current >= self.next_at:
                    self.next_at = current + self.interval
                    return
                await asyncio.sleep(self.next_at - current)

    def retry_after(self, value: str) -> None:
        try:
            delay = float(value)
        except ValueError:
            try:
                deadline = parsedate_to_datetime(value)
            except ValueError, OverflowError:
                return  # The CDK still backs off and retries the 429.
            if deadline.tzinfo is None:
                deadline = deadline.replace(tzinfo=UTC)
            delay = deadline.timestamp() - time.time()
        if math.isfinite(delay):
            self.next_at = max(self.next_at, time.monotonic() + delay)


# One capture serves one Fleetio account, so all streams share one pacer.
PACER = RequestPacer(REQUESTS_PER_MINUTE)


def headers(account_token: str) -> dict[str, str]:
    return {
        "Account-Token": account_token,
        "X-Api-Version": API_VERSION,
        "Accept": "application/json",
    }


def horizon() -> datetime:
    """The last complete second, with an additional minute for late commits."""
    return now().replace(microsecond=0) - ONE_SECOND - UPDATE_LAG


async def can_read(
    http: HTTPSession,
    api_base_url: str,
    account_token: str,
    model: type[FleetioResource],
    log: Logger,
) -> bool:
    """Whether the API key may list this endpoint for the account."""
    try:
        await _list_page(log, http, api_base_url, account_token, model, {"per_page": 1})
    except HTTPError as err:
        if err.code == 403:
            return False
        raise

    return True


async def _list_page[T: FleetioResource](
    log: Logger,
    http: HTTPSession,
    api_base_url: str,
    account_token: str,
    model: type[T],
    request_params: dict[str, str | int],
) -> ListResponse[T]:
    # Parsing a bounded page directly preserves JSON numbers in inferred fields.
    return ListResponse[model].model_validate_json(
        await http.request(
            log,
            f"{api_base_url.rstrip('/')}/{model.PATH}",
            params=request_params,
            headers=headers(account_token),
        )
    )


async def _paginate[T: FleetioResource](
    log: Logger,
    http: HTTPSession,
    api_base_url: str,
    account_token: str,
    model: type[T],
    request_params: dict[str, str | int] | None = None,
    per_page: int = PER_PAGE,
) -> AsyncGenerator[T, None]:
    """Read all pages, keeping opaque cursors local to this invocation."""
    if not 1 <= per_page <= PER_PAGE:
        raise ValueError(f"per_page must be between 1 and {PER_PAGE}")
    params = {**(request_params or {}), "per_page": per_page}
    seen_cursors: set[str] = set()

    while True:
        response = await _list_page(
            log, http, api_base_url, account_token, model, params
        )
        for doc in response.records:
            yield doc

        if response.next_cursor is None:
            return
        if response.next_cursor in seen_cursors:
            raise RuntimeError(f"Repeated pagination cursor on {model.NAME}")
        seen_cursors.add(response.next_cursor)
        params["start_cursor"] = response.next_cursor


async def fetch_resources[T: IncrementalResource](
    model: type[T],
    http: HTTPSession,
    api_base_url: str,
    account_token: str,
    interval: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[T | LogCursor, None]:
    """Yield a complete update window before advancing its watermark.

                 cursor   cursor + 1µs    upper <= horizon
    ───────────────┼──────────┼───────────────────┼─────▶ time
                   │          │                   │
    gt ────────────(══════════╪═══════════════════╪═════▶
    lte ═══════════╪══════════╪═══════════════════]
    emitted ───────┼──────────[═══════════════════]
                   │          │                   └─ next committed watermark
                   │          └─ first included microsecond
                   └─ already captured

    `gt` excludes the committed watermark; `lte` includes the upper bound.
    Page tokens never become checkpoints, so ties remain in the same window.
    """
    assert isinstance(log_cursor, datetime)
    horizon_at = horizon()
    # The CDK sleeps until the cursor is interval old, including the lag.
    # Guard short intervals against immediate re-polls without making longer
    # ones wait a second full interval (capture/common.py:1719-1732).
    minimum_window = min(interval, UPDATE_LAG + ONE_SECOND)
    if horizon_at <= log_cursor or horizon_at - log_cursor < minimum_window:
        return

    upper = min(log_cursor + MAX_INCREMENTAL_WINDOW, horizon_at)
    request_params: dict[str, str | int] = {
        model.SINCE_PARAM: dt_to_str(log_cursor),
        model.THROUGH_PARAM: dt_to_str(upper),
        model.SORT_PARAM: "asc",
    }
    async for doc in _paginate(
        log, http, api_base_url, account_token, model, request_params
    ):
        yield doc
    yield upper


async def backfill_resources[T: IncrementalResource](
    model: type[T],
    http: HTTPSession,
    api_base_url: str,
    account_token: str,
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[T | PageCursor, None]:
    """Yield one page of history and its opaque resume cursor, if any.

                 start_date           cutoff - 1µs   cutoff
    ─────────────────┼─────────────────────┼───────────┼──▶ time
                     │                     │           │
    gte ─────────────[═════════════════════╪═══════════╪══▶
    lt ══════════════╪═════════════════════╪═══════════)
    emitted ─────────[═════════════════════]
                                           └─ incremental starts after this

    `gte` includes start_date; `lt` leaves the cutoff for incremental capture.
    Each page uses the same bounds and sort, including after a restart.
    """
    assert isinstance(cutoff, datetime)
    if start_date >= cutoff:
        return

    request_params: dict[str, str | int] = {
        model.START_PARAM: dt_to_str(start_date),
        model.BEFORE_PARAM: dt_to_str(cutoff),
        model.SORT_PARAM: "asc",
        "per_page": PER_PAGE,
    }
    if page is not None:
        assert isinstance(page, str)
        request_params["start_cursor"] = page

    response = await _list_page(
        log, http, api_base_url, account_token, model, request_params
    )
    if page is not None and response.next_cursor == page:
        raise RuntimeError(f"Repeated pagination cursor on {model.NAME}")
    for doc in response.records:
        yield doc
    if response.next_cursor is not None:
        yield response.next_cursor


async def _snapshot_resources(
    model: type[FleetioResource],
    http: HTTPSession,
    api_base_url: str,
    account_token: str,
    log: Logger,
) -> AsyncGenerator[FleetioResource, None]:
    """Read every record of a snapshot stream, with `log` last as the CDK
    calls fetch_snapshot(log)."""
    async for doc in _paginate(log, http, api_base_url, account_token, model):
        yield doc


# The house rule names each stream's fetcher snapshot_<stream>; one shared
# reader sits behind them. resources.py looks them up by stream name.
snapshot_vehicles = functools.partial(_snapshot_resources, Vehicle)
snapshot_contacts = functools.partial(_snapshot_resources, Contact)
snapshot_parts = functools.partial(_snapshot_resources, Part)

SNAPSHOT_FETCHERS = {
    Vehicle.NAME: snapshot_vehicles,
    Contact.NAME: snapshot_contacts,
    Part.NAME: snapshot_parts,
}
