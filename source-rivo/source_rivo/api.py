import asyncio
import time
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPSession

from .models import ListPage, RivoObject

API = "https://developer-api.rivo.io/merchant_api/v1"

# The documented maximum for every list endpoint.
PAGE_SIZE = 250

# Rivo documents 15 requests a second per key. Other apps may share the key.
MIN_REQUEST_SPACING = 0.1
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0


class RequestPacer:
    """Keeps every request the connector sends, retries included, at least
    `MIN_REQUEST_SPACING` apart, and holds all of them back after a 429."""

    def __init__(self) -> None:
        self._next_start = 0.0
        self._backoff = 0.0
        self._limited_at = 0.0

    async def wait(self) -> float:
        """Return once a request may start, with its start time for `record`."""
        # Checked again after sleeping, since a 429 can arrive in the meantime.
        while (delay := self._next_start - time.monotonic()) > 0:  # noqa: ASYNC110
            await asyncio.sleep(delay)
        started = time.monotonic()
        self._next_start = started + MIN_REQUEST_SPACING
        return started

    def record(self, status: int, started: float) -> None:
        # Requests already in flight at the last 429 say nothing about whether the
        # pause that followed was long enough.
        if started <= self._limited_at:
            return
        if status == 429:
            self._limited_at = time.monotonic()
            self._backoff = min(max(self._backoff * 2, INITIAL_BACKOFF), MAX_BACKOFF)
            self._next_start = max(self._next_start, time.monotonic() + self._backoff)
        else:
            self._backoff = 0.0


class RivoClient:
    """Reads Rivo's list endpoints, all of which page and sort the same way."""

    def __init__(self, http: HTTPSession, capture_discount_codes: bool) -> None:
        self.http = http
        self._capture_discount_codes = capture_discount_codes

    async def page[T: RivoObject](
        self,
        model: type[T],
        since_id: int,
        log: Logger,
        filters: dict[str, str] | None = None,
    ) -> tuple[list[T], bool]:
        """Return the rows with the lowest ids above `since_id`, in id order, and
        whether to ask for another page."""
        params: dict[str, str | int] = {
            **(filters or {}),
            # `limit` is required here. With `per_page` Rivo ignores `since_id`.
            "pagination[since_id]": since_id,
            "pagination[limit]": PAGE_SIZE,
        }
        # Parsed whole, not streamed: the streaming parser turns decimals such as
        # `reward_value` into strings, and a page is at most `PAGE_SIZE` rows.
        page = ListPage[model].model_validate_json(
            await self.http.request(log, f"{API}/{model.NAME}", params=params)
        )

        last_id = since_id
        for row in page.data:
            # Resuming by id would skip rows or loop forever without this order.
            if row.id <= last_id:
                raise RuntimeError(
                    f"Rivo returned {model.NAME} out of order: id {row.id} came after {last_id}"
                )
            last_id = row.id
            if not self._capture_discount_codes:
                row.drop_discount_codes()

        # A full page counts too. Rivo's docs name the link `next_since_id`, and if that
        # ever became true every table would stop at its first page without an error.
        has_more = page.links.next is not None or len(page.data) >= PAGE_SIZE
        if has_more and not page.data:
            raise RuntimeError(
                f"Rivo returned an empty page of {model.NAME} with more to follow"
            )

        return page.data, has_more

    async def rows[T: RivoObject](
        self, model: type[T], log: Logger, filters: dict[str, str] | None = None
    ) -> AsyncGenerator[T, None]:
        """Yield every row that matches `filters`, in id order."""
        since_id = 0
        has_more = True
        while has_more:
            page, has_more = await self.page(model, since_id, log, filters)
            for row in page:
                yield row
            if page:
                since_id = page[-1].id

    async def newest_id(self, model: type[RivoObject], log: Logger) -> int:
        """Return the highest id in the table, or 0 when it is empty."""
        params: dict[str, str | int] = {
            "sort[order_type]": model.ID_SORT,
            "sort[order_direction]": "desc",
            "pagination[page]": 1,
            "pagination[per_page]": 1,
        }
        page = ListPage[model].model_validate_json(
            await self.http.request(log, f"{API}/{model.NAME}", params=params)
        )
        return max((row.id for row in page.data), default=0)


async def fetch_new_rows(
    client: RivoClient, model: type[RivoObject], log: Logger, log_cursor: LogCursor
) -> AsyncGenerator[RivoObject | LogCursor, None]:
    """Emit rows with an id above the cursor.

    A row that shows up late with an id below the cursor is missed here. The
    lookback subtask or the next full read picks it up.
    """
    assert isinstance(log_cursor, int)

    since_id = log_cursor
    has_more = True
    while has_more:
        rows, has_more = await client.page(model, since_id, log)
        for row in rows:
            yield row
        if rows:
            since_id = rows[-1].id
            yield since_id


async def backfill_by_id(
    client: RivoClient,
    model: type[RivoObject],
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[RivoObject | PageCursor, None]:
    """Emit one page of the table in its current state, resuming after the id in `page`.

    With an id cutoff, rows above it are left to `fetch_new_rows`. With a time
    cutoff every row is emitted, which can harmlessly repeat what `fetch_window`
    emits.
    """
    assert page is None or isinstance(page, int)

    rows, has_more = await client.page(model, page or 0, log)
    for row in rows:
        if isinstance(cutoff, int) and row.id > cutoff:
            return
        yield row

    if has_more:
        yield rows[-1].id


def settled_horizon(lag: timedelta) -> datetime:
    """Return the whole second `lag` ago."""
    return (datetime.now(tz=UTC) - lag).replace(microsecond=0)


async def fetch_window(
    client: RivoClient,
    model: type[RivoObject],
    lag: timedelta,
    interval: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[RivoObject | LogCursor, None]:
    """Emit rows whose `TIME_FILTER` attribute is at or after the cursor and more
    than `lag` old.

    ```
                cursor        horizon = now - lag, whole second
    ───────────────┼──────────────┼─────▶ time
    filter gte ────[══════════════╪═════▶
    filter lt ═════╪══════════════)
    emitted ───────[══════════════)
                   │              └─ the next window starts here
                   └─ excluded by the previous window's `lt`
    ```
    """
    assert isinstance(log_cursor, datetime)

    # The cursor is always at least `lag` old, so with an interval below that the
    # CDK polls again without sleeping. Coming back empty makes it wait.
    horizon = settled_horizon(lag)
    if horizon <= log_cursor or horizon - log_cursor < min(interval, lag):
        return

    window = {
        f"filters[{model.TIME_FILTER}][gte]": log_cursor.isoformat(),
        f"filters[{model.TIME_FILTER}][lt]": horizon.isoformat(),
    }
    async for row in client.rows(model, log, window):
        yield row
    yield horizon
