from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPSession
from estuary_cdk.incremental_json_processor import IncrementalJsonProcessor

from .models import (
    BackfillPosition,
    BankTransaction,
    PagedListRemainder,
    RilletDocument,
    RilletResource,
    RilletSnapshot,
    UpdatedRilletResource,
)

API = "https://api.rillet.com"

# Without this header, Rillet answers with its default API version, which
# changes over time.
VERSION_HEADERS = {"X-Rillet-API-Version": "4"}

PAGE_LIMIT = 100

LAG = timedelta(minutes=5)


async def check_credentials(log: Logger, http: HTTPSession) -> None:
    await http.request(log, f"{API}/subsidiaries", headers=VERSION_HEADERS)


async def fetch_resources(
    http: HTTPSession,
    model: type[UpdatedRilletResource],
    interval: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[UpdatedRilletResource | LogCursor, None]:
    assert isinstance(log_cursor, datetime)

    horizon = datetime.now(tz=UTC) - LAG
    if horizon - log_cursor < interval:
        return

    request_params: dict[str, str | int] = {
        "updated.gt": _format_datetime(log_cursor),
        "limit": PAGE_LIMIT,
    }

    last_emitted: datetime | None = None
    async for doc in _walk_pages(log, http, model, request_params):
        updated_at = doc.get_cursor()
        # Rillet has no upper-bound filter, so the horizon is applied here. The
        # lower bound is rechecked because we can't assume `updated.gt` excludes
        # a record updated at exactly the cursor.
        if not (log_cursor < updated_at <= horizon):
            continue

        yield doc
        if last_emitted is None or updated_at > last_emitted:
            last_emitted = updated_at

    if last_emitted is not None:
        yield last_emitted


async def backfill_resources(
    http: HTTPSession,
    model: type[UpdatedRilletResource],
    start_date: datetime,
    log: Logger,
    page_cursor: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[UpdatedRilletResource | PageCursor, None]:
    assert isinstance(cutoff, datetime)

    async for item in _backfill_page(log, http, model, start_date, page_cursor):
        if isinstance(item, UpdatedRilletResource) and item.get_cursor() >= cutoff:
            continue
        yield item


async def fetch_bank_transactions(
    http: HTTPSession,
    interval: timedelta,
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[BankTransaction | LogCursor, None]:
    assert isinstance(log_cursor, datetime)

    horizon = datetime.now(tz=UTC) - LAG
    if horizon - log_cursor < interval:
        return

    request_params: dict[str, str | int] = {
        "updated.gt": _format_datetime(log_cursor),
        "limit": PAGE_LIMIT,
    }

    has_read = False
    async for doc in _walk_pages(log, http, BankTransaction, request_params):
        yield doc
        has_read = True

    # Bank transactions don't include their update time, so the cursor comes
    # from the connector's clock instead of a record. The next poll re-reads
    # everything updated after the horizon.
    if has_read:
        yield horizon


async def backfill_bank_transactions(
    http: HTTPSession,
    start_date: datetime,
    log: Logger,
    page_cursor: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[BankTransaction | PageCursor, None]:
    # This can't skip transactions updated after the cutoff, so the
    # incremental task emits those too.
    async for item in _backfill_page(
        log, http, BankTransaction, start_date, page_cursor
    ):
        yield item


async def snapshot_resources(
    http: HTTPSession,
    model: type[RilletSnapshot],
    log: Logger,
) -> AsyncGenerator[RilletSnapshot, None]:
    if not model.is_paged:
        _, body = await http.request_stream(
            log, f"{API}{model.path}", headers=VERSION_HEADERS
        )
        async for doc in IncrementalJsonProcessor(
            body(), f"{model.list_key}.item", model
        ):
            yield doc
        return

    async for doc in _walk_pages(log, http, model, {"limit": PAGE_LIMIT}):
        yield doc


@dataclass(frozen=True)
class _PageEnd:
    next_cursor: str | None
    received_at: datetime


async def _fetch_page[T: RilletDocument](
    log: Logger,
    http: HTTPSession,
    model: type[T],
    request_params: dict[str, str | int],
) -> AsyncGenerator[T | _PageEnd, None]:
    _, body = await http.request_stream(
        log, f"{API}{model.path}", params=request_params, headers=VERSION_HEADERS
    )
    received_at = datetime.now(tz=UTC)

    processor = IncrementalJsonProcessor(
        body(),
        f"{model.list_key}.item",
        model,
        remainder_cls=PagedListRemainder,
    )
    async for doc in processor:
        yield doc

    yield _PageEnd(processor.get_remainder().pagination.next_cursor, received_at)


async def _walk_pages[T: RilletDocument](
    log: Logger,
    http: HTTPSession,
    model: type[T],
    request_params: dict[str, str | int],
) -> AsyncGenerator[T, None]:
    page_request_params = dict(request_params)
    while True:
        next_cursor: str | None = None
        async for item in _fetch_page(log, http, model, page_request_params):
            if isinstance(item, _PageEnd):
                next_cursor = item.next_cursor
            else:
                yield item

        if next_cursor is None:
            return
        page_request_params["cursor"] = next_cursor


async def _backfill_page[T: RilletResource](
    log: Logger,
    http: HTTPSession,
    model: type[T],
    start_date: datetime,
    page_cursor: PageCursor,
) -> AsyncGenerator[T | PageCursor, None]:
    request_params: dict[str, str | int] = {
        "updated.gt": _format_datetime(start_date),
        "limit": PAGE_LIMIT,
    }

    if page_cursor is not None:
        assert isinstance(page_cursor, dict)
        position = BackfillPosition.from_cursor_dict(page_cursor)
        now = datetime.now(tz=UTC)

        if position.is_expired(now):
            log.info(
                "saved page cursor has expired, restarting backfill from the first page",
                {
                    "stream": model.name,
                    "received_at": position.received_at,
                    "age": position.age(now),
                },
            )
        else:
            request_params["cursor"] = position.cursor

    page_end: _PageEnd | None = None
    async for item in _fetch_page(log, http, model, request_params):
        if isinstance(item, _PageEnd):
            page_end = item
        else:
            yield item

    assert page_end is not None
    if page_end.next_cursor is not None:
        yield BackfillPosition(
            cursor=page_end.next_cursor, received_at=page_end.received_at
        ).to_cursor_dict()


def _format_datetime(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
