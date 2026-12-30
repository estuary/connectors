from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.http import HTTPMixin

from ..models import AssetRecord
from .client import request

# The largest `maxReturn` Adobe documents for the Asset API's list endpoints.
ASSET_MAX_PAGE_SIZE = 200


async def _list_assets(
    log: Logger,
    http: HTTPMixin,
    base_url: str,
    model: type[AssetRecord],
    extra_request_params: dict[str, str | int],
) -> AsyncGenerator[AssetRecord, None]:
    """Yields the records of `model`'s list endpoint that match
    `extra_request_params`, up to the first page that has no records.

    Pages are read by offset, so a record can be repeated or skipped if the
    list changes during the read.
    """
    url = f"{base_url}{model.PATH}"
    offset = 0

    while True:
        params: dict[str, str | int] = {
            "maxReturn": ASSET_MAX_PAGE_SIZE,
            "offset": offset,
            **extra_request_params,
        }
        response = await request(log, http, model, url, params=params)
        # Asset responses have no total or next-page field, and Adobe doesn't
        # document that a short page is the last one.
        if not response.result:
            return

        for asset in response.result:
            yield asset

        offset += len(response.result)


async def fetch_assets(
    http: HTTPMixin,
    base_url: str,
    model: type[AssetRecord],
    log: Logger,
    log_cursor: LogCursor,
) -> AsyncGenerator[AssetRecord | LogCursor, None]:
    """Yields the assets updated after `log_cursor` and no later than the
    last second that has fully passed, then the latest `updatedAt` among them.

    Yields nothing when no asset was updated in that range.
    """
    assert isinstance(log_cursor, datetime)

    horizon = datetime.now(tz=UTC).replace(microsecond=0) - timedelta(seconds=1)

    # `latestUpdatedAt` isn't sent. With it, an asset updated during the read
    # would leave the filtered list and move every record after it up by one,
    # so the next page would skip a record.
    extra_request_params: dict[str, str | int] = {
        "earliestUpdatedAt": log_cursor.astimezone(UTC).isoformat(timespec="seconds"),
    }

    latest_updated_at = log_cursor
    async for asset in _list_assets(log, http, base_url, model, extra_request_params):
        updated_at = asset.updatedAt
        # Adobe doesn't document whether `earliestUpdatedAt` includes its own
        # value, so we can't assume the asset the cursor came from is left out.
        if updated_at <= log_cursor or updated_at > horizon:
            continue

        yield asset
        if updated_at > latest_updated_at:
            latest_updated_at = updated_at

    if latest_updated_at > log_cursor:
        yield latest_updated_at


async def backfill_assets(
    http: HTTPMixin,
    base_url: str,
    model: type[AssetRecord],
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[AssetRecord | PageCursor, None]:
    """Yields every asset last updated before `cutoff`.

    The whole list is read in one invocation and no page cursor is yielded,
    so a restart reads the list again from the start.
    """
    assert page is None
    assert isinstance(cutoff, datetime)

    async for asset in _list_assets(log, http, base_url, model, {}):
        if asset.updatedAt < cutoff:
            yield asset
