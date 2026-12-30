from collections.abc import AsyncGenerator
from logging import Logger

from estuary_cdk.http import HTTPMixin

from ..models import ActivityType
from .client import request


async def list_activity_types(
    log: Logger,
    http: HTTPMixin,
    base_url: str,
) -> list[ActivityType]:
    """Returns every activity type Marketo lists. Fails if a response has no
    `result` or if the whole list is empty. Discovery builds the activity
    bindings from this list, so an empty one would remove every activity
    binding from a capture."""
    url = f"{base_url}{ActivityType.PATH}"
    activity_types: list[ActivityType] = []
    page_count = 0
    params: dict[str, str | int] | None = None

    while True:
        response = await request(log, http, ActivityType, url, params=params)
        if response.result is None:
            raise RuntimeError(
                f"Marketo's activity type list had no result.\nURL: {url}"
            )
        activity_types.extend(response.result)
        page_count += 1

        if not response.moreResult:
            break
        if response.nextPageToken is None:
            raise RuntimeError(
                f"Marketo's activity type list said there are more results but gave no page token.\nURL: {url}"
            )
        params = {"nextPageToken": response.nextPageToken}

    if not activity_types:
        raise RuntimeError(f"Marketo listed no activity types.\nURL: {url}")

    log.info(
        "read activity types",
        {"activity_types": len(activity_types), "pages": page_count},
    )
    return activity_types


async def snapshot_activity_types(
    http: HTTPMixin,
    base_url: str,
    log: Logger,
) -> AsyncGenerator[ActivityType, None]:
    for activity_type in await list_activity_types(log, http, base_url):
        yield activity_type
