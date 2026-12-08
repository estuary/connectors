import asyncio
from collections.abc import AsyncGenerator
from logging import Logger
from urllib.parse import quote

from estuary_cdk.flow import ValidationError
from estuary_cdk.http import HTTPError, HTTPSession
from pydantic import ValidationError as PydanticValidationError

from .models import (
    ErrorResponse,
    PageInfo,
    Product,
    ProductsPage,
    Quote,
    QuoteListItem,
    QuotesPage,
    User,
    UsersResponse,
    Version,
    VersionsResponse,
)

QUOTES_PATH = "/api/v2/quotes"
USERS_PATH = "/api/v1/users"
VERSIONS_PATH = "/api/v1/versions"

QUOTES_PAGE_SIZE = 50
PRODUCTS_PAGE_SIZE = 1000
# DealHub rejects offsets above this, so at most 10,050 quotes can be listed.
MAX_QUOTES_OFFSET = 10_000
DETAILS_CONCURRENCY = 5

# Quote parts requested from the details endpoint. `info` (creation, sent and
# won dates) and `all` are left out: DealHub answered both with a 400 and
# errorCode 10 for every quote we tested.
QUOTE_FEATURES = ["summary", "line_items", "approvals", "answers", "deal_room_info"]
DETAILS_UNAVAILABLE_ERROR_CODE = 10


async def validate_credentials(log: Logger, http: HTTPSession, base_url: str) -> None:
    try:
        await http.request(
            log, base_url + QUOTES_PATH, params={"limit": 1, "offset": 0}
        )
    except HTTPError as err:
        if err.code == 403:
            raise ValidationError(
                [
                    "Invalid DealHub API token. Ask a DealHub CPQ administrator to generate a new one."
                ]
            ) from err
        raise


async def snapshot_quotes(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[Quote, None]:
    """List every quote, then fetch each one's details.

    The list is walked without `feature`: one quote whose details DealHub
    refuses makes a whole featured page fail. Quotes created or deleted during
    the offset walk can shift later pages; the next snapshot corrects that.
    """
    unavailable = 0
    offset = 0
    while True:
        page = QuotesPage.model_validate_json(
            await http.request(
                log,
                base_url + QUOTES_PATH,
                params={"limit": QUOTES_PAGE_SIZE, "offset": offset},
            )
        )

        for start in range(0, len(page.quotes), DETAILS_CONCURRENCY):
            batch = page.quotes[start : start + DETAILS_CONCURRENCY]
            quotes = await asyncio.gather(
                *(_fetch_quote_details(log, http, base_url, item) for item in batch)
            )
            for doc in quotes:
                unavailable += not doc.details_available
                yield doc

        offset = _next_offset(page.info, offset)
        if offset is None:
            break
        if offset > MAX_QUOTES_OFFSET:
            # Stopping here would commit a partial snapshot, and the CDK would
            # then delete every quote it didn't see.
            raise RuntimeError(
                "DealHub can list at most 10,050 quotes, and this account has more. "
                "The quotes snapshot can't be completed."
            )

    if unavailable:
        log.warning(
            "DealHub refused the details request for some quotes; they were captured with list fields only.",
            {"quotes_without_details": unavailable},
        )


async def snapshot_users(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[User, None]:
    response = UsersResponse.model_validate_json(
        await http.request(log, base_url + USERS_PATH)
    )
    for user in response.users:
        yield user


async def snapshot_versions(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[Version, None]:
    for version in await _fetch_versions(log, http, base_url):
        yield version


async def snapshot_products(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[Product, None]:
    """Products of the ACTIVE price-book versions, each tagged with its version."""
    for version in await _fetch_versions(log, http, base_url):
        if version.status != "ACTIVE":
            continue

        url = f"{base_url}/api/v1/version/{quote(str(version.version_id), safe='')}/products"
        offset = 0
        while True:
            page = ProductsPage.model_validate_json(
                await http.request(
                    log, url, params={"offset": offset, "limit": PRODUCTS_PAGE_SIZE}
                )
            )
            for product in page.products:
                product.version_id = version.version_id
                yield product

            offset = _next_offset(page.info, offset)
            if offset is None:
                break


async def _fetch_versions(
    log: Logger, http: HTTPSession, base_url: str
) -> list[Version]:
    response = VersionsResponse.model_validate_json(
        await http.request(log, base_url + VERSIONS_PATH)
    )
    return response.versions


async def _fetch_quote_details(
    log: Logger, http: HTTPSession, base_url: str, item: QuoteListItem
) -> Quote:
    url = f"{base_url}/api/v2/quote/{quote(item.dealhub_quote_id, safe='')}"
    try:
        # A list value is sent as a repeated `feature` parameter.
        body = await http.request(log, url, params={"feature": QUOTE_FEATURES})
    except HTTPError as err:
        if _is_details_unavailable(err):
            return Quote.model_validate(
                {**item.model_dump(), "details_available": False}
            )
        raise

    details = QuoteListItem.model_validate_json(body)
    return Quote.model_validate(
        {**item.model_dump(), **details.model_dump(), "details_available": True}
    )


def _next_offset(info: PageInfo, offset: int) -> int | None:
    """The next page's offset, or None after the last page."""
    if not info.more_results_matching_the_request:
        return None
    return offset + info.limit


def _is_details_unavailable(err: HTTPError) -> bool:
    if err.code != 400 or not err.body:
        return False
    try:
        error = ErrorResponse.model_validate_json(err.body)
    except PydanticValidationError:
        return False
    return error.errorCode == DETAILS_UNAVAILABLE_ERROR_CODE
