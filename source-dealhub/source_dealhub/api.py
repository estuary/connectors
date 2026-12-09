import asyncio
from collections.abc import AsyncGenerator
from logging import Logger
from urllib.parse import quote

from estuary_cdk.flow import ValidationError
from estuary_cdk.http import HTTPError, HTTPSession
from pydantic import ValidationError as PydanticValidationError

from .models import (
    ErrorResponse,
    LineItem,
    PageInfo,
    Product,
    ProductsPage,
    Quote,
    QuoteDetails,
    QuoteLineItemsResponse,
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
# errorCode 10 for every quote we tested. Line items have their own stream.
QUOTE_FEATURES = ["summary", "approvals", "answers", "deal_room_info"]
LINE_ITEMS_FEATURE = "line_items"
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
    """Every quote, each with its details where DealHub returns them."""
    total = unavailable = 0
    async for batch in _quote_batches(http, base_url, log):
        quotes = await asyncio.gather(
            *(_fetch_quote_details(log, http, base_url, item) for item in batch)
        )
        for doc in quotes:
            total += 1
            unavailable += not doc.details_available
            yield doc

    _fail_if_all_refused(total, unavailable, "details")
    if unavailable:
        log.warning(
            "DealHub refused the details request for some quotes; they were captured with list fields only.",
            {"quotes_without_details": unavailable},
        )


async def snapshot_line_items(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[LineItem, None]:
    """One document per product line on every quote, tagged with its quote."""
    total = unavailable = 0
    async for batch in _quote_batches(http, base_url, log):
        per_quote = await asyncio.gather(
            *(_fetch_line_items(log, http, base_url, item) for item in batch)
        )
        for line_items in per_quote:
            total += 1
            if line_items is None:
                unavailable += 1
                continue
            for line_item in line_items:
                yield line_item

    _fail_if_all_refused(total, unavailable, "line items")
    if unavailable:
        log.warning(
            "DealHub refused the line items request for some quotes; their line items are missing.",
            {"quotes_without_line_items": unavailable},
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


async def _quote_batches(
    http: HTTPSession, base_url: str, log: Logger
) -> AsyncGenerator[list[QuoteListItem], None]:
    """Every quote, in batches of DETAILS_CONCURRENCY for per-quote reads.

    The whole list is read before any details, so the offset walk is short
    and the 10,050-quote cap fails before thousands of detail requests. A
    quote created or deleted during the walk shifts later pages: a quote seen
    twice is kept once, and one skipped is picked up by the next snapshot.
    The list is read without `feature`: one quote whose details DealHub
    refuses makes a whole featured page fail.
    """
    quotes: dict[str, QuoteListItem] = {}
    offset = 0
    while True:
        page = QuotesPage.model_validate_json(
            await http.request(
                log,
                base_url + QUOTES_PATH,
                params={"limit": QUOTES_PAGE_SIZE, "offset": offset},
            )
        )
        for item in page.quotes:
            quotes.setdefault(item.dealhub_quote_id, item)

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

    items = list(quotes.values())
    for start in range(0, len(items), DETAILS_CONCURRENCY):
        yield items[start : start + DETAILS_CONCURRENCY]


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

    details = QuoteDetails.model_validate_json(body)
    return Quote.model_validate(
        {**item.model_dump(), **details.model_dump(), "details_available": True}
    )


async def _fetch_line_items(
    log: Logger, http: HTTPSession, base_url: str, item: QuoteListItem
) -> list[LineItem] | None:
    """The quote's line items, or None when DealHub refuses its details."""
    url = f"{base_url}/api/v2/quote/{quote(item.dealhub_quote_id, safe='')}"
    try:
        body = await http.request(log, url, params={"feature": LINE_ITEMS_FEATURE})
    except HTTPError as err:
        if _is_details_unavailable(err):
            return None
        raise

    line_items = QuoteLineItemsResponse.model_validate_json(body).line_items
    for line_item in line_items:
        line_item.dealhub_quote_id = item.dealhub_quote_id
    return line_items


def _next_offset(info: PageInfo, offset: int) -> int | None:
    """The next page's offset, or None after the last page."""
    if not info.more_results_matching_the_request:
        return None
    return offset + info.limit


def _fail_if_all_refused(total: int, unavailable: int, what: str) -> None:
    """Refusals for every quote point at the token or plan, not at single
    quotes. Committing that snapshot would replace every stored row, so fail
    before the CDK commits it."""
    if total and unavailable == total:
        raise RuntimeError(
            f"DealHub refused the {what} request for all {total} quotes. "
            "Check the API token's permissions with a DealHub CPQ administrator."
        )


def _is_details_unavailable(err: HTTPError) -> bool:
    if err.code != 400 or not err.body:
        return False
    try:
        error = ErrorResponse.model_validate_json(err.body)
    except PydanticValidationError:
        return False
    return error.errorCode == DETAILS_UNAVAILABLE_ERROR_CODE
