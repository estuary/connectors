import base64
import json
import re
from dataclasses import dataclass
from enum import Enum
from logging import Logger
from typing import AsyncGenerator, Any

from estuary_cdk.http import Headers, ShouldRetryProtocol
from pydantic import TypeAdapter

from .models import (
    FacebookCursor,
    FacebookPaginatedResponse,
    FacebookRequestParams,
    FacebookResource,
    FacebookSingleResponse,
)
from .permissions import PermissionManager
from .graph_api_client import FacebookAPIError, GraphAPIClient
from .fields import DELIVERY_INFO_FIELDS


MAX_500_ERROR_RETRY_ATTEMPTS = 15
MIN_PAGE_SIZE = 1

# Permission error codes defined by Facebook API
PERMISSION_ERROR_CODES = {100, 200, 10}


class FacebookPermissionErrorType(Enum):
    BUSINESS_MANAGEMENT = "business_management"
    FUNDING_SOURCE = "funding_source"
    PROMOTABLE_OBJECTS = "promotable_objects"
    UNSUPPORTED_REQUEST = "unsupported_request"


@dataclass(frozen=True)
class ErrorPattern:
    error_type: FacebookPermissionErrorType
    field_name: str
    patterns: tuple[re.Pattern, ...]

    def matches(self, message: str) -> bool:
        return any(pattern.search(message.lower()) for pattern in self.patterns)


ERROR_PATTERNS = (
    ErrorPattern(
        error_type=FacebookPermissionErrorType.BUSINESS_MANAGEMENT,
        field_name="owner",
        patterns=(
            re.compile(r"business_management permission.*manage.*object"),
            re.compile(r"\bowner\b.*permission"),
            re.compile(r"requires business_management permission"),
        ),
    ),
    ErrorPattern(
        error_type=FacebookPermissionErrorType.FUNDING_SOURCE,
        field_name="funding_source_details",
        patterns=(
            re.compile(r"funding_source_details.*permission"),
            re.compile(r"unsupported request.*method type.*get"),
        ),
    ),
    ErrorPattern(
        error_type=FacebookPermissionErrorType.PROMOTABLE_OBJECTS,
        field_name="ad_account_promotable_objects",
        patterns=(
            re.compile(r"promotable object.*permission"),
            re.compile(r"does not have.*permission.*promotable object"),
        ),
    ),
)


FacebookResourceType = (
    FacebookSingleResponse[FacebookResource]
    | FacebookPaginatedResponse[FacebookResource]
)
FacebookTypeAdapter = TypeAdapter[FacebookResourceType]


def is_permission_error(error: FacebookAPIError) -> bool:
    if error.error.code in PERMISSION_ERROR_CODES:
        return True

    return any(pattern.matches(error.error.message) for pattern in ERROR_PATTERNS)


# Although Facebook already has a Python client SDK, it is not asynchronous. We could use asyncio.to_thread to
# run the synchronous methods in a thread, but we've seen that approach lead to performance issues in high-load scenarios.
# So we've implemented a minimal async client with only the functionality we need.
class EdgeClient:
    """
    Reads an ad account and its edges for the snapshot and listing streams.
    An edge is a list of objects under a Graph API node, such as
    `/act_{id}/campaigns`.
    """

    def __init__(
        self,
        graph_api: GraphAPIClient,
    ):
        self.graph_api = graph_api
        self.permission_manager = PermissionManager(graph_api)

    def _make_should_retry(
        self,
        log: Logger,
        params: dict[str, Any] | None = None,
    ) -> ShouldRetryProtocol:
        """
        Returns a callback that matches ShouldRetryProtocol and can:
        - Retry on 500 errors up to MAX_500_ERROR_RETRY_ATTEMPTS
        - Reduce page size when the error message indicates too much data was requested
        """

        def _should_retry(
            status: int,
            headers: Headers,
            body: bytes,
            attempt: int,
        ) -> bool:
            if attempt >= MAX_500_ERROR_RETRY_ATTEMPTS:
                return False

            if params is None or "limit" not in params:
                # No params to adjust, just retry
                return True

            current_limit = params.get("limit")
            if not current_limit:
                # No limit to adjust, just retry
                return True

            msg = ""
            try:
                payload = json.loads(body.decode("utf-8"))
                msg = (
                    payload.get("error", {}).get("message")
                    or payload.get("message")
                    or ""
                ).lower()
            except Exception:
                msg = body.decode("utf-8", errors="ignore")

            should_reduce = current_limit > MIN_PAGE_SIZE and (
                "reduce" in msg
                or "too much data" in msg
                or "retry" in msg
                or "unknown error" in msg
            )

            if should_reduce:
                new_limit = max(MIN_PAGE_SIZE, current_limit // 2)
                log.warning(
                    f"Reducing page size from {current_limit} to {new_limit} due to server error message: {msg}"
                )
                params["limit"] = new_limit

            return True

        return _should_retry

    async def _fetch_resource_data(
        self,
        log: Logger,
        resource_model: type[FacebookResource],
        adapter: FacebookTypeAdapter,
        url: str,
        params: FacebookRequestParams,
        include_deleted: bool,
    ) -> FacebookResourceType:
        if include_deleted and resource_model.enable_deleted_filter:
            if hasattr(resource_model, "entity_prefix"):
                filter = {
                    "field": f"{resource_model.entity_prefix}.delivery_info",
                    "operator": "IN",
                    "value": DELIVERY_INFO_FIELDS,
                }
                if params.filtering:
                    params.filtering.append(filter)
                else:
                    params.filtering = [filter]
            else:
                log.debug(
                    f"Resource {resource_model.__name__} does not have entity_prefix, skipping delivery_info filter"
                )

        request_params = params.model_dump(exclude_none=True)
        response = adapter.validate_json(
            await self.graph_api.request(
                log,
                url,
                params=request_params,
                should_retry=self._make_should_retry(log, request_params),
            )
        )

        if response.error:
            raise FacebookAPIError(response.error)

        return response

    def _build_adapter(
        self,
        resource_model: type[FacebookResource],
    ) -> FacebookTypeAdapter:
        return TypeAdapter(
            FacebookSingleResponse[resource_model]
            | FacebookPaginatedResponse[resource_model]
        )

    def _build_url(
        self,
        log: Logger,
        resource_model: type[FacebookResource],
        account_id: str | None = None,
    ) -> str:
        url = f"{self.graph_api.base_url}/{resource_model.endpoint}"
        if account_id:
            url = f"{self.graph_api.base_url}/act_{account_id}/{resource_model.endpoint}"

        log.debug(f"Built URL for {resource_model.name}: {url}")

        return url

    async def _prepare_fetch_request(
        self,
        log: Logger,
        resource_model: type[FacebookResource],
        params: FacebookRequestParams,
        account_id: str | None = None,
    ) -> tuple[str, FacebookTypeAdapter, FacebookRequestParams]:
        url = self._build_url(log, resource_model, account_id)
        adapter = self._build_adapter(resource_model)
        request_params = params.model_copy()

        if account_id:
            filtered_fields = await self.permission_manager.get_filtered_fields(
                log, resource_model, account_id
            )
            if filtered_fields != params.fields:
                log.info(
                    f"Using permission-filtered fields for {resource_model.name}: {len(filtered_fields)} fields"
                )
                request_params.fields = filtered_fields

        return url, adapter, request_params

    async def _fetch_with_error_handling(
        self,
        log: Logger,
        resource_model: type[FacebookResource],
        adapter: FacebookTypeAdapter,
        url: str,
        request_params: FacebookRequestParams,
        include_deleted: bool,
        account_id: str | None = None,
    ) -> FacebookResourceType:
        try:
            return await self._fetch_resource_data(
                log, resource_model, adapter, url, request_params, include_deleted
            )
        except FacebookAPIError as e:
            if is_permission_error(e) and account_id:
                return await self._handle_permission_error(
                    log,
                    e,
                    resource_model,
                    adapter,
                    url,
                    request_params,
                    include_deleted,
                )
            else:
                raise

    async def fetch_all(
        self,
        log: Logger,
        resource_model: type[FacebookResource],
        params: FacebookRequestParams,
        include_deleted: bool,
        account_id: str | None = None,
    ) -> AsyncGenerator[FacebookResource, None]:
        url, adapter, request_params = await self._prepare_fetch_request(
            log, resource_model, params, account_id
        )

        while True:
            response: FacebookResourceType = await self._fetch_with_error_handling(
                log,
                resource_model,
                adapter,
                url,
                request_params,
                include_deleted,
                account_id,
            )

            if isinstance(response, FacebookSingleResponse):
                if response.resource is not None:
                    log.debug(
                        f"Yielding single resource from response.resource: {response.resource}"
                    )
                    yield response.resource
                break

            log.debug(
                f"Got {len(response.data)} items in paginated response, next_cursor: {response.next_cursor}"
            )
            for item in response.data:
                yield item

            if not response.next_cursor:
                log.debug("No next_cursor found, ending pagination")
                break

            log.debug(f"Setting after_cursor to: {response.next_cursor}")
            request_params.after_cursor = response.next_cursor

    async def fetch_page(
        self,
        log: Logger,
        resource_model: type[FacebookResource],
        params: FacebookRequestParams,
        include_deleted: bool,
        account_id: str | None = None,
    ) -> AsyncGenerator[FacebookResource | FacebookCursor, None]:
        url, adapter, request_params = await self._prepare_fetch_request(
            log, resource_model, params, account_id
        )

        response: FacebookResourceType = await self._fetch_with_error_handling(
            log, resource_model, adapter, url, request_params, include_deleted, account_id
        )

        match response:
            case FacebookPaginatedResponse():
                for item in response.data:
                    yield item

                yield FacebookCursor(cursor=response.next_cursor)
            case FacebookSingleResponse():
                if response.resource is not None:
                    yield response.resource
            case _:
                try:
                    raw_json = json.dumps(response, default=str)
                except Exception:
                    raw_json = repr(response)

                log.error(
                    "Unknown Facebook API response type detected",
                    extra={"type": str(type(response)), "content": raw_json},
                )
                raise ValueError(
                    f"Unexpected response type: {type(response)}; content: {raw_json}"
                )

    async def fetch_thumbnail_data_url(self, log: Logger, url: str) -> str | None:
        try:
            # Thumbnails come from image URLs, not the Graph API, so they
            # skip the Graph API client's rate-limit handling.
            headers, body = await self.graph_api.http.request_stream(
                log,
                url,
                should_retry=self._make_should_retry(log),
            )
            content_type = headers.get("Content-Type")
            if not content_type:
                raise KeyError("Content-Type header not found in response")

            response_bytes = b""
            async for chunk in body():
                response_bytes += chunk

            data = base64.b64encode(response_bytes)
            return f"data:{content_type};base64,{data.decode('ascii')}"
        except Exception as exc:
            log.warning(
                f"Got {str(exc)} while requesting thumbnail image from {url}"
            )

        return None

    @staticmethod
    def _identify_problematic_field(error_message: str) -> str | None:
        for pattern in ERROR_PATTERNS:
            if pattern.matches(error_message):
                return pattern.field_name
        return None

    async def _handle_permission_error(
        self,
        log: Logger,
        error: FacebookAPIError,
        resource_model: type[FacebookResource],
        adapter: TypeAdapter,
        url: str,
        request_params: FacebookRequestParams,
        include_deleted: bool,
    ):
        field_to_remove = self._identify_problematic_field(error.error.message)

        if field_to_remove is None:
            log.warning(
                f"Could not identify problematic field from error message: {error.error.message}"
            )
            raise error

        if field_to_remove not in request_params.fields:
            log.debug(
                f"Identified problematic field '{field_to_remove}' but it's not in current request fields"
            )
            raise error

        # Field identified and present in request - remove it and retry
        log.warning(
            f"Removing field '{field_to_remove}' due to permission error: {error.error.message}"
        )

        updated_fields = [f for f in request_params.fields if f != field_to_remove]
        request_params.fields = updated_fields

        return await self._fetch_resource_data(
            log, resource_model, adapter, url, request_params, include_deleted
        )
