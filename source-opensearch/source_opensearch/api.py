import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import timedelta
from logging import Logger
from typing import Any
from urllib.parse import quote

from estuary_cdk.flow import ValidationError
from estuary_cdk.http import HTTPError, HTTPSession

from .models import (
    DeletePointInTimeResponse,
    Document,
    IndexMetadata,
    IndexResponse,
    PointInTime,
    SearchResponse,
    Shards,
)


REQUEST_TIMEOUT = 420
# Keep the PIT alive longer than REQUEST_TIMEOUT so it survives the wait for the next page.
PIT_KEEP_ALIVE = "10m"
# Missing search contexts return 404: https://docs.opensearch.org/latest/search-plugins/searching-data/point-in-time/
PIT_NOT_FOUND = 404


class SweepFailed(RuntimeError):
    pass


async def _pit_request(log: Logger, http: HTTPSession, url: str, **kwargs: Any) -> bytes:
    try:
        async with asyncio.timeout(REQUEST_TIMEOUT):
            return await http.request(log, url, should_retry=lambda *_: False, **kwargs)
    except TimeoutError as err:
        raise SweepFailed(
            "OpenSearch did not answer within 7 minutes (it may be rejecting requests with HTTP 429)."
        ) from err


async def list_indices(
    log: Logger, http: HTTPSession, url: str
) -> dict[str, IndexMetadata]:
    response = IndexResponse.model_validate_json(
        await http.request(
            log,
            f"{url}/*",
            params={"expand_wildcards": "open"},
        )
    )
    return {
        name: metadata
        for name, metadata in response.root.items()
        if not name.startswith(".") and not metadata.settings.hidden
    }


@asynccontextmanager
async def _point_in_time(
    log: Logger, http: HTTPSession, url: str, index: str
) -> AsyncIterator[str]:
    try:
        pit = PointInTime.model_validate_json(
            await _pit_request(
                log, http,
                f"{url}/{quote(index, safe='')}/_search/point_in_time",
                method="POST",
                params={
                    "keep_alive": PIT_KEEP_ALIVE,
                    "allow_partial_pit_creation": "false",
                },
            )
        )
    except HTTPError as err:
        if 500 <= err.code < 600:
            raise SweepFailed("OpenSearch failed to create a point in time.") from err
        raise
    failed = False
    try:
        _check_shards(pit.shards)
        yield pit.pit_id
    except BaseException:
        failed = True
        raise
    finally:
        try:
            deleted = DeletePointInTimeResponse.model_validate_json(
                await _pit_request(
                    log, http,
                    f"{url}/_search/point_in_time",
                    method="DELETE",
                    json={"pit_id": [pit.pit_id]},
                )
            )
            if not deleted.pits or any(not pit.successful for pit in deleted.pits):
                raise SweepFailed("OpenSearch failed to delete the point in time.")
        except Exception as err:
            if isinstance(err, HTTPError) and err.code == PIT_NOT_FOUND:
                log.debug("Point in time already expired during cleanup.")
            elif failed:
                log.warning("Failed to delete point in time after a failed sweep.", exc_info=True)
            else:
                raise


async def fetch_documents(
    http: HTTPSession,
    url: str,
    index: str,
    cursor_field: str,
    page_size: int,
    log: Logger,
    log_cursor: int | None,
    lookback: timedelta,
) -> AsyncGenerator[Document | int, None]:
    """Yield a complete PIT sweep, followed by the maximum of the saved and observed cursors.

               saved - lookback     saved cursor       maximum in PIT
    ──────────────────┼──────────────────┼───────────────────┼────▶ time (ms)
    range.gte ────────[═══════════════════════════════════════════▶
    emitted ──────────[══════════════════════════════════════]

    With no saved cursor, the sweep includes every document in the PIT.
    """
    maximum = log_cursor
    lookback_ms = lookback // timedelta(milliseconds=1)
    lower_bound = log_cursor - lookback_ms if log_cursor is not None else None
    previous: tuple[int, str] | None = None

    async with _point_in_time(log, http, url, index) as pit_id:
        query: dict[str, Any] = {"match_all": {}}
        if lower_bound is not None:
            query = {"range": {cursor_field: {"gte": lower_bound, "format": "epoch_millis"}}}

        body: dict[str, Any] = {
            "pit": {"id": pit_id, "keep_alive": PIT_KEEP_ALIVE},
            "size": page_size,
            "sort": [{cursor_field: "asc"}, {"_id": "asc"}],
            "query": query,
            "_source": True,
            "docvalue_fields": [{"field": cursor_field, "format": "epoch_millis"}],
        }

        # A range query would hide documents without indexed cursor values.
        missing = await _search(log, http, url, {
            **body,
            "size": 1,
            "query": {"bool": {"must_not": {"exists": {"field": cursor_field}}}},
        })
        if missing.hits.hits:
            hit = missing.hits.hits[0]
            raise ValueError(
                f"Index '{index}' document '{hit.id}' cursor '{cursor_field}' "
                "must be a non-null, single-valued date with doc values."
            )

        routed = await _search(log, http, url, {
            **body, "size": 1, "query": {"exists": {"field": "_routing"}},
        })
        if routed.hits.hits:
            raise ValueError(
                f"Index '{index}' document '{routed.hits.hits[0].id}' has custom routing. "
                "Documents indexed with custom routing are not supported because _id values "
                "may repeat across shards."
            )

        while True:
            response = await _search(log, http, url, body)
            if not response.hits.hits:
                break

            for hit in response.hits.hits:
                if hit.index != index:
                    raise ValueError(f"Expected index '{index}', received '{hit.index}'.")
                cursor = hit.get_cursor(cursor_field)
                if lower_bound is not None and cursor < lower_bound:
                    raise ValueError(f"Index '{index}' returned a document below the look-back window.")
                position = (cursor, hit.id)
                if previous is not None and position <= previous:
                    raise ValueError(f"Index '{index}' search did not advance in cursor and _id order.")
                previous = position
                maximum = cursor if maximum is None else max(maximum, cursor)
                yield Document.model_validate({
                    **hit.source,
                    "_meta": {"id": hit.id, "index": hit.index},
                })

            body = {**body, "search_after": response.hits.hits[-1].sort}

    if maximum is not None:
        yield maximum


async def _search(
    log: Logger, http: HTTPSession, url: str, body: dict[str, Any]
) -> SearchResponse:
    try:
        response = SearchResponse.model_validate_json(
            await _pit_request(
                log, http,
                f"{url}/_search",
                method="POST",
                json=body,
            )
        )
    except HTTPError as err:
        if err.body:
            try:
                error = json.loads(err.body)
            except (json.JSONDecodeError, UnicodeDecodeError):
                pass
            else:
                _check_sort_error(error)
        if err.code == PIT_NOT_FOUND or 500 <= err.code < 600:
            raise SweepFailed("OpenSearch PIT search failed; a fresh PIT is required.") from err
        raise

    if response.timed_out:
        raise SweepFailed("OpenSearch search timed out; the sweep is incomplete.")
    _check_shards(response.shards)
    return response


def _check_shards(shards: Shards) -> None:
    if shards.failed or shards.failures or shards.successful + shards.skipped < shards.total:
        _check_sort_error(shards.failures)
        raise SweepFailed(f"OpenSearch returned an incomplete shard response: {shards.model_dump()}")


def _error_objects(error: Any) -> Iterator[dict[str, Any]]:
    if isinstance(error, dict):
        yield error
        for child in error.values():
            yield from _error_objects(child)
    elif isinstance(error, list):
        for child in error:
            yield from _error_objects(child)


def _check_sort_error(error: Any) -> None:
    disabled = False
    for cause in _error_objects(error):
        reason = cause.get("reason")
        if cause.get("type") == "circuit_breaking_exception":
            if isinstance(reason, str) and "[fielddata]" in reason and "[_id]" in reason:
                raise SweepFailed(
                    "The fielddata circuit breaker tripped while sorting on _id. Sorting by _id "
                    "loads every ID into heap. Raise indices.breaker.fielddata.limit or add heap."
                )
            raise SweepFailed(f"OpenSearch circuit breaker tripped: {reason}")
        if (
            cause.get("type") == "illegal_argument_exception"
            and isinstance(reason, str)
            and "Fielddata access on the _id field is disallowed" in reason
        ):
            disabled = True
    if disabled:
        raise ValidationError([
            "OpenSearch cannot sort on _id. This connector requires "
            "indices.id_field_data.enabled=true. Sorting on _id is deprecated and "
            "consumes heap. Ask your cluster administrator to review this setting."
        ])
