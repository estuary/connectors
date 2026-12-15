import asyncio
import json
from collections.abc import AsyncGenerator, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import parsedate_to_datetime
from logging import Logger
from typing import Any
from urllib.parse import SplitResult, urlsplit

import aiohttp
from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.capture.document import BaseDocument
from estuary_cdk.http import HTTPError, HTTPMixin, HTTPSession
from estuary_cdk.incremental_json_processor import IncrementalJsonProcessor
from ijson import JSONError
from pydantic import ValidationError
from yarl import URL

from .models import (
    INCREMENTAL_STREAMS,
    ListResponse,
    MailPiece,
    UploadsResponse,
    has_unsafe_url_parts,
)

# Mail windows stop this far short of now; mail created in that gap is read by
# the next poll (docs: lob.md "Mail pieces").
LAG = timedelta(seconds=61)
# Lob's largest list page (`limit` accepts 1 to 100, docs.lob.com).
PAGE_SIZE = 100


# A poll recomputes the previous poll's upper bound from its cursor (that
# poll's raw now), so the backfill cutoff and every upper bound use this.
def window_end(at: datetime) -> datetime:
    return at.replace(microsecond=0) - LAG


def retry_delay(headers: Mapping[str, str]) -> float:
    """Seconds to wait after a 429: Retry-After (seconds or an HTTP date), else
    Lob's ratelimit-reset (UTC epoch seconds), else 1. Never negative."""
    now = datetime.now(tz=UTC)
    retry_after = headers.get("Retry-After")
    if retry_after is not None:
        try:
            return max(0.0, float(retry_after))
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(retry_after)
                if retry_at.tzinfo is None:
                    retry_at = retry_at.replace(tzinfo=UTC)
                return max(0.0, (retry_at - now).total_seconds())
            except TypeError, ValueError, OverflowError:
                pass
    try:
        return max(0.0, float(headers["ratelimit-reset"]) - now.timestamp())
    except KeyError, ValueError:
        return 1.0


class LobHTTPMixin(HTTPMixin):
    """Replaces the CDK's request step for Lob.

    - A 429 waits for Lob's retry time (`retry_delay`), then resends the same URL.
    - Redirects are refused, so no request leaves the origin next_url is held to.
    - Lob uses plain Basic auth, so the CDK's custom auth header option is dropped.
    """

    async def _establish_connection_and_get_response(
        self,
        log: Logger,
        url: str,
        method: str,
        params: dict[str, Any] | None,
        json: dict[str, Any] | None,
        form: dict[str, Any] | None,
        with_token: bool,
        headers: dict[str, Any],
        timeout: aiohttp.ClientTimeout | None,
    ) -> aiohttp.ClientResponse:
        if with_token and self.token_source is not None:
            token_type, token = await self.token_source.fetch_token(log, self)
            headers = {**headers, "Authorization": f"{token_type} {token}"}
        optional_kwargs: dict[str, Any] = (
            {"timeout": timeout} if timeout is not None else {}
        )

        while True:
            response = await self.inner.request(
                method=method,
                # Continuation URLs contain opaque, signed query parameters.
                url=URL(url, encoded=True),
                params=params,
                json=json,
                data=form,
                headers=headers,
                allow_redirects=False,
                **optional_kwargs,
            )
            if response.status == 429:
                delay = retry_delay(response.headers)
                await response.release()
                log.info("Lob rate limit reached", extra={"retry_after": delay})
                await asyncio.sleep(delay)
                continue
            if 300 <= response.status < 400:
                await response.release()
                raise HTTPError("Unexpected redirect from Lob API", response.status)
            return response


def _effective_port(url: SplitResult) -> int | None:
    if url.port is not None:
        return url.port
    return {"https": 443, "http": 80}.get(url.scheme)


def _restore_upload_numbers(value: Any) -> Any:
    # ijson parses fractional numbers as Decimal, which the CDK writes as strings.
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        for key, item in value.items():
            value[key] = _restore_upload_numbers(item)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            value[index] = _restore_upload_numbers(item)
    return value


class LobClient:
    def __init__(self, http: HTTPSession, base_url: str):
        self.http = http
        self.base_url = base_url

    def _validate_url(self, url: str) -> None:
        # Every request carries the API key, so a next_url from a response must
        # stay on the configured origin and under the base path.
        base = urlsplit(self.base_url)
        target = urlsplit(url)
        if (
            (target.scheme, target.hostname, _effective_port(target))
            != (base.scheme, base.hostname, _effective_port(base))
            or has_unsafe_url_parts(url, target)
            or not target.path.startswith(base.path.rstrip("/") + "/")
        ):
            raise ValueError(
                "Lob next_url must stay on the configured API origin and base path"
            )

    def _list_url(self, name: str) -> str:
        path = MailPiece.PATH.format(name=name) if name in INCREMENTAL_STREAMS else name
        return f"{self.base_url}/{path}"

    async def probe(self, log: Logger, name: str) -> None:
        if name == "uploads":
            async for _ in self.uploads(log):
                pass
            return
        response = ListResponse[BaseDocument].model_validate_json(
            await self.http.request(log, self._list_url(name), params={"limit": 1})
        )
        if response.next_url is not None:
            self._validate_url(response.next_url)

    async def uploads(self, log: Logger) -> AsyncGenerator[BaseDocument, None]:
        # The one resource that returns a bare array, not a paginated list object.
        _, body = await self.http.request_stream(log, f"{self.base_url}/uploads")
        processor = IncrementalJsonProcessor(
            body(), "item", BaseDocument, remainder_cls=UploadsResponse
        )
        try:
            async for document in processor:
                _restore_upload_numbers(document.model_extra)
                yield document
        except JSONError, ValidationError:
            # Parser and individual item errors can contain recipient data.
            raise ValueError(
                "Invalid JSON or record in Lob uploads response."
            ) from None
        processor.get_remainder()

    async def pages[Document: BaseDocument](
        self,
        log: Logger,
        name: str,
        model: type[Document],
        request_params: dict[str, Any] | None = None,
    ) -> AsyncGenerator[Document, None]:
        url = self._list_url(name)
        params: dict[str, Any] | None = {"limit": PAGE_SIZE, **(request_params or {})}
        seen_urls: set[str] = set()

        while True:
            self._validate_url(url)
            # A next_url seen before would loop forever, so fail instead.
            if url in seen_urls:
                raise RuntimeError("Repeated Lob next_url")
            seen_urls.add(url)
            response = ListResponse[model].model_validate_json(
                await self.http.request(log, url, params=params)
            )
            for document in response.data:
                yield document
            next_url = response.next_url
            if next_url is None:
                return
            url = next_url
            # Follow next_url verbatim; adding params would change its query.
            params = None


async def _mail_window(
    client: LobClient, name: str, log: Logger, lower: datetime, upper: datetime
) -> AsyncGenerator[MailPiece, None]:
    # A start_date at or past the window end leaves nothing to read.
    if lower >= upper:
        return
    request_params = {
        MailPiece.CURSOR_PARAM: json.dumps(
            {"gte": lower.isoformat(), "lt": upper.isoformat()}
        ),
        MailPiece.SORT_PARAM: json.dumps({MailPiece.CURSOR_PARAM: "asc"}),
    }
    async for document in client.pages(log, name, MailPiece, request_params):
        yield document


async def fetch_mail(
    client: LobClient,
    name: str,
    start_date: datetime,
    lookback_days: int,
    interval: timedelta,
    log: Logger,
    cursor: LogCursor,
) -> AsyncGenerator[MailPiece | LogCursor, None]:
    """Re-read recent mail, checkpointing only a fully drained window.

                   lower                 upper = now - LAG
    ─────────────────┼─────────────────────┼────▶ time
    date_created.gte [═════════════════════╪════▶
    date_created.lt ═╪═════════════════════)
    window ──────────[═════════════════════)
                     └─ max(start_date,
                            previous upper - lookback_days)

    Creation-time lookback intentionally misses later changes to older mail.
    The cursor records poll time, while query bounds retain the settling lag.
    """
    assert isinstance(cursor, datetime)
    now = datetime.now(tz=UTC)
    upper = window_end(now)
    # Skip a poll that comes before the interval, since each poll re-reads the
    # whole lookback. The 1 s floor keeps the cursor and upper bound advancing.
    if now - cursor < max(interval, timedelta(seconds=1)):
        return
    previous_upper = window_end(cursor)
    lower = max(start_date, previous_upper - timedelta(days=lookback_days))
    async for document in _mail_window(client, name, log, lower, upper):
        yield document
    yield now


async def backfill_mail(
    client: LobClient,
    name: str,
    start_date: datetime,
    log: Logger,
    resume_created: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[MailPiece | PageCursor, None]:
    """Read history before the fixed cutoff without persisting page tokens.

                   lower                  cutoff
    ─────────────────┼─────────────────────┼────▶ time
    date_created.gte [═════════════════════╪════▶
    date_created.lt ═╪═════════════════════)
    window ──────────[═════════════════════)
                     │                     └─ belongs to subsequent polls
                     └─ later of resume_created and start_date

    A cursor T commits dates strictly before T; timestamp ties replay on resume.
    A completed or empty window returns without a trailing cursor.
    """
    assert isinstance(cutoff, datetime)
    assert resume_created is None or isinstance(resume_created, str)
    lower = start_date
    if resume_created is not None:
        lower = max(start_date, datetime.fromisoformat(resume_created))
    previous_created = lower
    documents_since_cursor = 0
    async for document in _mail_window(client, name, log, lower, cutoff):
        created = document.get_cursor()
        # Checkpoint only where the timestamp changes, so a resume (gte) re-reads
        # every tie at that time, and at most once per PAGE_SIZE documents.
        if created > previous_created and documents_since_cursor >= PAGE_SIZE:
            yield created.isoformat()
            documents_since_cursor = 0
        yield document
        previous_created = created
        documents_since_cursor += 1


async def snapshot_resources(
    client: LobClient, name: str, log: Logger
) -> AsyncGenerator[BaseDocument, None]:
    if name == "uploads":
        async for document in client.uploads(log):
            yield document
        return
    async for document in client.pages(log, name, BaseDocument):
        yield document
