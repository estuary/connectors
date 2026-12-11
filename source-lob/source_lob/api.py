import asyncio
import json
from collections.abc import AsyncGenerator, Mapping
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from logging import Logger
from typing import Any
from urllib.parse import unquote, urlsplit

import aiohttp
from estuary_cdk.capture.common import LogCursor, PageCursor
from estuary_cdk.capture.document import BaseDocument
from estuary_cdk.http import HTTPError, HTTPMixin, HTTPSession
from yarl import URL

from .models import ListResponse, MailPiece, UploadsResponse

LAG = timedelta(seconds=61)
PAGE_SIZE = 100


def retry_delay(headers: Mapping[str, str]) -> float:
    now = datetime.now(tz=UTC)
    retry_after = headers.get("Retry-After")
    if retry_after is not None:
        try:
            return max(0.0, float(retry_after))
        except ValueError:
            try:
                return max(
                    0.0, (parsedate_to_datetime(retry_after) - now).total_seconds()
                )
            except TypeError, ValueError, OverflowError:
                pass
    try:
        return max(0.0, float(headers["ratelimit-reset"]) - now.timestamp())
    except KeyError, ValueError:
        return 1.0


class LobHTTPMixin(HTTPMixin):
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


class LobClient:
    def __init__(self, http: HTTPSession, base_url: str):
        self.http = http
        self.base_url = base_url

    def _validate_url(self, url: str) -> None:
        base = urlsplit(self.base_url)
        target = urlsplit(url)
        if (
            (target.scheme, target.hostname, target.port)
            != (base.scheme, base.hostname, base.port)
            or target.username is not None
            or target.password is not None
            or target.fragment
            or not target.path.startswith(base.path.rstrip("/") + "/")
            or unquote(target.path) != target.path
            or any(part in (".", "..") for part in target.path.split("/"))
            or "\\" in url
            or any(char.isspace() for char in url)
        ):
            raise ValueError(
                "Lob next_url must stay on the configured API origin and base path"
            )

    async def probe(self, log: Logger, name: str) -> None:
        if name == "uploads":
            await self.uploads(log)
            return
        response = ListResponse[BaseDocument].model_validate_json(
            await self.http.request(log, f"{self.base_url}/{name}", params={"limit": 1})
        )
        if response.next_url is not None:
            self._validate_url(response.next_url)

    async def uploads(self, log: Logger) -> list[BaseDocument]:
        return UploadsResponse.model_validate_json(
            await self.http.request(log, f"{self.base_url}/uploads")
        ).root

    async def pages[Document: BaseDocument](
        self,
        log: Logger,
        name: str,
        model: type[Document],
        request_params: dict[str, Any] | None = None,
    ) -> AsyncGenerator[Document, None]:
        url = f"{self.base_url}/{name}"
        params: dict[str, Any] | None = {"limit": PAGE_SIZE, **(request_params or {})}
        seen_urls: set[str] = set()

        while True:
            self._validate_url(url)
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
            params = None


async def _mail_window(
    client: LobClient, name: str, log: Logger, lower: datetime, upper: datetime
) -> AsyncGenerator[MailPiece, None]:
    if lower >= upper:
        return
    request_params = {
        "date_created": json.dumps({"gte": lower.isoformat(), "lt": upper.isoformat()}),
        "sort_by": json.dumps({"date_created": "asc"}),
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
    upper = now.replace(microsecond=0) - LAG
    if now - cursor < max(interval, timedelta(seconds=1)):
        return
    previous_upper = cursor.replace(microsecond=0) - LAG
    lower = max(start_date, previous_upper - timedelta(days=lookback_days))
    async for document in _mail_window(client, name, log, lower, upper):
        yield document
    yield now


async def backfill_mail(
    client: LobClient,
    name: str,
    start_date: datetime,
    log: Logger,
    page: PageCursor,
    cutoff: LogCursor,
) -> AsyncGenerator[MailPiece | PageCursor, None]:
    """Read history before the fixed cutoff without persisting page tokens.

                   lower                  cutoff
    ─────────────────┼─────────────────────┼────▶ time
    date_created.gte [═════════════════════╪════▶
    date_created.lt ═╪═════════════════════)
    window ──────────[═════════════════════)
                     │                     └─ belongs to subsequent polls
                     └─ page or start_date

    A cursor T commits dates strictly before T; timestamp ties replay on resume.
    A completed or empty window returns without a trailing cursor.
    """
    assert isinstance(cutoff, datetime)
    assert page is None or isinstance(page, str)
    lower = start_date if page is None else datetime.fromisoformat(page)
    previous_created = lower
    documents_since_cursor = 0
    async for document in _mail_window(client, name, log, lower, cutoff):
        created = datetime.fromisoformat(document.date_created)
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
        for document in await client.uploads(log):
            yield document
        return
    async for document in client.pages(log, name, BaseDocument):
        yield document
