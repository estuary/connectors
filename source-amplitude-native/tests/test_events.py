import gzip
import json
import logging
import zipfile
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta, timezone
from typing import IO, cast

import aiohttp
import pytest
from estuary_cdk.http import HTTPError, HTTPSession, ShouldRetryProtocol
from pydantic import JsonValue
from source_amplitude_native import api
from source_amplitude_native.api import (
    EXPORT_DELAY,
    HOUR,
    ExportRateLimiter,
    backfill_events,
    fetch_events,
)
from source_amplitude_native.models import Event

BASE_URL = "https://amplitude.com"
LOG = logging.getLogger()

# Every test but the export delay one runs at this time, when the newest hour
# Amplitude can export starts at 09:00.
NOW = datetime(2026, 12, 29, 12, 30, tzinfo=UTC)

# Small enough that a zip of a few events is served in several chunks.
CHUNK_SIZE = 64


def event(uuid: str) -> dict[str, JsonValue]:
    return {
        "uuid": uuid,
        "event_type": "purchase",
        "event_properties": {"price": 1.5},
        "location_lat": 37.7749295,
    }


def gzip_file(
    events: list[dict[str, JsonValue]], has_final_newline: bool = True
) -> bytes:
    """One file of an export: gzip-compressed, with one JSON event per line."""
    lines: list[str] = []
    for doc in events:
        lines.append(json.dumps(doc))
    text = "\n".join(lines)
    if has_final_newline:
        text += "\n"
    return gzip.compress(text.encode())


class ZipOutput:
    """Collects what zipfile writes. It can't seek, so zipfile writes each
    file's size after the file instead of going back to fill it in."""

    def __init__(self) -> None:
        self.data = bytearray()

    def write(self, data: bytes) -> int:
        self.data += data
        return len(data)

    def flush(self) -> None:
        pass


def export_zip(files: list[bytes]) -> bytes:
    """A zip laid out like Amplitude's: each of `files` is stored without
    further compression, and its size comes after it."""
    output = ZipOutput()
    with zipfile.ZipFile(
        cast(IO[bytes], output), "w", compression=zipfile.ZIP_STORED
    ) as archive:
        for index, data in enumerate(files):
            archive.writestr(f"123456/123456_2026-12-29_9#{index}.json.gz", data)
    return bytes(output.data)


def export_request(first_hour: str, last_hour: str) -> tuple[str, dict[str, str]]:
    return (f"{BASE_URL}/api/2/export", {"start": first_hour, "end": last_hour})


class StubSession:
    """Stand-in for HTTPSession that answers a request for a range of hours
    with that range's zip, CHUNK_SIZE bytes at a time, or with a 404 when it
    has none. `zips` is keyed by the request's `start` and `end`. It records
    each request."""

    def __init__(self, zips: dict[tuple[str, str], bytes]):
        self.zips = zips
        self.requests: list[tuple[str, dict[str, str]]] = []

    async def request_stream(
        self,
        log: logging.Logger,
        url: str,
        method: str = "GET",
        params: dict[str, str] | None = None,
        should_retry: ShouldRetryProtocol | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> tuple[dict[str, str], Callable[[], AsyncGenerator[bytes, None]]]:
        assert params is not None
        self.requests.append((url, params))
        body = self.zips.get((params["start"], params["end"]))
        if body is None:
            raise HTTPError("No export files exist for the requested range.", 404)

        async def gen() -> AsyncGenerator[bytes, None]:
            for start in range(0, len(body), CHUNK_SIZE):
                yield body[start : start + CHUNK_SIZE]

        return {}, gen


def as_session(stub: StubSession) -> HTTPSession:
    # The fetch functions only call `request_stream`, so the stub implements
    # nothing else of HTTPSession and has to be cast.
    return cast(HTTPSession, stub)


async def read_all[T](items: AsyncGenerator[T, None]) -> list[T]:
    collected: list[T] = []
    async for item in items:
        collected.append(item)
    return collected


def split[T](items: list[Event | T]) -> tuple[list[dict[str, JsonValue]], list[T]]:
    """Return the events as the JSON the CDK emits for them, and the cursors."""
    docs: list[dict[str, JsonValue]] = []
    cursors: list[T] = []
    for item in items:
        if isinstance(item, Event):
            # In JSON mode a number that was parsed into a Decimal comes out
            # as a string, which doesn't equal the float it was sent as.
            docs.append(item.model_dump(mode="json", by_alias=True, exclude_unset=True))
        else:
            cursors.append(item)
    return docs, cursors


@pytest.fixture(autouse=True)
def clock_without_request_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(api, "utc_now", lambda: NOW)
    monkeypatch.setattr(api, "MIN_EXPORT_REQUEST_INTERVAL", timedelta(0))


@pytest.mark.asyncio
async def test_reads_every_file_of_a_window() -> None:
    first = [event("a1"), event("a2"), event("a3")]
    second = [event("b1"), event("b2")]
    third = [event("c1")]
    stub = StubSession(
        {
            ("20261229T09", "20261229T09"): export_zip(
                [
                    gzip_file(first),
                    # The last event of this file must not be dropped or run
                    # into the next file's first one.
                    gzip_file(second, has_final_newline=False),
                    gzip_file(third),
                ]
            )
        }
    )
    cursor = datetime(2026, 12, 29, 9, tzinfo=UTC)

    items = await read_all(
        fetch_events(as_session(stub), BASE_URL, ExportRateLimiter(), HOUR, LOG, cursor)
    )

    docs, cursors = split(items)
    assert docs == first + second + third
    assert cursors == [cursor + HOUR]
    assert items[-1] == cursor + HOUR
    assert stub.requests == [export_request("20261229T09", "20261229T09")]


def test_event_timestamps_are_emitted_as_rfc_3339() -> None:
    doc = Event.model_validate_json(
        b'{"uuid": "a1", "server_upload_time": "2026-12-29 21:45:13.678000"}'
    )

    assert doc.model_dump(mode="json", by_alias=True, exclude_unset=True) == {
        "uuid": "a1",
        "server_upload_time": "2026-12-29T21:45:13.678000Z",
    }


@pytest.mark.asyncio
async def test_hour_is_requested_once_the_export_delay_has_passed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stub = StubSession({})
    cursor = datetime(2026, 12, 29, 9, tzinfo=UTC)
    ready_at = cursor + HOUR + EXPORT_DELAY

    monkeypatch.setattr(api, "utc_now", lambda: ready_at - timedelta(seconds=1))
    items = await read_all(
        fetch_events(as_session(stub), BASE_URL, ExportRateLimiter(), HOUR, LOG, cursor)
    )
    assert items == []
    assert stub.requests == []

    monkeypatch.setattr(api, "utc_now", lambda: ready_at)
    await read_all(
        fetch_events(as_session(stub), BASE_URL, ExportRateLimiter(), HOUR, LOG, cursor)
    )
    assert stub.requests == [export_request("20261229T09", "20261229T09")]


@pytest.mark.asyncio
async def test_window_is_window_size_long_until_it_reaches_the_newest_exportable_hour() -> (
    None
):
    stub = StubSession({})
    http = as_session(stub)
    window_size = timedelta(hours=6)
    midnight = datetime(2026, 12, 29, 0, tzinfo=UTC)

    items = await read_all(
        fetch_events(http, BASE_URL, ExportRateLimiter(), window_size, LOG, midnight)
    )
    six_am = datetime(2026, 12, 29, 6, tzinfo=UTC)
    assert items == [six_am]

    # At NOW, 09:00 is the newest hour Amplitude can export.
    items = await read_all(
        fetch_events(http, BASE_URL, ExportRateLimiter(), window_size, LOG, six_am)
    )
    assert items == [datetime(2026, 12, 29, 10, tzinfo=UTC)]

    assert stub.requests == [
        export_request("20261229T00", "20261229T05"),
        export_request("20261229T06", "20261229T09"),
    ]


@pytest.mark.asyncio
async def test_backfill_reads_windows_from_the_cutoff_back_to_start_date() -> None:
    newest = [event("c1")]
    oldest = [event("a1")]
    # The window in between, 01:00 to 03:00, has no export files.
    stub = StubSession(
        {
            ("20261220T03", "20261220T04"): export_zip([gzip_file(newest)]),
            ("20261220T00", "20261220T00"): export_zip([gzip_file(oldest)]),
        }
    )
    http = as_session(stub)
    rate_limiter = ExportRateLimiter()
    window_size = timedelta(hours=2)
    # 00:15 UTC.
    start_date = datetime(
        2026, 12, 20, 5, 45, tzinfo=timezone(timedelta(hours=5, minutes=30))
    )
    cutoff = datetime(2026, 12, 20, 5, tzinfo=UTC)
    one_am = 1797728400
    three_am = 1797735600

    items = await read_all(
        backfill_events(
            http, BASE_URL, rate_limiter, start_date, window_size, LOG, None, cutoff
        )
    )
    docs, pages = split(items)
    assert docs == newest
    assert pages == [three_am]
    assert items[-1] == three_am

    items = await read_all(
        backfill_events(
            http, BASE_URL, rate_limiter, start_date, window_size, LOG, three_am, cutoff
        )
    )
    assert items == [one_am]

    items = await read_all(
        backfill_events(
            http, BASE_URL, rate_limiter, start_date, window_size, LOG, one_am, cutoff
        )
    )
    docs, pages = split(items)
    assert docs == oldest
    assert pages == []

    assert stub.requests == [
        export_request("20261220T03", "20261220T04"),
        export_request("20261220T01", "20261220T02"),
        export_request("20261220T00", "20261220T00"),
    ]
