"""Temporary logs for the first local run against a real account.

NOT FOR MERGE. To remove: delete this module and `tests/conftest.py`, then
delete every line marked `DEBUG-RUN` in `api.py`.

Nothing here logs a record value, a field name or the account's address. It
logs list names (`contracts`, `invoices/deleted`), the request parameters the
connector itself computed, timings, sizes, and counts. Counts of 1,000 or more
are logged as a range.

Every event's message starts with TAG, so the events can be pulled out of the
run's log by that word.
"""

import platform
import re
import resource
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from logging import Logger
from typing import Any

from .server_time import SERVER_TIME_FORMAT, format_server_time, to_server_time

TAG = "maxio-debug"

# The audit below sends requests the connector doesn't need: five counts per
# incremental poll. The tests turn them off.
EXTRA_REQUESTS = True

SLOW_REQUEST_SECONDS = 10.0
TOTALS_EVERY_SECONDS = 60.0

# Response headers whose values say something about limits. Other headers are
# logged by name only.
_LIMIT_HEADER = re.compile(r"rate|limit|retry|throttl|quota|remaining|reset", re.IGNORECASE)

_SAFE_PARAMS = ("page", "page_size", "sort")

CountFn = Callable[[dict[str, str | int]], Awaitable[int]]


def emit(log: Logger, event: str, **fields: Any) -> None:
    log.info(f"{TAG} {event}", fields)


def list_name(url: str) -> str:
    """`contracts` or `invoices/deleted`: the list's path, without the account."""
    return url.split("/api/v1.0/", 1)[-1].strip("/") or "?"


def bucket(count: int) -> int | str:
    if count < 1000:
        return count
    low = 10 ** (len(str(count)) - 1)
    return f"{low:,}-{low * 10 - 1:,}"


def seconds(delta: timedelta) -> float:
    return round(delta.total_seconds(), 3)


def max_rss_mb() -> int:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss / (1024 * 1024 if platform.system() == "Darwin" else 1024))


class _Totals:
    def __init__(self) -> None:
        self.requests = 0
        self.failures = 0
        self.records = 0
        self.bytes = 0
        self.seconds = 0.0
        self.slowest = 0.0
        self.longest_wait = 0.0
        self.in_flight = 0
        self.most_in_flight = 0
        self.by_list: dict[str, int] = {}
        self.headers_logged: set[str] = set()
        self.last_emitted = time.monotonic()


TOTALS = _Totals()


def requests_sent(url: str) -> int:
    return TOTALS.by_list.get(list_name(url), 0)


class RequestTrace:
    """One request, from waiting for a slot to the parsed page."""

    def __init__(self, url: str, params: Mapping[str, str | int]):
        self.name = list_name(url)
        self.params = {
            key: value
            for key, value in params.items()
            if key in _SAFE_PARAMS or key.endswith(("__gte", "__lte"))
        }
        self.bounds = {
            key[-3:]: str(value) for key, value in params.items() if key.endswith(("__gte", "__lte"))
        }
        self.queued = time.monotonic()
        self.started = self.queued
        self.headers_at: float | None = None
        self.bytes = 0

    def got_slot(self) -> None:
        self.started = time.monotonic()
        TOTALS.in_flight += 1
        TOTALS.most_in_flight = max(TOTALS.most_in_flight, TOTALS.in_flight)

    def got_headers(self, log: Logger, headers: Mapping[str, str]) -> None:
        self.headers_at = time.monotonic()
        if self.name in TOTALS.headers_logged:
            return
        TOTALS.headers_logged.add(self.name)

        skew: float | None = None
        try:
            skew = round((parsedate_to_datetime(headers["Date"]) - datetime.now(tz=UTC)).total_seconds(), 1)
        except Exception:
            pass
        emit(
            log,
            "first response headers",
            list=self.name,
            names=sorted({name.lower() for name in headers}),
            limit_headers={k: v for k, v in headers.items() if _LIMIT_HEADER.search(k)},
            server_date_minus_local_seconds=skew,
        )

    async def counting(self, body: AsyncGenerator[bytes, None]) -> AsyncGenerator[bytes, None]:
        async for chunk in body:
            self.bytes += len(chunk)
            yield chunk

    def done(self, log: Logger, records: list[Any], count: int, has_next: bool, model: Any) -> None:
        now = time.monotonic()
        total = now - self.started
        wait = self.started - self.queued
        TOTALS.in_flight -= 1
        TOTALS.requests += 1
        TOTALS.records += len(records)
        TOTALS.bytes += self.bytes
        TOTALS.seconds += total
        TOTALS.slowest = max(TOTALS.slowest, total)
        TOTALS.longest_wait = max(TOTALS.longest_wait, wait)
        TOTALS.by_list[self.name] = TOTALS.by_list.get(self.name, 0) + 1

        emit(
            log,
            "request",
            list=self.name,
            params=self.params,
            waited_for_slot_ms=round(wait * 1000),
            headers_ms=round(((self.headers_at or now) - self.started) * 1000),
            total_ms=round(total * 1000),
            bytes=self.bytes,
            records=len(records),
            count=bucket(count),
            has_next=has_next,
            in_flight=TOTALS.in_flight + 1,
            **_page_checks(records, model, self.bounds),
        )
        if total >= SLOW_REQUEST_SECONDS:
            emit(log, "slow request", list=self.name, params=self.params, total_ms=round(total * 1000))
        _maybe_emit_totals(log)

    def failed(self, log: Logger, err: BaseException) -> None:
        TOTALS.in_flight -= 1
        TOTALS.failures += 1
        emit(
            log,
            "request failed",
            list=self.name,
            params=self.params,
            error=type(err).__name__,
            # The status only: an error's message can quote the response.
            status=getattr(err, "code", None),
            after_ms=round((time.monotonic() - self.started) * 1000),
            bytes=self.bytes,
        )


def _maybe_emit_totals(log: Logger) -> None:
    now = time.monotonic()
    if now - TOTALS.last_emitted < TOTALS_EVERY_SECONDS:
        return
    TOTALS.last_emitted = now
    emit(
        log,
        "totals",
        requests=TOTALS.requests,
        failures=TOTALS.failures,
        records=bucket(TOTALS.records),
        megabytes=round(TOTALS.bytes / 1e6, 1),
        mean_ms=round(TOTALS.seconds / max(TOTALS.requests, 1) * 1000),
        slowest_ms=round(TOTALS.slowest * 1000),
        longest_wait_for_slot_ms=round(TOTALS.longest_wait * 1000),
        most_in_flight=TOTALS.most_in_flight,
        requests_by_list=dict(sorted(TOTALS.by_list.items())),
        max_rss_mb=max_rss_mb(),
    )


def _changed_at(record: Any, model: Any) -> Any:
    value = record
    for part in str(model.CHANGED_AT).split("__"):
        if isinstance(value, dict):
            value = value.get(part)
        else:
            value = getattr(value, part, None)
        if value is None:
            return None
    return value


def _page_checks(records: list[Any], model: Any, bounds: dict[str, str]) -> dict[str, Any]:
    """Whether a page's change timestamps are what the connector assumes:
    present, in the expected format, and inside the requested range."""
    if not records or not hasattr(model, "CHANGED_AT"):
        return {}

    stamps = [_changed_at(record, model) for record in records]
    present = [s for s in stamps if isinstance(s, str)]
    unparseable = 0
    for stamp in present:
        try:
            _ = datetime.strptime(stamp, SERVER_TIME_FORMAT)  # noqa: DTZ007
        except ValueError:
            unparseable += 1

    checks: dict[str, Any] = {
        "without_timestamp": len(stamps) - len(present),
        "unparseable_timestamps": unparseable,
        "distinct_timestamps": len(set(present)),
        "repeated_ids": len(records) - len({record.id for record in records}),
    }
    if present == sorted(present) and len(set(present)) > 1:
        checks["order"] = "ascending"
    elif present == sorted(present, reverse=True) and len(set(present)) > 1:
        checks["order"] = "descending"
    elif len(set(present)) <= 1:
        checks["order"] = "one timestamp"
    else:
        checks["order"] = "unsorted"

    if bounds:
        # Compared as strings, which is how one format of timestamp sorts.
        checks["outside_requested_range"] = sum(
            1
            for stamp in present
            if ("gte" in bounds and stamp < bounds["gte"]) or ("lte" in bounds and stamp > bounds["lte"])
        )
    return checks


# The late-arrival audit counts fixed stretches of the server's clock, so that
# counts of one stretch by different polls, and different processes, can be
# compared in the log: nothing has to be remembered between polls.
AUDIT_BUCKET = timedelta(minutes=5)
AUDIT_BUCKETS = 4


async def audit_poll(
    log: Logger,
    url: str,
    model: Any,
    count: CountFn,
    horizon: datetime,
) -> None:
    """Before a poll reads: how many records each of the newest stretches at
    or before the horizon holds, and how many are already readable ahead of it.

    A stretch is first counted just before the poll that finishes reading it,
    and again by the polls after. A count of one stretch (same `list` and
    `bucket_end`) that goes UP from one event to a later one is a change that
    became readable after the connector had passed it: a missed record. A
    count that goes down is records changed again since.

    Blind spot: the part of a stretch that the poll before read is first
    counted one poll late, so a change arriving in that gap isn't seen.
    """
    if not EXTRA_REQUESTS:
        return
    field = model.CHANGED_AT
    name = list_name(url)

    reading = to_server_time(horizon)
    minutes = AUDIT_BUCKET.seconds // 60
    newest_end = reading.replace(
        minute=reading.minute - reading.minute % minutes, second=0, microsecond=0
    )
    for age in range(AUDIT_BUCKETS):
        end = newest_end - age * AUDIT_BUCKET
        start = end - AUDIT_BUCKET + timedelta(microseconds=1)
        held = await count(
            {
                f"{field}__gte": format_server_time(start),
                f"{field}__lte": format_server_time(end),
                "page_size": 1,
            }
        )
        emit(
            log,
            "bucket counted",
            list=name,
            bucket_end=format_server_time(end),
            records=held,
            # 0: counted for the first time, before it is read.
            buckets_behind_horizon=age,
        )

    ahead = await count(
        {
            f"{field}__gte": format_server_time(reading + timedelta(microseconds=1)),
            "page_size": 1,
        }
    )
    # Readable already, inside the lag: the next poll's records.
    emit(log, "records ahead of the horizon", list=name, readable_inside_the_lag=ahead)
