"""
Memory diagnostics for a production capture that runs out of memory. This
module only exists on a branch that won't be merged. A background task logs
memory numbers at a fixed interval, so the task's logs show what grows before
the container is killed.

The log lines carry only numbers, type names, and `file:line` locations. They
never carry row values or account IDs.
"""

import asyncio
import ctypes
import functools
import gc
import os
import random
import re
import sys
import tempfile
import time
import tracemalloc
from asyncio import sslproto
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Sized
from contextvars import ContextVar
from dataclasses import dataclass, field
from enum import StrEnum
from logging import Logger
from typing import Any

from aiohttp.streams import StreamReader
from estuary_cdk.capture import Task


INTERVAL_SECONDS: float = 120
TRACEMALLOC_DELAY_SECONDS: float = 600

# tracemalloc roughly doubles the memory of everything allocated after it
# starts, so it only starts with headroom to spare and stops before the
# container's limit.
TRACEMALLOC_START_MAX_FRACTION: float = 0.6
TRACEMALLOC_STOP_FRACTION: float = 0.8
TRACEMALLOC_CHECK_SECONDS: float = 2

# Sites are sampled more often than the other lines are logged because
# tracemalloc's own memory can push the process past the stop fraction within a
# few minutes.
TRACEMALLOC_SITES_SECONDS: float = 30

# Two frames name the connector's or the CDK's line when it calls straight into
# a library, such as pydantic parsing a response. Every frame adds to the cost
# of each traced allocation, so this stays as low as that allows.
TRACEMALLOC_FRAMES: int = 2

LAG_PROBE_SECONDS: float = 1
TOP_TYPES: int = 20
TOP_GROWING_TYPES: int = 10
TOP_TYPES_BY_SIZE: int = 15
TOP_SITES: int = 15
TOP_GROWING_SITES: int = 10
OBJECT_SAMPLE_SIZE: int = 20_000
ROW_SAMPLE_SIZE: int = 20

# A string, bytes object, or number counts toward an object's size only if its
# reference count shows nothing else holds it. Strings that many rows share,
# such as the dict keys pydantic caches, would otherwise count once per row.
OWNED_MAX_REFCOUNT: int = 3

# The connector's memory limit, used when the cgroup's limit can't be read.
DEFAULT_MEMORY_LIMIT: int = 1024 * 1024 * 1024

CGROUP_DIR: str = "/sys/fs/cgroup"
MIB: int = 1024 * 1024
NOT_TRACED_SITE: str = "<not traced>"


@dataclass(eq=False)
class CallRecord:
    """One `fetch_insights` call's work in progress."""

    queued_jobs: Sized
    results: asyncio.Queue[Any]
    running: int = 0


@dataclass
class InsightsRegistry:
    """What the insights scheduler, job client, and field splitter hold right now."""

    calls: set[CallRecord] = field(default_factory=set[CallRecord])
    download_slots: asyncio.Semaphore | None = None
    download_slots_limit: int = 0
    account_slots: dict[str, asyncio.Semaphore] = field(
        default_factory=dict[str, asyncio.Semaphore]
    )
    account_slots_limit: int = 0
    field_splits: int = 0
    field_split_rows: int = 0

    # Pages that `_fetch_rows` has parsed and is still yielding rows from.
    pages_held: int = 0
    page_bytes_held: int = 0
    page_rows_held: int = 0

    # Results pages parsed since the last interval.
    pages_read: int = 0
    page_bytes_read: int = 0
    page_rows_read: int = 0
    largest_page_bytes: int = 0
    largest_page_bytes_per_row: int = 0


INSIGHTS = InsightsRegistry()

# The rows held by the field split running in the current job task. Each job
# runs in its own asyncio task, so each field split sees only its own count.
_FIELD_SPLIT_ROWS: ContextVar[list[int] | None] = ContextVar(
    "field_split_rows", default=None
)


def tracks_field_split[**P, R](
    fn: Callable[P, Awaitable[R]],
) -> Callable[P, Awaitable[R]]:
    """Counts a field split in and out, along with the rows its parts hold."""

    @functools.wraps(fn)
    async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        held = [0]
        token = _FIELD_SPLIT_ROWS.set(held)
        INSIGHTS.field_splits += 1
        try:
            return await fn(*args, **kwargs)
        finally:
            INSIGHTS.field_splits -= 1
            INSIGHTS.field_split_rows -= held[0]
            _FIELD_SPLIT_ROWS.reset(token)

    return wrapper


def add_field_split_rows(count: int) -> None:
    held = _FIELD_SPLIT_ROWS.get()
    if held is not None:
        held[0] += count
        INSIGHTS.field_split_rows += count


def hold_page(page_bytes: int, rows: int, is_results: bool) -> None:
    """Counts a parsed page in. Only results pages count toward row sizes."""
    INSIGHTS.pages_held += 1
    INSIGHTS.page_bytes_held += page_bytes
    INSIGHTS.page_rows_held += rows
    if is_results and rows:
        INSIGHTS.pages_read += 1
        INSIGHTS.page_bytes_read += page_bytes
        INSIGHTS.page_rows_read += rows
        INSIGHTS.largest_page_bytes = max(INSIGHTS.largest_page_bytes, page_bytes)
        INSIGHTS.largest_page_bytes_per_row = max(
            INSIGHTS.largest_page_bytes_per_row, page_bytes // rows
        )


def release_page(page_bytes: int, rows: int) -> None:
    INSIGHTS.pages_held -= 1
    INSIGHTS.page_bytes_held -= page_bytes
    INSIGHTS.page_rows_held -= rows


class _MallInfo2(ctypes.Structure):
    _fields_ = [
        (name, ctypes.c_size_t)
        for name in (
            "arena",
            "ordblks",
            "smblks",
            "hblks",
            "hblkhd",
            "usmblks",
            "fsmblks",
            "uordblks",
            "fordblks",
            "keepcost",
        )
    ]


def _load_libc() -> ctypes.CDLL | None:
    try:
        return ctypes.CDLL("libc.so.6")
    except OSError:
        return None


def _load_mallinfo2(libc: ctypes.CDLL | None) -> Callable[[], _MallInfo2] | None:
    if libc is None:
        return None
    try:
        fn = libc.mallinfo2
    except AttributeError:
        return None
    fn.restype = _MallInfo2
    fn.argtypes = []
    return fn


def _load_malloc_trim(libc: ctypes.CDLL | None) -> Callable[[int], int] | None:
    if libc is None:
        return None
    try:
        fn = libc.malloc_trim
    except AttributeError:
        return None
    fn.restype = ctypes.c_int
    fn.argtypes = [ctypes.c_size_t]
    return fn


def read_proc_status() -> dict[str, int]:
    """Memory fields from /proc/self/status, in bytes."""
    wanted = {"VmRSS", "VmHWM", "RssAnon", "RssFile"}
    values: dict[str, int] = {}
    with open("/proc/self/status") as f:
        for line in f:
            name, _, rest = line.partition(":")
            if name in wanted:
                values[name] = int(rest.split()[0]) * 1024
    return values


def read_memory_limit() -> int:
    try:
        with open(f"{CGROUP_DIR}/memory.max") as f:
            value = f.read().strip()
    except OSError:
        return DEFAULT_MEMORY_LIMIT
    return DEFAULT_MEMORY_LIMIT if value == "max" else int(value)


def _read_keyed(path: str) -> dict[str, int]:
    values: dict[str, int] = {}
    with open(path) as f:
        for line in f:
            name, _, value = line.partition(" ")
            values[name] = int(value)
    return values


_CGROUP_STAT_FIELDS = ("anon", "file", "file_dirty", "file_writeback", "sock", "kernel", "shmem")


def read_cgroup() -> dict[str, Any]:
    """
    The container's memory as the kernel counts it against the limit. Besides
    the process's heap, it includes page cache, socket buffers, and kernel
    memory.
    """
    try:
        with open(f"{CGROUP_DIR}/memory.current") as f:
            current = int(f.read())
        stat = _read_keyed(f"{CGROUP_DIR}/memory.stat")
        events = _read_keyed(f"{CGROUP_DIR}/memory.events")
    except OSError:
        return {}
    fields: dict[str, Any] = {"cgroup_mib": _mib(current)}
    for name in _CGROUP_STAT_FIELDS:
        fields[f"cgroup_{name}_mib"] = _mib(stat[name]) if name in stat else None
    fields["cgroup_limit_hits"] = events.get("max")
    fields["cgroup_oom_kills"] = events.get("oom_kill")
    return fields


_MALLOCSTATS_LINE = re.compile(r"^(.*?)\s*=\s*([\d,]+)$")


def read_pymalloc() -> dict[str, int]:
    """
    The memory in Python's small-object allocator's arenas, and how much of it
    holds live objects. `sys._debugmallocstats` only writes to the process's
    stderr, so stderr points at a temporary file during the call.
    """
    sys.stderr.flush()
    saved = os.dup(2)
    try:
        with tempfile.TemporaryFile() as out:
            os.dup2(out.fileno(), 2)
            try:
                sys._debugmallocstats()  # pyright: ignore[reportPrivateUsage]
            finally:
                os.dup2(saved, 2)
            out.seek(0)
            text = out.read().decode()
    finally:
        os.close(saved)

    values: dict[str, int] = {}
    for line in text.splitlines():
        match = _MALLOCSTATS_LINE.match(line.strip())
        if match:
            # The first "Total" is the arenas'. A later one is the arena map's.
            values.setdefault(match.group(1), int(match.group(2).replace(",", "")))
    return {"arenas": values["Total"], "in_use": values["# bytes in allocated blocks"]}


def _resolves(t: type) -> bool:
    obj: Any = sys.modules.get(t.__module__)
    for part in t.__qualname__.split("."):
        obj = getattr(obj, part, None)
        if obj is None:
            return False
    return obj is t


def _type_name(t: type) -> str:
    if t.__module__ == "builtins":
        return t.__qualname__
    if "<locals>" in t.__qualname__ or _resolves(t):
        return f"{t.__module__}.{t.__qualname__}"
    # A class its module doesn't define by name was built at runtime. Custom
    # insights models are, and they're named after the user's config.
    base = t.__mro__[1] if len(t.__mro__) > 1 else object
    return f"{t.__module__}.<built at runtime from {base.__qualname__}>"


_OWN_PACKAGES = ("source_facebook_marketing_native/", "estuary_cdk/")


def _short_path(filename: str) -> str:
    for package in _OWN_PACKAGES:
        index = filename.rfind(package)
        if index >= 0:
            return filename[index:]
    index = filename.find("site-packages/")
    if index >= 0:
        return filename[index + len("site-packages/") :]
    index = filename.find("/lib/python3")
    if index >= 0:
        return filename[index + len("/lib/") :]
    return filename


def _site(traceback: tracemalloc.Traceback | None) -> str:
    """
    Names where an object was allocated: the innermost frame in the
    connector's or the CDK's code, then the frame that allocated it if that's
    somewhere else. Frames run from the oldest to the newest.
    """
    if not traceback:
        return NOT_TRACED_SITE
    frames = list(traceback)
    newest = frames[-1]
    allocated = f"{_short_path(newest.filename)}:{newest.lineno}"
    for frame in reversed(frames):
        if any(package in frame.filename for package in _OWN_PACKAGES):
            if frame is newest:
                return allocated
            return f"{_short_path(frame.filename)}:{frame.lineno} -> {allocated}"
    return allocated


def _raised_at(e: BaseException) -> str:
    tb = e.__traceback__
    if tb is None:
        return "unknown"
    while tb.tb_next is not None:
        tb = tb.tb_next
    return f"{_short_path(tb.tb_frame.f_code.co_filename)}:{tb.tb_lineno}"


def _mib(value: float) -> float:
    return round(value / MIB, 1)


def _ms(since: float) -> int:
    return round(1000 * (time.perf_counter() - since))


_LEAF_TYPES = (str, bytes, int, float)


def _owned_size(o: object) -> int:
    """
    An object's own size plus the strings, bytes, and numbers only it
    references. The GC doesn't track those, so `gc.get_objects()` never
    returns them, and they're most of a parsed row's memory.
    """
    size = sys.getsizeof(o)
    for child in gc.get_referents(o):
        if type(child) in _LEAF_TYPES and sys.getrefcount(child) <= OWNED_MAX_REFCOUNT:
            size += sys.getsizeof(child)
    return size


def _row_size(row: dict[str, Any]) -> int:
    """A parsed row's full size, leaving out strings that other rows share."""
    seen: set[int] = set()
    stack: list[Any] = [row]
    total = 0
    while stack:
        o = stack.pop()
        if id(o) in seen:
            continue
        seen.add(id(o))
        t = type(o)
        if t is dict:
            total += sys.getsizeof(o)
            stack.extend(o.keys())
            stack.extend(o.values())
        elif t is list:
            total += sys.getsizeof(o)
            stack.extend(o)
        elif t in _LEAF_TYPES:
            if sys.getrefcount(o) <= OWNED_MAX_REFCOUNT:
                total += sys.getsizeof(o)
        elif o is not None and t is not bool:
            total += sys.getsizeof(o)
    return total


def _find_instances(objects: list[Any], types: Iterable[type]) -> dict[type, list[Any]]:
    found: dict[type, list[Any]] = {t: [] for t in types}
    for o in objects:
        bucket = found.get(type(o))
        if bucket is not None:
            bucket.append(o)
    return found


@dataclass
class _Sample:
    """
    Sizes of a random sample of the GC's objects, and where tracemalloc says
    they were allocated while it's tracing. `scale` turns the sample's totals
    into estimates for every object.
    """

    objects: int
    size: int
    scale: float
    type_counts: Counter[type]
    type_bytes: Counter[type]
    site_counts: Counter[str]
    site_bytes: Counter[str]


def _take_sample(objects: list[Any], with_sites: bool) -> _Sample:
    sample = (
        random.sample(objects, OBJECT_SAMPLE_SIZE)
        if len(objects) > OBJECT_SAMPLE_SIZE
        else objects
    )
    type_counts: Counter[type] = Counter()
    type_bytes: Counter[type] = Counter()
    site_counts: Counter[str] = Counter()
    site_bytes: Counter[str] = Counter()
    for o in sample:
        try:
            size = _owned_size(o)
        except Exception:
            continue
        t = type(o)
        type_counts[t] += 1
        type_bytes[t] += size
        if with_sites:
            site = _site(tracemalloc.get_object_traceback(o))
            site_counts[site] += 1
            site_bytes[site] += size
    return _Sample(
        objects=len(objects),
        size=len(sample),
        scale=len(objects) / max(len(sample), 1),
        type_counts=type_counts,
        type_bytes=type_bytes,
        site_counts=site_counts,
        site_bytes=site_bytes,
    )


class _TracemallocState(StrEnum):
    WAITING = "waiting"
    TRACING = "tracing"
    STOPPED = "stopped"
    SKIPPED = "skipped"


class MemoryDiagnostics:
    def __init__(self, log: Logger, interval: float, tracemalloc_delay: float):
        self._log = log
        self._interval = interval
        self._tracemalloc_delay = tracemalloc_delay
        self._started = time.monotonic()
        self._memory_limit = read_memory_limit()
        libc = _load_libc()
        self._mallinfo2 = _load_mallinfo2(libc)
        self._malloc_trim = _load_malloc_trim(libc)
        self._stopping: asyncio.Event | None = None

        self._previous_cpu = time.process_time()
        self._previous_wall = time.monotonic()
        self._lag_max = 0.0
        self._lag_total = 0.0
        self._lag_samples = 0
        self._last_measure_end = 0.0

        # The latest mean size of a parsed row, kept for intervals in which no
        # rows are queued to measure.
        self._row_bytes: float | None = None

        self._previous_types: Counter[type] | None = None
        self._previous_sites: dict[str, float] | None = None
        self._previous_sites_at = 0.0
        self._next_sites = 0.0
        self._tracemalloc = _TracemallocState.WAITING

    async def run(self, stopping: asyncio.Event) -> None:
        """Logs until it's cancelled, including while the capture stops."""
        self._stopping = stopping
        self._log.info(
            "memory diagnostics: started",
            extra={
                "interval_s": self._interval,
                "tracemalloc_delay_s": self._tracemalloc_delay,
                "memory_limit_mib": _mib(self._memory_limit),
                "mallinfo2_available": self._mallinfo2 is not None,
                "python": sys.version.split()[0],
            },
        )
        probe = asyncio.create_task(self._probe_lag())
        try:
            while True:
                await self._wait_for_next_interval(stopping)
                self._log_interval()
        finally:
            probe.cancel()
            if tracemalloc.is_tracing():
                tracemalloc.stop()

    async def _wait_for_next_interval(self, stopping: asyncio.Event) -> None:
        """
        Waits for the next interval, starting and stopping tracemalloc and
        sampling sites along the way. When the capture starts stopping, it
        returns right away once, so an interval is logged at that moment.
        """
        deadline = time.monotonic() + self._interval
        watch_stopping = not stopping.is_set()
        while True:
            self._guarded("tracemalloc check", self._check_tracemalloc)
            now = time.monotonic()
            # An interval that's due soon samples sites itself.
            if (
                self._tracemalloc is _TracemallocState.TRACING
                and now >= self._next_sites
                and deadline - now > TRACEMALLOC_SITES_SECONDS / 2
            ):
                self._guarded("allocation sites", self._sample_sites)
                now = time.monotonic()
            remaining = deadline - now
            if remaining <= 0:
                return

            step = remaining
            if self._tracemalloc is _TracemallocState.WAITING:
                start_in = self._started + self._tracemalloc_delay - now
                step = min(step, max(start_in, 0.0))
            elif self._tracemalloc is _TracemallocState.TRACING:
                step = min(step, TRACEMALLOC_CHECK_SECONDS)
                if self._next_sites > now:
                    step = min(step, self._next_sites - now)
            step = max(step, 0.01)

            if not watch_stopping:
                await asyncio.sleep(step)
                continue
            try:
                await asyncio.wait_for(stopping.wait(), timeout=step)
                return
            except TimeoutError:
                pass

    async def _probe_lag(self) -> None:
        while True:
            start = time.monotonic()
            await asyncio.sleep(LAG_PROBE_SECONDS)
            # A sleep that spanned this module's own measurements would count
            # their blocking as lag, so it's left out.
            if start < self._last_measure_end:
                continue
            lag = time.monotonic() - start - LAG_PROBE_SECONDS
            self._lag_max = max(self._lag_max, lag)
            self._lag_total += lag
            self._lag_samples += 1

    def _guarded[T](self, what: str, fn: Callable[[], T]) -> T | None:
        # One failed measurement shouldn't stop the others. Only the
        # exception's type and location are logged because its message could
        # hold a value.
        try:
            return fn()
        except Exception as e:
            self._log.warning(
                f"memory diagnostics: {what} failed: {type(e).__name__} at {_raised_at(e)}"
            )
            return None

    def _check_tracemalloc(self) -> None:
        now = time.monotonic()
        if (
            self._tracemalloc is _TracemallocState.WAITING
            and now - self._started >= self._tracemalloc_delay
        ):
            anon = read_proc_status()["RssAnon"]
            fields = {
                "anon_mib": _mib(anon),
                "memory_limit_mib": _mib(self._memory_limit),
            }
            if anon < TRACEMALLOC_START_MAX_FRACTION * self._memory_limit:
                tracemalloc.start(TRACEMALLOC_FRAMES)
                self._tracemalloc = _TracemallocState.TRACING
                self._next_sites = now + TRACEMALLOC_SITES_SECONDS
                self._log.info("memory diagnostics: tracemalloc started", extra=fields)
            else:
                self._tracemalloc = _TracemallocState.SKIPPED
                self._log.info(
                    "memory diagnostics: tracemalloc skipped because memory is already high",
                    extra=fields,
                )

        elif self._tracemalloc is _TracemallocState.TRACING:
            anon = read_proc_status()["RssAnon"]
            if anon >= TRACEMALLOC_STOP_FRACTION * self._memory_limit:
                self._stop_tracemalloc(anon)

    def _stop_tracemalloc(self, anon: int) -> None:
        # The last sample before the stop is the closest to the kill.
        self._guarded("allocation sites", self._sample_sites)

        overhead = tracemalloc.get_tracemalloc_memory()
        started = time.perf_counter()
        tracemalloc.stop()
        stop_ms = _ms(started)
        self._tracemalloc = _TracemallocState.STOPPED
        anon_after_stop = read_proc_status()["RssAnon"]

        # glibc keeps most of tracemalloc's freed tables, which would later
        # read as glibc holding on to memory. Trimming returns them, and how
        # far anon drops also shows what a trim alone would free.
        trim_ms = None
        anon_after_trim = None
        if self._malloc_trim is not None:
            started = time.perf_counter()
            self._malloc_trim(0)
            trim_ms = _ms(started)
            anon_after_trim = read_proc_status()["RssAnon"]
        self._last_measure_end = time.monotonic()

        self._log.info(
            "memory diagnostics: tracemalloc stopped because memory is high",
            extra={
                "elapsed_s": self._elapsed(),
                "anon_mib": _mib(anon),
                "anon_after_stop_mib": _mib(anon_after_stop),
                "anon_after_trim_mib": None if anon_after_trim is None else _mib(anon_after_trim),
                "memory_limit_mib": _mib(self._memory_limit),
                "tracemalloc_overhead_mib": _mib(overhead),
                "stop_ms": stop_ms,
                "trim_ms": trim_ms,
            },
        )

    def _elapsed(self) -> int:
        return round(time.monotonic() - self._started)

    def _log_interval(self) -> None:
        self._guarded("process", self._log_process)
        self._guarded("insights", self._log_insights)
        self._guarded("object types", self._log_objects)
        self._last_measure_end = time.monotonic()

    def _log_process(self) -> None:
        started = time.perf_counter()
        status = read_proc_status()

        now_cpu = time.process_time()
        now_wall = time.monotonic()
        cpu_percent = round(
            100 * (now_cpu - self._previous_cpu) / max(now_wall - self._previous_wall, 1e-9)
        )
        self._previous_cpu, self._previous_wall = now_cpu, now_wall

        lag_max_ms = round(1000 * self._lag_max)
        lag_mean_ms = round(1000 * self._lag_total / self._lag_samples) if self._lag_samples else None
        self._lag_max, self._lag_total, self._lag_samples = 0.0, 0.0, 0

        tracing = self._tracemalloc is _TracemallocState.TRACING
        fields: dict[str, Any] = {
            "elapsed_s": self._elapsed(),
            "capture_stopping": self._stopping is not None and self._stopping.is_set(),
            "rss_mib": _mib(status["VmRSS"]),
            "peak_rss_mib": _mib(status["VmHWM"]),
            "anon_mib": _mib(status["RssAnon"]),
            "file_mib": _mib(status["RssFile"]),
            "allocated_blocks": sys.getallocatedblocks(),
            "cpu_percent": cpu_percent,
            "loop_lag_max_ms": lag_max_ms,
            "loop_lag_mean_ms": lag_mean_ms,
            "asyncio_tasks": len(asyncio.all_tasks()),
            "tracemalloc": self._tracemalloc.value,
            "tracemalloc_overhead_mib": (
                _mib(tracemalloc.get_tracemalloc_memory()) if tracing else None
            ),
        }

        info = self._mallinfo2() if self._mallinfo2 is not None else None
        if info is not None:
            fields.update(
                {
                    "glibc_heap_mib": _mib(info.arena),
                    "glibc_heap_in_use_mib": _mib(info.uordblks),
                    "glibc_heap_free_mib": _mib(info.fordblks),
                    "glibc_mmapped_mib": _mib(info.hblkhd),
                }
            )

        # `sys._debugmallocstats` can't see Python's allocator while
        # tracemalloc wraps it.
        pymalloc = None if tracing else self._guarded("python allocator", read_pymalloc)
        if pymalloc is not None:
            fields["pymalloc_mib"] = _mib(pymalloc["arenas"])
            fields["pymalloc_in_use_mib"] = _mib(pymalloc["in_use"])
            if info is not None:
                # Anon memory that live allocations don't explain: memory both
                # allocators keep after it's freed, plus anything mapped
                # outside them.
                fields["anon_not_live_mib"] = _mib(
                    status["RssAnon"] - pymalloc["in_use"] - info.uordblks - info.hblkhd
                )

        fields.update(self._guarded("cgroup", read_cgroup) or {})
        fields["took_ms"] = _ms(started)
        self._log.info("memory diagnostics: process", extra=fields)

    def _log_insights(self) -> None:
        started = time.perf_counter()
        calls = list(INSIGHTS.calls)

        account_slots_held = 0
        jobs_waiting_for_account_slot = 0
        for semaphore in INSIGHTS.account_slots.values():
            account_slots_held += INSIGHTS.account_slots_limit - semaphore._value
            jobs_waiting_for_account_slot += len(semaphore._waiters or ())

        download_slots = INSIGHTS.download_slots
        download_slots_held = (
            INSIGHTS.download_slots_limit - download_slots._value if download_slots else 0
        )
        jobs_waiting_for_download_slot = (
            len(download_slots._waiters or ()) if download_slots else 0
        )

        queued_rows: list[dict[str, Any]] = []
        jobs_blocked_on_full_queue = 0
        for call in calls:
            queue: Any = call.results
            queued_rows.extend(item for item in queue._queue if isinstance(item, dict))
            jobs_blocked_on_full_queue += len(queue._putters)
        rows_in_results_queues = len(queued_rows)

        sized = random.sample(queued_rows, min(ROW_SAMPLE_SIZE, len(queued_rows)))
        row_sizes = [_row_size(row) for row in sized]
        del sized, queued_rows
        if row_sizes:
            self._row_bytes = sum(row_sizes) / len(row_sizes)

        # A queued row can also still be in its page's list, so this counts
        # some rows twice and is an upper bound.
        held_rows_max = (
            INSIGHTS.page_rows_held + rows_in_results_queues + INSIGHTS.field_split_rows
        )

        self._log.info(
            "memory diagnostics: insights",
            extra={
                "elapsed_s": self._elapsed(),
                "fetch_insights_calls": len(calls),
                "jobs_launched": sum(call.running for call in calls),
                "jobs_queued": sum(len(call.queued_jobs) for call in calls),
                "account_slots_held": account_slots_held,
                "jobs_waiting_for_account_slot": jobs_waiting_for_account_slot,
                "download_slots_held": download_slots_held,
                "jobs_waiting_for_download_slot": jobs_waiting_for_download_slot,
                "rows_in_results_queues": rows_in_results_queues,
                "jobs_blocked_on_full_queue": jobs_blocked_on_full_queue,
                "field_splits": INSIGHTS.field_splits,
                "field_split_rows": INSIGHTS.field_split_rows,
                "pages_held": INSIGHTS.pages_held,
                "page_rows_held": INSIGHTS.page_rows_held,
                "page_json_mib_held": _mib(INSIGHTS.page_bytes_held),
                "pages_read": INSIGHTS.pages_read,
                "rows_read": INSIGHTS.page_rows_read,
                "json_mib_read": _mib(INSIGHTS.page_bytes_read),
                "json_bytes_per_row_mean": (
                    INSIGHTS.page_bytes_read // INSIGHTS.page_rows_read
                    if INSIGHTS.page_rows_read
                    else None
                ),
                "json_bytes_per_row_largest_page_mean": INSIGHTS.largest_page_bytes_per_row,
                "largest_page_json_mib": _mib(INSIGHTS.largest_page_bytes),
                "rows_sized": len(row_sizes),
                "parsed_bytes_per_row_mean": (
                    round(sum(row_sizes) / len(row_sizes)) if row_sizes else None
                ),
                "parsed_bytes_per_row_max": max(row_sizes) if row_sizes else None,
                "held_rows_max": held_rows_max,
                "held_rows_mib_max_est": (
                    _mib(held_rows_max * self._row_bytes) if self._row_bytes else None
                ),
                "took_ms": _ms(started),
            },
        )

        INSIGHTS.pages_read = 0
        INSIGHTS.page_bytes_read = 0
        INSIGHTS.page_rows_read = 0
        INSIGHTS.largest_page_bytes = 0
        INSIGHTS.largest_page_bytes_per_row = 0

    def _log_objects(self) -> None:
        started = time.perf_counter()
        objects = gc.get_objects()
        get_objects_ms = _ms(started)

        step = time.perf_counter()
        counts = Counter(map(type, objects))
        count_ms = _ms(step)

        step = time.perf_counter()
        found = _find_instances(
            objects, (tempfile.SpooledTemporaryFile, sslproto.SSLProtocol, StreamReader)
        )
        search_ms = _ms(step)

        step = time.perf_counter()
        tracing = self._tracemalloc is _TracemallocState.TRACING
        sample = _take_sample(objects, with_sites=tracing)
        sample_ms = _ms(step)

        buffers: list[Any] = found[tempfile.SpooledTemporaryFile]
        in_memory = [b for b in buffers if not b._rolled]
        on_disk = [b for b in buffers if b._rolled]
        on_disk_bytes = 0
        for b in on_disk:
            try:
                on_disk_bytes += os.fstat(b._file.fileno()).st_size
            except (OSError, ValueError):
                pass
        ssl_protocols: list[Any] = found[sslproto.SSLProtocol]
        readers: list[Any] = found[StreamReader]

        previous = self._previous_types
        self._previous_types = counts

        def change(t: type) -> int | None:
            return None if previous is None else counts[t] - previous.get(t, 0)

        top_types = [
            {"type": _type_name(t), "count": n, "change": change(t)}
            for t, n in counts.most_common(TOP_TYPES)
        ]
        growing: list[dict[str, Any]] = []
        if previous is not None:
            changes = Counter({t: counts[t] - previous.get(t, 0) for t in counts})
            growing = [
                {"type": _type_name(t), "count": counts[t], "change": d}
                for t, d in changes.most_common(TOP_GROWING_TYPES)
                if d > 0
            ]
        by_size = [
            {
                "type": _type_name(t),
                "mib_est": _mib(size * sample.scale),
                "sampled": sample.type_counts[t],
            }
            for t, size in sample.type_bytes.most_common(TOP_TYPES_BY_SIZE)
        ]

        self._log.info(
            "memory diagnostics: object types",
            extra={
                "elapsed_s": self._elapsed(),
                "objects": len(objects),
                "top_types": top_types,
                "top_growing_types": growing,
                "sample_size": sample.size,
                "top_types_by_mib_est": by_size,
                "cdk_buffers": len(buffers),
                "cdk_buffers_in_memory": len(in_memory),
                "cdk_buffers_in_memory_mib": _mib(sum(sys.getsizeof(b._file) for b in in_memory)),
                "cdk_buffers_on_disk": len(on_disk),
                "cdk_buffers_on_disk_file_mib": _mib(on_disk_bytes),
                "cdk_buffers_on_disk_write_buffer_mib": _mib(
                    sum(sys.getsizeof(b._file) for b in on_disk)
                ),
                "ssl_connections": len(ssl_protocols),
                "ssl_read_buffers_mib": _mib(
                    sum(sys.getsizeof(getattr(p, "_ssl_buffer", b"")) for p in ssl_protocols)
                ),
                "http_readers": len(readers),
                "http_buffered_mib": _mib(sum(getattr(r, "_size", 0) for r in readers)),
                "get_objects_ms": get_objects_ms,
                "count_ms": count_ms,
                "search_ms": search_ms,
                "sample_ms": sample_ms,
                "took_ms": _ms(started),
            },
        )
        del found, buffers, in_memory, on_disk, ssl_protocols, readers

        if tracing:
            self._next_sites = time.monotonic() + TRACEMALLOC_SITES_SECONDS
            self._guarded("allocation sites", lambda: self._log_sites(sample, None, sample_ms))

    def _sample_sites(self) -> None:
        """Samples sites outside an interval, with a gc pass of its own."""
        self._next_sites = time.monotonic() + TRACEMALLOC_SITES_SECONDS
        started = time.perf_counter()
        objects = gc.get_objects()
        get_objects_ms = _ms(started)
        step = time.perf_counter()
        sample = _take_sample(objects, with_sites=True)
        sample_ms = _ms(step)
        del objects
        self._log_sites(sample, get_objects_ms, sample_ms)
        self._last_measure_end = time.monotonic()

    def _log_sites(self, sample: _Sample, get_objects_ms: int | None, sample_ms: int) -> None:
        started = time.perf_counter()
        estimated = {site: size * sample.scale for site, size in sample.site_bytes.items()}
        previous = self._previous_sites
        self._previous_sites = estimated
        now = time.monotonic()
        since_previous_s = None if previous is None else round(now - self._previous_sites_at)
        self._previous_sites_at = now

        def entry(site: str, change: float | None) -> dict[str, Any]:
            return {
                "site": site,
                "sampled": sample.site_counts[site],
                "objects_est": round(sample.site_counts[site] * sample.scale),
                "mib_est": _mib(estimated[site]),
                "mib_change": None if change is None else _mib(change),
            }

        top_sites = [
            entry(site, None if previous is None else estimated[site] - previous.get(site, 0))
            for site, _ in sample.site_bytes.most_common(TOP_SITES)
        ]
        growing: list[dict[str, Any]] = []
        if previous is not None:
            changes = {site: estimated[site] - previous.get(site, 0) for site in estimated}
            growing = [
                entry(site, d)
                for site, d in sorted(changes.items(), key=lambda kv: kv[1], reverse=True)[
                    :TOP_GROWING_SITES
                ]
                if d > 0
            ]

        traced, traced_peak = tracemalloc.get_traced_memory()
        self._log.info(
            "memory diagnostics: allocation sites",
            extra={
                "elapsed_s": self._elapsed(),
                "since_previous_s": since_previous_s,
                "objects": sample.objects,
                "sample_size": sample.size,
                "traced_mib": _mib(traced),
                "traced_peak_mib": _mib(traced_peak),
                "tracemalloc_overhead_mib": _mib(tracemalloc.get_tracemalloc_memory()),
                "top_sites": top_sites,
                "top_growing_sites": growing,
                "get_objects_ms": get_objects_ms,
                "sample_ms": sample_ms,
                "took_ms": _ms(started),
            },
        )


# The event loop only keeps weak references to tasks.
_RUNNING: set[asyncio.Task[None]] = set()


def start(task: Task) -> None:
    """
    Starts logging memory diagnostics every INTERVAL_SECONDS until the process
    exits. They run outside the capture's task group so they keep logging
    while the capture stops, which can take up to 30 minutes after a binding
    fails.
    """
    diagnostics = MemoryDiagnostics(task.log, INTERVAL_SECONDS, TRACEMALLOC_DELAY_SECONDS)
    running = asyncio.create_task(
        diagnostics.run(task.stopping.event), name="memory_diagnostics"
    )
    _RUNNING.add(running)
    running.add_done_callback(_RUNNING.discard)
