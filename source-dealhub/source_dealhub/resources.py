import asyncio
import functools
import time
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture import Task, common
from estuary_cdk.capture.common import (
    BaseDocument,
    ResourceState,
    SnapshotResource,
    open_binding,  # pyright: ignore[reportUnknownVariableType]
)
from estuary_cdk.cron import next_fire
from estuary_cdk.flow import CaptureBinding
from estuary_cdk.http import HTTPMixin, TokenSource
from estuary_cdk.utils import format_error_message

from .api import (
    DealHubRateLimiter,
    DetailsPacer,
    RefusedQuotes,
    snapshot_line_items,
    snapshot_products,
    snapshot_quotes,
    snapshot_users,
    snapshot_versions,
    validate_credentials as validate_api_credentials,
)
from .models import (
    DEFAULT_INTERVAL,
    PER_QUOTE_DEFAULT_INTERVAL,
    ConnectorState,
    DealHubResourceState,
    EndpointConfig,
    FailingQuote,
    ResourceConfig,
    ScheduleState,
    SyncHistory,
)

FIRST_RETRY_DELAY = timedelta(hours=1)
# Well short of the CDK's daily restart, which would cancel a snapshot that starts
# just before it.
MAX_RETRY_DELAY = timedelta(hours=16)
# How long to wait for Flow to store a sync's record.
SAVE_TIMEOUT_SECONDS = 600
# A timer can fire slightly early by the clock. Without this margin, a sync that
# starts just before its scheduled time would be followed by another right at it.
SCHEDULE_MARGIN = timedelta(seconds=30)
# How far ahead to look for a scheduled time.
SCHEDULE_HORIZON = timedelta(days=366)
# The CDK restarts a capture after 24 hours and cancels a sync still running 30
# minutes later. So this long before a scheduled quote sync, a capture that has been
# running longer than FRESH_FOR restarts, which gives the sync almost a full day.
RESTART_LEAD = timedelta(minutes=1)
FRESH_FOR = timedelta(hours=1)
EPOCH = datetime.fromtimestamp(0, tz=UTC)
# How often a failed binding checks whether the quotes being read are done.
HOLD_ERROR_POLL_SECONDS = 1


async def validate_credentials(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> None:
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)
    await validate_api_credentials(log, http, config.advanced.base_url)


def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    """DealHub has no last-modified field or changed-since filter, so every
    stream is a snapshot: re-read in full each interval. The CDK keys snapshot
    documents on /_meta/row_id and, when a snapshot is shorter than the last,
    deletes the rows past the new count.

    The CDK checkpoints the snapshot time, row count and digest after a complete
    read. A restart reads the whole collection again when it is next due. A
    matching digest means nothing changed, so no documents are emitted."""
    # Opening a capture calls this without validate_credentials, so it has to
    # set up authentication itself.
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)
    base_url = config.advanced.base_url
    pacer = DetailsPacer()
    http.rate_limiter = DealHubRateLimiter()

    return [
        _snapshot_resource(
            "quotes",
            functools.partial(snapshot_quotes, http, base_url, pacer=pacer),
            pacer,
            reads_every_quote=True,
        ),
        _snapshot_resource(
            "line_items",
            functools.partial(snapshot_line_items, http, base_url, pacer=pacer),
            pacer,
            reads_every_quote=True,
        ),
        _snapshot_resource(
            "users", functools.partial(snapshot_users, http, base_url), pacer
        ),
        _snapshot_resource(
            "versions", functools.partial(snapshot_versions, http, base_url), pacer
        ),
        _snapshot_resource(
            "products", functools.partial(snapshot_products, http, base_url), pacer
        ),
    ]


class SyncRecorder:
    """Runs one binding's snapshots and records how each one went.

    A failed snapshot stops the capture, and the runtime starts it again at once.
    The CDK then finds the snapshot overdue, so without this record a lasting
    problem would mean reading every quote around the clock."""

    def __init__(
        self,
        binding: CaptureBinding[ResourceConfig],
        state: DealHubResourceState,
        task: Task,
        pacer: DetailsPacer,
    ) -> None:
        self._config = binding.resourceConfig
        self._interval = binding.resourceConfig.interval
        self._state = state
        self._state_key = binding.stateKey
        self._opened_at = time.monotonic()
        self._stopping = task.stopping
        self._pacer = pacer
        self._history = state.sync_history or SyncHistory()
        # How many syncs in a row each quote has failed. The fetch updates it.
        self._failing = {
            quote.dealhub_quote_id: quote.syncs
            for quote in self._history.failing_quotes or []
        }
        self._had_rows = (
            isinstance(state.snapshot, ResourceState.Snapshot)
            and state.snapshot.last_count > 0
        )
        # A task of its own, so that saving the record doesn't commit the
        # snapshot's documents.
        self._task = Task(
            log=task.log,
            connector_status=task.connector_status,
            name=f"{binding.resourceConfig.name}.sync_history",
            output=task._output,  # pyright: ignore[reportPrivateUsage]
            stopping=task.stopping,
            tg=task._tg,  # pyright: ignore[reportPrivateUsage]
            transactor=task.transactor,
            catalog_task_name=task.catalog_task_name,
            requires_ack=task.requires_ack,
        )

    async def plan_first_sync(self) -> datetime | None:
        """Set when the CDK starts this run's first snapshot. Returns that time if it
        comes from a failure or schedule, or None if it is just the interval's.

        The CDK's next snapshot is due at `updated_at` plus the interval, so move
        `updated_at` for this run only. It is never saved: the CDK sets it to the
        current time before the snapshot, and saves it only if that succeeds."""
        due = await self._first_scheduled()
        if self._history.failed_at is not None:
            retry_at = self._history.failed_at + self._retry_delay()
            self._log_wait(retry_at)
            schedule = self._state.schedule_state
            if due is None or (schedule and schedule.since <= self._history.failed_at):
                # A failed sync is tried again before the next scheduled time.
                due = retry_at
            else:
                due = max(due, retry_at)
        if due is None:
            return None

        if not isinstance(self._state.snapshot, ResourceState.Snapshot):
            self._state.snapshot = ResourceState.Snapshot(
                updated_at=EPOCH, last_count=0, last_digest=""
            )
        updated_at = due - self._interval
        if not self._config.schedule:
            updated_at = max(updated_at, self._state.snapshot.updated_at)
        self._state.snapshot.updated_at = updated_at
        return due

    def _log_wait(self, retry_at: datetime) -> None:
        self._task.log.warning(
            "The last sync failed, so the next one waits.",
            {
                "binding": self._state_key,
                "failures_in_a_row": self._history.failures,
                "retry_at": retry_at.isoformat(),
            },
        )

    async def _first_scheduled(self) -> datetime | None:
        """The first scheduled time since the last good sync, or None without a
        schedule. It is in the past if the capture missed it, and however many it
        missed, there is one sync to catch up. A binding that has never synced is
        due at once."""
        schedule = self._config.schedule
        saved = self._state.schedule_state
        if (saved.schedule if saved else "") != schedule:
            now = datetime.now(tz=UTC)
            saved = ScheduleState(schedule=schedule, since=now) if schedule else None
            self._state.schedule_state = saved
            await self._task.checkpoint(
                ConnectorState(
                    bindingStateV1={
                        self._state_key: DealHubResourceState(schedule_state=saved)
                    }
                )
            )
        if saved is None:
            return None
        if not isinstance(self._state.snapshot, ResourceState.Snapshot):
            return EPOCH
        return self._scheduled_after(
            max(self._state.snapshot.updated_at + SCHEDULE_MARGIN, saved.since)
        )

    def _scheduled_after(self, after: datetime) -> datetime:
        horizon = after + SCHEDULE_HORIZON
        return next_fire(self._config.schedule, after, horizon) or horizon

    def _plan_next_sync(self) -> None:
        """With a schedule, make the CDK start the snapshot after this one at the next
        scheduled time. The CDK adds the interval to this one's start."""
        if self._config.schedule:
            assert isinstance(self._state.snapshot, ResourceState.Snapshot)
            started = self._state.snapshot.updated_at
            self._config.interval = (
                self._scheduled_after(started + SCHEDULE_MARGIN) - started
            )

    async def restart_before_syncs(self, due: datetime, task: Task) -> None:
        """Restart an idle capture just before each scheduled quote sync, so that the
        CDK's daily restart doesn't cut the sync off. The new process starts it."""
        while True:
            wait = due - RESTART_LEAD - datetime.now(tz=UTC)
            try:
                await asyncio.wait_for(
                    task.stopping.event.wait(), max(0.0, wait.total_seconds())
                )
                return
            except TimeoutError:
                pass
            fresh = time.monotonic() - self._opened_at < FRESH_FOR.total_seconds()
            if not fresh and not self._pacer.snapshots:
                task.log.info("Restarting before the next scheduled sync.")
                task.stopping.event.set()
                return
            due = self._scheduled_after(max(due, datetime.now(tz=UTC) + RESTART_LEAD))

    def _retry_delay(self) -> timedelta:
        """FIRST_RETRY_DELAY after the first failure, doubling after each one that
        follows, up to MAX_RETRY_DELAY or, without a schedule, the interval."""
        longest = MAX_RETRY_DELAY
        if not self._config.schedule:
            longest = min(longest, self._interval)
        delay = min(FIRST_RETRY_DELAY, longest)
        for _ in range(self._history.failures - 1):
            if delay == longest:
                break
            delay = min(delay * 2, longest)
        return delay

    async def snapshot(
        self, fetch: Callable[[Logger], AsyncGenerator[BaseDocument, None]], log: Logger
    ) -> AsyncGenerator[BaseDocument, None]:
        """A snapshot of a binding that doesn't read quotes."""
        self._plan_next_sync()
        try:
            async for doc in fetch(log):
                yield doc
        except Exception as err:
            await self._failed(log, err)
            raise
        await self._save(SyncHistory())

    async def quote_snapshot(
        self,
        fetch: Callable[..., AsyncGenerator[BaseDocument, None]],
        log: Logger,
    ) -> AsyncGenerator[BaseDocument, None]:
        """A snapshot of a binding that reads every quote. It is told whether the
        one before had rows and how many quotes it was refused, so that an unexpected
        empty list or a jump in refusals fails it, and which quotes keep failing."""
        self._plan_next_sync()
        refused = RefusedQuotes(
            last_good=self._history.refused,
            last_listed=self._history.listed,
            last_unexplained=self._history.unexplained,
        )
        rows = 0
        try:
            with self._pacer.snapshot():
                async for doc in fetch(
                    log,
                    had_rows=self._had_rows,
                    refused=refused,
                    failing=self._failing,
                ):
                    rows += 1
                    yield doc
        except Exception as err:
            await self._failed(log, err)
            raise
        await self._save(
            SyncHistory(
                refused=refused.now,
                unexplained=refused.unexplained,
                listed=refused.listed,
                failing_quotes=self._failing_quotes(),
            )
        )
        self._had_rows = rows > 0

    def _failing_quotes(self) -> list[FailingQuote] | None:
        return [
            FailingQuote(dealhub_quote_id=quote_id, syncs=syncs)
            for quote_id, syncs in self._failing.items()
        ] or None

    async def _failed(self, log: Logger, err: Exception) -> None:
        # The snapshots reading quotes now, not any that start later.
        reading = set(self._pacer.snapshots)
        history = self._history.model_copy(
            update={
                "failures": self._history.failures + 1,
                "failed_at": datetime.now(tz=UTC),
                "failing_quotes": self._failing_quotes(),
            }
        )
        log.error(
            "The sync failed. The stored rows are unchanged, and the next attempt waits.",
            {
                "error": format_error_message(err),
                "failures_in_a_row": history.failures,
                "quote_snapshots_to_wait_for": len(reading),
            },
        )
        try:
            await self._save(history)
        except TimeoutError:
            # Don't let a slow runtime hide the sync's own error.
            log.warning("Flow did not confirm that it stored the failed sync's record.")
        # Raising the error stops the whole capture, which would throw away hours of
        # paced reads if another quote snapshot is still running.
        while (  # noqa: ASYNC110 (two conditions, and a second late is fine)
            reading & self._pacer.snapshots and not self._stopping.event.is_set()
        ):
            await asyncio.sleep(HOLD_ERROR_POLL_SECONDS)

    async def _save(self, history: SyncHistory) -> None:
        if history == self._history:
            return
        # A merge patch leaves out what isn't set here, and deletes what is None.
        history = SyncHistory(**dict(history))
        state = ConnectorState(
            bindingStateV1={self._state_key: DealHubResourceState(sync_history=history)}
        )
        try:
            await asyncio.wait_for(self._task.checkpoint(state), SAVE_TIMEOUT_SECONDS)
        except TimeoutError as err:
            raise TimeoutError(
                f"Flow didn't confirm within {SAVE_TIMEOUT_SECONDS} seconds that it "
                "stored the sync's record."
            ) from err
        self._history = history


def _snapshot_resource(
    name: str,
    fetch: Callable[..., AsyncGenerator[BaseDocument, None]],
    pacer: DetailsPacer,
    reads_every_quote: bool = False,
) -> common.Resource:
    async def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[ResourceConfig], common.Resource]],
    ):
        assert isinstance(state, DealHubResourceState)
        # Every checkpoint waits until Flow has stored it. An error in one binding
        # ends the process, which could otherwise lose a sync that just finished, or
        # the record of the failure itself.
        task.requires_ack = True
        recorder = SyncRecorder(binding, state, task, pacer)
        due = await recorder.plan_first_sync()
        run = recorder.quote_snapshot if reads_every_quote else recorder.snapshot
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(run, fetch),
        )
        if reads_every_quote and binding.resourceConfig.schedule:
            assert due is not None
            task.spawn_child(
                f"{name}.restart", functools.partial(recorder.restart_before_syncs, due)
            )

    # The collection schema stays SnapshotResource's default: a typed model would
    # make its fields required, and the CDK's delete tombstones carry only _meta.
    return SnapshotResource(
        name=name,
        open=open,
        initial_state=DealHubResourceState(),
        # For task.requires_ack above.
        requires_explicit_acks=True,
        initial_config=ResourceConfig(
            name=name,
            interval=PER_QUOTE_DEFAULT_INTERVAL
            if reads_every_quote
            else DEFAULT_INTERVAL,
        ),
    )
