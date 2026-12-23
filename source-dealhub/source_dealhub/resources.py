import asyncio
import functools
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
    ResourceConfig,
    SyncHistory,
)

FIRST_RETRY_DELAY = timedelta(hours=1)
# Well short of the CDK's daily restart, which would cancel a snapshot that starts
# just before it.
MAX_RETRY_DELAY = timedelta(hours=16)
# How long to wait for Flow to store a sync's record.
SAVE_TIMEOUT_SECONDS = 600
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
        self._interval = binding.resourceConfig.interval
        self._state_key = binding.stateKey
        self._stopping = task.stopping
        self._pacer = pacer
        self._history = state.sync_history or SyncHistory()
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

    def delay_after_failure(self, state: DealHubResourceState) -> None:
        """Make the CDK wait before it tries a failed snapshot again.

        The CDK's next snapshot is due at `updated_at` plus the interval, so move
        `updated_at` for this run only. It is never saved: the CDK sets it to the
        current time before the snapshot, and saves it only if that succeeds."""
        if self._history.failed_at is None:
            return
        retry_at = self._history.failed_at + self._retry_delay()
        self._task.log.warning(
            "The last sync failed, so the next one waits.",
            {
                "binding": self._state_key,
                "failures_in_a_row": self._history.failures,
                "retry_at": retry_at.isoformat(),
            },
        )
        if not isinstance(state.snapshot, ResourceState.Snapshot):
            state.snapshot = ResourceState.Snapshot(
                updated_at=datetime.fromtimestamp(0, tz=UTC),
                last_count=0,
                last_digest="",
            )
        state.snapshot.updated_at = max(
            state.snapshot.updated_at, retry_at - self._interval
        )

    def _retry_delay(self) -> timedelta:
        """FIRST_RETRY_DELAY after the first failure, doubling after each one that
        follows, up to MAX_RETRY_DELAY or the binding's interval."""
        longest = min(MAX_RETRY_DELAY, self._interval)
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
        empty list or a jump in refusals fails it."""
        refused = RefusedQuotes(
            last_good=self._history.refused,
            last_listed=self._history.listed,
            last_unexplained=self._history.unexplained,
        )
        rows = 0
        try:
            with self._pacer.snapshot():
                async for doc in fetch(log, had_rows=self._had_rows, refused=refused):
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
            )
        )
        self._had_rows = rows > 0

    async def _failed(self, log: Logger, err: Exception) -> None:
        # The snapshots reading quotes now, not any that start later.
        reading = set(self._pacer.snapshots)
        history = self._history.model_copy(
            update={
                "failures": self._history.failures + 1,
                "failed_at": datetime.now(tz=UTC),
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
    def open(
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
        recorder.delay_after_failure(state)
        run = recorder.quote_snapshot if reads_every_quote else recorder.snapshot
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(run, fetch),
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
