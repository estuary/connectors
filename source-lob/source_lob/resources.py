import asyncio
import functools
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture import Task, common
from estuary_cdk.capture.common import (
    LogCursor,
    PageCursor,
    ResourceConfig,
    ResourceState,
)
from estuary_cdk.capture.document import BaseDocument
from estuary_cdk.flow import BasicAuth, CaptureBinding
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource
from pydantic import ValidationError

from .api import LAG, LobClient, backfill_mail, fetch_mail, snapshot_resources
from .models import (
    INCREMENTAL_STREAMS,
    SNAPSHOT_STREAMS,
    EndpointConfig,
    ErrorResponse,
    MailPiece,
)

LobResource = common.Resource[BaseDocument, ResourceConfig, ResourceState]


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[LobResource]:
    http.token_source = TokenSource(
        oauth_spec=None,
        credentials=BasicAuth(username=config.credentials.access_token, password=""),
    )
    client = LobClient(http, config.api_base_url)
    now = datetime.now(tz=UTC)
    cutoff = max(now.replace(microsecond=0) - LAG, config.start_date)

    def open_mail(
        name: str,
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        _all_bindings: object,
    ):
        backfill_complete = asyncio.Event()
        if state.backfill is None:
            backfill_complete.set()

        def backfill_finished(completed: asyncio.Task[None]) -> None:
            if (
                not completed.cancelled()
                and completed.exception() is None
                and not task.stopping.event.is_set()
            ):
                backfill_complete.set()

        async def fetch_changes(
            log: Logger, cursor: LogCursor
        ) -> AsyncGenerator[MailPiece | LogCursor, None]:
            if not backfill_complete.is_set():
                return
            async for item in fetch_mail(
                client,
                name,
                config.start_date,
                config.lookback_days,
                binding.resourceConfig.interval,
                log,
                cursor,
            ):
                yield item

        async def fetch_page(
            log: Logger, page: PageCursor, cutoff: LogCursor
        ) -> AsyncGenerator[MailPiece | PageCursor, None]:
            backfill_task = asyncio.current_task()
            assert backfill_task is not None
            # The CDK commits the backfill after this generator returns.
            backfill_task.add_done_callback(backfill_finished)
            async for item in backfill_mail(
                client, name, config.start_date, log, page, cutoff
            ):
                yield item

        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=fetch_changes,
            fetch_page=fetch_page,
        )

    def open_snapshot(
        name: str,
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        _all_bindings: object,
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(snapshot_resources, client, name),
        )

    resources: list[LobResource] = []
    for name in (*INCREMENTAL_STREAMS, *SNAPSHOT_STREAMS):
        try:
            await client.probe(log, name)
        except HTTPError as err:
            unavailable = err.code in (403, 404)
            if err.code == 422 and err.body is not None:
                try:
                    unavailable = ErrorResponse.model_validate_json(
                        err.body
                    ).error.code.endswith("_not_allowed")
                except ValidationError:
                    pass
            if not unavailable:
                raise
            log.info(
                "Skipping unavailable Lob resource",
                extra={"resource": name, "status_code": err.code},
            )
            continue

        if name in INCREMENTAL_STREAMS:
            resources.append(
                LobResource(
                    name=name,
                    key=["/id"],
                    model=MailPiece,
                    open=functools.partial(open_mail, name),
                    initial_state=ResourceState(
                        inc=ResourceState.Incremental(cursor=now),
                        backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
                    ),
                    initial_config=ResourceConfig(
                        name=name, interval=timedelta(minutes=30)
                    ),
                    schema_inference=True,
                )
            )
        else:
            resources.append(
                common.SnapshotResource(
                    name=name,
                    open=functools.partial(open_snapshot, name),
                    initial_config=ResourceConfig(
                        name=name, interval=timedelta(hours=1)
                    ),
                )
            )
    return resources
