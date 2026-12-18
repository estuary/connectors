import asyncio
import functools
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from logging import Logger

from estuary_cdk.capture import Task, common
from estuary_cdk.capture.common import (
    LogCursor,
    PageCursor,
    ResourceState,
)
from estuary_cdk.capture.document import BaseDocument
from estuary_cdk.flow import BasicAuth, CaptureBinding, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource
from pydantic import ValidationError as PydanticValidationError

from .api import LobClient, backfill_mail, fetch_mail, snapshot_resources, window_end
from .models import (
    INCREMENTAL_STREAMS,
    MAIL_INTERVAL,
    SNAPSHOT_INTERVAL,
    SNAPSHOT_STREAMS,
    EndpointConfig,
    ErrorResponse,
    MailPiece,
    ResourceConfig,
)

LobResource = common.Resource[BaseDocument, ResourceConfig, ResourceState]

# Lob answered buckslip_not_allowed and card_not_allowed for an account without
# those features (2026-11-30). Error codes: https://docs.lob.com/#section/Errors
UNAVAILABLE_FEATURE_CODE_SUFFIX = "_not_allowed"


def _client(http: HTTPMixin, config: EndpointConfig) -> LobClient:
    http.token_source = TokenSource(
        oauth_spec=None,
        # Lob takes the API key as the Basic auth username with a blank password.
        credentials=BasicAuth(username=config.credentials.access_token, password=""),
    )
    return LobClient(http, config.api_base_url)


async def _available(log: Logger, client: LobClient, name: str) -> bool:
    try:
        await client.probe(log, name)
    except HTTPError as err:
        if not _is_unavailable(err):
            raise
        log.info(
            "Skipping unavailable Lob resource",
            extra={"resource": name, "status_code": err.code},
        )
        return False
    return True


# source-aircall-native/source_aircall_native/resources.py:56
async def validate_credentials(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> bool:
    """Check the key and return whether the account can read letters."""
    try:
        return await _available(log, _client(http, config), "letters")
    except HTTPError as err:
        if err.code == 401:
            msg = "Invalid Lob API key. Please check your credentials."
        else:
            msg = f"Encountered error validating credentials.\n\n{err.message}"
        raise ValidationError([msg]) from err


async def all_resources(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
    *,
    letters_available: bool | None = None,
) -> list[LobResource]:
    client = _client(http, config)
    now = datetime.now(tz=UTC)
    initial_cutoff = max(window_end(now), config.start_date)

    resources: list[LobResource] = []
    for name in (*INCREMENTAL_STREAMS, *SNAPSHOT_STREAMS):
        # Discovery and validation already probed letters with the configured key.
        if name == "letters" and letters_available is not None:
            available = letters_available
        else:
            available = await _available(log, client, name)
        if not available:
            continue

        if name in INCREMENTAL_STREAMS:
            resources.append(
                LobResource(
                    name=name,
                    key=["/id"],
                    model=MailPiece,
                    open=functools.partial(_open_mail, client, config, name),
                    # The first poll takes window_end(now) as its previous upper
                    # bound, which is the cutoff unless start_date is later.
                    initial_state=ResourceState(
                        inc=ResourceState.Incremental(cursor=now),
                        backfill=ResourceState.Backfill(
                            cutoff=initial_cutoff, next_page=None
                        ),
                    ),
                    initial_config=ResourceConfig(name=name, interval=MAIL_INTERVAL),
                    schema_inference=True,
                )
            )
        else:
            resources.append(
                common.SnapshotResource(
                    name=name,
                    open=functools.partial(_open_snapshot, client, name),
                    initial_config=ResourceConfig(
                        name=name, interval=SNAPSHOT_INTERVAL
                    ),
                )
            )
    return resources


def _open_mail(
    client: LobClient,
    config: EndpointConfig,
    name: str,
    binding: CaptureBinding[ResourceConfig],
    binding_index: int,
    state: ResourceState,
    task: Task,
    _all_bindings: object,
):
    # Polling waits until this binding's backfill has committed, so a slow or
    # resumed backfill can't overwrite a newer polled status (docs: lob.md).
    # Until then fetch_changes yields nothing and the CDK sleeps one interval.
    backfill_complete = asyncio.Event()
    if state.backfill is None:
        backfill_complete.set()

    def backfill_finished(completed: asyncio.Task[None]) -> None:
        # Failed, cancelled or stopping: the backfill may not have committed, so
        # the gate stays shut. A restart resumes it from its saved state.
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
        # The CDK commits the backfill in this same asyncio task after this
        # generator returns, so the done callback runs after that commit.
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


def _open_snapshot(
    client: LobClient,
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


def _is_unavailable(err: HTTPError) -> bool:
    """True for errors that mean the account can't use a resource (README "API
    compatibility"), so discovery omits it. Any other error fails discovery."""
    if err.code in (403, 404):
        return True
    if err.code == 422 and err.body is not None:
        try:
            return ErrorResponse.model_validate_json(err.body).error.code.endswith(
                UNAVAILABLE_FEATURE_CODE_SUFFIX
            )
        except PydanticValidationError:
            return False
    return False
