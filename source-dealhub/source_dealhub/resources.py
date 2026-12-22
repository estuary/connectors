import functools
from collections.abc import AsyncGenerator, Callable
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

from .api import (
    DealHubRateLimiter,
    DetailsPacer,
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
    EndpointConfig,
    ResourceConfig,
)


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
            reads_every_quote=True,
        ),
        _snapshot_resource(
            "line_items",
            functools.partial(snapshot_line_items, http, base_url, pacer=pacer),
            reads_every_quote=True,
        ),
        _snapshot_resource("users", functools.partial(snapshot_users, http, base_url)),
        _snapshot_resource(
            "versions", functools.partial(snapshot_versions, http, base_url)
        ),
        _snapshot_resource(
            "products", functools.partial(snapshot_products, http, base_url)
        ),
    ]


def _with_had_rows(
    fetch: Callable[..., AsyncGenerator[BaseDocument, None]], state: ResourceState
) -> Callable[[Logger], AsyncGenerator[BaseDocument, None]]:
    """Tell each snapshot whether the one before it had rows, starting from the
    checkpointed count, so an unexpected empty quote list can be refused."""
    had_rows = (
        isinstance(state.snapshot, ResourceState.Snapshot)
        and state.snapshot.last_count > 0
    )

    async def fetch_snapshot(log: Logger) -> AsyncGenerator[BaseDocument, None]:
        nonlocal had_rows
        rows = 0
        async for doc in fetch(log, had_rows=had_rows):
            rows += 1
            yield doc
        had_rows = rows > 0

    return fetch_snapshot


def _snapshot_resource(
    name: str,
    fetch: Callable[..., AsyncGenerator[BaseDocument, None]],
    reads_every_quote: bool = False,
) -> common.Resource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[ResourceConfig], common.Resource]],
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=_with_had_rows(fetch, state) if reads_every_quote else fetch,
        )

    # The collection schema stays SnapshotResource's default: a typed model would
    # make its fields required, and the CDK's delete tombstones carry only _meta.
    return SnapshotResource(
        name=name,
        open=open,
        initial_config=ResourceConfig(
            name=name,
            interval=PER_QUOTE_DEFAULT_INTERVAL
            if reads_every_quote
            else DEFAULT_INTERVAL,
        ),
    )
