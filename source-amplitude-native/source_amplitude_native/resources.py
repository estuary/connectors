import functools
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture import Task, common
from estuary_cdk.capture.common import (
    BaseDocument,
    LogCursor,
    PageCursor,
    ResourceConfig,
    ResourceState,
)
from estuary_cdk.flow import CaptureBinding, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin, HTTPSession, TokenSource

from .api import (
    EXPORT_DELAY,
    ExportRateLimiter,
    backfill_active_users,
    backfill_average_session_length,
    backfill_events,
    fetch_active_users,
    fetch_average_session_length,
    fetch_events,
    floor_to_hour,
    newest_finished_day,
    snapshot_annotations,
    snapshot_cohorts,
    utc_now,
)
from .models import (
    ActiveUsers,
    Annotation,
    AverageSessionLength,
    Cohort,
    DailyMetric,
    EndpointConfig,
    Event,
)


async def validate_credentials(log: Logger, http: HTTPMixin, config: EndpointConfig):
    """Confirm the configured credentials authenticate against the provider."""
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)
    url = f"{config.base_url}/api/2/events/list"

    try:
        await http.request(log, url)
    except HTTPError as err:
        # Amplitude's docs say to check both the credentials and the project's
        # region on a 403.
        if err.code == 401 or err.code == 403:
            msg = f"Invalid credentials. Please confirm the provided API Key, Secret Key, and Data Region are correct.\n\n{err.message}"
        else:
            msg = f"Encountered error validating credentials.\n\n{err.message}"

        raise ValidationError([msg])


def events_resource(http: HTTPMixin, config: EndpointConfig) -> common.Resource:
    rate_limiter = ExportRateLimiter()
    window_size = timedelta(hours=config.advanced.window_size)

    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[ResourceConfig], common.Resource]],
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_events, http, config.base_url, rate_limiter, window_size
            ),
            fetch_page=functools.partial(
                backfill_events,
                http,
                config.base_url,
                rate_limiter,
                config.start_date,
                window_size,
            ),
        )

    # Amplitude can already export every hour before this cutoff, so the
    # backfill reads them and the incremental read starts here.
    cutoff = max(
        floor_to_hour(utc_now() - EXPORT_DELAY),
        floor_to_hour(config.start_date),
    )

    return common.Resource(
        name=Event.NAME,
        key=["/uuid"],
        model=Event,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
        ),
        initial_config=ResourceConfig(name=Event.NAME, interval=timedelta(minutes=5)),
        schema_inference=True,
    )


@dataclass(frozen=True)
class DailyMetricFunctions:
    """The incremental and backfill functions of one daily metric stream."""

    fetch_changes: Callable[
        [HTTPSession, str, datetime, Logger, LogCursor],
        AsyncGenerator[DailyMetric | LogCursor, None],
    ]
    fetch_page: Callable[
        [HTTPSession, str, datetime, Logger, PageCursor, LogCursor],
        AsyncGenerator[DailyMetric | PageCursor, None],
    ]


DAILY_METRIC_FUNCTIONS = {
    ActiveUsers: DailyMetricFunctions(fetch_active_users, backfill_active_users),
    AverageSessionLength: DailyMetricFunctions(
        fetch_average_session_length, backfill_average_session_length
    ),
}


def daily_metric_resources(
    http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    def open(
        fetch_changes: common.FetchChangesFn[DailyMetric],
        fetch_page: common.FetchPageFn[DailyMetric],
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[ResourceConfig], common.Resource]],
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=fetch_changes,
            fetch_page=fetch_page,
        )

    # The backfill reads the newest finished day and every day before it, and
    # the incremental read starts with the day after.
    cutoff_day = newest_finished_day(utc_now())
    cutoff = datetime(cutoff_day.year, cutoff_day.month, cutoff_day.day, tzinfo=UTC)

    resources: list[common.Resource] = []
    for model, functions in DAILY_METRIC_FUNCTIONS.items():
        resources.append(
            common.Resource(
                name=model.NAME,
                key=["/date"],
                model=model,
                open=functools.partial(
                    open,
                    functools.partial(
                        functions.fetch_changes,
                        http,
                        config.base_url,
                        config.start_date,
                    ),
                    functools.partial(
                        functions.fetch_page,
                        http,
                        config.base_url,
                        config.start_date,
                    ),
                ),
                initial_state=ResourceState(
                    inc=ResourceState.Incremental(cursor=cutoff),
                    backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
                ),
                initial_config=ResourceConfig(
                    name=model.NAME, interval=timedelta(hours=1)
                ),
                schema_inference=True,
            )
        )
    return resources


def snapshot_resources(
    http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    def open(
        fetch_snapshot: common.FetchSnapshotFn[BaseDocument],
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[tuple[CaptureBinding[ResourceConfig], common.Resource]],
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=fetch_snapshot,
        )

    return [
        common.SnapshotResource(
            name=Cohort.NAME,
            open=functools.partial(
                open, functools.partial(snapshot_cohorts, http, config.base_url)
            ),
            initial_config=ResourceConfig(
                name=Cohort.NAME, interval=timedelta(hours=1)
            ),
        ),
        common.SnapshotResource(
            name=Annotation.NAME,
            open=functools.partial(
                open, functools.partial(snapshot_annotations, http, config.base_url)
            ),
            initial_config=ResourceConfig(
                name=Annotation.NAME, interval=timedelta(hours=1)
            ),
        ),
    ]


async def all_resources(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
) -> list[common.Resource]:
    """Enumerate every stream the connector exposes."""
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)
    return [
        events_resource(http, config),
        *daily_metric_resources(http, config),
        *snapshot_resources(http, config),
    ]
