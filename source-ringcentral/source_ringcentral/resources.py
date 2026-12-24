import functools
from datetime import UTC, datetime, timedelta
from logging import Logger
from typing import Type

from estuary_cdk.capture import Task, common
from estuary_cdk.capture.common import (
    SnapshotResource,
    Resource,
    ResourceConfig,
    ResourceState,
)
from estuary_cdk.flow import CaptureBinding
from estuary_cdk.http import HTTPMixin, HTTPSession
from estuary_cdk.rate_limiter import GatedRateLimiter
from estuary_cdk.rate_limiter.gates import MaxRequests, PauseWhenRateLimited

from .api import (
    fetch_incremental_changes,
    fetch_incremental_page,
    fetch_snapshot,
)
from .auth import RingCentralJWTTokenSource
from .constants import RATE_LIMIT_PENALTY, RATE_LIMITS, RateGroup
from .models import (
    EndpointConfig,
    Extension,
    ExternalContact,
    FullRefreshResource,
    IncrementalResource,
    InternalContact,
    Message,
    UserCallLog,
)

FULL_REFRESH_RESOURCES: list[Type[FullRefreshResource]] = [
    Extension,
    InternalContact,
    ExternalContact,
]

INCREMENTAL_RESOURCES: list[Type[IncrementalResource]] = [
    UserCallLog,
    Message,
]


def full_refresh_resources(
    http_by_rate_group: dict[RateGroup, HTTPSession],
    config: EndpointConfig,
) -> list[Resource]:
    def open(
        model: Type[FullRefreshResource],
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(
                fetch_snapshot,
                http_by_rate_group[model.RATE_GROUP],
                model=model,
            ),
            tombstone=FullRefreshResource(
                _meta=FullRefreshResource.Meta(op="d")
            ),
        )

    return [
        SnapshotResource(
            name=model.NAME,
            key=[model.KEY],
            model=model,
            open=functools.partial(open, model),
            initial_config=ResourceConfig(
                name=model.NAME, interval=timedelta(minutes=5)
            ),
        )
        for model in FULL_REFRESH_RESOURCES
    ]


def incremental_resources(
    http_by_rate_group: dict[RateGroup, HTTPSession],
    config: EndpointConfig,
) -> list[Resource]:
    cutoff: datetime = datetime.now(UTC)

    def open(
        model: Type[IncrementalResource],
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings,
    ):
        fetch_changes = functools.partial(
            fetch_incremental_changes,
            http_by_rate_group[model.RATE_GROUP],
            model=model,
            lookback_window=config.advanced.lookback_window,
        )
        fetch_page = functools.partial(
            fetch_incremental_page,
            http_by_rate_group[model.RATE_GROUP],
            model=model,
            start_date=config.start_date,
        )

        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=fetch_changes,
            fetch_page=fetch_page,
        )

    return [
        Resource(
            name=model.NAME,
            key=[model.KEY],
            model=model,
            open=functools.partial(open, model),
            initial_state=ResourceState(
                inc=ResourceState.Incremental(cursor=cutoff),
                backfill=ResourceState.Backfill(cutoff=cutoff),
            ),
            initial_config=ResourceConfig(
                name=model.NAME, interval=timedelta(minutes=5)
            ),
            schema_inference=True,
        )
        for model in INCREMENTAL_RESOURCES
    ]


async def all_resources(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
) -> list[Resource]:
    http.token_source = RingCentralJWTTokenSource(config.credentials)

    # RingCentral limits each group of endpoints separately, so each group's
    # requests go through a rate limiter of their own.
    http_by_rate_group: dict[RateGroup, HTTPSession] = {}
    for rate_group, requests_per_minute in RATE_LIMITS.items():
        http_by_rate_group[rate_group] = http.with_rate_limiter(
            GatedRateLimiter(
                MaxRequests(requests_per_minute, per=timedelta(minutes=1)),
                PauseWhenRateLimited(default_pause=RATE_LIMIT_PENALTY),
            )
        )

    return [
        *full_refresh_resources(http_by_rate_group, config),
        *incremental_resources(http_by_rate_group, config),
    ]
