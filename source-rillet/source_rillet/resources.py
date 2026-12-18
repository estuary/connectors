import functools
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture import Task, common
from estuary_cdk.capture.backfill_signals import BackfillCoverage
from estuary_cdk.capture.common import (
    Resource,
    ResourceConfig,
    ResourceState,
    SnapshotResource,
    open_binding,
)
from estuary_cdk.flow import CaptureBinding, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource

from .api import (
    LAG,
    backfill_bank_transactions,
    backfill_resources,
    check_credentials,
    fetch_bank_transactions,
    fetch_resources,
    snapshot_resources,
)
from .models import (
    EPOCH,
    SNAPSHOTS,
    UPDATED_RESOURCES,
    BankTransaction,
    EndpointConfig,
    RilletSnapshot,
    UpdatedRilletResource,
)

INCREMENTAL_INTERVAL = timedelta(minutes=5)
SNAPSHOT_INTERVAL = timedelta(hours=1)


async def validate_credentials(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> None:
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)

    try:
        await check_credentials(log, http)
    except HTTPError as err:
        if err.code in (401, 403):
            msg = (
                "Rillet rejected the API key. Confirm the key is correct and that "
                "Rillet has enabled API access for your organization."
                f"\n\n{err.message}"
            )
        else:
            msg = f"Encountered an error validating the API key.\n\n{err.message}"

        raise ValidationError([msg])


def _initial_state(start_date: datetime, cutoff: datetime) -> ResourceState:
    return ResourceState(
        backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
        inc=ResourceState.Incremental(
            cursor=max(start_date, cutoff - timedelta(microseconds=1))
        ),
    )


# Rillet's lists return every record unless a request sets a filter, and
# start_date is the only filter the backfills set.
def _backfill_coverage(start_date: datetime) -> BackfillCoverage:
    if start_date == EPOCH:
        return BackfillCoverage.FULL
    return BackfillCoverage.BOUNDED_BY_CONFIG


def _updated_resource(
    http: HTTPMixin,
    model: type[UpdatedRilletResource],
    start_date: datetime,
    cutoff: datetime,
    coverage: BackfillCoverage,
) -> Resource[UpdatedRilletResource, ResourceConfig, ResourceState]:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        _all_bindings: object,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_resources, http, model, binding.resourceConfig.interval
            ),
            fetch_page=functools.partial(backfill_resources, http, model, start_date),
        )

    return Resource(
        name=model.name,
        key=["/id"],
        model=model,
        open=open,
        initial_state=_initial_state(start_date, cutoff),
        initial_config=ResourceConfig(name=model.name, interval=INCREMENTAL_INTERVAL),
        schema_inference=True,
        backfill_coverage=coverage,
    )


def _bank_transactions(
    http: HTTPMixin,
    start_date: datetime,
    cutoff: datetime,
    coverage: BackfillCoverage,
) -> Resource[BankTransaction, ResourceConfig, ResourceState]:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        _all_bindings: object,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_bank_transactions, http, binding.resourceConfig.interval
            ),
            fetch_page=functools.partial(backfill_bank_transactions, http, start_date),
        )

    return Resource(
        name=BankTransaction.name,
        key=["/id"],
        model=BankTransaction,
        open=open,
        initial_state=_initial_state(start_date, cutoff),
        initial_config=ResourceConfig(
            name=BankTransaction.name, interval=INCREMENTAL_INTERVAL
        ),
        schema_inference=True,
        backfill_coverage=coverage,
    )


def _snapshot(
    http: HTTPMixin,
    model: type[RilletSnapshot],
) -> SnapshotResource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        _all_bindings: object,
    ):
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(snapshot_resources, http, model),
        )

    return SnapshotResource(
        name=model.name,
        open=open,
        initial_config=ResourceConfig(name=model.name, interval=SNAPSHOT_INTERVAL),
    )


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    http.token_source = TokenSource(oauth_spec=None, credentials=config.credentials)

    cutoff = datetime.now(tz=UTC) - LAG
    coverage = _backfill_coverage(config.start_date)

    resources: list[common.Resource] = [
        _updated_resource(http, model, config.start_date, cutoff, coverage)
        for model in UPDATED_RESOURCES
    ]
    resources.append(_bank_transactions(http, config.start_date, cutoff, coverage))
    resources.extend(_snapshot(http, model) for model in SNAPSHOTS)

    return resources
