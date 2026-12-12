import functools
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture import Task, common
from estuary_cdk.capture.common import (
    ResourceConfigWithSchedule,
    ResourceState,
    open_binding,
)
from estuary_cdk.flow import CaptureBinding, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin, TokenSource

from .api import (
    TICK,
    VISIBILITY_LAG,
    api_base_url,
    backfill_records,
    check_access,
    fetch_changes,
    snapshot_accounts,
)
from .models import (
    Account,
    ChangeTrackedRecord,
    Contract,
    Customer,
    Deletion,
    EndpointConfig,
    Invoice,
    Item,
    Payment,
    RevenueEntry,
    Transaction,
)

# Maxio Core API tokens use their own authorization scheme in place of `Bearer`.
AUTHORIZATION_TOKEN_TYPE = "Token"

INCREMENTAL_INTERVAL = timedelta(minutes=5)
SNAPSHOT_INTERVAL = timedelta(hours=1)

# Subtask ids, saved in each binding's state: renaming one restarts its subtask
# from a fresh cursor and loses its place.
CHANGES = "changes"
DELETIONS = "deletions"

# Every customer edit watched moved `modified`, but on almost every customer it
# is older than the audit entry's, for changes no probe could identify. The
# weekly re-read of the full list is a safeguard against those.
CUSTOMERS_BACKFILL_SCHEDULE = "0 6 * * 0"

CHANGE_TRACKED_STREAMS: list[type[ChangeTrackedRecord]] = [
    Customer,
    Contract,
    Transaction,
    Invoice,
    Item,
    Payment,
    RevenueEntry,
]


async def validate_credentials(log: Logger, http: HTTPMixin, config: EndpointConfig):
    """Confirm the API token reads the configured account."""
    _authorize(http, config)

    try:
        await check_access(log, http, api_base_url(config.account_url))
    except HTTPError as err:
        if err.code in (401, 403):
            msg = (
                "Maxio Core rejected the API token. Confirm the token is correct, "
                f"active, and belongs to a user of this account.\n\n{err.message}"
            )
        elif err.code == 404:
            msg = (
                "No Maxio Core account answered at this address. Confirm the account "
                f"URL, including its namespace.\n\n{err.message}"
            )
        else:
            msg = f"Encountered an error validating credentials.\n\n{err.message}"
        raise ValidationError([msg])


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    """Every stream the connector exposes."""
    _authorize(http, config)
    base_url = api_base_url(config.account_url)

    return [
        *(
            change_tracked_resource(http, base_url, config.start_date, model)
            for model in CHANGE_TRACKED_STREAMS
        ),
        accounts_resource(http, base_url),
    ]


def change_tracked_resource(
    http: HTTPMixin,
    base_url: str,
    start_date: datetime,
    model: type[ChangeTrackedRecord],
) -> common.Resource:
    """A stream read incrementally by change timestamp, with a backfill, and
    with hard deletes from its `deleted/` list emitted as deletes."""
    records_url = f"{base_url}/{model.PATH}/"
    deletions_url = f"{base_url}/{model.PATH}/deleted/"

    def open(
        binding: CaptureBinding[ResourceConfigWithSchedule],
        binding_index: int,
        state: ResourceState,
        task: Task,
        _all_bindings: object,
    ):
        interval = binding.resourceConfig.interval
        open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes={
                CHANGES: functools.partial(
                    fetch_changes, http, records_url, model, interval
                ),
                DELETIONS: functools.partial(
                    fetch_changes, http, deletions_url, Deletion, interval
                ),
            },
            fetch_page=functools.partial(
                backfill_records, http, records_url, model, start_date
            ),
        )

    # As far back as the incremental task reads, so a change too recent to be
    # readable when the backfill ends is still ahead of the incremental cursor.
    cutoff = datetime.now(tz=UTC) - VISIBILITY_LAG

    return common.Resource(
        name=model.PATH,
        key=["/id"],
        model=model,
        open=open,
        initial_state=ResourceState(
            inc={
                CHANGES: ResourceState.Incremental(cursor=cutoff - TICK),
                DELETIONS: ResourceState.Incremental(cursor=cutoff - TICK),
            },
            backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
        ),
        initial_config=ResourceConfigWithSchedule(
            name=model.PATH,
            interval=INCREMENTAL_INTERVAL,
            schedule=CUSTOMERS_BACKFILL_SCHEDULE if model is Customer else "",
        ),
        schema_inference=True,
    )


def accounts_resource(http: HTTPMixin, base_url: str) -> common.Resource:
    def open(
        binding: CaptureBinding[ResourceConfigWithSchedule],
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
            fetch_snapshot=functools.partial(
                snapshot_accounts, http, f"{base_url}/{Account.PATH}/"
            ),
        )

    return common.SnapshotResource(
        name=Account.PATH,
        open=open,
        initial_config=ResourceConfigWithSchedule(
            name=Account.PATH, interval=SNAPSHOT_INTERVAL
        ),
    )


def _authorize(http: HTTPMixin, config: EndpointConfig) -> None:
    http.token_source = TokenSource(
        oauth_spec=None,
        credentials=config.credentials,
        authorization_token_type=AUTHORIZATION_TOKEN_TYPE,
    )
