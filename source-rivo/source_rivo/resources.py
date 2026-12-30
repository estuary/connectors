"""Sets up each stream: how it finds new rows, changed rows and deletions.

- `customers`, `points_events` and `points_redemptions` find new rows by id. The last two
  read each row a second time an hour later, to catch any that showed up late. Changes to
  old rows only arrive with a full read.
- `referrals` follows `updated_at` for both, with a full read in case that misses some.
- `rewards`, `earning_rules` and `vip_tiers` are read whole every time, which also finds
  deletions. No other stream notices those.

A full read is the CDK's scheduled backfill: the whole table again, in its current state.
"""

import asyncio
import functools
from datetime import timedelta
from logging import Logger
from typing import Any

import aiohttp
from estuary_cdk.capture import Task, common
from estuary_cdk.capture.common import ResourceState
from estuary_cdk.flow import CaptureBinding, ValidationError
from estuary_cdk.http import HTTPError

from .api import (
    API,
    RivoClient,
    backfill_by_id,
    fetch_new_rows,
    fetch_window,
    settled_horizon,
)
from .models import (
    INTERVAL,
    SNAPSHOT_STREAMS,
    STREAMS_READ_BY_ID,
    ConnectorState,
    Referral,
    ResourceConfig,
    RivoObject,
)

# Daily at midnight UTC. Refunds, coupon use, revoked points and balance changes
# leave no updated time on a row, so only a full read finds them. Referrals do have
# one, but whether every change moves it is unproven, so they get a full read too.
DEFAULT_SCHEDULE = "0 0 * * *"

# Subtask names, which are part of the persisted state.
REALTIME = "realtime"
LOOKBACK = "lookback"

# How long a points event or redemption can take to show up after its
# `applied_at` and still be caught without waiting for the full read.
LOOKBACK_LAG = timedelta(hours=1)

# Referrals updated this recently wait for the next poll, so one that is still
# being written when the window is read isn't skipped.
REFERRALS_LAG = timedelta(minutes=1)

# Seconds. Someone is waiting on the key check, and the CDK retries a 5xx or a 429
# for as long as it takes.
CREDENTIALS_TIMEOUT = 60

type RivoResource = common.Resource[Any, ResourceConfig, ResourceState]


async def validate_credentials(log: Logger, client: RivoClient) -> None:
    """Confirm the API key is accepted by Rivo."""
    try:
        async with asyncio.timeout(CREDENTIALS_TIMEOUT):
            await client.http.request(log, f"{API}/shop")
    except HTTPError as err:
        if err.code == 401:
            msg = f"Invalid API key. Please confirm the provided Rivo API key is correct.\n\n{err.message}"
        else:
            msg = f"Encountered error validating credentials.\n\n{err.message}"
        raise ValidationError([msg]) from err
    except (TimeoutError, OSError, aiohttp.ClientError) as err:
        msg = (
            "Rivo didn't confirm the API key in time. It may be down, limiting requests, "
            "or unreachable. Please try again in a few minutes."
        )
        raise ValidationError([msg]) from err


def _saved_realtime_id(state: ConnectorState, state_key: str) -> int | None:
    saved = state.bindingStateV1.get(state_key)
    realtime = (
        saved.inc.get(REALTIME) if saved and isinstance(saved.inc, dict) else None
    )
    if realtime is None:
        return None
    assert isinstance(realtime.cursor, int)
    return realtime.cursor


async def starting_ids(
    log: Logger,
    client: RivoClient,
    bindings: list[CaptureBinding[ResourceConfig]],
    state: ConnectorState,
) -> dict[str, int]:
    """Return the id that each bound stream read by id starts from.

    A binding that has run before starts from its saved cursor. Starting from the
    newest id instead would leave rows made during an outage to the end of the full
    read, and would need a request, so one failing endpoint would hold up them all.
    """
    models = {model.NAME: model for model in STREAMS_READ_BY_ID}
    ids: dict[str, int] = {}
    for binding in bindings:
        if (model := models.get(binding.resourceConfig.name)) is None:
            continue
        start_id = _saved_realtime_id(state, binding.stateKey)
        if start_id is None:
            start_id = await client.newest_id(model, log.getChild(model.NAME))
        ids[model.NAME] = start_id
    return ids


def _by_id_resource(
    client: RivoClient, model: type[RivoObject], start_id: int
) -> RivoResource:
    initial_inc: dict[str, ResourceState.Incremental | None] = {
        REALTIME: ResourceState.Incremental(cursor=start_id)
    }
    if model.TIME_FILTER:
        initial_inc[LOOKBACK] = ResourceState.Incremental(
            cursor=settled_horizon(LOOKBACK_LAG)
        )

    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: Any,
    ) -> None:
        fetch_changes: dict[str, Any] = {
            REALTIME: functools.partial(fetch_new_rows, client, model)
        }
        if model.TIME_FILTER:
            # Reads every row a second time once it is `LOOKBACK_LAG` old, along with
            # any that appeared after `fetch_new_rows` had passed their id.
            fetch_changes[LOOKBACK] = functools.partial(
                fetch_window,
                client,
                model,
                LOOKBACK_LAG,
                binding.resourceConfig.interval,
            )

        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=fetch_changes,
            fetch_page=functools.partial(backfill_by_id, client, model),
        )

    return common.Resource(
        name=model.NAME,
        key=["/id"],
        model=model,
        open=open,
        # `backfill_by_id` stops at the id where the realtime subtask starts.
        initial_state=ResourceState(
            inc=initial_inc,
            backfill=ResourceState.Backfill(cutoff=start_id, next_page=None),
        ),
        initial_config=ResourceConfig(
            name=model.NAME, interval=INTERVAL, schedule=DEFAULT_SCHEDULE
        ),
        schema_inference=True,
    )


def _referrals_resource(client: RivoClient) -> RivoResource:
    cutoff = settled_horizon(REFERRALS_LAG)

    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: Any,
    ) -> None:
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_window,
                client,
                Referral,
                REFERRALS_LAG,
                binding.resourceConfig.interval,
            ),
            fetch_page=functools.partial(backfill_by_id, client, Referral),
        )

    return common.Resource(
        name=Referral.NAME,
        key=["/id"],
        model=Referral,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
        ),
        initial_config=ResourceConfig(
            name=Referral.NAME, interval=INTERVAL, schedule=DEFAULT_SCHEDULE
        ),
        schema_inference=True,
    )


def _snapshot_resource(client: RivoClient, model: type[RivoObject]) -> RivoResource:
    def open(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: Any,
    ) -> None:
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(client.rows, model),
        )

    return common.SnapshotResource(
        name=model.NAME,
        open=open,
        initial_config=ResourceConfig(name=model.NAME, interval=INTERVAL),
    )


def all_resources(
    client: RivoClient, start_ids: dict[str, int] | None = None
) -> list[RivoResource]:
    """List every stream.

    `start_ids` places the starting cursors, so it is needed to open a capture
    but not to discover or validate one. A full read restarts from these cursors
    too, and covers every id up to them, so none fall in between.
    """
    ids = start_ids or {}

    return [
        *(
            _by_id_resource(client, model, ids.get(model.NAME, 0))
            for model in STREAMS_READ_BY_ID
        ),
        _referrals_resource(client),
        *(_snapshot_resource(client, model) for model in SNAPSHOT_STREAMS),
    ]
