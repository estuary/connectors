import asyncio
import functools
import re
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from logging import Logger

from estuary_cdk.capture import Task, common, request
from estuary_cdk.capture.common import ResourceState
from estuary_cdk.flow import CaptureBinding, OAuth2TokenFlowSpec, ValidationError
from estuary_cdk.http import HTTPError, HTTPMixin

from .api.activity_types import list_activity_types, snapshot_activity_types
from .api.assets import backfill_assets, fetch_assets
from .api.bulk_extract import (
    MAX_CONCURRENT_EXPORT_JOBS,
    SETTLE_LAG,
    backfill_activities,
    backfill_leads,
    fetch_activities,
    fetch_leads,
)
from .api.client import IDENTITY_TOKEN_PATH, MarketoTokenSource, base_url
from .models import (
    ASSET_MODELS,
    Activity,
    ActivityType,
    Asset,
    AssetRecord,
    EndpointConfig,
    Lead,
    MarketoResourceConfig,
)

# Each poll of the leads binding runs an export job with every field of each
# lead updated since the last poll, and Marketo limits how much a subscription
# can export in a day.
LEADS_INTERVAL = timedelta(hours=6)

ASSET_INTERVAL = timedelta(hours=1)

# Adobe says the activity type list "can typically be cached on the client
# side for a day or more".
ACTIVITY_TYPES_INTERVAL = timedelta(days=1)

# Each poll of an activity binding runs an export job, which counts toward
# the same daily limit as a poll of the leads binding.
ACTIVITY_INTERVAL = timedelta(hours=6)

# The `name` in every activity binding's resource config.
ACTIVITIES = "activities"

# Bulk Activity Extract can't export this activity type, so it gets no binding.
# Adobe's docs identify it by name only.
DELETE_LEAD_ACTIVITY_NAME = "Delete Lead"


def _token_source(config: EndpointConfig) -> MarketoTokenSource:
    return MarketoTokenSource(
        oauth_spec=OAuth2TokenFlowSpec(
            accessTokenUrlTemplate=f"{base_url(config.munchkin_id)}{IDENTITY_TOKEN_PATH}",
            accessTokenResponseMap={"access_token": "/access_token"},
        ),
        credentials=config.credentials,
    )


async def validate_credentials(log: Logger, http: HTTPMixin, config: EndpointConfig):
    """Checks the client ID and secret by asking Marketo for an access token."""
    http.token_source = _token_source(config)

    try:
        await http.token_source.fetch_token(log, http)
    except HTTPError as err:
        if err.code == 401:
            msg = f"Invalid credentials. Please confirm the provided Client ID and Client Secret are correct.\n\n{err.message}"
        else:
            msg = f"Encountered error validating credentials.\n\n{err.message}"

        raise ValidationError([msg])


def leads_resource(
    http: HTTPMixin,
    config: EndpointConfig,
    export_slots: asyncio.Semaphore,
) -> common.Resource:
    api_base_url = base_url(config.munchkin_id)

    def open(
        binding: CaptureBinding[MarketoResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[
            tuple[CaptureBinding[MarketoResourceConfig], common.Resource]
        ],
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_leads,
                http,
                api_base_url,
                export_slots,
                task.stopping.event,
                binding.resourceConfig.interval,
            ),
            fetch_page=functools.partial(
                backfill_leads,
                http,
                api_base_url,
                export_slots,
                task.stopping.event,
                config.start_date,
            ),
        )

    # The backfill's last range ends at the cutoff, and no range may end later
    # than `SETTLE_LAG` before the present.
    cutoff = datetime.now(tz=UTC).replace(microsecond=0) - SETTLE_LAG

    return common.Resource(
        name="leads",
        key=["/id"],
        model=Lead,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
        ),
        initial_config=MarketoResourceConfig(name="leads", interval=LEADS_INTERVAL),
        schema_inference=True,
    )


def _asset_resource(
    http: HTTPMixin,
    api_base_url: str,
    model: type[AssetRecord],
    cutoff: datetime,
) -> common.Resource:
    def open(
        binding: CaptureBinding[MarketoResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[
            tuple[CaptureBinding[MarketoResourceConfig], common.Resource]
        ],
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(fetch_assets, http, api_base_url, model),
            fetch_page=functools.partial(backfill_assets, http, api_base_url, model),
        )

    return common.Resource(
        name=model.NAME,
        key=["/id"],
        model=Asset,
        open=open,
        initial_state=ResourceState(
            # `backfill_assets` reads the assets updated before the cutoff and
            # `fetch_assets` reads those updated after its cursor, so the
            # cursor starts a second early to cover the cutoff itself.
            inc=ResourceState.Incremental(cursor=cutoff - timedelta(seconds=1)),
            backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
        ),
        initial_config=MarketoResourceConfig(name=model.NAME, interval=ASSET_INTERVAL),
        schema_inference=True,
    )


def asset_resources(http: HTTPMixin, config: EndpointConfig) -> list[common.Resource]:
    api_base_url = base_url(config.munchkin_id)
    cutoff = datetime.now(tz=UTC).replace(microsecond=0)

    resources: list[common.Resource] = []
    for model in ASSET_MODELS:
        resources.append(_asset_resource(http, api_base_url, model, cutoff))
    return resources


def activity_types_resource(
    http: HTTPMixin, api_base_url: str
) -> common.SnapshotResource:
    def open(
        binding: CaptureBinding[MarketoResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[
            tuple[CaptureBinding[MarketoResourceConfig], common.Resource]
        ],
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(
                snapshot_activity_types, http, api_base_url
            ),
        )

    return common.SnapshotResource(
        name="activity_types",
        open=open,
        initial_config=MarketoResourceConfig(
            name="activity_types", interval=ACTIVITY_TYPES_INTERVAL
        ),
    )


def activity_binding_names(activity_types: list[ActivityType]) -> dict[int, str]:
    """Maps each activity type's id to the name discovery recommends for its
    binding. Every name is unique."""
    names: dict[int, str] = {}
    for activity_type in activity_types:
        slug = re.sub(r"[^a-z0-9]+", "_", activity_type.name.lower()).strip("_")
        if slug:
            names[activity_type.id] = f"{ACTIVITIES}_{slug}"
        else:
            names[activity_type.id] = f"{ACTIVITIES}_{activity_type.id}"

    name_counts = Counter(names.values())
    for type_id, name in names.items():
        if name_counts[name] > 1:
            names[type_id] = f"{name}_{type_id}"

    if len(set(names.values())) != len(names):
        raise RuntimeError(
            "Two Marketo activity types would get the same binding name."
        )
    return names


def activity_resource(
    http: HTTPMixin,
    config: EndpointConfig,
    export_slots: asyncio.Semaphore,
    activity_type_id: int,
    name: str,
) -> common.Resource:
    api_base_url = base_url(config.munchkin_id)

    def open(
        binding: CaptureBinding[MarketoResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: list[
            tuple[CaptureBinding[MarketoResourceConfig], common.Resource]
        ],
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_activities,
                http,
                api_base_url,
                export_slots,
                task.stopping.event,
                binding.resourceConfig.interval,
                activity_type_id,
            ),
            fetch_page=functools.partial(
                backfill_activities,
                http,
                api_base_url,
                export_slots,
                task.stopping.event,
                config.start_date,
                activity_type_id,
            ),
        )

    cutoff = datetime.now(tz=UTC).replace(microsecond=0) - SETTLE_LAG

    return common.Resource(
        name=name,
        key=["/marketoGUID"],
        model=Activity,
        open=open,
        initial_state=ResourceState(
            inc=ResourceState.Incremental(cursor=cutoff),
            backfill=ResourceState.Backfill(cutoff=cutoff, next_page=None),
        ),
        initial_config=MarketoResourceConfig(
            name=ACTIVITIES,
            activityTypeId=str(activity_type_id),
            interval=ACTIVITY_INTERVAL,
        ),
        schema_inference=True,
    )


def _build_resources(
    http: HTTPMixin,
    config: EndpointConfig,
    activity_resource_names: dict[int, str],
) -> list[common.Resource]:
    """Builds the resources every capture has, then one activity resource for
    each entry of `activity_resource_names`. That dict maps an activity type's
    id to its resource's name.

    The leads and activity resources share `export_slots`, so the capture runs
    at most `MAX_CONCURRENT_EXPORT_JOBS` export jobs at once."""
    export_slots = asyncio.Semaphore(MAX_CONCURRENT_EXPORT_JOBS)

    resources: list[common.Resource] = [
        leads_resource(http, config, export_slots),
        *asset_resources(http, config),
        activity_types_resource(http, base_url(config.munchkin_id)),
    ]
    for activity_type_id, name in activity_resource_names.items():
        resources.append(
            activity_resource(http, config, export_slots, activity_type_id, name)
        )
    return resources


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    """Builds the resources discovery returns, which are the ones every capture
    has and one for each activity type Marketo lists except "Delete Lead"."""
    http.token_source = _token_source(config)

    activity_types = await list_activity_types(log, http, base_url(config.munchkin_id))
    exportable_types: list[ActivityType] = []
    for activity_type in activity_types:
        if activity_type.name != DELETE_LEAD_ACTIVITY_NAME:
            exportable_types.append(activity_type)

    return _build_resources(http, config, activity_binding_names(exportable_types))


def enabled_resources(
    http: HTTPMixin,
    config: EndpointConfig,
    bindings: Sequence[
        CaptureBinding[MarketoResourceConfig]
        | request.ValidateBinding[MarketoResourceConfig]
    ],
) -> list[common.Resource]:
    """Builds each binding's resource from the binding's own resource config,
    without asking Marketo which activity types exist."""
    http.token_source = _token_source(config)

    activity_resource_names: dict[int, str] = {}
    for binding in bindings:
        activity_type_id = binding.resourceConfig.activityTypeId
        # A binding whose id isn't a number gets no resource, so the CDK
        # reports that the binding's resource wasn't found.
        if activity_type_id is None or not activity_type_id.isdecimal():
            continue

        # The type's name isn't known here, and the CDK only reads a
        # resource's name during discovery.
        activity_resource_names[int(activity_type_id)] = (
            f"{ACTIVITIES}_{activity_type_id}"
        )

    return _build_resources(http, config, activity_resource_names)
