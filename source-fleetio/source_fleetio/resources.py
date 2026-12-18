from datetime import datetime, timedelta
import functools
from logging import Logger

from estuary_cdk.flow import CaptureBinding, ValidationError
from estuary_cdk.capture import common, request, Task
from estuary_cdk.http import HTTPMixin, TokenSource, HTTPError

from .models import (
    Accident,
    DEFAULT_INTERVAL,
    EndpointConfig,
    FleetioResource,
    IncrementalResource,
    INCREMENTAL_MODELS,
    ResourceConfig,
    ResourceState,
    RESOURCE_MODELS,
    SNAPSHOT_MODELS,
)
from .api import (
    SNAPSHOT_FETCHERS,
    backfill_resources,
    can_read,
    fetch_resources,
    horizon,
)

ONE_MICROSECOND = timedelta(microseconds=1)


def _set_token_source(http: HTTPMixin, config: EndpointConfig) -> None:
    http.token_source = TokenSource(
        oauth_spec=None,
        credentials=config.credentials,
        authorization_token_type="Token",
    )


async def validate_credentials(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> bool:
    """Validate the credentials and report whether the plan allows accidents."""
    _set_token_source(http, config)
    try:
        return await can_read(
            http, config.api_base_url, config.account_token, Accident, log
        )
    except HTTPError as err:
        if err.code == 401:
            msg = (
                "Invalid API key or account token. Please confirm both are correct "
                f"and that the API key is active.\n\n{err.message}"
            )
        else:
            msg = f"Encountered error validating credentials.\n\n{err.message}"
        raise ValidationError([msg]) from err


async def validate_bindings(
    log: Logger,
    http: HTTPMixin,
    config: EndpointConfig,
    bindings: list[request.ValidateBinding[ResourceConfig]],
):
    """Fail validation for enabled bindings the API key cannot read."""
    _set_token_source(http, config)
    models = {model.NAME: model for model in RESOURCE_MODELS}
    unreadable: list[str] = []

    for binding in bindings:
        name = binding.resourceConfig.path()[0]
        model = models.get(name)
        if model and not await can_read(
            http, config.api_base_url, config.account_token, model, log
        ):
            unreadable.append(name)

    if unreadable:
        raise ValidationError(
            [
                f"The API key can't read {', '.join(unreadable)}. Fleetio returns 403 "
                "for endpoints the account's plan or the key's user role doesn't "
                "include. Disable these bindings or use a key with access."
            ]
        )


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    _set_token_source(http, config)
    return [
        *(_incremental_resource(http, config, model) for model in INCREMENTAL_MODELS),
        *(_snapshot_resource(http, config, model) for model in SNAPSHOT_MODELS),
    ]


def _incremental_resource(
    http: HTTPMixin, config: EndpointConfig, model: type[IncrementalResource]
) -> common.Resource:
    def open_incremental(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: object,
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_changes=functools.partial(
                fetch_resources,
                model,
                http,
                config.api_base_url,
                config.account_token,
                binding.resourceConfig.interval,
            ),
            fetch_page=functools.partial(
                backfill_resources,
                model,
                http,
                config.api_base_url,
                config.account_token,
                config.start_date,
            ),
        )

    return common.Resource(
        name=model.NAME,
        key=["/id"],
        model=model,
        open=open_incremental,
        initial_state=_incremental_initial_state(config.start_date),
        initial_config=ResourceConfig(name=model.NAME, interval=DEFAULT_INTERVAL),
        schema_inference=True,
    )


def _incremental_initial_state(start_date: datetime) -> ResourceState:
    """Seed a new incremental binding. The incremental cursor starts just before
    cutoff (or start_date), and the backfill, if any, covers [start_date, cutoff)."""
    # Backfill excludes cutoff; incremental starts just before it, leaving
    # the same horizon() lag on both sides of the seam.
    cutoff = horizon()
    if start_date >= cutoff:
        return ResourceState(
            inc=ResourceState.Incremental(cursor=start_date - ONE_MICROSECOND),
        )
    return ResourceState(
        inc=ResourceState.Incremental(cursor=cutoff - ONE_MICROSECOND),
        backfill=ResourceState.Backfill(next_page=None, cutoff=cutoff),
    )


def _snapshot_resource(
    http: HTTPMixin, config: EndpointConfig, model: type[FleetioResource]
) -> common.Resource:
    def open_snapshot(
        binding: CaptureBinding[ResourceConfig],
        binding_index: int,
        state: ResourceState,
        task: Task,
        all_bindings: object,
    ):
        common.open_binding(
            binding,
            binding_index,
            state,
            task,
            fetch_snapshot=functools.partial(
                SNAPSHOT_FETCHERS[model.NAME],
                http,
                config.api_base_url,
                config.account_token,
            ),
        )

    return common.SnapshotResource(
        name=model.NAME,
        open=open_snapshot,
        initial_config=ResourceConfig(name=model.NAME, interval=DEFAULT_INTERVAL),
    )


async def discoverable_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[common.Resource]:
    """Omit streams whose endpoint returns 403; other failures abort discovery."""
    accidents_readable = await validate_credentials(log, http, config)
    resources = await all_resources(log, http, config)
    readable: set[str] = set()
    for model in RESOURCE_MODELS:
        if model is Accident:
            allowed = accidents_readable
        else:
            allowed = await can_read(
                http, config.api_base_url, config.account_token, model, log
            )
        if allowed:
            readable.add(model.NAME)
        else:
            log.info(
                "leaving out stream the API key can't read", {"stream": model.NAME}
            )

    return [resource for resource in resources if resource.name in readable]
