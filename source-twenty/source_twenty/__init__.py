"""Captures active Twenty objects over the REST API. System and remote objects
are left out, except the noteTargets and taskTargets join objects.

Reading order: models.py (config, record and cursor models), resources.py
(credential and binding checks, discovery, wiring each object to the CDK),
then api.py (paged requests; backfill_records and fetch_records yield the
cursors the CDK saves). Each object runs a backfill of rows with updatedAt
before a cutoff, and beside it incremental windows of updatedAt from that
cutoff up to now minus api.LAG.
"""

from logging import Logger
from typing import Callable, Awaitable

from estuary_cdk.flow import (
    ConnectorSpec,
)
from estuary_cdk.capture import (
    BaseCaptureConnector,
    Request,
    Task,
    common,
    request,
    response,
)

from .resources import (
    all_resources,
    disable_unreadable_resources,
    enabled_resources,
    validate_bindings,
    validate_credentials,
)
from .models import (
    ConnectorState,
    EndpointConfig,
    ResourceConfig,
)


class Connector(
    BaseCaptureConnector[EndpointConfig, ResourceConfig, ConnectorState],
):
    retain_projections = False

    def request_class(self):
        return Request[EndpointConfig, ResourceConfig, ConnectorState]

    async def spec(self, log: Logger, _: request.Spec) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            documentationUrl="https://go.estuary.dev/source-twenty",
            resourceConfigSchema=ResourceConfig.model_json_schema(),
            resourcePathPointers=ResourceConfig.PATH_POINTERS,
        )

    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[ResourceConfig]:
        await validate_credentials(log, self, discover.config)
        resources = await all_resources(log, self, discover.config)
        resources = await disable_unreadable_resources(
            log, self, discover.config, resources
        )
        return common.discovered(resources)

    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, ResourceConfig],
    ) -> response.Validated:
        await validate_credentials(log, self, validate.config)
        resources = await all_resources(log, self, validate.config)
        await validate_bindings(
            log, self, validate.config, validate.bindings, resources
        )
        resolved = common.resolve_bindings(validate.bindings, resources)
        return common.validated(resolved)

    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, ResourceConfig, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        resources = await enabled_resources(
            log, self, open.capture.config, open.capture.bindings
        )
        resolved = common.resolve_bindings(open.capture.bindings, resources)
        return common.open(open, resolved)
