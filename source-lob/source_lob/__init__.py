from collections.abc import Awaitable, Callable
from logging import Logger

from estuary_cdk.capture import (
    BaseCaptureConnector,
    Request,
    Task,
    common,
    request,
    response,
)
from estuary_cdk.flow import ConnectorSpec
from typing_extensions import override

from .api import LobHTTPMixin
from .models import ConnectorState, EndpointConfig, ResourceConfig
from .resources import all_resources, validate_credentials


class Connector(
    LobHTTPMixin,
    BaseCaptureConnector[EndpointConfig, ResourceConfig, ConnectorState],
):
    retain_projections = False

    @override
    def request_class(
        self,
    ) -> type[Request[EndpointConfig, ResourceConfig, ConnectorState]]:
        return Request[EndpointConfig, ResourceConfig, ConnectorState]

    @override
    async def spec(self, log: Logger, _: request.Spec) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            documentationUrl="https://go.estuary.dev/source-lob",
            resourceConfigSchema=ResourceConfig.model_json_schema(),
            resourcePathPointers=ResourceConfig.PATH_POINTERS,
        )

    @override
    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[ResourceConfig]:
        letters_available = await validate_credentials(log, self, discover.config)
        resources = await all_resources(
            log, self, discover.config, letters_available=letters_available
        )
        return common.discovered(resources)

    @override
    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, ResourceConfig],
    ) -> response.Validated:
        letters_available = await validate_credentials(log, self, validate.config)
        resources = await all_resources(
            log, self, validate.config, letters_available=letters_available
        )
        resolved = common.resolve_bindings(validate.bindings, resources)
        return common.validated(resolved)

    @override
    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, ResourceConfig, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        resources = await all_resources(log, self, open.capture.config)
        resolved = common.resolve_bindings(open.capture.bindings, resources)
        return common.open(open, resolved)
