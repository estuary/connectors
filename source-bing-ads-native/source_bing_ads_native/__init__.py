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
from estuary_cdk.capture.common import ResourceConfig

from .http import BingAdsHTTPMixin
from .resources import all_resources, validate_credentials, validate_custom_reports
from .models import (
    ConnectorState,
    EndpointConfig,
    OAUTH2_SPEC,
)


class Connector(
    BingAdsHTTPMixin,
    BaseCaptureConnector[EndpointConfig, ResourceConfig, ConnectorState],
):
    retain_projections = False

    def request_class(self):
        return Request[EndpointConfig, ResourceConfig, ConnectorState]

    async def spec(self, log: Logger, _: request.Spec) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            documentationUrl="https://go.estuary.dev/source-bing-ads-native",
            resourceConfigSchema=ResourceConfig.model_json_schema(),
            resourcePathPointers=ResourceConfig.PATH_POINTERS,
            oauth2=OAUTH2_SPEC,
        )

    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[ResourceConfig]:
        resources = await all_resources(log, self, discover.config)
        return common.discovered(resources)

    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, ResourceConfig],
    ) -> response.Validated:
        contexts = await validate_credentials(log, self, validate.config)

        # Before the resources are built, so that one error lists the
        # mistakes in the config and Microsoft's rejections together.
        last = validate.lastCapture
        await validate_custom_reports(
            log,
            self,
            validate.config,
            contexts,
            {b.resourceConfig.name: b.backfill for b in validate.bindings},
            last.config.config if last else None,
            {b.resourceConfig.name: b.backfill for b in last.bindings} if last else {},
        )

        resources = await all_resources(log, self, validate.config)
        resolved = common.resolve_bindings(validate.bindings, resources)
        return common.validated(resolved)

    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, ResourceConfig, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        resources = await all_resources(log, self, open.capture.config, opening=True)
        resolved = common.resolve_bindings(open.capture.bindings, resources)
        return common.open(open, resolved)
