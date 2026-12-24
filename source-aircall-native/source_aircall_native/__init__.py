from datetime import timedelta
from logging import Logger
from typing import Awaitable, Callable

from estuary_cdk.capture import (
    BaseCaptureConnector,
    Request,
    Task,
    common,
    request,
    response,
)
from estuary_cdk.capture.common import ResourceConfigWithSchedule
from estuary_cdk.flow import ConnectorSpec
from estuary_cdk.rate_limiter import GatedRateLimiter, RateLimiter
from estuary_cdk.rate_limiter.gates import MaxRequests, PauseWhenRateLimited
from typing_extensions import override

from .models import ConnectorState, EndpointConfig
from .resources import all_resources, validate_credentials

# Aircall allows about 60 requests per minute per company, and going over it
# blocks the company's API access for 60 seconds. Pacing requests up front
# avoids those lockouts, which back-off after a 429 keeps running into. The
# limit is shared with the company's other integrations, so the connector
# uses only half of it.
REQUESTS_PER_MINUTE = 30
BLOCK_DURATION = timedelta(seconds=60)


class Connector(
    BaseCaptureConnector[EndpointConfig, ResourceConfigWithSchedule, ConnectorState],
):
    retain_projections = False

    def request_class(self):
        return Request[EndpointConfig, ResourceConfigWithSchedule, ConnectorState]

    @override
    def build_rate_limiter(self, log: Logger, config: EndpointConfig) -> RateLimiter:
        return GatedRateLimiter(
            MaxRequests(REQUESTS_PER_MINUTE, per=timedelta(minutes=1)),
            PauseWhenRateLimited(default_pause=BLOCK_DURATION),
        )

    async def spec(self, _: request.Spec, logger: Logger) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            documentationUrl="https://go.estuary.dev/source-aircall-native",
            resourceConfigSchema=ResourceConfigWithSchedule.model_json_schema(),
            resourcePathPointers=ResourceConfigWithSchedule.PATH_POINTERS,
        )

    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[ResourceConfigWithSchedule]:
        resources = await all_resources(log, self, discover.config)
        return common.discovered(resources)

    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, ResourceConfigWithSchedule],
    ) -> response.Validated:
        await validate_credentials(log, self, validate.config)
        resources = await all_resources(log, self, validate.config)
        resolved = common.resolve_bindings(validate.bindings, resources)
        return common.validated(resolved)

    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, ResourceConfigWithSchedule, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        resources = await all_resources(log, self, open.capture.config)
        resolved = common.resolve_bindings(open.capture.bindings, resources)
        return common.open(open, resolved)
