from collections.abc import Awaitable, Callable
from logging import Logger
from typing import Any

from estuary_cdk.capture import (
    BaseCaptureConnector,
    Request,
    Task,
    common,
    request,
    response,
)
from estuary_cdk.flow import ConnectorSpec
from estuary_cdk.http import TokenSource

from .api import RequestPacer, RivoClient
from .models import SNAPSHOT_STREAMS, ConnectorState, EndpointConfig, ResourceConfig
from .resources import all_resources, starting_ids, validate_credentials

# Rivo expects the bare key, with no "Bearer". The lowercase header name keeps the
# CDK from warning about the missing prefix on every request.
AUTHORIZATION_HEADER = "authorization"

# Seconds. After 429s the CDK slows every request, up to 5 minutes apart, and takes
# hours to speed up again. `RequestPacer` already waits out a 429, so cap that.
MAX_CDK_DELAY = 2.0

SNAPSHOT_NAMES = {model.NAME for model in SNAPSHOT_STREAMS}


class Connector(
    BaseCaptureConnector[EndpointConfig, ResourceConfig, ConnectorState],
):
    def __init__(self) -> None:
        super().__init__()
        self._pacer = RequestPacer()

    async def _mixin_enter(self, _: Logger):
        # The CDK makes a new rate limiter here, so this is the first chance to cap it.
        await super()._mixin_enter(_)
        self.rate_limiter.MAX_DELAY = MAX_CDK_DELAY
        return self

    def _sign_in(self, config: EndpointConfig) -> RivoClient:
        """Use the configured API key for every request from here on."""
        self.token_source = TokenSource(
            oauth_spec=None,
            credentials=config.credentials,
            authorization_header=AUTHORIZATION_HEADER,
            authorization_token_type="",
        )
        return RivoClient(self, config.advanced.capture_discount_codes)

    async def _establish_connection_and_get_response(self, *args: Any, **kwargs: Any):
        # Paced here because the CDK's own retries go through it too.
        started = await self._pacer.wait()
        response = await super()._establish_connection_and_get_response(*args, **kwargs)
        self._pacer.record(response.status, started)
        return response

    def request_class(self):
        return Request[EndpointConfig, ResourceConfig, ConnectorState]

    async def spec(self, log: Logger, _: request.Spec) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            documentationUrl="https://go.estuary.dev/source-rivo",
            resourceConfigSchema=ResourceConfig.model_json_schema(),
            resourcePathPointers=ResourceConfig.PATH_POINTERS,
        )

    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[ResourceConfig]:
        client = self._sign_in(discover.config)
        await validate_credentials(log, client)
        return common.discovered(all_resources(client))

    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, ResourceConfig],
    ) -> response.Validated:
        client = self._sign_in(validate.config)
        await validate_credentials(log, client)
        resolved = common.resolve_bindings(validate.bindings, all_resources(client))
        return common.validated(resolved)

    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, ResourceConfig, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        for binding in open.capture.bindings:
            # A scheduled full read would reset a snapshot's row count, and with it the
            # record of which rows to delete. A snapshot reads the whole table each time
            # anyway, so drop the schedule before `common.open` acts on it.
            if binding.resourceConfig.name in SNAPSHOT_NAMES:
                binding.resourceConfig.schedule = ""

        client = self._sign_in(open.capture.config)
        start_ids = await starting_ids(log, client, open.capture.bindings, open.state)
        resolved = common.resolve_bindings(
            open.capture.bindings, all_resources(client, start_ids)
        )
        return common.open(open, resolved)
