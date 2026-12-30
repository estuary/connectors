from collections.abc import Awaitable, Callable
from logging import Logger
from typing import Any, override

import aiohttp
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

from .resources import all_resources, enabled_resources, validate_credentials
from .models import (
    ConnectorState,
    EndpointConfig,
    MarketoResourceConfig,
)


class Connector(
    BaseCaptureConnector[EndpointConfig, MarketoResourceConfig, ConnectorState],
):
    retain_projections = False

    def request_class(self):
        return Request[EndpointConfig, MarketoResourceConfig, ConnectorState]

    @override
    async def _establish_connection_and_get_response(
        self,
        log: Logger,
        url: str,
        method: str,
        params: dict[str, Any] | None,
        json: dict[str, Any] | None,
        form: dict[str, Any] | None,
        with_token: bool,
        headers: dict[str, Any],
        timeout: aiohttp.ClientTimeout | None,
    ) -> aiohttp.ClientResponse:
        """Removes the query string from the URL in a connection timeout's
        message. aiohttp quotes the request's full URL there, the CDK logs
        that message before each retry, and the Identity endpoint's query
        string holds the client secret. `url` has no query string."""
        try:
            return await super()._establish_connection_and_get_response(
                log, url, method, params, json, form, with_token, headers, timeout
            )
        except aiohttp.ConnectionTimeoutError:
            raise aiohttp.ConnectionTimeoutError(
                f"Connection timeout to host {url}"
            ) from None

    async def spec(self, log: Logger, _: request.Spec) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            documentationUrl="https://go.estuary.dev/source-marketo-native",
            resourceConfigSchema=MarketoResourceConfig.model_json_schema(),
            resourcePathPointers=MarketoResourceConfig.PATH_POINTERS,
        )

    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[MarketoResourceConfig]:
        resources = await all_resources(log, self, discover.config)
        return common.discovered(resources)

    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, MarketoResourceConfig],
    ) -> response.Validated:
        await validate_credentials(log, self, validate.config)
        resources = enabled_resources(self, validate.config, validate.bindings)
        resolved = common.resolve_bindings(validate.bindings, resources)
        return common.validated(resolved)

    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, MarketoResourceConfig, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        resources = enabled_resources(self, open.capture.config, open.capture.bindings)
        resolved = common.resolve_bindings(open.capture.bindings, resources)
        return common.open(open, resolved)
