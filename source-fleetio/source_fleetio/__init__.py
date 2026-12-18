from logging import Logger
from typing import Any, Callable, Awaitable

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

from . import api
from .resources import (
    all_resources,
    discoverable_resources,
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

    # The CDK retries internally and doesn't read Retry-After. Pace each
    # attempt here, including retries (estuary_cdk/http.py:640).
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
        await api.PACER.wait()
        result = await super()._establish_connection_and_get_response(
            log, url, method, params, json, form, with_token, headers, timeout
        )
        if result.status == 429 and (value := result.headers.get("Retry-After")):
            api.PACER.retry_after(value)
        return result

    async def spec(self, log: Logger, _: request.Spec) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            documentationUrl="https://go.estuary.dev/source-fleetio",
            resourceConfigSchema=ResourceConfig.model_json_schema(),
            resourcePathPointers=ResourceConfig.PATH_POINTERS,
        )

    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[ResourceConfig]:
        resources = await discoverable_resources(log, self, discover.config)
        return common.discovered(resources)

    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, ResourceConfig],
    ) -> response.Validated:
        await validate_credentials(log, self, validate.config)
        resources = await all_resources(log, self, validate.config)
        resolved = common.resolve_bindings(validate.bindings, resources)
        await validate_bindings(log, self, validate.config, validate.bindings)
        return common.validated(resolved)

    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, ResourceConfig, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        resources = await all_resources(log, self, open.capture.config)
        resolved = common.resolve_bindings(open.capture.bindings, resources)
        return common.open(open, resolved)
