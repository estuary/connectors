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
from estuary_cdk.flow import ConnectorSpec

from .models import AmazonResourceConfig, ConnectorState, EndpointConfig
from .resources import (
    all_resources,
    fill_new_order_tables,
    validate_bindings,
    validate_credentials,
)


class Connector(
    BaseCaptureConnector[EndpointConfig, AmazonResourceConfig, ConnectorState],
):
    def request_class(self):
        return Request[EndpointConfig, AmazonResourceConfig, ConnectorState]

    async def spec(self, log: Logger, _: request.Spec) -> ConnectorSpec:
        return ConnectorSpec(
            configSchema=EndpointConfig.model_json_schema(),
            oauth2=None,
            documentationUrl="https://go.estuary.dev/source-amazon-selling-partner",
            resourceConfigSchema=AmazonResourceConfig.model_json_schema(),
            resourcePathPointers=AmazonResourceConfig.PATH_POINTERS,
        )

    async def discover(
        self, log: Logger, discover: request.Discover[EndpointConfig]
    ) -> response.Discovered[AmazonResourceConfig]:
        resources = await all_resources(log, self, discover.config)
        return common.discovered(resources)

    async def validate(
        self,
        log: Logger,
        validate: request.Validate[EndpointConfig, AmazonResourceConfig],
    ) -> response.Validated:
        await validate_credentials(log, self, validate.config)
        resources = await all_resources(log, self, validate.config)
        resolved = common.resolve_bindings(validate.bindings, resources)
        validate_bindings(validate.config, resolved)
        return common.validated(resolved)

    async def open(
        self,
        log: Logger,
        open: request.Open[EndpointConfig, AmazonResourceConfig, ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        resources = await all_resources(log, self, open.capture.config)
        resolved = common.resolve_bindings(open.capture.bindings, resources)
        order_tables_state = fill_new_order_tables(log, open)
        opened, run = common.open(open, resolved)
        if order_tables_state is None:
            return opened, run

        async def save_then_run(task: Task) -> None:
            await task.checkpoint(order_tables_state)
            await run(task)

        return opened, save_then_run
