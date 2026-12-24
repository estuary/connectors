import abc
import asyncio
import json
import os
import sys
from collections.abc import Awaitable
from datetime import UTC, date, datetime, timedelta
from typing import Any, BinaryIO, Callable, Generic

from pydantic import BaseModel

from estuary_cdk.capture.connector_status import ConnectorStatus

from .. import BaseConnector, Stopped
from ..feature_flags import feature_flags_config
from ..flow import (
    ConnectorSpec,
    EndpointConfig,
    ResourceConfig,
    RotatingOAuth2Credentials,
)
from ..http import HTTPMixin, TokenSource
from ..logger import FlowLogger
from ..rate_limiter import AdaptiveDelayRateLimiter, RateLimiter
from ..utils import format_error_message, get_running_tasks_info, sort_dict
from . import Request, Response, Task, request, response
from ._emit import emit_bytes
# Package-internal TypeVar, shared across this package's modules.
from .common import _ConnectorState  # pyright: ignore[reportPrivateUsage]
from .task import serialize_response
from .transactor import Transactor

# Default encryption service URL, can be overridden via ENCRYPTION_URL environment variable
# for local testing with docker gateway addresses like http://172.18.0.1:port
ENCRYPTION_URL = os.getenv("ENCRYPTION_URL") or "https://config-encryption.estuary.dev/v1/encrypt-config"


PERIODIC_RESTART_INTERVAL = 24 * 60 * 60  # 24 hours
GRACEFUL_SHUTDOWN_TIMEOUT = 30 * 60  # 30 minutes
TASK_CANCELLATION_TIMEOUT = 5 * 60  # 5 minutes
WEBHOOK_SHUTDOWN_TIMEOUT = 60  # 1 minute


class TerminateTaskGroup(Exception):
    """Exception raised to terminate a task group."""
    pass


async def force_terminate_task_group():
    """Used to force termination of a task group."""
    raise TerminateTaskGroup()


def _resolve_feature_flags(
    config: object, created_at: date | None
) -> dict[str, bool] | None:
    """Resolve the feature flags of a connector whose `advanced` config is a
    FeatureFlagsConfig. Other connectors are left alone."""
    advanced = feature_flags_config(config)
    if advanced is None:
        return None
    return advanced.resolve_feature_flags(created_at)


class BaseCaptureConnector(
    BaseConnector[Request[EndpointConfig, ResourceConfig, _ConnectorState]],
    HTTPMixin,
    Generic[EndpointConfig, ResourceConfig, _ConnectorState],
    metaclass=abc.ABCMeta,
):
    output: BinaryIO = sys.stdout.buffer

    _transactor: Transactor
    """Constructed during `open`. Coordinates stdout writes for every Task and,
    when the capture has at least one binding requiring Flow's explicit
    Acknowledge protocol, lets ACK-requiring Tasks block their checkpoints
    until Flow confirms persistence."""

    @abc.abstractmethod
    async def spec(self, log: FlowLogger, _: request.Spec) -> ConnectorSpec:
        raise NotImplementedError()

    @abc.abstractmethod
    async def discover(
        self,
        log: FlowLogger,
        discover: request.Discover[EndpointConfig],
    ) -> response.Discovered[ResourceConfig]:
        raise NotImplementedError()

    @abc.abstractmethod
    async def validate(
        self,
        log: FlowLogger,
        validate: request.Validate[EndpointConfig, ResourceConfig],
    ) -> response.Validated:
        raise NotImplementedError()

    async def apply(
        self,
        log: FlowLogger,
        apply: request.Apply[EndpointConfig, ResourceConfig],
    ) -> response.Applied:
        return response.Applied(actionDescription="")

    @abc.abstractmethod
    async def open(
        self,
        log: FlowLogger,
        open: request.Open[EndpointConfig, ResourceConfig, _ConnectorState],
    ) -> tuple[response.Opened, Callable[[Task], Awaitable[None]]]:
        raise NotImplementedError()

    async def update_config(
        self,
        log: FlowLogger,
        config: EndpointConfig,
    ) -> tuple[str, EndpointConfig] | None:
        """Hook for connectors to update their endpoint config after receiving
        an Open RPC but before responding with Opened.

        Returns (message, updated_config) to trigger encryption and a configUpdate
        event, or None to leave the config unchanged. This is commonly used for
        migrating configs from a legacy format or setting feature flags on existing captures.
        """
        return None # No-op by default.

    def build_rate_limiter(
        self,
        log: FlowLogger,
        config: EndpointConfig,
    ) -> RateLimiter:
        """Hook for connectors to choose the rate limiter their requests go
        through. The default is an AdaptiveDelayRateLimiter.

        Override it for a limit that all of the capture's requests share.
        Requests with their own limit, such as one endpoint's or one account's,
        go through a scoped session from `with_rate_limiter` instead, and every
        other request goes through this rate limiter.

        It's called once for each Discover, Validate, and Open before the
        connector's handler for that request runs, and its result becomes
        `self.rate_limiter`. On Open it's called after `update_config`, so a
        request made inside `update_config` goes through the default.

        Nothing else calls it. A test that sends requests without handling a
        Discover, Validate, or Open goes through the default unless it assigns
        `self.rate_limiter` itself.
        """
        return AdaptiveDelayRateLimiter()

    async def acknowledge(self, acknowledge: request.Acknowledge) -> None:
        self._transactor.deliver_ack(acknowledge.checkpoints)

    async def handle(
        self,
        log: FlowLogger,
        request: Request[EndpointConfig, ResourceConfig, _ConnectorState],
    ) -> None:

        if spec := request.spec:
            response = await self.spec(log, spec)
            response.protocol = 3032023
            await self._emit(Response(spec=response))

        elif discover := request.discover:
            _resolve_feature_flags(discover.config, discover.createdAt)
            self.rate_limiter = self.build_rate_limiter(log, discover.config)
            await self._emit(Response(discovered=await self.discover(log, discover)))

        elif validate := request.validate_:
            # A task that has never been published has no last capture, and so
            # no creation date yet.
            last_capture = validate.lastCapture
            _resolve_feature_flags(
                validate.config, last_capture.createdAt if last_capture else None
            )
            self.rate_limiter = self.build_rate_limiter(log, validate.config)
            await self._emit(Response(validated=await self.validate(log, validate)))

        elif apply := request.apply:
            _resolve_feature_flags(apply.capture.config, apply.capture.createdAt)
            await self._emit(Response(applied=await self.apply(log, apply)))

        elif open := request.open:
            updated = await self.update_config(log, open.capture.config)
            if updated is not None:
                message, updated_config = updated
                open.capture.config = updated_config
                encrypted_config = await self._encrypt_config(log, updated_config)
                log.event.config_update(message, encrypted_config)

            # Resolved after update_config, which may replace the config.
            flags = _resolve_feature_flags(open.capture.config, open.capture.createdAt)
            if flags is not None:
                log.info(
                    "resolved feature flags",
                    {"flags": flags, "created_at": open.capture.createdAt},
                )

            self.rate_limiter = self.build_rate_limiter(log, open.capture.config)
            opened, capture = await self.open(log, open)
            await self._emit(Response(opened=opened))

            self._transactor = Transactor(
                self.output,
                requires_explicit_acks=opened.explicitAcknowledgements,
            )

            stopping = Task.Stopping()

            async def periodic_stop() -> None:
                """Trigger graceful shutdown after 24 hours of continuous operation."""
                await asyncio.sleep(PERIODIC_RESTART_INTERVAL)
                stopping.event.set()

            async def enforce_shutdown(tg: asyncio.TaskGroup) -> None:
                """
                Enforce shutdown completion after stopping.event is set.

                This handles shutdown triggered by any source: periodic_stop,
                stream exceptions, or any other code that sets stopping.event.
                """
                _ = await stopping.event.wait()

                log.debug("Waiting for graceful exit.")

                await asyncio.sleep(GRACEFUL_SHUTDOWN_TIMEOUT)

                current_task = asyncio.current_task()
                task_infos = get_running_tasks_info(
                    exclude_tasks={current_task} if current_task else None
                )

                if not task_infos:
                    return

                log.warning(
                    f"Graceful exit has not finished in {GRACEFUL_SHUTDOWN_TIMEOUT // 60} minutes. Cancelling capture tasks.",
                    {
                        "running_task_count": len(task_infos),
                        "running_tasks": [
                            {
                                "task_name": info.task_name,
                                "coro_name": info.coro_name,
                                "stack_trace": info.stack_trace,
                            }
                            for info in task_infos
                        ],
                    },
                )

                # Terminate the task group, which will cancel all its tasks.
                tg.create_task(force_terminate_task_group())

                await asyncio.sleep(TASK_CANCELLATION_TIMEOUT)

                task_infos = get_running_tasks_info(
                    exclude_tasks={current_task} if current_task else None
                )

                if task_infos:
                    log.error(
                        f"Capture tasks did not respond to cancellation after {TASK_CANCELLATION_TIMEOUT // 60} minutes. Forcing exit.",
                        {
                            "running_task_count": len(task_infos),
                            "running_tasks": [
                                {
                                    "task_name": info.task_name,
                                    "coro_name": info.coro_name,
                                    "stack_trace": info.stack_trace,
                                }
                                for info in task_infos
                            ],
                        },
                    )
                    os._exit(1)

            # Rotate OAuth2 tokens for credentials with periodically expiring tokens.
            if isinstance(self.token_source, TokenSource) and isinstance(
                self.token_source.credentials, RotatingOAuth2Credentials
            ):
                await self._rotate_oauth2_tokens(log, open)

            # Gracefully exit after a moderate period of time.
            # We don't do this within the TaskGroup because we don't
            # want to block on it.
            periodic_stop_task = asyncio.create_task(periodic_stop())
            enforce_shutdown_task: asyncio.Task[None] | None = None

            try:
                async with asyncio.TaskGroup() as tg:
                    # Start enforce_shutdown after tg is available
                    enforce_shutdown_task = asyncio.create_task(enforce_shutdown(tg))

                    task = Task(
                        log.getChild("capture"),
                        ConnectorStatus(log, stopping),
                        "capture",
                        self.output,
                        stopping,
                        tg,
                        self._transactor,
                        catalog_task_name=open.capture.name,
                    )

                    message = "Capture started."
                    if len(open.capture.bindings) < 1:
                        message += " No bindings are enabled."
                    log.event.status(message)

                    await capture(task)
            except* TerminateTaskGroup:
                pass  # Expected when enforce_shutdown terminates the task group

            # TaskGroup exited = all non-webhook tasks done.
            # Signal webhook server to drain and shut down.
            if stopping.webhook_task:
                stopping.webhook_event.set()
                try:
                    await asyncio.wait_for(
                        stopping.webhook_task, timeout=WEBHOOK_SHUTDOWN_TIMEOUT
                    )
                except asyncio.TimeoutError:
                    log.error(
                        f"Webhook server did not shut down in {WEBHOOK_SHUTDOWN_TIMEOUT // 60} minutes. Forcing exit."
                    )
                    os._exit(1)

            # Cancel the background tasks if capture exited gracefully
            # before the shutdown timeout.
            _ = periodic_stop_task.cancel()
            if enforce_shutdown_task is not None:
                _ = enforce_shutdown_task.cancel()

            # When capture() completes, the connector exits.
            if stopping.first_error:
                msg = format_error_message(stopping.first_error)

                raise Stopped(f"Task {stopping.first_error_task}: {msg}")
            else:
                raise Stopped(None)

        elif acknowledge := request.acknowledge:
            await self.acknowledge(acknowledge)

        else:
            raise RuntimeError("malformed request", request)

    async def _emit(
        self, response: Response[EndpointConfig, ResourceConfig, _ConnectorState]
    ):
        await emit_bytes(serialize_response(response) + b"\n", self.output)

    async def _encrypt_config(
        self,
        log: FlowLogger,
        config: EndpointConfig,
    ) -> dict[str, Any]:
        assert isinstance(config, BaseModel)

        # mode="json" converts Python-specific concepts (like datetimes) to valid JSON.
        # include=config.model_fields_set ensures only the fields that are explicitly set on the
        # model. This means any default values that are set are included, but any fields that are unset
        # & fallback to some default value are left unset.
        unencrypted_config = config.model_dump(
            mode="json", include=config.model_fields_set
        )

        body = {
            # Flow always sorts object properties lexicographically. This keeps a consistent property
            # ordering when encrypting, and `sops` relies on encountered property order when computing
            # the HMAC portion of the `sops` stanza. To align with Flow's sorting behavior, connectors
            # also sort the config's properties before submitting the config to be encrypted.
            "config": sort_dict(unencrypted_config),
            "schema": config.model_json_schema(),
        }

        encrypted_config = await self.with_rate_limiter(
            self.internal_rate_limiter
        ).request(log, ENCRYPTION_URL, "POST", json=body, with_token=False)

        return json.loads(encrypted_config.decode("utf-8"))

    async def _rotate_oauth2_tokens(
        self,
        log: FlowLogger,
        open: request.Open[EndpointConfig, ResourceConfig, _ConnectorState],
    ):
        assert isinstance(self.token_source, TokenSource)
        assert isinstance(self.token_source.credentials, RotatingOAuth2Credentials)

        now = datetime.now(tz=UTC)
        access_token_expiration = self.token_source.credentials.access_token_expires_at

        # Rotate tokens if the access token has expired / will expire in the next 5 minutes.
        if access_token_expiration < now + timedelta(minutes=5):
            # Exchange for new access token & refresh token.
            log.info("Attempting to rotate OAuth2 tokens.")
            token_exchange_response = await self.token_source.initialize_oauth2_tokens(
                log, self.with_rate_limiter(self.internal_rate_limiter)
            )

            # Replace tokens in the config.
            credentials = self.token_source.credentials
            credentials.access_token = token_exchange_response.access_token
            credentials.refresh_token = token_exchange_response.refresh_token
            credentials.access_token_expires_at = now + timedelta(
                seconds=token_exchange_response.expires_in
            )

            # Encrypt the updated config and emit an event telling the control plane to publish a new spec.
            encrypted_config = await self._encrypt_config(log, open.capture.config)
            log.event.config_update(
                "Rotating OAuth2 tokens in endpoint config.", encrypted_config
            )
