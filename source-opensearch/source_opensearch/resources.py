import asyncio
import functools
from contextlib import aclosing
from dataclasses import dataclass
from datetime import timedelta
from logging import Logger
from typing import Any

import aiohttp

from estuary_cdk.capture import Task, common
from estuary_cdk.flow import BasicAuth, CaptureBinding, ValidationError
from estuary_cdk.http import HTTPMixin, TokenSource

from .api import SweepFailed, fetch_documents, list_indices
from .models import (
    ConnectorState,
    Document,
    EndpointConfig,
    IndexMappings,
    MappingProperty,
    ResourceConfig,
    ResourceState,
)


MAX_SWEEP_ATTEMPTS = 3
SWEEP_RETRY_DELAY = 1


@dataclass(kw_only=True)
class OpenSearchResource(common.Resource):
    mappings: IndexMappings


async def configure_http(http: HTTPMixin, config: EndpointConfig) -> None:
    http.token_source = TokenSource(
        oauth_spec=None,
        credentials=BasicAuth(
            username=config.username,
            password=config.password,
        ),
    )
    await http.inner.close()
    http.inner = aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=not config.insecure_skip_verify),
    )


def document_schema(mappings: IndexMappings, index_ignore_malformed: bool = False) -> dict[str, Any]:
    schema = Document.model_json_schema(mode="serialization")
    schema["properties"].update(
        {
            name: _property_schema(field, index_ignore_malformed)
            for name, field in mappings.properties.items()
            if name != "_meta"
        }
    )
    return schema


def validate_resource(config: ResourceConfig, mappings: IndexMappings) -> None:
    if not mappings.source.enabled:
        raise ValidationError([f"Index '{config.index}' must have _source enabled."])
    if mappings.routing_required:
        raise ValidationError([f"Index '{config.index}' requires custom routing, which is not supported."])

    properties = mappings.properties
    parts = config.cursor_field.split(".")
    field = properties.get(config.cursor_field)
    for position, part in enumerate(parts):
        if field is not None:
            break
        parent = properties.get(part)
        if parent is None or not parent.enabled or parent.type == "nested":
            break
        if position == len(parts) - 1:
            field = parent
        else:
            properties = parent.properties
            field = properties.get(".".join(parts[position + 1:]))

    if field is None or field.type != "date" or not field.doc_values:
        raise ValidationError([
            f"Index '{config.index}' cursor '{config.cursor_field}' must be a sortable "
            "date field with doc values. Configure cursor_field for this binding."
        ])


def open_binding(
    http: HTTPMixin,
    url: str,
    advanced: EndpointConfig.Advanced,
    binding: CaptureBinding[ResourceConfig],
    binding_index: int,
    state: ResourceState,
    task: Task,
    all_bindings: list,
) -> None:
    task.connector_status.inc_binding_count()

    async def capture(task: Task) -> None:
        config = binding.resourceConfig
        attempts = 0
        cursor = state.cursor
        if cursor is not None and state.cursor_field is not None and state.cursor_field != config.cursor_field:
            task.log.warning(
                "Cursor field changed. Restarting capture with a full sweep.",
                {"index": config.index, "saved_field": state.cursor_field, "cursor_field": config.cursor_field},
            )
            cursor = None
        backfilling = cursor is None
        if backfilling:
            task.connector_status.inc_backfilling(binding_index)

        while not task.stopping.event.is_set():
            maximum = cursor
            count = 0
            try:
                async with aclosing(fetch_documents(
                    http, url, config.index, config.cursor_field, advanced.page_size, task.log,
                    cursor, advanced.lookback,
                )) as sweep:
                    async for item in sweep:
                        if isinstance(item, Document):
                            task.captured(binding_index, item)
                            count += 1
                        else:
                            maximum = item
            except SweepFailed:
                task.reset()
                attempts += 1
                if attempts >= MAX_SWEEP_ATTEMPTS:
                    raise
                task.log.warning(
                    "Restarting incomplete sweep from the committed cursor.",
                    {"index": config.index, "attempt": attempts},
                    exc_info=True,
                )
                await _wait_for_poll(task, SWEEP_RETRY_DELAY)
                continue
            except BaseException:
                task.reset()
                raise

            # PIT IDs and pagination positions must never cross a checkpoint.
            await task.checkpoint(ConnectorState(bindingStateV1={
                binding.stateKey: ResourceState(cursor=maximum, cursor_field=config.cursor_field),
            }))
            cursor = maximum
            attempts = 0
            task.log.info("Captured index sweep.", {"index": config.index, "documents": count})
            if backfilling:
                task.connector_status.dec_backfilling(binding_index)
                backfilling = False

            await _wait_for_poll(task, config.interval.total_seconds())

    task.spawn_child(binding.resourceConfig.index, capture)


async def _wait_for_poll(task: Task, delay: float) -> None:
    try:
        await asyncio.wait_for(task.stopping.event.wait(), timeout=delay)
    except TimeoutError:
        pass


async def all_resources(
    log: Logger, http: HTTPMixin, config: EndpointConfig
) -> list[OpenSearchResource]:
    await configure_http(http, config)
    indices = await list_indices(log, http, config.url)

    return [
        OpenSearchResource(
            name=name,
            key=["/_meta/id"],
            model=common.Resource.FixedSchema(
                document_schema(metadata.mappings, metadata.settings.ignore_malformed)
            ),
            open=functools.partial(open_binding, http, config.url, config.advanced),
            initial_state=ResourceState(),
            # Explicit defaults survive the CDK's exclude_unset serialization.
            initial_config=ResourceConfig(
                name=name,
                index=name,
                cursor_field="updated_at",
                interval=timedelta(minutes=5),
            ),
            schema_inference=True,
            mappings=metadata.mappings,
        )
        for name, metadata in sorted(indices.items())
    ]


# Field types the index-level index.mapping.ignore_malformed setting applies to.
IGNORE_MALFORMED_TYPES = (
    "byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double",
    "scaled_float", "date", "date_nanos", "ip", "geo_point", "geo_shape",
)


def _property_schema(field: MappingProperty, index_ignore_malformed: bool) -> dict[str, Any]:
    ignore_malformed = field.ignore_malformed
    if ignore_malformed is None:
        ignore_malformed = index_ignore_malformed and field.type in IGNORE_MALFORMED_TYPES
    if not field.enabled or ignore_malformed:
        return {}
    if field.type in ("object", "nested") or field.properties:
        scalar: dict[str, Any] = {
            "type": ["object", "null"],
            "properties": {
                name: _property_schema(child, index_ignore_malformed)
                for name, child in field.properties.items()
            },
            "additionalProperties": True,
        }
    elif field.type in ("byte", "short", "integer", "long", "unsigned_long"):
        scalar = {"type": ["number", "string", "null"]}
    elif field.type in ("half_float", "float", "double", "scaled_float"):
        scalar = {"type": ["number", "string", "null"]}
    elif field.type == "boolean":
        scalar = {"type": ["boolean", "string", "null"]}
    elif field.type in ("date", "date_nanos"):
        # Dates in _source may use custom formats or numeric epoch values.
        scalar = {"type": ["string", "number", "null"]}
    elif field.type in ("text", "keyword", "wildcard", "constant_keyword"):
        scalar = {"type": ["string", "number", "boolean", "null"]}
    elif field.type in ("ip", "binary"):
        scalar = {"type": ["string", "null"]}
    else:
        return {}

    scalar_or_array = {**scalar, "type": [*scalar["type"], "array"]}
    return {**scalar_or_array, "items": scalar_or_array}
