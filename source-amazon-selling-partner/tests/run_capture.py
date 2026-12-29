"""Runs the connector as the runtime does, against a FakeAmazon and a frozen clock."""

import asyncio
import io
import json
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, tzinfo
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from estuary_cdk.capture import Task, _emit, common
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.flow import CaptureBinding, CollectionSpec

from source_amazon_selling_partner import Connector, api, models, reports, resources
from source_amazon_selling_partner.client import SPAPIClient
from source_amazon_selling_partner.models import AmazonResourceConfig, ConnectorState
from source_amazon_selling_partner.order_tables import ORDER_TABLES

from .fake_amazon import FakeAmazon
from .helpers import LOG, FakeTime, _merge_patch, make_config  # pyright: ignore[reportPrivateUsage]

INTERVALS = {
    "all_orders": timedelta(days=1),
    "catalog_items": timedelta(days=1),
    "sales_and_traffic_by_date": timedelta(days=1),
}


def frozen_datetime(at: datetime) -> type[datetime]:
    """A datetime class whose now() is `at`, for code that also uses the class itself."""

    class Meta(type(datetime)):
        def __instancecheck__(cls, instance: object) -> bool:
            return isinstance(instance, datetime)

    class Frozen(datetime, metaclass=Meta):
        @classmethod
        def now(cls, tz: tzinfo | None = None):  # pyright: ignore[reportIncompatibleMethodOverride]
            return at

    return Frozen


def bindings(
    *names: str, versions: dict[str, int] | None = None, schedule: str = ""
) -> list[CaptureBinding[AmazonResourceConfig]]:
    return [
        CaptureBinding(
            collection=CollectionSpec(name=f"acmeCo/{name}", key=["/k"], writeSchema={}),
            resourceConfig=AmazonResourceConfig(
                name=name, interval=INTERVALS.get(name, timedelta(minutes=15)), schedule=schedule
            ),
            resourcePath=[name],
            stateKey=name + (f".v{versions[name]}" if versions and name in versions else ""),
        )
        for name in names
    ]


@dataclass
class Session:
    """What one run of the capture wrote, and the state it left behind."""

    messages: list[dict[str, Any]]
    state: dict[str, Any]
    names: list[str]

    def documents(self, name: str) -> list[dict[str, Any]]:
        index = self.names.index(name)
        found = [message["captured"] for message in self.messages if "captured" in message]
        return [captured["doc"] for captured in found if captured.get("binding", 0) == index]

    def stream(self, name: str) -> dict[str, Any]:
        """The saved state of a stream."""
        return next(
            state for key, state in self.state["bindingStateV1"].items() if key.partition(".")[0] == name
        )


def _is_caught_up(name: str, state: dict[str, Any] | None, now: datetime) -> bool:
    if not state or state.get("backfill"):
        return False
    if name in ORDER_TABLES:
        # raw_orders fills these.
        return True
    inc = state["inc"]
    if name == "raw_orders":
        # The sweep waits until a day of updates is due.
        cursors = {task: datetime.fromisoformat(task_state["cursor"]) for task, task_state in inc.items()}
        return cursors["realtime"] >= now - timedelta(minutes=12) and cursors["sweep"] >= now - timedelta(days=3)
    return datetime.fromisoformat(inc["cursor"]) > now - INTERVALS[name]


class RunCapture:
    """
    Runs the connector from the state the last run saved, until every stream
    has caught up with `now`.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.monkeypatch = monkeypatch

    async def __call__(
        self,
        fake: FakeAmazon,
        names: list[str],
        now: datetime,
        marketplaces: list[str],
        state: dict[str, Any] | None = None,
        start_date: datetime | None = None,
        crash_after: int | None = None,
        versions: dict[str, int] | None = None,
        schedule: str = "",
    ) -> Session:
        """With `crash_after`, the state is as it stood after that many checkpoints."""
        fake.now = now
        time = FakeTime()
        for module in (common, models):
            self.monkeypatch.setattr(module, "datetime", frozen_datetime(now))
        # A new stream starts longer ago than raw_orders' interval, so it polls at once.
        self.monkeypatch.setattr(resources, "datetime", frozen_datetime(now - timedelta(minutes=20)))
        for module in (api, reports):
            self.monkeypatch.setattr(module, "now", lambda: now)
        self.monkeypatch.setattr(_emit, "_emit_lock", asyncio.Lock())
        self.monkeypatch.setattr(
            resources,
            "SPAPIClient",
            lambda **kwargs: SPAPIClient(**{**kwargs, "http": fake, "clock": time.clock, "sleep": time.sleep}),
        )

        config = make_config(marketplaces, **({"start_date": api.to_iso(start_date)} if start_date else {}))
        enabled = bindings(*names, versions=versions, schedule=schedule)
        opened = SimpleNamespace(
            state=ConnectorState.model_validate(state or {}),
            capture=SimpleNamespace(config=config, bindings=enabled),
        )
        _, run = await Connector().open(LOG, opened)  # type: ignore[arg-type]
        output = io.BytesIO()
        stopping = Task.Stopping(asyncio.Event())

        def session(checkpoint_limit: int | None = None) -> Session:
            saved, messages, checkpoints = deepcopy(state or {}), [], 0
            for line in output.getvalue().splitlines():
                message = json.loads(line)
                messages.append(message)
                if "checkpoint" in message:
                    saved = _merge_patch(saved, message["checkpoint"]["state"]["updated"])
                    checkpoints += 1
                    if checkpoints == checkpoint_limit:
                        break
            return Session(messages, saved, names)

        def caught_up() -> bool:
            streams = session().state.get("bindingStateV1", {})
            return all(
                _is_caught_up(binding.resourceConfig.name, streams.get(binding.stateKey), now)
                for binding in enabled
            )

        async with asyncio.timeout(20), asyncio.TaskGroup() as group:
            task = Task(
                log=LOG,
                connector_status=MagicMock(),
                name="capture",
                catalog_task_name="acmeCo/capture",
                output=output,
                stopping=stopping,
                tg=group,
                transactor=Transactor(output, requires_explicit_acks=False),
            )

            async def stop_when_caught_up():
                # The capture only writes output, so there is no event to wait on
                # except the one a failed stream sets.
                while not stopping.event.is_set() and not caught_up():  # noqa: ASYNC110
                    await asyncio.sleep(0.01)
                stopping.event.set()

            await run(task)
            # Only now has a backfill's reset state been saved. Before that, the
            # state from the last run can look caught up.
            group.create_task(stop_when_caught_up())
        if stopping.first_error is not None:
            raise stopping.first_error
        return session(crash_after)
