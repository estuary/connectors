import functools
import inspect
import logging
from datetime import timedelta
from types import SimpleNamespace

import pytest
from estuary_cdk.capture.common import Resource
from estuary_cdk.flow import ValidationError as FlowValidationError
from pydantic import ValidationError

import source_amazon_selling_partner
from source_amazon_selling_partner import Connector, api, reports, resources
from source_amazon_selling_partner.client import SPAPIClient
from source_amazon_selling_partner.models import AmazonResourceConfig, Region
from source_amazon_selling_partner.order_tables import ORDER_TABLES

from .fake_amazon import (
    FakeAmazon,
    FakeDocument,
    order,
    order_line,
    report,
    sales_and_traffic_day,
    settlement_tsv,
    transaction,
)
from .helpers import NOW, FakeTime, make_config, FrozenDatetime, collect

LOG = logging.getLogger("test")


class SteppingTime(FakeTime):
    """
    FakeTime whose sleeps always move the clock: after many buckets' worth
    of sleeping, a sleep of a rounding error's length would not.
    """

    async def sleep(self, seconds: float) -> None:
        await super().sleep(seconds + 1e-3)


class SchemaTask:
    """Accepts the columns an order table declares as it opens."""

    def sourced_schema(self, *_):
        pass

    async def checkpoint(self, *_):
        pass


@pytest.mark.asyncio
async def test_every_resource_opens_and_its_fetch_functions_run(monkeypatch: pytest.MonkeyPatch):
    """
    Opens each resource as the CDK does and calls every fetch function it
    binds with the arguments the CDK passes, so a wiring mistake fails here.
    """
    cutoff = NOW - timedelta(hours=1)
    monkeypatch.setattr(resources, "datetime", FrozenDatetime(cutoff))
    monkeypatch.setattr(api, "now", lambda: NOW)
    monkeypatch.setattr(reports, "now", lambda: NOW)

    async def no_sleep(_):
        pass

    monkeypatch.setattr(api.asyncio, "sleep", no_sleep)
    time = SteppingTime()
    monkeypatch.setattr(
        resources, "SPAPIClient", functools.partial(resources.SPAPIClient, clock=time.clock, sleep=time.sleep)
    )

    fake = FakeAmazon(
        now=NOW,
        orders=[order("o1", cutoff - timedelta(days=1), cutoff + timedelta(minutes=10))],
        transactions=[transaction("t1", cutoff - timedelta(days=1))],
    )
    fake.reports.append(report("r1", cutoff - timedelta(days=1)))
    fake.documents["doc-r1"] = FakeDocument(settlement_tsv("s-1", [("Order", "o1", "Principal", "1")]).encode())
    fake.order_lines.append(order_line("o1", cutoff - timedelta(days=1)))
    fake.sales_and_traffic["ATVPDKIKX0DER"] = [sales_and_traffic_day((cutoff - timedelta(days=2)).date().isoformat())]
    config = make_config(["ATVPDKIKX0DER"], start_date=api.to_iso(cutoff - timedelta(days=10)))

    all_resources: list[Resource] = await resources.all_resources(LOG, fake, config)  # type: ignore[arg-type]
    assert [r.name for r in all_resources] == [
        "raw_orders",
        "orders",
        "order_item",
        "order_item_serial_number",
        "financial_transactions",
        "settlement_reports",
        "all_orders",
        "sales_and_traffic_by_date",
        "catalog_items",
    ]

    for resource in all_resources:
        resource.initial_state.last_initialized = cutoff
        recorded: dict = {}
        monkeypatch.setattr(resources, "open_binding", lambda *args, _recorded=recorded, **kwargs: _recorded.update(kwargs))
        opened = resource.open(type("Binding", (), {"resourceConfig": resource.initial_config})(), 0, resource.initial_state, SchemaTask(), [])  # type: ignore[arg-type,misc]
        if inspect.isawaitable(opened):
            await opened

        state = resource.initial_state
        if resource.name in ORDER_TABLES:
            # raw_orders fills these; tests/test_order_tables.py runs it doing so.
            assert recorded == {}
            continue
        if "fetch_page" in recorded:
            backfilled = await collect(recorded["fetch_page"](LOG, None, state.backfill.cutoff))
            assert backfilled, resource.name
        else:
            assert resource.name == "catalog_items"
            assert state.backfill is None

        fetch_changes = recorded["fetch_changes"]
        if isinstance(fetch_changes, dict):
            assert isinstance(state.inc, dict)
            for name, fetch in fetch_changes.items():
                await collect(fetch(LOG, state.inc[name].cursor))
        else:
            await collect(fetch_changes(LOG, state.inc.cursor))


# Guards that a hand-written binding without an interval does not poll nonstop.
def test_interval_defaults_to_15_minutes_and_must_be_positive():
    assert AmazonResourceConfig(name="raw_orders").interval == timedelta(minutes=15)
    with pytest.raises(ValidationError):
        AmazonResourceConfig(name="raw_orders", interval=timedelta(0))


# Guards which setting feeds which orders pass: every value differs, so a swap shows.
@pytest.mark.asyncio
async def test_orders_passes_get_their_own_settings(monkeypatch: pytest.MonkeyPatch):
    recorded: dict = {}
    monkeypatch.setattr(resources, "open_binding", lambda *args, **kwargs: recorded.update(kwargs))
    marketplaces = ["ATVPDKIKX0DER", "A2EUQ1WTGCTBG2"]
    config = make_config(
        marketplaces, start_date="2026-01-01T00:00:00Z",
        advanced={"window_size": "PT6H", "overlap": "PT20M", "orders_lookback": "PT30H"},
    )
    client = SPAPIClient(http=FakeAmazon(now=NOW, orders=[]), base_url="https://fake")  # type: ignore[arg-type]
    resource = resources.raw_orders(LOG, client, config)
    await resource.open(None, 0, resource.initial_state, None, [])  # type: ignore[arg-type,misc]

    def bound(fetch: functools.partial) -> dict:
        names = list(inspect.signature(fetch.func).parameters)
        return {"function": fetch.func, **dict(zip(names[1:], fetch.args[1:]))}

    passes = recorded["fetch_changes"]
    assert set(passes) == set(resource.initial_state.inc)
    window_size = timedelta(hours=6)
    assert bound(passes[resources.REALTIME]) == {
        "function": api.fetch_orders, "marketplace_ids": marketplaces,
        "window_size": window_size, "overlap": timedelta(minutes=20),
    }
    assert bound(passes[resources.SWEEP]) == {
        "function": api.fetch_orders_sweep, "marketplace_ids": marketplaces,
        "lookback": timedelta(hours=30), "window_size": window_size,
    }
    assert bound(recorded["fetch_page"]) == {
        "function": api.backfill_orders, "marketplace_ids": marketplaces,
        "start_date": config.start_date, "window_size": window_size,
    }


# Guards the hosts, since a wrong one reads another region's account or none.
@pytest.mark.parametrize("region, sandbox, host", [
    (Region.NORTH_AMERICA, False, "https://sellingpartnerapi-na.amazon.com"),
    (Region.EUROPE, False, "https://sellingpartnerapi-eu.amazon.com"),
    (Region.FAR_EAST, False, "https://sellingpartnerapi-fe.amazon.com"),
    (Region.EUROPE, True, "https://sandbox.sellingpartnerapi-eu.amazon.com"),
])
def test_region_hosts(region: Region, sandbox: bool, host: str):
    assert region.host(sandbox) == host


# Guards that the connection test checks credentials, and before the bindings.
@pytest.mark.asyncio
async def test_validate_checks_credentials(monkeypatch: pytest.MonkeyPatch):
    checked = []

    async def reject(log: logging.Logger, http: object, config: object):
        checked.append(config)
        raise FlowValidationError(["rejected"])

    monkeypatch.setattr(source_amazon_selling_partner, "validate_credentials", reject)
    monkeypatch.setattr(source_amazon_selling_partner, "validate_bindings", lambda *_: pytest.fail("checked first"))
    validate = SimpleNamespace(config=make_config(["ATVPDKIKX0DER"]), bindings=[])
    with pytest.raises(FlowValidationError, match="rejected"):
        await Connector().validate(LOG, validate)  # type: ignore[arg-type]
    assert checked == [validate.config]
