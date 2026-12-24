"""The flat order tables raw_orders fills: their columns, their rows and the capture that emits them."""

import asyncio
import io
import json
import logging
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from estuary_cdk.capture import _emit, common
from estuary_cdk.capture.task import Task
from estuary_cdk.capture.transactor import Transactor
from estuary_cdk.flow import CaptureBinding, CollectionSpec
from estuary_cdk.flow import ValidationError as FlowValidationError

from source_amazon_selling_partner import Connector, api, models, resources
from source_amazon_selling_partner.client import SPAPIClient
from source_amazon_selling_partner.models import (
    AmazonResourceConfig,
    ConnectorState,
    Order,
    ResourceState,
)
from source_amazon_selling_partner.order_tables import ORDER_TABLES

from .fake_amazon import FakeAmazon, order
from .helpers import (
    MARKETPLACES,
    NOW,
    FakeTime,
    FrozenDatetime,
    _merge_patch,  # pyright: ignore[reportPrivateUsage]
    make_config,
)

LOG = logging.getLogger("test")
PUBLISHED = json.loads((Path(__file__).parent / "published_order_tables.json").read_text())
JSON_TYPES = {
    "String": {"type": ["string", "null"]},
    "Boolean": {"type": ["boolean", "null"]},
    "Long": {"type": ["integer", "null"]},
    "Instant": {"type": ["string", "null"], "format": "date-time"},
}

# Columns no order fills. The docs page lists the same ones.
UNCONFIRMED = {
    "orders": {
        "automated_shipping_setting_automated_carrier",
        "automated_shipping_setting_automated_ship_method",
        "automated_shipping_setting_has_automated_shipping_settings",
        "easy_ship_shipment_status",
        "number_of_items_shipped",
        "number_of_items_unshipped",
        "order_type",
        "payment_method",
        "seller_display_name",
    },
    "order_item": {"is_gift"},
    "order_item_serial_number": set[str](),
}
NOT_AVAILABLE = {
    "orders": {
        "cba_displayable_shipping_label",
        "fulfillment_supply_source_id",
        "has_regulated_items",
        "is_access_point_order",
        "is_estimated_ship_date_set",
        "is_global_express_enabled",
        "is_sold_by_ab",
        "order_channel",
        "promise_response_due_date",
        "ship_service_level",
    },
    "order_item": {
        "item_approval_context_approval_status",
        "item_approval_context_approval_type",
        "product_info_detail_number_of_items",
        "shipping_discount_tax_amount",
        "shipping_discount_tax_currency_code",
        "store_chain_store_id",
    },
    "order_item_serial_number": set[str](),
}


def usd(amount: str) -> dict[str, str]:
    return {"amount": amount, "currencyCode": "USD"}


# An order holding every field a column is filled from, and the fields that
# resemble an unconfirmed column.
FULL_ITEM: dict[str, Any] = {
    "orderItemId": "i1",
    "quantityOrdered": 3,
    "programs": ["TRANSPARENCY"],
    "product": {
        "asin": "B000000001",
        "title": "Mug",
        "sellerSku": "MUG-1",
        "condition": {"conditionType": "USED", "conditionSubtype": "VERY_GOOD", "conditionNote": "Chipped"},
        "price": {"unitPrice": usd("10.00"), "priceDesignation": "BUSINESS_PRICE"},
        "serialNumbers": ["s1", "s2"],
    },
    "proceeds": {
        "breakdowns": [
            {"type": "ITEM", "subtotal": usd("30.00")},
            {"type": "SHIPPING", "subtotal": usd("5.00")},
            {
                "type": "DISCOUNT",
                "subtotal": usd("4.00"),
                "detailedBreakdowns": [
                    {"subtype": "ITEM", "value": usd("3.00")},
                    {"subtype": "SHIPPING", "value": usd("1.00")},
                ],
            },
            {
                "type": "TAX",
                "subtotal": usd("2.60"),
                "detailedBreakdowns": [
                    {"subtype": "ITEM", "value": usd("2.40")},
                    {"subtype": "SHIPPING", "value": usd("0.50")},
                    {"subtype": "DISCOUNT", "value": usd("0.30")},
                ],
            },
        ]
    },
    "expense": {"pointsCost": {"pointsGranted": {"pointsNumber": 7, "pointsMonetaryValue": usd("0.07")}}},
    "cancellation": {"cancellationRequest": {"requester": "BUYER", "cancelReason": "Changed my mind"}},
    "fulfillment": {
        "quantityFulfilled": 2,
        "quantityUnfulfilled": 1,
        "packing": {
            "giftOption": {"giftMessage": "Enjoy", "giftWrapLevel": "Classic"},
            "serialNumberRequirement": {"requirementType": "REQUIRED"},
        },
        "shipping": {
            "scheduledDeliveryWindow": {
                "earliestDateTime": "2026-03-04T08:00:00Z",
                "latestDateTime": "2026-03-04T12:00:00Z",
            },
            "internationalShipping": {"iossNumber": "IM123"},
        },
    },
    "tax": {
        "taxCollections": [{"model": "MARKETPLACE_FACILITATOR", "responsibleParty": "Amazon Services, Inc."}],
        "taxCalculationBreakdowns": [{"reportingScheme": "IOSS"}],
    },
}
FULL_ORDER: dict[str, Any] = {
    "orderId": "o1",
    "createdTime": "2026-02-28T09:00:00Z",
    "lastUpdatedTime": "2026-03-01T10:00:00Z",
    "orderAliases": [
        {"aliasId": "other", "aliasType": "SOMETHING_ELSE"},
        {"aliasId": "mine-1", "aliasType": "SELLER_ORDER_ID"},
    ],
    "programs": ["PRIME", "AMAZON_BUSINESS"],
    "associatedOrders": [{"orderId": "o0", "associationType": "REPLACEMENT_ORIGINAL_ID"}],
    "salesChannel": {"marketplaceId": "ATVPDKIKX0DER", "marketplaceName": "Amazon.com"},
    "proceeds": {"grandTotal": usd("33.60")},
    "payment": {"paymentExecutions": [{"paymentMethod": "CreditCard"}]},
    "packages": [{"packageStatus": {"status": "IN_TRANSIT", "detailedStatus": "OUT_FOR_DELIVERY"}}],
    "tax": {
        "taxInvoicing": {"buyerInvoicePreference": "INDIVIDUAL", "invoiceStatus": "NOT_FOUND"},
        "taxRegistrations": [
            {"entityType": "BUYER", "legalName": "A Buyer"},
            {"entityType": "MERCHANT", "legalName": "A Shop"},
        ],
    },
    "fulfillment": {
        "fulfillmentStatus": "PARTIALLY_SHIPPED",
        "fulfilledBy": "MERCHANT",
        "fulfillmentServiceLevel": "SECOND_DAY",
        "shipByWindow": {"earliestDateTime": "2026-03-01T08:00:00Z", "latestDateTime": "2026-03-02T08:00:00Z"},
        "deliverByWindow": {"earliestDateTime": "2026-03-03T08:00:00Z", "latestDateTime": "2026-03-05T08:00:00Z"},
        "promiseCalculationInputs": {"transitTime": {"details": {"carrier": "UPS", "shippingService": "Ground"}}},
    },
    "orderItems": [FULL_ITEM],
}


def rows(table: str, document: dict[str, Any]) -> list[dict[str, Any]]:
    """The rows of `document`'s order, as the CDK writes them out."""
    return [
        json.loads(row.model_dump_json(by_alias=True, exclude_unset=True))
        for row in ORDER_TABLES[table].rows(LOG, Order.model_validate(deepcopy(document)))
    ]


def columns(table: str, document: dict[str, Any]) -> list[dict[str, Any]]:
    return [{name: value for name, value in row.items() if name != "_meta"} for row in rows(table, document)]


def with_item(**changes: Any) -> dict[str, Any]:
    return {**FULL_ORDER, "orderItems": [{**FULL_ITEM, **changes}]}


# Guards that customers' SQL finds the names, types and keys it expects.
@pytest.mark.parametrize("table", ORDER_TABLES)
def test_tables_match_the_published_schema(table: str):
    published = PUBLISHED[table]
    assert ORDER_TABLES[table].key == [f"/{name}" for name in published["key"]]

    declared = ORDER_TABLES[table].model.sourced_schema()["properties"]
    assert declared.pop("_meta") == {"properties": {"orderLastUpdatedTime": {"type": "string"}}}
    assert declared == {
        name: {"type": ["string"]} if name in published["key"] else JSON_TYPES[kind]
        for name, kind in published["columns"].items()
    }


def test_orders_row():
    assert columns("orders", FULL_ORDER) == [
        {
            "amazon_order_id": "o1",
            "buyer_invoice_preference": "INDIVIDUAL",
            "earliest_delivery_date": "2026-03-03T08:00:00Z",
            "earliest_ship_date": "2026-03-01T08:00:00Z",
            "electronic_invoice_status": "NotFound",
            "fulfillment_channel": "MFN",
            "is_business_order": True,
            "is_iba": False,
            "is_ispu": False,
            "is_premium_order": False,
            "is_prime": True,
            "is_replacement_order": True,
            "last_update_date": "2026-03-01T10:00:00Z",
            "latest_delivery_date": "2026-03-05T08:00:00Z",
            "latest_ship_date": "2026-03-02T08:00:00Z",
            "marketplace_id": "ATVPDKIKX0DER",
            "order_status": "PartiallyShipped",
            "order_total_amount": "33.60",
            "order_total_currency_code": "USD",
            "purchase_date": "2026-02-28T09:00:00Z",
            "replaced_order_id": "o0",
            "sales_channel": "Amazon.com",
            "seller_order_id": "mine-1",
            "shipment_service_level_category": "SecondDay",
        }
    ]


def test_order_item_row():
    assert columns("order_item", FULL_ORDER) == [
        {
            "order_item_id": "i1",
            "amazon_order_id": "o1",
            "asin": "B000000001",
            "buyer_requested_cancel_buyer_cancel_reason": "Changed my mind",
            "buyer_requested_cancel_is_buyer_requested_cancel": True,
            "condition_id": "Used",
            "condition_note": "Chipped",
            "condition_subtype_id": "Very Good",
            "deemed_reseller_category": "IOSS",
            "ioss_number": "IM123",
            "is_transparency": True,
            "item_price_amount": "30.00",
            "item_price_currency_code": "USD",
            "item_tax_amount": "2.40",
            "item_tax_currency_code": "USD",
            "points_granted_monetary_amount": "0.07",
            "points_granted_monetary_currency_code": "USD",
            "points_granted_points_number": 7,
            "price_designation": "BusinessPrice",
            "promotion_discount_amount": "4.00",
            "promotion_discount_currency_code": "USD",
            "promotion_discount_tax_amount": "0.30",
            "promotion_discount_tax_currency_code": "USD",
            "quantity_ordered": 3,
            "quantity_shipped": 2,
            "scheduled_delivery_end_date": "2026-03-04T12:00:00Z",
            "scheduled_delivery_start_date": "2026-03-04T08:00:00Z",
            "seller_sku": "MUG-1",
            "serial_number_required": True,
            "shipping_discount_amount": "1.00",
            "shipping_discount_currency_code": "USD",
            "shipping_price_amount": "5.00",
            "shipping_price_currency_code": "USD",
            "shipping_tax_amount": "0.50",
            "shipping_tax_currency_code": "USD",
            "tax_collection_model": "MarketplaceFacilitator",
            "tax_collection_responsible_party": "Amazon Services, Inc.",
            "title": "Mug",
        }
    ]


def test_order_item_serial_number_rows():
    assert columns("order_item_serial_number", FULL_ORDER) == [
        {"serial_number": "s1", "amazon_order_id": "o1", "order_item_id": "i1"},
        {"serial_number": "s2", "amazon_order_id": "o1", "order_item_id": "i1"},
    ]


# Guards that a column is filled only from a confirmed field, even when the
# order holds something that looks like the others.
@pytest.mark.parametrize("table", ORDER_TABLES)
def test_columns_left_empty_are_exactly_the_listed_ones(table: str):
    filled = set(columns(table, FULL_ORDER)[0])
    assert set(PUBLISHED[table]["columns"]) - filled == UNCONFIRMED[table] | NOT_AVAILABLE[table]


# Guards that the docs list every empty column, in the right section.
def test_docs_list_the_empty_columns():
    page = Path(__file__).parents[2] / "docs/reference/Connectors/capture-connectors/amazon-selling-partner.md"
    text = page.read_text()
    unconfirmed = text.split("#### Columns not confirmed yet")[1].split("\n#")[0]
    not_available = text.split("#### Columns Amazon doesn't provide")[1].split("\n#")[0]
    for listed, section in ((UNCONFIRMED, unconfirmed), (NOT_AVAILABLE, not_available)):
        for table, names in listed.items():
            line = next((line for line in section.splitlines() if line.startswith(f"- `{table}`:")), "")
            assert {part for part in line.split("`")[3::2]} == names, table


def changed(document: dict[str, Any], path: str, value: Any) -> dict[str, Any]:
    """A copy of `document` with the value at a dotted `path` replaced."""
    document = deepcopy(document)
    *parents, last = path.split(".")
    parent: Any = document
    for name in parents:
        parent = parent[int(name) if name.isdigit() else name]
    parent[last] = value
    return document


# Guards every respelled value against Amazon's API v0 model, written out here
# so a typo in the connector's own table can't agree with itself.
@pytest.mark.parametrize(
    "table, column, path, spellings",
    [
        (
            "orders",
            "order_status",
            "fulfillment.fulfillmentStatus",
            "PENDING_AVAILABILITY=PendingAvailability PENDING=Pending UNSHIPPED=Unshipped "
            "PARTIALLY_SHIPPED=PartiallyShipped SHIPPED=Shipped CANCELLED=Canceled "
            "UNFULFILLABLE=Unfulfillable INVOICE_UNCONFIRMED=InvoiceUnconfirmed",
        ),
        ("orders", "fulfillment_channel", "fulfillment.fulfilledBy", "AMAZON=AFN MERCHANT=MFN"),
        (
            "orders",
            "shipment_service_level_category",
            "fulfillment.fulfillmentServiceLevel",
            "EXPEDITED=Expedited FREE_ECONOMY=FreeEconomy NEXT_DAY=NextDay PRIORITY=Priority "
            "SAME_DAY=SameDay SECOND_DAY=SecondDay SCHEDULED=Scheduled STANDARD=Standard",
        ),
        (
            "orders",
            "electronic_invoice_status",
            "tax.taxInvoicing.invoiceStatus",
            "NOT_REQUIRED=NotRequired NOT_FOUND=NotFound PROCESSING=Processing ERRORED=Errored ACCEPTED=Accepted",
        ),
        (
            "order_item",
            "condition_id",
            "orderItems.0.product.condition.conditionType",
            "NEW=New USED=Used COLLECTIBLE=Collectible REFURBISHED=Refurbished PREORDER=Preorder CLUB=Club",
        ),
        (
            "order_item",
            "condition_subtype_id",
            "orderItems.0.product.condition.conditionSubtype",
            "NEW=New MINT=Mint VERY_GOOD=Very_Good GOOD=Good ACCEPTABLE=Acceptable POOR=Poor CLUB=Club OEM=OEM "
            "WARRANTY=Warranty REFURBISHED_WARRANTY=Refurbished_Warranty REFURBISHED=Refurbished "
            "OPEN_BOX=Open_Box ANY=Any OTHER=Other",
        ),
        (
            "order_item",
            "price_designation",
            "orderItems.0.product.price.priceDesignation",
            "BUSINESS_PRICE=BusinessPrice",
        ),
        (
            "order_item",
            "tax_collection_model",
            "orderItems.0.tax.taxCollections.0.model",
            "MARKETPLACE_FACILITATOR=MarketplaceFacilitator",
        ),
    ],
)
def test_enum_values_are_respelled_and_new_ones_kept(table: str, column: str, path: str, spellings: str):
    for pair in spellings.split():
        value, expected = pair.split("=")
        assert columns(table, changed(FULL_ORDER, path, value))[0][column] == expected.replace("_", " ")
    assert columns(table, changed(FULL_ORDER, path, "SOMETHING_NEW"))[0][column] == "SOMETHING_NEW"


@pytest.mark.parametrize(
    "program, column",
    [
        ("AMAZON_BUSINESS", "is_business_order"),
        ("INVOICE_BY_AMAZON", "is_iba"),
        ("IN_STORE_PICK_UP", "is_ispu"),
        ("PREMIUM", "is_premium_order"),
        ("PRIME", "is_prime"),
    ],
)
def test_each_program_sets_only_its_own_flag(program: str, column: str):
    row = columns("orders", {**FULL_ORDER, "programs": [program]})[0]
    flags = ("is_business_order", "is_iba", "is_ispu", "is_premium_order", "is_prime")
    assert [flag for flag in flags if row[flag]] == [column]


@pytest.mark.parametrize(
    "association, replaced",
    [("REPLACEMENT_ORIGINAL_ID", "o0"), ("EXCHANGE_ORIGINAL_ID", "o0"), ("SOMETHING_ELSE", None)],
)
def test_replacements_and_exchanges_name_the_order_they_replace(association: str, replaced: str | None):
    document = {**FULL_ORDER, "associatedOrders": [{"orderId": "o0", "associationType": association}]}
    row = columns("orders", document)[0]
    assert (row["is_replacement_order"], row.get("replaced_order_id")) == (replaced is not None, replaced)


def test_a_cancellation_someone_else_requested_is_not_the_buyers():
    document = changed(FULL_ORDER, "orderItems.0.cancellation.cancellationRequest.requester", "SELLER")
    assert columns("order_item", document)[0]["buyer_requested_cancel_is_buyer_requested_cancel"] is False


# Guards that raw_orders, which emits the same order, is never stopped by a value a table can't hold.
@pytest.mark.parametrize(
    "table, path, value, lost",
    [
        ("orders", "fulfillment.shipByWindow.earliestDateTime", "", {"earliest_ship_date"}),
        ("orders", "fulfillment.shipByWindow.earliestDateTime", "2026-03-01T08:00:00", {"earliest_ship_date"}),
        ("orders", "proceeds.grandTotal.amount", 33.6, {"order_total_amount"}),
        ("orders", "fulfillment.fulfillmentStatus", ["SHIPPED"], {"order_status"}),
        ("orders", "orderAliases", 5, {"seller_order_id"}),
        ("orders", "tax", "none", {"buyer_invoice_preference", "electronic_invoice_status"}),
        (
            "orders",
            "programs",
            5,
            {"is_business_order", "is_iba", "is_ispu", "is_premium_order", "is_prime"},
        ),
        ("order_item", "orderItems.0.quantityOrdered", 1.5, {"quantity_ordered"}),
        ("order_item", "orderItems.0.product.title", 7, {"title"}),
        # Numbers pydantic would otherwise read as Unix times, or text as a number.
        ("orders", "fulfillment.shipByWindow.earliestDateTime", "20260301", {"earliest_ship_date"}),
        ("orders", "fulfillment.shipByWindow.earliestDateTime", 5, {"earliest_ship_date"}),
        ("order_item", "orderItems.0.fulfillment.quantityFulfilled", "7", {"quantity_shipped"}),
    ],
)
def test_an_unexpected_value_empties_only_its_column(
    table: str, path: str, value: Any, lost: set[str], caplog: pytest.LogCaptureFixture
):
    expected = {name: kept for name, kept in columns(table, FULL_ORDER)[0].items() if name not in lost}
    assert columns(table, changed(FULL_ORDER, path, value)) == [expected]

    # A section of the wrong type counts as missing, which isn't logged.
    if path not in ("orderAliases", "tax", "programs"):
        (record,) = caplog.records
        assert record.levelname == "WARNING"
        assert record.args == {"table": table, "amazon_order_id": "o1", "columns": sorted(lost)}


def test_serial_numbers_are_required_only_when_amazon_says_so():
    document = changed(FULL_ORDER, "orderItems.0.fulfillment.packing.serialNumberRequirement.requirementType", "OPTIONAL")
    assert columns("order_item", document)[0]["serial_number_required"] is False


@pytest.mark.parametrize("item_id", [None, 123])
def test_an_item_without_a_usable_id_loses_only_its_own_rows(item_id: Any, caplog: pytest.LogCaptureFixture):
    document = {**FULL_ORDER, "orderItems": [{**FULL_ITEM, "orderItemId": item_id}, {**FULL_ITEM, "orderItemId": "i2"}]}

    assert [row["order_item_id"] for row in columns("order_item", document)] == ["i2"]
    assert "left out an order table row without a usable key" in caplog.text
    assert {row["order_item_id"] for row in columns("order_item_serial_number", document)} == {"i2"}
    assert len(columns("orders", document)) == 1


@pytest.mark.parametrize(
    "path, value",
    [("orderItems", 5), ("orderItems", [None, "x"]), ("orderItems.0.product.serialNumbers", [None, 7])],
)
def test_malformed_lists_give_no_rows(path: str, value: Any):
    assert columns("order_item_serial_number", changed(FULL_ORDER, path, value)) == []


def test_an_order_with_only_required_fields_leaves_the_rest_out():
    bare = {**order("o1", NOW, NOW), "orderItems": [{"orderItemId": "i1", "quantityOrdered": 1, "product": {}}]}

    assert set(columns("orders", bare)[0]) == {
        "amazon_order_id",
        "last_update_date",
        "marketplace_id",
        "purchase_date",
    }
    assert columns("order_item", bare) == [{"order_item_id": "i1", "amazon_order_id": "o1", "quantity_ordered": 1}]
    assert columns("order_item_serial_number", bare) == []


def test_sections_sent_as_null_are_treated_as_missing():
    document = {**FULL_ORDER, "programs": None, "tax": None, "associatedOrders": None, "orderAliases": None}
    row = columns("orders", document)[0]
    assert not {"is_prime", "is_replacement_order", "seller_order_id"} & set(row)

    item = columns("order_item", with_item(proceeds=None, tax=None, fulfillment=None, programs=None))[0]
    assert not {"item_price_amount", "tax_collection_model", "quantity_shipped", "is_transparency"} & set(item)


def test_values_that_disagree_leave_the_column_empty():
    item = with_item(
        tax={"taxCollections": [{"responsibleParty": "A"}, {"responsibleParty": "B"}]},
        proceeds={"breakdowns": [{"type": "ITEM", "subtotal": usd("1")}, {"type": "ITEM", "subtotal": usd("2")}]},
    )
    row = columns("order_item", item)[0]
    assert "tax_collection_responsible_party" not in row
    assert "item_price_amount" not in row and "item_price_currency_code" not in row

    # The same value twice is still one value.
    repeated = with_item(tax={"taxCollections": [{"responsibleParty": "A"}, {"responsibleParty": "A"}]})
    assert columns("order_item", repeated)[0]["tax_collection_responsible_party"] == "A"


def test_zero_and_false_are_values_not_gaps():
    row = columns("order_item", with_item(quantityOrdered=0, fulfillment={"quantityFulfilled": 0}, programs=[]))[0]
    assert (row["quantity_ordered"], row["quantity_shipped"], row["is_transparency"]) == (0, 0, False)
    assert columns("orders", {**FULL_ORDER, "associatedOrders": []})[0]["is_replacement_order"] is False


def newest(table: str, documents: list[dict[str, Any]]) -> dict[tuple[str, ...], dict[str, Any]]:
    """
    The rows a destination ends with after `documents` commit in that order:
    per key, the row with the greatest orderLastUpdatedTime, as the
    collection's reduction asks.
    """
    schema = ORDER_TABLES[table].model.model_json_schema(mode="serialization")
    assert schema["else"] == {"reduce": {"strategy": "maximize", "key": ["/_meta/orderLastUpdatedTime"]}}

    kept: dict[tuple[str, ...], dict[str, Any]] = {}
    for document in documents:
        for row in rows(table, document):
            key = tuple(row[name.removeprefix("/")] for name in ORDER_TABLES[table].key)
            current = kept.get(key)
            if current is None or row["_meta"]["orderLastUpdatedTime"] >= current["_meta"]["orderLastUpdatedTime"]:
                kept[key] = row
    return kept


@pytest.mark.parametrize("late_older_copy", [False, True])
def test_a_cancelled_order_updates_its_row_whatever_the_commit_order(late_older_copy: bool):
    cancelled = {
        **FULL_ORDER,
        # An offset that sorts below the older copy's time as written.
        "lastUpdatedTime": "2026-03-01T09:30:00-02:00",
        "fulfillment": {"fulfillmentStatus": "CANCELLED"},
    }
    copies = [cancelled, FULL_ORDER] if late_older_copy else [FULL_ORDER, cancelled]

    row = newest("orders", copies)[("o1",)]
    assert row["order_status"] == "Canceled"
    assert row["last_update_date"] == "2026-03-01T09:30:00-02:00"


# Records a known limit, which the docs state: nothing deletes the row of an
# item that a later copy of its order no longer lists.
def test_an_item_missing_from_a_later_copy_keeps_its_last_row():
    two_items = {**FULL_ORDER, "orderItems": [FULL_ITEM, {**FULL_ITEM, "orderItemId": "i2"}]}
    one_item = {**with_item(quantityOrdered=1), "lastUpdatedTime": "2026-03-01T11:00:00Z"}

    kept = newest("order_item", [two_items, one_item])
    assert kept[("i1", "o1")]["quantity_ordered"] == 1
    assert kept[("i2", "o1")]["quantity_ordered"] == 3


def test_items_and_serial_numbers_are_told_apart_by_their_order():
    other = {**FULL_ORDER, "orderId": "o2"}
    assert set(newest("order_item", [FULL_ORDER, other])) == {("i1", "o1"), ("i1", "o2")}
    assert len(newest("order_item_serial_number", [FULL_ORDER, other])) == 4


def bindings(*names: str, versions: dict[str, int] | None = None) -> list[CaptureBinding[AmazonResourceConfig]]:
    return [
        CaptureBinding(
            collection=CollectionSpec(name=f"acmeCo/{name}", key=["/k"], writeSchema={}),
            resourceConfig=AmazonResourceConfig(name=name, interval=timedelta(minutes=15)),
            resourcePath=[name],
            stateKey=name + (f".v{versions[name]}" if versions and name in versions else ""),
        )
        for name in names
    ]


START = NOW - timedelta(days=20)


def dated(order_id: str, created: datetime, updated: datetime | None = None) -> dict[str, Any]:
    times = {"createdTime": api.to_iso(created), "lastUpdatedTime": api.to_iso(updated or created)}
    return {**deepcopy(FULL_ORDER), "orderId": order_id, **times}


@dataclass
class Session:
    """What one run of the capture wrote, and the state it left behind."""

    messages: list[dict[str, Any]]
    state: dict[str, Any]
    requests: int
    names: list[str]

    def documents(self, name: str) -> list[dict[str, Any]]:
        index = self.names.index(name)
        found = [message["captured"] for message in self.messages if "captured" in message]
        return [captured["doc"] for captured in found if captured.get("binding", 0) == index]

    def order_ids(self, name: str) -> set[str]:
        return {document.get("orderId") or document["amazon_order_id"] for document in self.documents(name)}


class RunCapture:
    """Runs the connector as the runtime does, from the state the last run saved."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.monkeypatch = monkeypatch

    async def __call__(
        self,
        names: list[str],
        orders: list[dict[str, Any]],
        state: dict[str, Any] | None = None,
        now: datetime = NOW,
        start_date: datetime | None = START,
        crash_after: int | None = None,
        versions: dict[str, int] | None = None,
    ) -> Session:
        """
        Runs until raw_orders has caught up, or stops with the state as it
        stood after `crash_after` checkpoints.
        """
        fake = FakeAmazon(now=now, orders=[o for o in orders if o["lastUpdatedTime"] <= api.to_iso(now)])
        time = FakeTime()
        self.monkeypatch.setattr(resources, "datetime", FrozenDatetime(now - timedelta(minutes=10)))
        self.monkeypatch.setattr(models, "datetime", FrozenDatetime(now))
        self.monkeypatch.setattr(api, "now", lambda: now)
        self.monkeypatch.setattr(_emit, "_emit_lock", asyncio.Lock())
        self.monkeypatch.setattr(
            resources,
            "SPAPIClient",
            lambda **kwargs: SPAPIClient(**{**kwargs, "http": fake, "clock": time.clock, "sleep": time.sleep}),
        )

        config = make_config(MARKETPLACES, **({"start_date": api.to_iso(start_date)} if start_date else {}))
        enabled = bindings(*names, versions=versions)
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
            return Session(messages, saved, len(fake.requests), names)

        raw_orders_key = next(b.stateKey for b in enabled if b.resourceConfig.name == "raw_orders")

        def caught_up() -> bool:
            raw = session().state.get("bindingStateV1", {}).get(raw_orders_key)
            if raw is None or raw.get("backfill"):
                return False
            cursors = {name: datetime.fromisoformat(inc["cursor"]) for name, inc in raw["inc"].items()}
            return cursors["realtime"] >= now - timedelta(minutes=12) and cursors["sweep"] >= now - timedelta(days=3)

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
                # The capture only writes output, so there is no event to wait on.
                while not caught_up():  # noqa: ASYNC110
                    await asyncio.sleep(0.01)
                stopping.event.set()

            group.create_task(stop_when_caught_up())
            await run(task)
        return session(crash_after)


@pytest.fixture
def run_capture(monkeypatch: pytest.MonkeyPatch) -> RunCapture:
    return RunCapture(monkeypatch)


@pytest.mark.asyncio
async def test_one_read_of_orders_fills_every_table(run_capture: RunCapture):
    orders = [dated("old", NOW - timedelta(days=2)), dated("new", NOW - timedelta(minutes=5))]
    # raw_orders isn't first, so rows sent to the wrong binding would show.
    names = ["order_item", "raw_orders", "order_item_serial_number", "orders"]
    session = await run_capture(names, orders)

    assert session.order_ids("raw_orders") == session.order_ids("orders") == {"old", "new"}
    assert {(row["order_item_id"], row["amazon_order_id"]) for row in session.documents("order_item")} == {
        ("i1", "old"),
        ("i1", "new"),
    }
    assert {
        (row["serial_number"], row["amazon_order_id"]) for row in session.documents("order_item_serial_number")
    } == {(serial, order_id) for serial in ("s1", "s2") for order_id in ("old", "new")}

    # Each table declares its columns once.
    declared = [m["sourcedSchema"].get("binding", 0) for m in session.messages if "sourcedSchema" in m]
    assert sorted(declared) == [0, 2, 3]

    # Neither the requests nor the raw_orders documents differ from a capture without the tables.
    alone = await run_capture(["raw_orders"], orders)
    assert session.requests == alone.requests

    def by_id(session: Session) -> dict[str, dict[str, Any]]:
        return {document["orderId"]: document for document in session.documents("raw_orders")}

    assert by_id(session) == by_id(alone)


@pytest.mark.asyncio
async def test_a_disabled_table_gets_no_rows(run_capture: RunCapture):
    session = await run_capture(["raw_orders", "order_item"], [dated("o1", NOW - timedelta(days=2))])
    documents = [message["captured"]["doc"] for message in session.messages if "captured" in message]
    assert len(documents) == 2 and "order_item_id" in documents[1]


@pytest.mark.asyncio
async def test_the_sweep_fills_the_tables_too(run_capture: RunCapture):
    names = ["raw_orders", "orders"]
    first = await run_capture(names, [], now=NOW - timedelta(days=5))
    # The capture is up to date with everything Amazon had made searchable...
    second = await run_capture(names, [], first.state, now=NOW - timedelta(days=3))
    # ...and this order was updated before then, so only the sweep still reads it.
    late = [dated("late", NOW - timedelta(days=4))]
    third = await run_capture(names, late, second.state)

    assert third.order_ids("raw_orders") == third.order_ids("orders") == {"late"}


@pytest.mark.asyncio
async def test_a_table_added_later_gets_the_earlier_orders(run_capture: RunCapture):
    before = NOW - timedelta(days=5)
    orders = [
        dated("before start date", START - timedelta(days=3), NOW - timedelta(days=2)),
        dated("old", NOW - timedelta(days=10)),
    ]
    first = await run_capture(["raw_orders"], orders, now=before)
    assert first.order_ids("raw_orders") == {"old"}

    second = await run_capture(["orders", "raw_orders"], orders, first.state)
    assert second.order_ids("orders") == {"before start date", "old"}
    # Updated while the capture was stopped, and too old for the backfill:
    # raw_orders still reads it because its own progress was kept.
    assert "before start date" in second.order_ids("raw_orders")

    third = await run_capture(["orders", "raw_orders"], orders, second.state, now=NOW + timedelta(hours=1))
    assert third.order_ids("orders") == set()


@pytest.mark.asyncio
@pytest.mark.parametrize("names", [["raw_orders", "orders"], ["orders", "raw_orders"]])
async def test_a_crash_while_adding_a_table_leaves_no_gap(run_capture: RunCapture, names: list[str]):
    orders = [dated("old", NOW - timedelta(days=10))]
    first = await run_capture(["raw_orders"], orders, now=NOW - timedelta(days=5))

    for checkpoints in range(1, 9):
        crashed = await run_capture(names, orders, first.state, crash_after=checkpoints)
        resumed = await run_capture(names, orders, crashed.state)
        assert "old" in crashed.order_ids("orders") | resumed.order_ids("orders"), checkpoints


@pytest.mark.asyncio
@pytest.mark.parametrize("backfilled", [None, {"raw_orders": 1}], ids=["kept running", "backfilled meanwhile"])
async def test_a_table_enabled_again_gets_the_orders_it_missed(
    run_capture: RunCapture, backfilled: dict[str, int] | None
):
    both = ["raw_orders", "orders"]
    orders = [dated("missed", NOW - timedelta(days=11))]
    state = (await run_capture(both, orders, now=NOW - timedelta(days=12))).state
    # Disabled long enough for the sweep to pass the order too, so nothing but a backfill reads it again.
    for days in (9, 5):
        alone = await run_capture(["raw_orders"], orders, state, now=NOW - timedelta(days=days), versions=backfilled)
        state = alone.state
    assert (await run_capture(both, orders, state, versions=backfilled)).order_ids("orders") == {"missed"}


@pytest.mark.asyncio
async def test_backfilling_a_table_reads_its_orders_again(run_capture: RunCapture):
    names, orders = ["raw_orders", "orders"], [dated("old", NOW - timedelta(days=10))]
    state = (await run_capture(names, orders, now=NOW - timedelta(days=5))).state
    assert (await run_capture(names, orders, state, versions={"orders": 1})).order_ids("orders") == {"old"}

    requested = {**state, "backfillRequests": {"orders": True}}
    assert (await run_capture(names, orders, requested)).order_ids("orders") == {"old"}


@pytest.mark.asyncio
async def test_filling_from_a_blank_start_date_warns(run_capture: RunCapture, caplog: pytest.LogCaptureFixture):
    first = await run_capture(["raw_orders"], [], now=NOW - timedelta(days=5), start_date=None)
    assert "Start Date is blank" not in caplog.text
    await run_capture(["raw_orders", "orders"], [], first.state, start_date=None)
    assert "Start Date is blank" in caplog.text


def test_filling_keeps_what_a_running_backfill_has_left_to_read():
    # A blank Start Date has moved past where this backfill had reached.
    reached = START - timedelta(days=9)
    state = ResourceState(
        inc={"realtime": ResourceState.Incremental(cursor=NOW), "sweep": ResourceState.Incremental(cursor=START)},
        backfill=ResourceState.Backfill(next_page=f"{reached.isoformat()}|86400.0|86400.0", cutoff=START),
    )
    opened = SimpleNamespace(
        state=ConnectorState(bindingStateV1={"raw_orders": state}),
        capture=SimpleNamespace(
            config=make_config(MARKETPLACES, start_date=api.to_iso(START)), bindings=bindings("raw_orders", "orders")
        ),
    )
    saved = resources.fill_new_order_tables(LOG, opened)  # type: ignore[arg-type]

    assert state.backfill == ResourceState.Backfill(next_page=reached.isoformat(), cutoff=NOW)
    # Only the backfill is written, so the runtime keeps the incremental cursors.
    assert saved is not None
    assert saved.model_dump(exclude_unset=True)["bindingStateV1"] == {
        "raw_orders": {"backfill": {"next_page": reached.isoformat(), "cutoff": NOW}}
    }


@pytest.mark.asyncio
async def test_only_the_tables_are_discovered_disabled_among_the_order_streams():
    config = make_config(MARKETPLACES)
    every = await resources.all_resources(LOG, FakeAmazon(now=NOW, orders=[]), config)  # type: ignore[arg-type]
    disabled = {resource.name: resource.disable for resource in every}
    assert disabled["raw_orders"] is False
    assert all(disabled[name] for name in ORDER_TABLES)


@pytest.mark.asyncio
async def test_tables_need_raw_orders_and_no_schedule_of_their_own():
    config = make_config(MARKETPLACES)
    every = await resources.all_resources(LOG, FakeAmazon(now=NOW, orders=[]), config)  # type: ignore[arg-type]

    resources.validate_bindings(config, common.resolve_bindings(bindings("raw_orders", *ORDER_TABLES), every))

    with pytest.raises(FlowValidationError) as error:
        resources.validate_bindings(config, common.resolve_bindings(bindings("order_item"), every))
    assert error.value.errors == [
        "order_item is filled from the orders raw_orders reads. Enable raw_orders, or disable order_item."
    ]

    scheduled = bindings("raw_orders", "orders")
    scheduled[1].resourceConfig.schedule = "0 0 * * 0"
    with pytest.raises(FlowValidationError) as error:
        resources.validate_bindings(config, common.resolve_bindings(scheduled, every))
    assert error.value.errors == [
        "orders can't be backfilled on its own schedule. Set the schedule on raw_orders, which fills it."
    ]
