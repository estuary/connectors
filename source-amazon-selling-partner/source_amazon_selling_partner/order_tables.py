"""
The flat order tables: `orders`, `order_item` and `order_item_serial_number`.

raw_orders fills them from the orders it reads, so they cost no extra requests.
Their columns are named after Amazon's older Orders API v0. A column is filled
only where Amazon's migration guide names a field that clearly holds the same
value:
https://developer-docs.amazon.com/sp-api/docs/orders-api-migration-guide

Amazon's API v0 model lists the spellings the enum tables below restore:
https://github.com/amzn/selling-partner-api-models/blob/main/models/orders-api-model/ordersV0.json

Every other column is declared and left empty, marked "Unconfirmed" where the
order holds something similar, which the guide sometimes names, and "Not
available" where it does not.
"""

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from logging import Logger
from typing import Annotated, Any

from estuary_cdk.capture.common import BaseDocument
from pydantic import AwareDatetime, BeforeValidator, Field, ValidationError

from .models import Order, sortable_utc

ORDER_STATUSES = {
    "PENDING_AVAILABILITY": "PendingAvailability",
    "PENDING": "Pending",
    "UNSHIPPED": "Unshipped",
    "PARTIALLY_SHIPPED": "PartiallyShipped",
    "SHIPPED": "Shipped",
    "CANCELLED": "Canceled",
    "UNFULFILLABLE": "Unfulfillable",
    "INVOICE_UNCONFIRMED": "InvoiceUnconfirmed",
}
FULFILLMENT_CHANNELS = {"AMAZON": "AFN", "MERCHANT": "MFN"}
SERVICE_LEVELS = {
    "EXPEDITED": "Expedited",
    "FREE_ECONOMY": "FreeEconomy",
    "NEXT_DAY": "NextDay",
    "PRIORITY": "Priority",
    "SAME_DAY": "SameDay",
    "SECOND_DAY": "SecondDay",
    "SCHEDULED": "Scheduled",
    "STANDARD": "Standard",
}
INVOICE_STATUSES = {
    "NOT_REQUIRED": "NotRequired",
    "NOT_FOUND": "NotFound",
    "PROCESSING": "Processing",
    "ERRORED": "Errored",
    "ACCEPTED": "Accepted",
}
CONDITIONS = {
    "NEW": "New",
    "USED": "Used",
    "COLLECTIBLE": "Collectible",
    "REFURBISHED": "Refurbished",
    "PREORDER": "Preorder",
    "CLUB": "Club",
}
CONDITION_SUBTYPES = {
    "NEW": "New",
    "MINT": "Mint",
    "VERY_GOOD": "Very Good",
    "GOOD": "Good",
    "ACCEPTABLE": "Acceptable",
    "POOR": "Poor",
    "CLUB": "Club",
    "OEM": "OEM",
    "WARRANTY": "Warranty",
    "REFURBISHED_WARRANTY": "Refurbished Warranty",
    "REFURBISHED": "Refurbished",
    "OPEN_BOX": "Open Box",
    "ANY": "Any",
    "OTHER": "Other",
}
PRICE_DESIGNATIONS = {"BUSINESS_PRICE": "BusinessPrice"}
TAX_COLLECTION_MODELS = {"MARKETPLACE_FACILITATOR": "MarketplaceFacilitator"}

REPLACEMENT_ASSOCIATIONS = ("REPLACEMENT_ORIGINAL_ID", "EXCHANGE_ORIGINAL_ID")


# As with raw_orders, an older copy of an order can be committed after a newer
# one, so each row carries its order's lastUpdatedTime and the latest wins. It
# sits in _meta because it isn't one of the published columns, and
# materializations don't turn _meta fields into columns by default.
class OrderTableRow(
    BaseDocument,
    json_schema_extra={
        "else": {"reduce": {"strategy": "maximize", "key": ["/_meta/orderLastUpdatedTime"]}}
    },
):
    class Meta(BaseDocument.Meta):
        orderLastUpdatedTime: str = Field(
            description="The order's lastUpdatedTime. The row from the latest copy of the order is kept.",
        )

    meta_: Meta = Field(  # pyright: ignore[reportGeneralTypeIssues, reportIncompatibleVariableOverride]
        alias="_meta", description="Document metadata"
    )

    @classmethod
    def sourced_schema(cls) -> dict[str, Any]:
        """
        Every column with its type. Schema inference alone drops a column that
        has never held a value, and destinations would then lack it.
        """
        properties: dict[str, Any] = {
            "_meta": {"properties": {"orderLastUpdatedTime": {"type": "string"}}}
        }
        for name, column in cls.model_json_schema(mode="serialization")["properties"].items():
            if name == "_meta":
                continue
            options = column.get("anyOf", [column])
            properties[name] = {"type": [option["type"] for option in options]}
            if "format" in options[0]:
                properties[name]["format"] = options[0]["format"]
        return {"properties": properties}


def _written_as_a_time(value: Any) -> Any:
    # Pydantic would read a bare number as a Unix time and store a wrong date.
    if isinstance(value, datetime) or (isinstance(value, str) and "T" in value):
        return value
    raise ValueError("not an ISO 8601 time")


Instant = Annotated[AwareDatetime, BeforeValidator(_written_as_a_time)]
Long = Annotated[int, Field(strict=True)]


class OrdersRow(OrderTableRow):
    amazon_order_id: str
    # Unconfirmed: the guide says automated shipping settings aren't supported.
    # promiseCalculationInputs.transitTime looks similar.
    automated_shipping_setting_automated_carrier: str | None = None
    automated_shipping_setting_automated_ship_method: str | None = None
    automated_shipping_setting_has_automated_shipping_settings: bool | None = None
    buyer_invoice_preference: str | None = None
    # Not available.
    cba_displayable_shipping_label: str | None = None
    earliest_delivery_date: Instant | None = None
    earliest_ship_date: Instant | None = None
    # Unconfirmed: Amazon now gives this status per package, and an order can
    # have several.
    easy_ship_shipment_status: str | None = None
    electronic_invoice_status: str | None = None
    fulfillment_channel: str | None = None
    # Not available.
    fulfillment_supply_source_id: str | None = None
    has_regulated_items: bool | None = None
    # Not available: it is in the RECIPIENT section, which is not requested.
    is_access_point_order: bool | None = None
    is_business_order: bool | None = None
    # Not available.
    is_estimated_ship_date_set: bool | None = None
    is_global_express_enabled: bool | None = None
    is_iba: bool | None = None
    is_ispu: bool | None = None
    is_premium_order: bool | None = None
    is_prime: bool | None = None
    is_replacement_order: bool | None = None
    # Not available.
    is_sold_by_ab: bool | None = None
    last_update_date: Instant | None = None
    latest_delivery_date: Instant | None = None
    latest_ship_date: Instant | None = None
    marketplace_id: str | None = None
    # Unconfirmed: the guide says these counts aren't supported. The items'
    # fulfilled and unfulfilled quantities could be summed.
    number_of_items_shipped: Long | None = None
    number_of_items_unshipped: Long | None = None
    # Not available.
    order_channel: str | None = None
    order_status: str | None = None
    order_total_amount: str | None = None
    order_total_currency_code: str | None = None
    # Unconfirmed: only preorders can be told apart from standard orders.
    order_type: str | None = None
    # Unconfirmed: payments are now a list, and Amazon publishes no table from
    # its values to the old ones.
    payment_method: str | None = None
    # Not available.
    promise_response_due_date: str | None = None
    purchase_date: Instant | None = None
    replaced_order_id: str | None = None
    sales_channel: str | None = None
    # Unconfirmed: the guide names the merchant's legal name, which isn't the
    # friendly name v0 gave.
    seller_display_name: str | None = None
    seller_order_id: str | None = None
    # Not available.
    ship_service_level: str | None = None
    shipment_service_level_category: str | None = None


class OrderItemRow(OrderTableRow):
    order_item_id: str
    amazon_order_id: str
    asin: str | None = None
    buyer_requested_cancel_buyer_cancel_reason: str | None = None
    buyer_requested_cancel_is_buyer_requested_cancel: bool | None = None
    condition_id: str | None = None
    condition_note: str | None = None
    condition_subtype_id: str | None = None
    deemed_reseller_category: str | None = None
    ioss_number: str | None = None
    # Unconfirmed: Amazon names the giftOption object, but not whether its
    # presence alone means the item is a gift.
    is_gift: bool | None = None
    is_transparency: bool | None = None
    # Not available.
    item_approval_context_approval_status: str | None = None
    item_approval_context_approval_type: str | None = None
    item_price_amount: str | None = None
    item_price_currency_code: str | None = None
    item_tax_amount: str | None = None
    item_tax_currency_code: str | None = None
    points_granted_monetary_amount: str | None = None
    points_granted_monetary_currency_code: str | None = None
    points_granted_points_number: Long | None = None
    price_designation: str | None = None
    # Not available.
    product_info_detail_number_of_items: Long | None = None
    promotion_discount_amount: str | None = None
    promotion_discount_currency_code: str | None = None
    promotion_discount_tax_amount: str | None = None
    promotion_discount_tax_currency_code: str | None = None
    quantity_ordered: Long | None = None
    quantity_shipped: Long | None = None
    scheduled_delivery_end_date: str | None = None
    scheduled_delivery_start_date: str | None = None
    seller_sku: str | None = None
    serial_number_required: bool | None = None
    shipping_discount_amount: str | None = None
    shipping_discount_currency_code: str | None = None
    # Not available: Amazon includes it in the promotion discount tax.
    shipping_discount_tax_amount: str | None = None
    shipping_discount_tax_currency_code: str | None = None
    shipping_price_amount: str | None = None
    shipping_price_currency_code: str | None = None
    shipping_tax_amount: str | None = None
    shipping_tax_currency_code: str | None = None
    # Not available.
    store_chain_store_id: str | None = None
    tax_collection_model: str | None = None
    tax_collection_responsible_party: str | None = None
    title: str | None = None


class OrderItemSerialNumberRow(OrderTableRow):
    serial_number: str
    amazon_order_id: str
    order_item_id: str


Columns = dict[str, Any]


def _at(source: Any, *path: str) -> Any:
    """The value at `path` under `source`, or None where any step is missing."""
    for name in path:
        if not isinstance(source, dict):
            return None
        source = source.get(name)
    return source


def _only(values: Iterable[Any]) -> Any:
    """
    The one value `values` agree on, or None. Amazon now returns some single
    values as lists, and nothing says which entry of several the old value was.
    """
    found = [value for value in values if value is not None]
    return found[0] if found and all(value == found[0] for value in found) else None


def _list(source: Any, *path: str) -> list[Any] | None:
    """The list at `path` under `source`, or None where there isn't one."""
    found = _at(source, *path)
    return found if isinstance(found, list) else None


def _contains(values: list[Any] | None, value: str) -> bool | None:
    """Whether a list holds `value`, or None when Amazon left the list out."""
    return None if values is None else value in values


def _respelled(value: Any, spellings: dict[str, str]) -> Any:
    """An enum value as API v0 spelled it. A value v0 did not have is kept as it is."""
    return spellings.get(value, value) if isinstance(value, str) else value


def _orders_columns(order: Order) -> Iterator[Columns]:
    source = order.model_extra
    programs = _list(source, "programs")
    fulfillment = _at(source, "fulfillment")
    associated = _list(source, "associatedOrders")
    replaced = [
        other for other in associated or [] if _at(other, "associationType") in REPLACEMENT_ASSOCIATIONS
    ]
    yield dict(
        amazon_order_id=order.orderId,
        buyer_invoice_preference=_at(source, "tax", "taxInvoicing", "buyerInvoicePreference"),
        earliest_delivery_date=_at(fulfillment, "deliverByWindow", "earliestDateTime"),
        earliest_ship_date=_at(fulfillment, "shipByWindow", "earliestDateTime"),
        electronic_invoice_status=_respelled(
            _at(source, "tax", "taxInvoicing", "invoiceStatus"), INVOICE_STATUSES
        ),
        fulfillment_channel=_respelled(_at(fulfillment, "fulfilledBy"), FULFILLMENT_CHANNELS),
        is_business_order=_contains(programs, "AMAZON_BUSINESS"),
        is_iba=_contains(programs, "INVOICE_BY_AMAZON"),
        is_ispu=_contains(programs, "IN_STORE_PICK_UP"),
        is_premium_order=_contains(programs, "PREMIUM"),
        is_prime=_contains(programs, "PRIME"),
        is_replacement_order=None if associated is None else bool(replaced),
        last_update_date=order.lastUpdatedTime,
        latest_delivery_date=_at(fulfillment, "deliverByWindow", "latestDateTime"),
        latest_ship_date=_at(fulfillment, "shipByWindow", "latestDateTime"),
        marketplace_id=_at(source, "salesChannel", "marketplaceId"),
        order_status=_respelled(_at(fulfillment, "fulfillmentStatus"), ORDER_STATUSES),
        order_total_amount=_at(source, "proceeds", "grandTotal", "amount"),
        order_total_currency_code=_at(source, "proceeds", "grandTotal", "currencyCode"),
        purchase_date=order.createdTime,
        replaced_order_id=_only(_at(other, "orderId") for other in replaced),
        sales_channel=_at(source, "salesChannel", "marketplaceName"),
        seller_order_id=_only(
            _at(alias, "aliasId")
            for alias in _list(source, "orderAliases") or []
            if _at(alias, "aliasType") == "SELLER_ORDER_ID"
        ),
        shipment_service_level_category=_respelled(
            _at(fulfillment, "fulfillmentServiceLevel"), SERVICE_LEVELS
        ),
    )


def _order_items(order: Order) -> list[Any]:
    return _list(order.model_extra, "orderItems") or []


def _order_item_columns(order: Order) -> Iterator[Columns]:
    for item in _order_items(order):
        product = _at(item, "product")
        condition = _at(product, "condition")
        fulfillment = _at(item, "fulfillment")
        requester = _at(item, "cancellation", "cancellationRequest", "requester")
        serial_requirement = _at(fulfillment, "packing", "serialNumberRequirement", "requirementType")
        points = _at(item, "expense", "pointsCost", "pointsGranted")
        collections = _list(item, "tax", "taxCollections") or []

        proceeds = _list(item, "proceeds", "breakdowns") or []
        price = _subtotal(proceeds, "ITEM")
        price_tax = _detail(proceeds, "TAX", "ITEM")
        shipping = _subtotal(proceeds, "SHIPPING")
        shipping_tax = _detail(proceeds, "TAX", "SHIPPING")
        # Every discount on the item. Its SHIPPING part is also shipping_discount.
        discount = _subtotal(proceeds, "DISCOUNT")
        discount_tax = _detail(proceeds, "TAX", "DISCOUNT")
        shipping_discount = _detail(proceeds, "DISCOUNT", "SHIPPING")

        yield dict(
            order_item_id=_at(item, "orderItemId"),
            amazon_order_id=order.orderId,
            asin=_at(product, "asin"),
            buyer_requested_cancel_buyer_cancel_reason=_at(
                item, "cancellation", "cancellationRequest", "cancelReason"
            ),
            buyer_requested_cancel_is_buyer_requested_cancel=None if requester is None else requester == "BUYER",
            condition_id=_respelled(_at(condition, "conditionType"), CONDITIONS),
            condition_note=_at(condition, "conditionNote"),
            condition_subtype_id=_respelled(_at(condition, "conditionSubtype"), CONDITION_SUBTYPES),
            deemed_reseller_category=_only(
                _at(calculation, "reportingScheme")
                for calculation in _list(item, "tax", "taxCalculationBreakdowns") or []
            ),
            ioss_number=_at(fulfillment, "shipping", "internationalShipping", "iossNumber"),
            is_transparency=_contains(_list(item, "programs"), "TRANSPARENCY"),
            item_price_amount=_at(price, "amount"),
            item_price_currency_code=_at(price, "currencyCode"),
            item_tax_amount=_at(price_tax, "amount"),
            item_tax_currency_code=_at(price_tax, "currencyCode"),
            points_granted_monetary_amount=_at(points, "pointsMonetaryValue", "amount"),
            points_granted_monetary_currency_code=_at(points, "pointsMonetaryValue", "currencyCode"),
            points_granted_points_number=_at(points, "pointsNumber"),
            price_designation=_respelled(_at(product, "price", "priceDesignation"), PRICE_DESIGNATIONS),
            promotion_discount_amount=_at(discount, "amount"),
            promotion_discount_currency_code=_at(discount, "currencyCode"),
            promotion_discount_tax_amount=_at(discount_tax, "amount"),
            promotion_discount_tax_currency_code=_at(discount_tax, "currencyCode"),
            quantity_ordered=_at(item, "quantityOrdered"),
            quantity_shipped=_at(fulfillment, "quantityFulfilled"),
            scheduled_delivery_end_date=_at(fulfillment, "shipping", "scheduledDeliveryWindow", "latestDateTime"),
            scheduled_delivery_start_date=_at(
                fulfillment, "shipping", "scheduledDeliveryWindow", "earliestDateTime"
            ),
            seller_sku=_at(product, "sellerSku"),
            serial_number_required=None if serial_requirement is None else serial_requirement == "REQUIRED",
            shipping_discount_amount=_at(shipping_discount, "amount"),
            shipping_discount_currency_code=_at(shipping_discount, "currencyCode"),
            shipping_price_amount=_at(shipping, "amount"),
            shipping_price_currency_code=_at(shipping, "currencyCode"),
            shipping_tax_amount=_at(shipping_tax, "amount"),
            shipping_tax_currency_code=_at(shipping_tax, "currencyCode"),
            tax_collection_model=_respelled(
                _only(_at(collection, "model") for collection in collections), TAX_COLLECTION_MODELS
            ),
            tax_collection_responsible_party=_only(
                _at(collection, "responsibleParty") for collection in collections
            ),
            title=_at(product, "title"),
        )


def _subtotal(proceeds: list[Any], category: str) -> dict[str, Any] | None:
    """The amount and currency of one category of an item's proceeds."""
    return _only(_at(entry, "subtotal") for entry in proceeds if _at(entry, "type") == category)


def _detail(proceeds: list[Any], category: str, subtype: str) -> dict[str, Any] | None:
    """The amount and currency of one part of a category, such as the tax on shipping."""
    return _only(
        _at(detail, "value")
        for entry in proceeds
        if _at(entry, "type") == category
        for detail in _list(entry, "detailedBreakdowns") or []
        if _at(detail, "subtype") == subtype
    )


def _order_item_serial_number_columns(order: Order) -> Iterator[Columns]:
    for item in _order_items(order):
        for serial_number in _list(item, "product", "serialNumbers") or []:
            yield dict(
                serial_number=serial_number,
                amazon_order_id=order.orderId,
                order_item_id=_at(item, "orderItemId"),
            )


@dataclass(frozen=True)
class OrderTable:
    name: str
    key: list[str]
    model: type[OrderTableRow]
    columns: Callable[[Order], Iterator[Columns]]

    def rows(self, log: Logger, order: Order) -> Iterator[OrderTableRow]:
        """
        The order's rows. A value of an unexpected type leaves its column empty,
        and one in the key leaves out the row. A section of an unexpected type
        counts as missing. A value or row left out is logged rather than
        raised: raw_orders captures the order whatever it holds, and an error
        here would stop it at the same order on every retry.
        """
        for columns in self.columns(order):
            # Empty columns are left out rather than sent as null: copies with an
            # equal lastUpdatedTime are merged, and a null would erase a value the
            # other copy has.
            columns = {name: value for name, value in columns.items() if value is not None}
            meta = self.model.Meta(op="u", orderLastUpdatedTime=sortable_utc(order.lastUpdatedTime))
            try:
                yield self.model(_meta=meta, **columns)
                continue
            except ValidationError as err:
                unexpected = {str(error["loc"][0]) for error in err.errors()}

            details = {"table": self.name, "amazon_order_id": order.orderId, "columns": sorted(unexpected)}
            if unexpected & {pointer.removeprefix("/") for pointer in self.key}:
                log.warning("left out an order table row without a usable key", details)
                continue
            log.warning("left order table columns empty: Amazon sent values of an unexpected type", details)
            yield self.model(
                _meta=meta, **{name: value for name, value in columns.items() if name not in unexpected}
            )


ORDER_TABLES = {
    table.name: table
    for table in (
        OrderTable("orders", ["/amazon_order_id"], OrdersRow, _orders_columns),
        # Amazon only promises that orderItemId is unique within its order.
        OrderTable("order_item", ["/order_item_id", "/amazon_order_id"], OrderItemRow, _order_item_columns),
        OrderTable(
            "order_item_serial_number",
            ["/serial_number", "/amazon_order_id", "/order_item_id"],
            OrderItemSerialNumberRow,
            _order_item_serial_number_columns,
        ),
    )
}
