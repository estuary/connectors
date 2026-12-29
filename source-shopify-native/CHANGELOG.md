# Changelog

## 2026-12-23

### Added
- `order_returns` return shipping fees now include `finalizedTaxAmountSet`, the tax charged on each fee.

### Changed
- Data is captured from version 2026-10 of Shopify's Admin API instead of 2026-01.
- `orders` and `order_refunds` documents' `displayFulfillmentStatus` is `FULFILLMENT_NOT_REQUIRED` instead of `UNFULFILLED` for orders with nothing left to fulfill.
- `order_transactions` documents' `errorCode` gives more specific decline reasons and reports suspected fraud as `FRAUD_SUSPECTED` instead of `RISKY`.
- `balance_transactions` documents' `type` is `CURRENCY_CONVERSION` instead of `ADJUSTMENT` for currency conversions.
- `disputes` documents' `status` can be `PREVENTED`.
- `disputes` documents' `evidenceDueBy`, `evidenceSentOn`, and `finalizedOn` are in UTC instead of the store's time zone.

## 2026-12-02

### Added
- New `payouts` and `balance_transactions` streams capture Shopify Payments
  payouts and balance transactions.

## 2026-12-01

### Fixed
- `inventory_levels` captures changes to a level's `available` quantity even when its inventory item hasn't changed.
- `inventory_levels` emits each inventory level once per poll.

### Changed
- `inventory_levels` documents' `__parentId` is the level's location instead of its inventory item.

### Removed
- `inventory_levels` documents no longer include `scheduledChanges`, which was always empty.

## 2026-11-24

### Added
- `order_refunds` refunds now include `orderAdjustments`, `refundShippingLines`
  with the refunded shipping line's `id`, and `transactions` with each
  transaction's `id`.
- `orders` line items now include `title` and `variantTitle`.

## 2026-11-23

### Changed
- Bulk query results are downloaded without the store's access token.
- Waits at most 5 minutes at a time for Shopify's API rate limit to recover.
- `store` only accepts letters, digits, dots, and hyphens.

## 2026-11-18

### Added
- `orders` line item discount allocations now include `discountApplication`,
  the discount that produced each allocation, with its `index`, type, value,
  and `code` or `title`. The `index` matches the order's `discountApplications`
  entry, except for discounts added by an order edit, which that list omits.
- New `product_variant_contextual_pricing` stream captures each product variant's price and
  compare-at price in the countries listed in the new `Contextual Pricing Countries` advanced
  setting.
- New `price_lists` stream captures the store's price lists.
- New `price_list_prices` stream captures each product variant's price on each price list.

### Changed
- The `markets` stream captures the countries each market covers.

## 2026-11-16

### Added
- `orders` discount applications from discount codes now include `code`, the
  discount code that was applied to the order.

## 2026-11-02

### Added
- New `order_shipping_lines` stream captures each order's shipping lines, with
  their method and prices.

## 2026-09-30

### Changed
- Captures keep running when a Shopify store is frozen (HTTP 402), locked (423), or no
  longer exists (404). Such a store is skipped with a warning and resumes from its last
  persisted cursor once it is reachable again after a future connector restart.
- A binding for a stream that no configured store can serve now opens idle with a warning
  instead of failing validation and the capture.

## 2026-09-29

### Added
- New `Max Concurrent Bulk Operations` setting under Advanced Config limits
  how many bulk query operations the connector runs at once for each store
  (1 to 5, default 5). Lower it to leave Shopify's bulk operation slots free
  for other systems that submit bulk queries through the same app.

### Changed
- On startup, the connector now cancels only the bulk query operations it
  submitted itself, which it marks with a `# Estuary Flow Managed Bulk Query`
  comment. Bulk queries submitted by other systems through the same app are
  left running.

## 2026-08-27

### Added
- `orders` line items now include `name`, the line item's title as it appears
  on the order (the product title, with the variant title appended when the
  variant has one). This identifies what sold on orders whose line items were
  entered without a `sku`.

## 2026-08-19

### Fixed
- `products`, `custom_collections`, and `smart_collections` no longer fail
  entirely for stores whose access token doesn't grant `read_publications`.
  The connector now omits publication data instead of failing the whole
  export when that scope is missing.

## 2026-08-18

### Added
- `order_returns` now captures each return's `returnShippingFees` (the shipping
  fee charged on the return) and each return line item's `fulfillmentLineItem`
  (tying it back to the order's original line item).

## 2026-08-08

### Added
- New `markets` stream capturing each Shopify Market, with that market's
  market catalogs embedded as a `catalogs` list. Requires the `read_markets`
  access scope. The stream is skipped for stores that don't grant it.

### Changed
- `locations` and `location_metafields` now include deactivated locations.
  Existing captures pick up a deactivated location once its `updatedAt`
  advances. Locations deactivated before this release require a backfill of
  those bindings to appear.
