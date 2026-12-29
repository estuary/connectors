# Changelog

## 2026-12-28

### Fixed

- `financial_transactions` captures every `currencyAmount` as text. Whole amounts
  were numbers and fractional ones text, which destinations can't load as one
  numeric column.
- Backfilling `catalog_items` requests a new listings report instead of reusing one
  from before the backfill. If Amazon cancels the request, the backfill uses an older
  report, with its age in `refreshedAt`, instead of finishing with no listings.
- Adding a marketplace to a running capture backfills `raw_orders`, `all_orders` and
  `sales_and_traffic_by_date` from Start Date. The added marketplace's history was
  missing before.

## 2026-12-23

### Added

- `orders`, `order_item` and `order_item_serial_number` hold the orders in
  `raw_orders` as flat tables. `raw_orders` fills them from the orders it reads,
  with no extra requests to Amazon. They are discovered disabled, because they
  add to the data volume. Turning one on in an existing capture reads the orders
  created since Start Date again.

## 2026-12-21

### Added

- `financial_transactions` reads each transaction again 14 and 30 days after it
  posts, so released deferred transactions show sooner than the final lookback.

### Fixed

- `raw_orders` captures orders updated shortly before the capture started that Amazon
  made searchable only after the backfill had read them.
- `raw_orders` windows share their edge second, so no order falls between two windows.
- A scheduled backfill of `financial_transactions` or `raw_orders` reads up to where
  the incremental sync has reached, instead of ending days earlier.
- `financial_transactions` keeps the copy of each transaction read last, by the
  new `readAt` field, so a backfill can't undo a released status.
- A report file that names no text encoding and isn't UTF-8 no longer stops the
  capture. It is read in the likeliest encoding, with a warning.
- `catalog_items` requests a new listings report when a reused one has translated
  headers, instead of failing until Amazon's copy expires.
- The connection test rejects marketplaces the account is listed in but doesn't
  sell in.

## 2026-11-13

### Added

- `catalog_items` refreshes listed ASIN summaries and seller SKUs per marketplace daily.
- `raw_orders` captures orders from the Orders API as Amazon updates them.
- `financial_transactions` captures transactions from the Finances API.
- `settlement_reports` captures each row of the settlement reports Amazon
  generates for the account.
- `all_orders` captures each row of Amazon's all-orders report with every
  column, including the buyer's shipping city, state, postal code and country
  and `cpf`.
- `sales_and_traffic_by_date` is discovered disabled and captures daily sales
  and traffic figures for each marketplace from Amazon's Sales and Traffic
  report.
