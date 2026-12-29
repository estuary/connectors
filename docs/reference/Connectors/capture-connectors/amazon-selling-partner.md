---
description: Capture Amazon seller orders, financial transactions, settlement reports, all-orders rows, daily sales and traffic totals, and catalog items into Estuary.
---

# Amazon Selling Partner

This connector captures data from an Amazon seller account into Estuary collections.
It reads the [Selling Partner API (SP-API)](https://developer-docs.amazon.com/sp-api/) with
Login with Amazon credentials: the Orders API, Finances API, Reports API and Catalog Items API.

## Supported data resources

| Stream                      | Description                                                                                  | Replication            | Key                         |
| --------------------------- | -------------------------------------------------------------------------------------------- | ---------------------- | --------------------------- |
| `raw_orders`                | Orders, with their items, proceeds, expenses, promotions, cancellation, fulfillment, packages, tax and payment sections. | Incremental + backfill | `/orderId`                  |
| `orders`                    | One row per order, with flat columns. Filled by `raw_orders`. Discovered disabled.           | From `raw_orders`      | `/amazon_order_id`          |
| `order_item`                | One row per order item, with flat columns. Filled by `raw_orders`. Discovered disabled.      | From `raw_orders`      | `/order_item_id`, `/amazon_order_id` |
| `order_item_serial_number`  | One row per serial number of an order item. Filled by `raw_orders`. Discovered disabled.     | From `raw_orders`      | `/serial_number`, `/amazon_order_id`, `/order_item_id` |
| `financial_transactions`    | Transactions from the Finances API.                                                          | Incremental + backfill | `/transactionId`            |
| `settlement_reports`        | Each row of the settlement reports Amazon generates for the account.                         | Incremental + backfill | `/reportId`, `/rowNumber`   |
| `all_orders`                | Each row of Amazon's all-orders report (orders by last update), with every column.           | Incremental + backfill | `/reportId`, `/rowNumber`   |
| `catalog_items`             | Listed ASIN catalog summaries, seller SKUs and listing status for each marketplace. | Full refresh | `/asin`, `/marketplaceId` |
| `sales_and_traffic_by_date` | Daily catalog-wide sales and traffic totals for each marketplace, from the Sales and Traffic report. Discovered disabled. | Incremental + backfill | `/marketplaceId`, `/date`   |

`raw_orders` holds each order as one document, as Amazon returns it, with its items nested inside.
`raw_orders` keeps the copy of each order with the latest `lastUpdatedTime`.
`sales_and_traffic_by_date` keeps each day's copy from the newest report.
These rules apply regardless of when backfill and incremental syncs commit.

The write schema declares keys and fields the connector uses.
Schema inference fills in other fields.

### Order tables

`orders`, `order_item` and `order_item_serial_number` hold the orders in `raw_orders` as flat tables.
Their columns are named after Amazon's older Orders API (v0), and values such as `order_status` use its spelling, for example `Canceled`.

- **The three tables are off by default.** `raw_orders` is on.
  The tables repeat much of what `raw_orders` holds, so turning them on adds to the data volume you capture and materialize.
- It's best to turn them on when you set up the capture, with an explicit Start Date.
  Turning one on later reads your orders again, as described below.
- `raw_orders` fills the tables from the orders it reads, so they make no extra requests to Amazon.
  Each table needs `raw_orders` enabled, and its own interval has no effect.
- When you add, re-enable or backfill one of the tables, the connector backfills `raw_orders` to fill it.
  That reads every order created since Start Date again, and adds a new copy of each to `raw_orders` and every enabled order table.
- A table added or re-enabled later can be behind `raw_orders` for orders created before Start Date.
  Those orders are missing, or keep the values they had when the table was disabled, until their next update.
  A blank Start Date means 30 days before the table was added or re-enabled, so set an explicit, earlier one first.
- When an order changes, its rows are updated.
  A cancelled order keeps its row, with the `order_status` `Canceled`.
- **Rows are never deleted.**
  Amazon doesn't say whether an item can disappear from an order.
  If one does, or a serial number is replaced, the old row stays.
  `raw_orders` always holds the latest list of items.
- Every column of the three tables is created in the destination, including the always-empty ones listed below.
  Leaving columns out with the materialization's field selection still removes them.
- A yes/no column is empty, not false, when Amazon leaves out the field it comes from.
- A value of an unexpected type leaves its column empty, or leaves out the row if it is part of the key, and logs a warning.
  A whole section of an unexpected type is treated as missing.
  `raw_orders` still holds the order as Amazon sent it.
- When Amazon returns several different values for a column that holds one, the column is empty.
- `promotion_discount_amount` includes any shipping discount, which is also in `shipping_discount_amount`.
  Don't add the two together.
- `promotion_discount_tax_amount` includes the tax on any shipping discount, so `shipping_discount_tax_amount` is empty.
- `item_price_amount` includes tax when Amazon doesn't report the tax separately.

Columns are filled where Amazon's [migration guide](https://developer-docs.amazon.com/sp-api/docs/orders-api-migration-guide) names a field that clearly holds the same value.
The rest are always empty, in two groups.

#### Columns not confirmed yet

Amazon returns something similar, and the guide names a field for some of these, but the values or their meaning differ.
They stay empty until they are confirmed with a seller's orders.

- `orders`: `automated_shipping_setting_automated_carrier`, `automated_shipping_setting_automated_ship_method`, `automated_shipping_setting_has_automated_shipping_settings`, `easy_ship_shipment_status`, `number_of_items_shipped`, `number_of_items_unshipped`, `order_type`, `payment_method`, `seller_display_name`
- `order_item`: `is_gift`

#### Columns Amazon doesn't provide

Amazon's current Orders API has no separate field for these, or returns it only in a section the connector doesn't request.

- `orders`: `cba_displayable_shipping_label`, `fulfillment_supply_source_id`, `has_regulated_items`, `is_access_point_order`, `is_estimated_ship_date_set`, `is_global_express_enabled`, `is_sold_by_ab`, `order_channel`, `promise_response_due_date`, `ship_service_level`
- `order_item`: `item_approval_context_approval_status`, `item_approval_context_approval_type`, `product_info_detail_number_of_items`, `shipping_discount_tax_amount`, `shipping_discount_tax_currency_code`, `store_chain_store_id`

Buyer, buyer tax, shipping address and default ship-from columns are not created at all.

## Limitations

- **`all_orders` rows repeat once per report.** Rows are keyed by report and row number.
  An order line appears in each report that includes it, including the hour each daily poll reads again.
  A line's current state is in its newest report, by `reportCreatedTime`.
  Summing rows per order overcounts.
- **`all_orders` keeps every column**, including `ship-city`, `ship-state`, `ship-postal-code`, `ship-country` and `cpf` (Brazilian taxpayer number).
  To omit fields from your destination, deselect them with the materialization's field selection.
- **`all_orders` needs an interval of at least one hour** and cannot be backfilled on a schedule.
  Each backfill adds new copies of its rows.
  `createReport` accepts at most 25 marketplace IDs for it.
- **`all_orders` can include orders from marketplaces you didn't configure.**
  Sellers report that Amazon returns the whole region's orders for this report.
  Each row's `marketplaceIds` lists the marketplaces requested, not where the order was placed.
  Use the row's `sales-channel` column to tell them apart, and its `currency` column before summing amounts.
- **`sales_and_traffic_by_date` needs the Brand Analytics role**, so it is discovered disabled.
  Enable it only if the application has that role.
  It covers complete UTC days only.
  Each daily poll reads up to the last 30 complete days again.
- **Settlement reports are kept by Amazon for 90 days.** Older reports cannot be captured, whatever the start date.
  Each poll lists the last three days of reports again, to catch reports Amazon lists late.
  Reports listed later require backfilling the binding while Amazon still keeps them.
- **`raw_orders` does not request the `BUYER`, `RECIPIENT` or `FULFILLMENT_ORDERS` sections.**
  Buyer and recipient sections carry personal data, which Amazon releases only to applications approved for restricted roles.
  The fulfillment-orders section holds fulfillment order IDs for Easy Ship and Seller Flex orders.
- Amazon serves about two years of order history, all-orders reports and Sales and Traffic reports.
  Data older than that is not captured.
- Each region (North America, Europe, Far East) is captured separately.
  Use one capture per region.

## Notes

- The first data row of each settlement report is a summary row, marked `summaryRow: true`.
  Settlement amounts are captured as Amazon writes them, so some marketplaces use a comma as the decimal separator.
- Settlement reports and financial transactions are not filtered by the configured marketplaces.
  They cover every marketplace the account sells in within the region.
- Each financial transaction is read five times: about 15 minutes, 72 hours, 14 days and 30 days after it posts, and at Financial Transactions Lookback (90 days by default).
  With a lookback under 30 days, the 14-day and 30-day reads happen no later than the lookback.
  The 72-hour read catches late postings, and the later reads catch deferred transactions Amazon has released.
  A released transaction can show as deferred until the next of these reads.
  Changes after the last read are not captured.
  Each transaction's `readAt` is when the connector read it, and the collection keeps the copy read last.
- `financial_transactions` captures every `currencyAmount` as text, such as `"10"` and `"12.34"`, so whole and fractional amounts have one type.
  Destinations that support numbers in text form load them as numeric columns.
- Adding a marketplace to a running capture backfills `raw_orders`, `all_orders` and `sales_and_traffic_by_date` from Start Date, so its history is captured.
  The backfill reads the other marketplaces again too, which adds new copies of their `all_orders` rows.
  Any order tables you enabled are filled with the added marketplace's orders too.
  Incremental syncs carry on from where they were.
  If Start Date is blank, only the last 30 days are loaded, and the connector logs a warning.
  To load more, set an earlier Start Date before adding the marketplace.
  A marketplace that is removed and later added back is loaded again.
  `catalog_items` includes an added marketplace from its next refresh.
- Raising Financial Transactions Lookback reads the newly covered time again, back to Start Date.
  A blank Start Date allows only 30 days, so set an earlier Start Date first.
- A daily orders sweep reads each order update once more, after it is Orders Lookback old.
  It catches orders Amazon makes searchable later than the incremental overlap.
  It runs at backfill priority when at least a day of updates is due.
  The first sweep also covers updates from Orders Lookback before the capture started, but not from before Start Date.
- Order windows that take over 10 hours to read are shrunk, down to one hour.
  The capture fails if a window and its smaller retries take over 20 hours in all.
  For a very busy account, set Window Size to `PT1H`, which gives each hour of orders the full 20 hours.
- A report file that names no text encoding is read as UTF-8 if it is valid UTF-8.
  Otherwise the connector picks the likeliest encoding and logs a warning, so check accented or Japanese text from that report.
  It tries Japanese encoding first only for reports from Japan.
  For `all_orders`, and reports that don't say which marketplace they are from, it does so if the account sells in Japan.
- The first orders backfill request waits about six minutes at the default rate.
  The rate bucket starts with one token and needs three for backfill, leaving two reserved for incremental requests.
  At 0.0056 tokens per second, two tokens take about 357 seconds to refill.
  A recent window's upper bound can add a wait: it must lag the present by 2 minutes and 30 seconds.
- Requested reports have a two-hour timeout while waiting for Amazon to finish.
  A timeout or `FATAL` status fails the capture.
  After two cancellations for the full requested range, the connector treats it as empty and skips it.
  This applies to `all_orders`, `sales_and_traffic_by_date` and the reports used by `catalog_items`.
  Settlement reports only read reports Amazon has already finished.
- `catalog_items` gets ASINs from the All Listings Report (`GET_MERCHANT_LISTINGS_ALL_DATA`) for each marketplace.
  It looks up catalog summaries with `searchCatalogItems` and includes seller SKUs, listing status and refresh time.
  It refreshes daily by default, and its interval must be at least three hours.
  At about 3 million listed ASINs across marketplaces, a refresh can exceed the daily 24-hour restart and repeatedly lose its progress, because it is checkpointed only when complete.
  ASINs the catalog lookup does not return are not captured.
  An ASIN that drops out of the All Listings Report is not deleted: its document keeps the values from its last refresh.
- Backfilling `catalog_items` requests a new All Listings Report for each marketplace.
  If Amazon cancels that request twice, the backfill uses the newest earlier report Amazon still keeps, waiting for one it is still making, and logs a warning.
  Listings read this way have that report's creation time in `refreshedAt`, and the next refresh updates them.
  With no earlier report, the marketplace is treated as having no listings.
- Sandbox mode skips the marketplace participation check after testing credentials.
  If a configured marketplace is missing from the account's participation list, the connection test shows:

  ```text
  The selling account does not participate in marketplace(s) <IDs> in the <region> region. Marketplaces it participates in: <IDs or none>.
  ```

## Rate limits

Amazon limits each SP-API operation separately, with a steady rate and a burst.
The connector starts with these default limits and adopts rates Amazon reports in response headers:

| Operation                  | Rate                  | Burst |
| -------------------------- | --------------------- | ----- |
| `searchCatalogItems`       | 2 per second          | 2     |
| `searchOrders`             | 0.0056 per second     | 20    |
| `listTransactions`         | 0.5 per second        | 10    |
| `getReports`               | 0.0222 per second     | 10    |
| `createReport`             | 0.0167 per second     | 15    |
| `getReport`                | 2 per second          | 15    |
| `getReportDocument`        | 0.0167 per second     | 15    |

A request Amazon still rejects as throttled is retried after a wait.
Shorter binding intervals use more of each budget.

## Prerequisites

- An Amazon seller account (Seller Central) and its marketplace IDs.
- A Selling Partner API application authorized by that account, with these roles:
  - **Inventory and Order Tracking** for `raw_orders`, the order tables it fills, and `all_orders`. Amazon also accepts some
    other roles for the Orders API.
  - **Finance and Accounting** for `financial_transactions` and `settlement_reports`.
  - **Brand Analytics** for `sales_and_traffic_by_date`.
  - **Product Listing** for `catalog_items`, including the catalog lookup.
- The application's Login with Amazon client ID and client secret, and a refresh token.
  See [Authentication](#authentication).

The connection test checks credentials and marketplace participation, but does not test stream roles.
A missing stream role fails the whole capture at run time, so disable the bindings your application has no role for.
The Sales and Traffic error names the Brand Analytics role.
The catalog lookup's HTTP 403 error names Product Listing as the likely missing role.

## Authentication

The connector accepts **Login with Amazon** (LWA) credentials, which you enter yourself.
Signing in through the Estuary dashboard is not available yet.

To get the credentials:

1. In Seller Central, open the developer console and register an SP-API application with the
   roles listed under [Prerequisites](#prerequisites).
2. Copy the application's **LWA client ID** and **LWA client secret**.
3. Authorize the application for your seller account (self-authorization) and copy the
   **refresh token** Amazon shows.

See Amazon's [self-authorization guide](https://developer-docs.amazon.com/sp-api/docs/self-authorization).

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the Data Flow specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors.
The values and sample below provide configuration details for this connector.

### Properties

#### Endpoint

| Property                                           | Title                            | Description                                                                                                                                  | Type    | Required/Default |
| -------------------------------------------------- | -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- | ------- | ---------------- |
| **`/credentials`**                                 | Authentication                   | Login with Amazon credentials.                                                                                                               | object  | Required         |
| `/credentials/credentials_title` | Authentication Type | Must be `Login with Amazon`. | string | `Login with Amazon` |
| **`/credentials/client_id`**                       | LWA Client ID                    | The SP-API application's Login with Amazon client ID.                                                                                        | string  | Required         |
| **`/credentials/client_secret`**                   | LWA Client Secret                | The SP-API application's Login with Amazon client secret.                                                                                    | string  | Required         |
| **`/credentials/refresh_token`**                   | Refresh Token                    | The refresh token issued when the selling account authorized the application.                                                               | string  | Required         |
| **`/region`**                                      | Region                           | The SP-API region of the selling account: `North America`, `Europe` or `Far East`.                                                          | string  | Required         |
| **`/marketplace_ids`**                             | Marketplace IDs                  | 1 to 50 unique marketplace IDs, such as `ATVPDKIKX0DER` for Amazon.com. All must belong to the selected region. `all_orders` allows at most 25.                           | array   | Required         |
| `/start_date`                                      | Start Date                       | UTC date and time bounding the backfill. Orders created before it and updated after the capture starts are still captured. If omitted, UTC midnight 30 days before each stream first starts backfilling. Catalog refreshes do not use it.          | string  | 30 days ago      |
| `/advanced/window_size`                            | Window Size                      | Date window size for orders and financial transactions. ISO 8601 duration from `PT1H` to `P30D`, inclusive.                                        | string  | P1D              |
| `/advanced/overlap`                                | Incremental Overlap              | How far incremental order requests reach back to catch late search results. ISO 8601 duration from zero (`PT0S`) to `PT1H`, inclusive.                   | string  | PT10M            |
| `/advanced/orders_lookback`                        | Orders Lookback                  | How old each order update must be before the daily orders sweep reads it again, to catch orders Amazon makes searchable late. ISO 8601 duration of at least `PT1H`. | string  | PT48H            |
| `/advanced/financial_transactions_lookback`        | Financial Transactions Lookback  | Delay before the final financial transaction read, to catch released deferred transactions. ISO 8601 duration from `P4D` to `P180D`, inclusive.           | string  | P90D             |
| `/advanced/sandbox`                                | Use Sandbox                      | Send requests to Amazon's SP-API sandbox, which returns fixed example responses. For testing only.                                           | boolean | `false`          |

The backfill start is saved in each stream's state before work begins.
Restarting the capture resumes that saved backfill position.
The allowed duration ranges include both endpoints.

#### Bindings

| Property    | Title    | Description                                                                                                                         | Type   | Required/Default |
| ----------- | -------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------ | ---------------- |
| **`/name`** | Name     | Name of the resource to capture.                                                                                                    | string | Required         |
| `/interval` | Interval | Interval between syncs. Discovery sets `PT15M` for orders and financial transactions, `PT1H` for settlement reports, and `P1D` for all-orders, Sales and Traffic, and catalog items. An omitted value is `PT15M`, which is too short for `all_orders` and `catalog_items`. | string | Varies           |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-amazon-selling-partner:v1
        config:
          credentials:
            credentials_title: Login with Amazon
            client_id: <secret>
            client_secret: <secret>
            refresh_token: <secret>
          region: North America
          marketplace_ids:
            - ATVPDKIKX0DER
          start_date: "2026-01-01T00:00:00Z"
    bindings:
      - resource:
          name: raw_orders
          interval: PT15M
        target: ${PREFIX}/raw_orders
      - resource:
          name: financial_transactions
          interval: PT15M
        target: ${PREFIX}/financial_transactions
      - resource:
          name: settlement_reports
          interval: PT1H
        target: ${PREFIX}/settlement_reports
      - resource:
          name: all_orders
          interval: P1D
        target: ${PREFIX}/all_orders
      - resource:
          name: catalog_items
          interval: P1D
        target: ${PREFIX}/catalog_items
```
