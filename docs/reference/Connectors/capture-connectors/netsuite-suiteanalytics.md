---
description: Use the NetSuite SuiteAnalytics connector to load tables, such as Transactions, Reports, and Lists. Setup guide walks through NetSuite connection, special columns, and sync modes.
---

import ReactPlayer from "react-player";

# NetSuite SuiteAnalytics Connect

This connector captures data from Oracle NetSuite into Estuary collections. It uses the SuiteAnalytics Connect feature in order to both load large amounts of data quickly, as well as introspect the available tables, their schemas, keys, and cursor fields.

In general, SuiteAnalytics Connect is the preferred method to retrieve data from NetSuite.
However, if you don't have SuiteAnalytics, see the [SuiteQL connector](./netsuite-suiteql.md) instead.

<ReactPlayer controls url="https://www.youtube.com/watch?v=CN3RXry0o9k" />

## Supported data resources

Estuary [discovers](/concepts/captures/#discovery) all of the tables to which you grant access during [setup](#setup).

During discovery, the connector reads NetSuite's SuiteAnalytics metadata to find each table, its columns, its primary key, and its candidate cursor fields. From this, it proposes a binding for each table with a default [sync mode](#sync-modes-and-data-loading). About 50 commonly used tables, such as `transaction`, `transactionLine`, `Customer`, and `item`, are enabled by default. Other tables are discovered but disabled until you enable them.

:::note Discovery time
Discovery reads metadata for every table your NetSuite role can access, not only the tables you enable. Its duration depends on the size of your NetSuite account, not on the number of bindings. On large accounts, discovery can take 20 minutes or more. Wait for it to finish rather than reloading the page and starting again.
:::

## Sync modes and data loading

Each table binding uses one of four sync modes. The connector picks a mode during discovery from the cursor and key columns it finds for each table. You can change the mode in the binding configuration.

### Incremental

Tables with a date-time column suitable for change tracking (configured via [`log_cursor`](#bindings)) are synced **incrementally**. Most base record tables — such as `Transaction`, `Account`, `Customer`, `Employee`, `Item`, `Subsidiary`, and `Vendor` — have a `lastmodifieddate` column that the connector discovers automatically. Some linking tables, including `TransactionLine`, `NextTransactionLineLink`, `PreviousTransactionLineLink`, `NextTransactionAccountingLineLink`, and `PreviousTransactionAccountingLineLink`, also use `lastmodifieddate` (or `linelastmodifieddate`) for incremental capture.

During incremental sync, the connector queries only for rows modified since the last checkpoint. The polling frequency is controlled by the [`interval`](#bindings) setting (default: 1 hour). For fresher data, lower the interval on the bindings that need it. Going lower than 5 minutes (`PT5M`) gains little, because the connector holds back the most recent 2 minutes of changes to allow for NetSuite's own delay in making them visible.

**How to tell if a table is incremental:** check the binding's `log_cursor` field. If it's set (for example, `lastmodifieddate`), the table is incremental.

### Paginated backfill

Tables that have a `page_cursor` but no `log_cursor` are loaded by **paginated backfill** — the connector reads the entire table in ordered pages using the [`page_cursor`](#bindings). To re-read the table on a recurring basis, set a [`schedule`](#setting-a-schedule) cron expression. `TransactionAccountingLine` defaults to this mode with no schedule, because the `transaction` binding's [association](#table-associations) reloads its rows when a transaction changes. An edit to an accounting line that does not change its transaction's `lastmodifieddate` is not captured unless you set a `schedule` on `TransactionAccountingLine`.

### Single-shot backfill

Tables with a primary key but no usable cursor are loaded by **single-shot backfill**. The connector reads the whole table in one unpaged query instead of paging through it. Discovery turns on [`snapshot_backfill`](#bindings), which the UI calls Single-shot Backfill. It also sets a daily [`schedule`](#setting-a-schedule) to reload the table. Each reload replaces documents by primary key. A single-shot backfill does not detect deletions, and it does not load [associations](#table-associations).

You can also turn on Single-shot Backfill for a table that has cursors, for example when paging on the `page_cursor` makes NetSuite queries time out. The connector then ignores the `page_cursor`. With a `log_cursor`, incremental sync continues after the load. Without one, the connector requires a `schedule`, because the table would otherwise load once and never update.

The connector rejects Single-shot Backfill on a collection keyed only by `/_meta/row_id`. Each reload assigns new row IDs, so it would add another copy of the table instead of replacing it.

### Snapshot

Tables with no primary key and no usable cursor are loaded by **snapshot**. The connector runs a single query that returns the entire table, then compares the result with the previous run's rows to detect deletions. Snapshots run on the binding's [`interval`](#bindings) and use `/_meta/row_id` as the collection key.

A binding uses snapshot mode when it has no `log_cursor`, no `page_cursor`, and Single-shot Backfill off. The connector rejects a snapshot binding whose collection key includes any field other than `/_meta/row_id`. The deletion events a snapshot emits can't fill in those fields. To fix such a binding, set a `log_cursor` or a `page_cursor`. With only a `page_cursor`, also set a `schedule`, or the table loads once and never updates. If the table has no usable cursor, turn on Single-shot Backfill and set a `schedule`.

Don't set a `schedule` on a snapshot. Snapshots run on their `interval` instead.

:::tip Switching from full refresh to incremental
If a table has a `lastmodifieddate` column (or similar date-time field) that isn't currently configured as the `log_cursor`, you can add it to enable incremental sync. After updating the binding, trigger a backfill to re-read the table from the new cursor's starting point.
:::

### Delete handling

Estuary captures deletions in three ways:

- **Via the `DeletedRecord` system table.** For base record tables (such as `Transaction`, `Account`, `Customer`, `Subsidiary`, `Currency`, `Department`, `Employee`, `Item`, and `Vendor`), Estuary reads NetSuite's `DeletedRecord` system table and emits a deletion event to the corresponding collection for each row that appears there. **The `DeletedRecord` binding must itself be enabled in your capture for these events to be emitted.** NetSuite does not record deletions in `DeletedRecord` for many linking and junction tables (notably `transactionLine` and `TransactionAccountingLine`).
- **Via snapshot diffing.** Snapshot bindings detect deletions by comparing each run's `/_meta/row_id` set to the previous run's. Any row that disappears is emitted as a deletion.
- **Via inferred deletes.** After a backfill that reads a whole table, the connector tells destinations to delete the rows that the backfill didn't capture again. See [Inferred deletes](#inferred-deletes).

#### Inferred deletes

This connector supports [inferred deletes](/reference/deletions/#inferred-deletes), so rows deleted from NetSuite can be removed from the destination when the connector reads a whole table again. Materializations that support inferred deletes then delete, or mark as deleted, the destination rows that the read didn't capture again. The linked guide lists what a materialization binding needs for this to apply.

- **Paginated backfill** and **single-shot backfill** bindings do this each time they are [backfilled](/reference/backfilling-data/), including on a [`schedule`](#setting-a-schedule). To remove deleted rows of a table that `DeletedRecord` doesn't cover, such as `transactionLine`, set a `schedule` on its binding.
- **Incremental** bindings with no `page_cursor` and Single-shot Backfill off don't do this, because they never read the whole table. **Snapshot** bindings don't either, because they emit their own deletions.
- Bindings whose backfill a `start_date` or an `initial_backfill_cursor` limits don't do this, because the read doesn't return every row. A `start_date` limits a backfill only when it filters the table's rows, and a `start_date` at or before 1970-01-01 counts as unset.

This applies to captures created on or after 2026-12-17. Older captures keep their existing behavior unless [`emit_backfill_signals`](/guides/advanced-usage/feature-flags/#emit_backfill_signals--no_emit_backfill_signals) is added to the capture's feature flags, and adding `no_emit_backfill_signals` turns it off for newer captures. Adding [`ignore_config_for_backfill_signals`](/guides/advanced-usage/feature-flags/#ignore_config_for_backfill_signals) as well turns it on for bindings that a `start_date` or an `initial_backfill_cursor` limits. The destination then keeps only the rows inside those limits.

:::caution
- The connector treats the rows that its NetSuite role can see as the whole table. If the role loses access to some rows, the next backfill removes them from the destination. The same happens to rows that NetSuite removes on its own.
- A backfill leaves rows that change while it runs to incremental sync. Those rows can disappear from the destination until incremental sync captures them again. That takes one incremental sync after a backfill you start, and up to one `interval` after a scheduled backfill.
:::

## Prerequisites

- Oracle NetSuite [account](https://system.netsuite.com/pages/customerlogin.jsp?country=US)
- Allowed access to all Account permissions options
- A new integration with token-based authentication
- A custom role with access to objects you want to capture. See [setup](#setup).
- A new user assigned to the custom role
- Access token generated for the custom role

## Setup

#### 1. Create a NetSuite account

1. Create an account on the [Oracle NetSuite](https://www.netsuite.com/portal/home.shtml) portal.

2. Confirm your email address.

#### 2. Enable SuiteAnalytics Connect

1. Navigate to **Setup** > **Company** > **Enable Features**.

2. Click the **SuiteCloud** tab.

3. In the **Manage Authentication** section, check the checkbox labeled **TOKEN-BASED AUTHENTICATION**.

4. Save your changes.

5. Next, navigate to **Setup** > **Company** > **Analytics** > **Connectivity** and check the checkbox labeled **SuiteAnalytics Connect**.

6. Save your changes.

#### 3. Find Your Account ID

Find your _Realm_, or Account ID. You'll use this to connect with Estuary.

   1. In your NetSuite portal, go to **Setup** > **Company** > **Company Information**.

   2. Copy your Account ID.

      If you have a production account, it will look like `2345678`. If you're using a sandbox, it'll look like `2345678_SB2`.

#### 4. Generate Consumer Tokens

Create a NetSuite _integration_ to obtain a Consumer Key and Consumer Secret.

   1. Navigate to **Setup** > **Integration** > **Manage Integrations** > **New**.

   2. Give the integration a name, for example, `estuary-rest-integration`.

   3. Make sure the **State** option is enabled.

   4. In the **Authentication** section, check the **Token-Based Authentication** checkbox.

   5. Save your changes.

   Your Consumer Key and Consumer Secret will be shown once. Copy them to a safe place.

#### 5. Set Up a Custom Role

   1. Go to **Setup** > **Users/Roles** > **Manage Roles** > **New**.

   2. Give the role a name, for example, `estuary-integration-role`.

   3. Scroll to the **Permissions** section.

   4. (IMPORTANT) Click **Transactions** and add all the dropdown entities with either **full** or **view** access level.

   5. (IMPORTANT) Click **Reports** and add all the dropdown entities with either **full** or **view** access level.

   6. (IMPORTANT) Click **Lists** and add all the dropdown entities with either **full** or **view** access level.

   7. (IMPORTANT) Click **Setup** and add all the dropdown entities with either **full** or **view** access level.

   8. (IMPORTANT) If you have multiple subsidiaries, make sure to select all of the subsidiaries you want the connector to have access to under the **Role** > **Subsidiary Restrictions** configuration.

   To allow your custom role to reflect future changes, be sure to edit these parameters again when you rename or customize any NetSuite object.

#### 6. Assign the Role to a User

   1. Go to **Setup** > **Users/Roles** > **Manage Users**.

   2. Find the user you want to give access to use with Estuary. In the **Name** column, click the user's name. Then, click the **Edit** button.

   3. Find the **Access** tab.

   4. From the dropdown list, select the role you created previously; for example, `estuary-integration-role`.

   5. Save your changes.

#### 7. Generate User Access Tokens

   1. Go to **Setup** > **Users/Roles** > **Access Tokens** > **New**.

   2. Select an **Application Name**.

   3. Under **User**, select the user you assigned the role previously.

   4. Under **Role**, select the role you assigned to the user previously.

   5. Under **Token Name**, give a descriptive name to the token you are creating, for example `estuary-rest-integration-token`.

   6. Save your changes.

   Your Token ID and Token Secret will be shown once. Copy them to a safe place.

You now have a properly configured account with the correct permissions and all the information you need to connect with Estuary:

- Realm (Account ID)
- Consumer Key
- Consumer Secret
- Token ID
- Token Secret

:::info
You can also authenticate with a username and password, but a consumer/token is recommended for security.
:::

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the NetSuite source connector.

Keep [**Automatically keep schemas up to date**](../../../concepts/captures.md#automatically-update-captures) turned on for this capture. Collection schemas do not accept unknown fields, so with it off, a column added in NetSuite can fail the capture until you refresh its bindings.

### Properties

#### Endpoint

| Property                      | Title                  | Description                                                                                      | Type   | Required/Default |
| ----------------------------- | ---------------------- | ------------------------------------------------------------------------------------------------ | ------ | ---------------- |
| `/account`                     | Netsuite Account ID    | Netsuite realm/Account ID e.g. 2344535, as for `production` or 2344535_SB1, as for `sandbox` | string | Required         |
| `/suiteanalytics_data_source` | Data Source            | Which NetSuite data source to use. This should generally be `NetSuite2.com`                | string | `NetSuite2.com`  |
| `/authentication`             | Authentication Details | Credentials to access your NetSuite account                                                      | object | Required         |
| `/authentication/auth_type`   | Authentication Type    | Type of authentication used, either `token` or `user_pass`.                                      | string | `token`          |

##### Token/Consumer Authentication

| Property                          | Title           | Description                                       | Type   | Required/Default |
| --------------------------------- | --------------- | ------------------------------------------------- | ------ | ---------------- |
| `/authentication/consumer_key`    | Consumer Key    | Consumer key associated with your integration.    | string | Required         |
| `/authentication/consumer_secret` | Consumer Secret | Consumer secret associated with your integration. | string | Required         |
| `/authentication/token_id`       | Token ID       | Access token key                                  | string | Required         |
| `/authentication/token_secret`    | Token Secret    | Access token secret                               | string | Required         |

##### Username/Password Authentication

| Property                   | Title    | Description                            | Type   | Required/Default |
| -------------------------- | -------- | -------------------------------------- | ------ | ---------------- |
| `/authentication/username` | Username | Your NetSuite account's email/username | string | Required         |
| `/authentication/password` | Password | Your NetSuite account's password.      | string | Required         |
| `/authentication/role_id`  | Role ID  | The ID of the role you created. Defaults to 3, which is the ID of the administrator role.        | int    | `3`              |

##### Advanced Config options

| Property                     | Title            | Description                                                                                                                                                                                                         | Type | Required/Default |
| ---------------------------- | ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- | ---------------- |
| `/advanced/connection_limit` | Connection Limit | The maximum number of concurrent data streams to attempt at once.                                                                                                                                                   | int  | 10 Connections   |
| `/advanced/task_limit`       | Task Limit       | The maximum number of concurrent tasks to run at once. A task is either a backfill or incremental load. Backfills can load multiple chunks in parallel, so this must be strictly &lt;= `/advanced/connection_limit` | int  | 5 Tasks          |
| `/advanced/start_date`       | Start Date       | The date that we should attempt to start backfilling from. If not provided, backfill from the beginning. A date at or before 1970-01-01 counts as not provided.                                                      | date | Not Required     |
| `/advanced/query_idle_timeout_seconds` | Query Idle Timeout | Maximum time to wait for the next row during query execution. Query will timeout if no rows are received within this duration. | [`ISO8601` Duration](https://www.digi.com/resources/documentation/digidocs/90001488-13/reference/r_iso_8601_duration_format.htm) | `PT30M` |
| `/advanced/metadata_read_method` | Metadata Read Method | How table and column metadata is read. `Full Catalog Scan` reads each `OA_*` system table in a single query, which is fastest on a healthy account. `Per-Table Batches` reads metadata a table at a time, stitched together with `UNION ALL`. `Per-Table Batches` is slower, but it works when NetSuite cannot serve metadata for some table in the account. | string | `Full Catalog Scan` |
| `/advanced/feature_flags` | Feature Flags | This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support. | string |  |

#### Bindings

| Property                                    | Title                   | Description                                                                                                                           | Type                                                                                                                             | Required/Default                    |
| ------------------------------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| `/name`                                     | Name                    | The name of the table this binding refers to                                                                                          | string                                                                                                                           | Required                            |
| `/interval`                                 | Interval                | How frequently to check for incremental changes                                                                                       | [`ISO8601` Duration](https://www.digi.com/resources/documentation/digidocs/90001488-13/reference/r_iso_8601_duration_format.htm) | `PT1H` (1 Hour) for incremental bindings; `P1D` for snapshot bindings |
| `/schedule`         | Schedule     | [Schedule](#setting-a-schedule) to automatically rebackfill this binding. Accepts a cron expression.      | string |   |
| `/log_cursor`                               | Incremental Cursor      | A date-time column to use for incremental capture of modifications.                                                                   | String                                                                                                                           | Required (Automatically Discovered) |
| `/page_cursor`                              | Backfill Cursor         | An indexed, non-NULL integer column to use for ordered table backfills. Does not need to be unique, but should have high cardinality. | String                                                                                                                           | Required (Automatically Discovered) |
| `/concurrency`                              | Concurrency             | Maximum number of concurrent connections to use for backfilling. Cannot be greater than `/advanced/connection_limit`.                 | int                                                                                                                              | `1`                         |
| `/query_limit`                              | Query Limit             | Maximum number of rows to fetch in a query. Will be divided between all connections if `/concurrency` > 1                             | int                                                                                                                              | `100000`                         |
| `/select_columns`         | Manually Selected Columns     | Override the columns to load from the table. If empty, all columns will be loaded. Ideally this should only be set when loading specific columns is necessary, as it won't automatically update when new columns are added or removed. | string array | `[]`  |
| `/snapshot_backfill`     | Single-shot Backfill           | Run the backfill as one unpaged query instead of paging through the table. Use it when no column works as a Backfill Cursor, or when paging on the Backfill Cursor makes NetSuite queries time out. The table must be small enough to read in one query. The connector ignores any Backfill Cursor. Requires an Incremental Cursor, a schedule, or both. See [Single-shot backfill](#single-shot-backfill). | boolean | `false` |

##### Table Associations

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| `/associations`                             | Associations            | List of associated tables for which related data should be loaded.                                                                    | Array[TableAssociation]                                                                                                          | []                                  |
| `/associations/[n]/child_table_name`        | Foreign Table Name      | The name of the "foreign" table that should be associated with the "parent" binding containing this association                       | String                                                                                                                           | Required                            |
| `/associations/[n]/parent_join_column_name` | Parent Join Column      | The name of the column on the "parent" table to be used as the join key                                                               | String                                                                                                                           | Required                            |
| `/associations/[n]/child_join_column_name`  | Foreign Join Column     | The name of the column on the "foreign" table to be used as the join key                                                              | String                                                                                                                           | Required                            |
| `/associations/[n]/load_during_backfill`    | Load During Backfill    | Whether or not to load associated documents during backfill                                                                           | Boolean                                                                                                                          | False                               |
| `/associations/[n]/load_during_incremental` | Load During Incremental | Whether or not to load associated documents during incremental loads                                                                  | Boolean                                                                                                                          | True                                |

##### Advanced Options

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| `/advanced` | Advanced | Advanced options to customize your binding. | object |  |
| `/advanced/initial_backfill_cursor` | Initial Backfill Cursor | Manually set the starting cursor value for backfill operations. If specified, every backfill that starts from scratch begins at this cursor value instead of the table's minimum value. Useful for partial backfills or resuming from a specific point. | int |  |
| `/advanced/exclude_calculated` | Exclude Calculated Columns | Exclude calculated columns from queries. Keys and cursors are never excluded. | boolean | `true` for newly discovered bindings; `false` for bindings from tasks predating column filtering |
| `/advanced/exclude_custom` | Exclude Custom Columns | Exclude custom columns from queries. Keys and cursors are never excluded. | boolean | `true` for newly discovered bindings; `false` for bindings from tasks predating column filtering |
| `/advanced/exclude_hidden` | Exclude Hidden Columns | Exclude hidden columns from queries. Keys and cursors are never excluded. | boolean | `true` for newly discovered bindings; `false` for bindings from tasks predating column filtering |
| `/advanced/exclude_non_display` | Exclude Non-Display Columns | Exclude non-display columns from queries. Keys and cursors are never excluded. Defaults to `false` because too many useful columns are flagged non-display in NetSuite metadata. | boolean | `false` |
| `/advanced/extra_columns` | Additional Columns | Columns to include even if they match exclusion criteria. Useful for selectively re-including specific columns that would otherwise be filtered out. Cannot be used with 'Manually Selected Columns'. | string array | `[]` |

### Sample

```yaml
captures:
   ${PREFIX}/${CAPTURE_NAME}:
      endpoint:
         connector:
            image: ghcr.io/estuary/source-netsuite-v2:v4
               config:
                  account: "12345678"
                  authentication:
                     auth_type: token
                     consumer_key: xxx
                     consumer_secret_sops: xxx
                     token_id: xxx
                     token_secret_sops: xxx
                  suiteanalytics_data_source: NetSuite2.com
                  advanced:
                     connection_limit: 20
                     start_date: null
                     task_limit: 10
                     query_idle_timeout_seconds: PT30M
                     metadata_read_method: Full Catalog Scan
      bindings:
         - resource:
            associations:
               -  child_join_column_name: transaction
                  child_table_name: TransactionAccountingLine
                  parent_join_column_name: id
                  load_during_backfill: false
                  load_during_incremental: true
            interval: PT5M
            name: transaction
            page_cursor: id
            query_limit: 100000
            concurrency: 1
            log_cursor: lastmodifieddate
            select_columns: []
            snapshot_backfill: false
         target: ${PREFIX}/${CAPTURE_NAME}/transaction
    {...}
```

## Special Columns

NetSuite tables can include several special column types:

* Calculated Columns
* Custom Columns
* Hidden Columns
* Non-Display Columns

Ingesting these types of column can slow down queries (calculated columns, for example, require computation on every row) or cause other blockages in the data flow.
Newly discovered bindings will therefore default to excluding calculated, custom, and hidden columns from your collections.

If your bindings allow special column types, newly discovered columns may impact your capture in the future, even if everything currently works as expected.
It can therefore be prudent to select only the subset of NetSuite special columns you need to capture.

To set exclusions for particular special column types, configure the resource's [Advanced Options](#advanced-options).

If you find these exclusions too broad, you can add back individual filtered-out fields using the resource's **Additional Columns** Advanced Option.

You can find out whether a specific column falls under one of these special types in NetSuite's column metadata under the `userdata` field.

A binding whose queries return no rows and then fail with `Timed out too many times when fetching data from` usually selects a special column that NetSuite cannot serve.
Turn on all four exclusion options for that binding, then add back only the columns you need under **Additional Columns**.

Long-text (CLOB) values are captured up to 160,000 characters. On tables with many long-text columns, the limit is lower to keep the query under NetSuite's length limit, and the connector logs `CLOB columns will be truncated to fit the query length limit`. To capture longer values, exclude the columns you do not need.

## Setting a Schedule

The `schedule` field accepts a cron expression that triggers a periodic re-backfill of the binding. It applies to **paginated backfill** and **single-shot backfill** bindings without a `log_cursor`. Newly discovered bindings of both kinds default to `0 0 * * *` (daily at midnight UTC), except paginated tables that another binding loads through an association. A paginated backfill without a `schedule` loads the table once and never updates it, so set one unless an association keeps the table current. A single-shot backfill without a `log_cursor` must have a `schedule`.

Incremental and snapshot bindings should not use `schedule` — incremental bindings keep up via `log_cursor`, and snapshots manage their own cadence via `interval`. See [Sync modes and data loading](#sync-modes-and-data-loading) for details.
