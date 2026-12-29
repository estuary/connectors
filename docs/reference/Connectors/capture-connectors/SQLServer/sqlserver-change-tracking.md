---
sidebar_position: 3
description: Capture SQL Server updates with the Change Tracking connector. Includes setup guides for self-hosted and cloud instances.
---

# Microsoft SQL Server (Change Tracking)

This connector uses SQL Server Change Tracking to continuously capture updates
in a Microsoft SQL Server database into one or more Estuary collections.

## When to use this connector

Estuary offers three main SQL Server capture connectors and their variants (platform-specific versions for managed providers). All three work across self-hosted and cloud-managed deployments.

| Connector | Mechanism | Latency | Read Replica Support | Key Strengths |
|-----------|-----------|---------|----------------------|---------------|
| **Change Tracking** (this connector) | Change tracking | Real-time | No | Computed columns, lower storage overhead |
| [CDC](http://go.estuary.dev/source-sqlserver) | Log-based change capture | Real-time | Yes\* | Full audit history, tables without primary keys |
| [Batch](http://go.estuary.dev/source-sqlserver-batch) | Periodic polling | Minutes to hours | Yes | Views, custom queries, minimal setup |

\* CDC can capture from a read replica, but the CDC worker must run on the primary instance.

**Choose Change Tracking when:**

- You need to capture computed columns or computed primary keys (CDC cannot capture these)
- You want lower storage overhead on the source database (CT stores only primary keys, not full row contents)
- Your tables all have primary keys

**Choose CDC when:**

- You need to capture tables without a primary key
- You need complete audit logging with full row history (CT may combine intermediate
  changes when they occur in rapid succession)

**Choose Batch when:**

- Your SQL Server instance doesn't support CDC or Change Tracking
- You need to capture from database views
- You want to execute custom or ad-hoc queries

## Supported versions and platforms

This connector will work on both hosted deployments and all major cloud providers. It is designed for databases using any version of SQL Server which has Change Tracking support, and is regularly tested against SQL Server 2017 and up.

Setup instructions are provided for the following platforms:

- [Self-hosted SQL Server](#self-hosted-sql-server)
- [Azure SQL Database](#azure-sql-database)
- [Amazon RDS for SQL Server](#amazon-rds-for-sql-server)
- [Google Cloud SQL for SQL Server](#google-cloud-sql-for-sql-server)

## Prerequisites

To capture change events from SQL Server tables using this connector, you need:

- A connection to the primary database instance. Change Tracking must capture
  from the primary instance, as Change Tracking data is not available on read
  replicas or secondary instances.

- Primary keys on all tables you intend to capture. Change Tracking does not support tables without primary keys.

- [Change Tracking enabled](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/enable-and-disable-change-tracking-sql-server)
  on both the database and the individual tables to be captured.

- A user role with:
  - `SELECT` permissions on the schemas that contain tables to be captured.
  - `VIEW CHANGE TRACKING` permission on the schemas containing tables to capture.

## Setup

To meet these requirements, follow the steps for your hosting type.

### Self-hosted SQL Server

1. Connect to the server and issue the following commands:

```sql
USE <database>;

-- Enable Change Tracking for the database with a 3-day retention period.
ALTER DATABASE <database> SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 3 DAYS, AUTO_CLEANUP = ON);

-- Enable Change Tracking on tables. The below query enables CT on table 'dbo.foobar',
-- you should add similar query for all other tables you intend to capture.
ALTER TABLE dbo.foobar ENABLE CHANGE_TRACKING;

-- Create user and password for use with the connector.
CREATE LOGIN flow_capture WITH PASSWORD = 'secret';
CREATE USER flow_capture FOR LOGIN flow_capture;

-- Grant the user permissions on schemas with data. This example assumes all tables
-- to be captured are in the default schema, `dbo`. Add similar queries for any other
-- schemas which contain tables you want to capture.
GRANT SELECT ON SCHEMA :: dbo TO flow_capture;
GRANT VIEW CHANGE TRACKING ON SCHEMA :: dbo TO flow_capture;
```

2. Allow secure connection to Estuary from your hosting environment. Either:

   - Set up an [SSH server for tunneling](/guides/connect-network/).

     When you fill out the [endpoint configuration](#endpoint), include the
     additional `networkTunnel` configuration to enable the SSH tunnel. See
     [Connecting to Endpoints on Secure Networks](/concepts/connectors.md#connecting-to-endpoints-on-secure-networks)
     for additional details and a sample.

   - [Allowlist the Estuary IP addresses](/reference/allow-ip-addresses) in your firewall rules.

### Azure SQL Database

Follow the [Self-hosted SQL Server](#self-hosted-sql-server) setup instructions above, with the following Azure-specific notes:

- **Firewall rules**: Configure [server-level IP firewall rules](https://learn.microsoft.com/en-us/azure/azure-sql/database/firewall-configure?view=azuresql#use-the-azure-portal-to-manage-server-level-ip-firewall-rules) to allow the [Estuary IP addresses](/reference/allow-ip-addresses), or set up an SSH tunnel as described in the self-hosted instructions.
- **Connection address**: Find the server hostname under **Server Name** in the Azure portal. The port is always `1433`.

### Amazon RDS for SQL Server

Follow the [Self-hosted SQL Server](#self-hosted-sql-server) setup instructions above, with the following RDS-specific notes:

- **Firewall rules**: Modify the [security group](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Overview.RDSSecurityGroups.html) associated with your RDS instance to allow inbound traffic from the [Estuary IP addresses](/reference/allow-ip-addresses) on port 1433, or set up an SSH tunnel as described in the self-hosted instructions.
- **Connection address**: Find the endpoint hostname under **Connectivity & security** in the RDS console. The port is typically `1433` unless you configured a custom port.

### Google Cloud SQL for SQL Server

Follow the [Self-hosted SQL Server](#self-hosted-sql-server) setup instructions above, with the following Cloud SQL-specific notes:

- **Firewall rules**: Add the [Estuary IP addresses](/reference/allow-ip-addresses) as [authorized networks](https://cloud.google.com/sql/docs/sqlserver/authorize-networks) for your instance, or set up an SSH tunnel as described in the self-hosted instructions.
- **Connection address**: Find the **Public IP address** on the instance's **Overview** page in the Cloud Console. The port is `1433`.

## Change Tracking Retention

Change Tracking data is automatically cleaned up based on the retention period
configured when enabling Change Tracking. If the connector is offline for
longer than this retention period, or if it falls too far behind, it will
automatically perform a full backfill of impacted tables to re-establish
consistency.

We recommend configuring a retention period of at least 3 days for production deployments.

To adjust the retention period:

```sql
ALTER DATABASE <database> SET CHANGE_TRACKING (CHANGE_RETENTION = 3 DAYS);
```

## Large Column Values

The connector truncates large string and binary column values to their first 8 MiB. To find the largest value in a column to check if it would fit within these parameters, run `SELECT MAX(DATALENGTH(<column>)) FROM <table>` on the source database.

## Inferred deletes

This connector supports [inferred deletes](/reference/deletions/#inferred-deletes):
rows deleted from SQL Server are removed from the destination when the connector
reads a whole table again. This repairs deletes that change capture missed, for
example while the connector was offline longer than the Change Tracking
retention period. A row deleted while change capture is working is already
removed by the delete event the connector captures.

- Bindings with the automatic, **Normal**, or **Precise** backfill mode do this
  for their first backfill and each time they are
  [backfilled](/reference/backfilling-data/) again.
- Bindings with the **Only Changes** backfill mode don't do this, because they
  never backfill.
- Bindings with an additional backfill filter don't do this, because the backfill
  only reads the rows matching the filter. Adding the
  [`ignore_config_for_backfill_signals`](/guides/advanced-usage/feature-flags/#ignore_config_for_backfill_signals)
  feature flag turns it on for them. A backfill then removes every destination
  row that doesn't match the filter, even if it still exists in SQL Server.
- Tables listed in the `skip_backfills` advanced option don't do this. Adding a
  table to it during a backfill stops the backfill without removing anything.

This is on by default for captures created on or after 2027-01-09. Older
captures keep their existing behavior unless the
[`emit_backfill_signals`](/guides/advanced-usage/feature-flags/#emit_backfill_signals--no_emit_backfill_signals)
feature flag is added, and adding `no_emit_backfill_signals` turns it off for
newer captures.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](/concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the SQL Server Change Tracking source connector.

### Properties

#### Endpoint

| Property                        | Title               | Description                                                                                                                                 | Type    | Required/Default           |
| ------------------------------- | ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ------- | -------------------------- |
| **`/address`**                  | Server Address      | The host or host:port at which the database can be reached.                                                                                 | string  | Required                   |
| **`/database`**                 | Database            | Logical database name to capture from.                                                                                                      | string  | Required                   |
| **`/user`**                     | User                | The database user to authenticate as.                                                                                                       | string  | Required, `"flow_capture"` |
| **`/password`**                 | Password            | Password for the specified database user.                                                                                                   | string  | Required                   |
| `/historyMode` | History Mode | Capture each change event, without merging. | boolean | `false` |
| `/discoveryFilters` | Discovery Filters | Options that restrict which tables are visible to discovery. | object |  |
| `/discoveryFilters/include_schemas` | Include Schemas | If specified, only tables in the listed schemas are discovered. | string array |  |
| `/discoveryFilters/exclude_schemas` | Exclude Schemas | Tables in the listed schemas are excluded from discovery. | string array |  |
| `/discoveryFilters/table_patterns` | Table Patterns | If specified, only tables matching at least one of these glob patterns are discovered. A pattern containing a `.` matches against the qualified `schema.table` name. A pattern without a `.` matches the unqualified table name in any schema. Use `*` or `?` as wildcards. | string array |  |
| `/discoveryFilters/discover_tables_without_ct` | Discover Tables Without Change Tracking | When set, the connector discovers all tables even if they do not have Change Tracking enabled. Combined as a union with the equivalent setting under Advanced Options. | boolean |  |
| `/discoveryFilters/rules` | Discovery Rules | [Ordered rules](../sql-discovery-rules.md) that include or exclude tables or set their destination collections. | array of objects | |
| `/advanced`                     | Advanced Options    | Options for advanced users. You should not typically need to modify these.                                                                  | object  |                            |
| `/advanced/discover_tables_without_ct` | Discover Tables Without Change Tracking | When set, the connector will discover all tables even if they do not have Change Tracking enabled. By default, only CT-enabled tables are discovered. | boolean | `false` |
| `/advanced/backfill_chunk_size` | Backfill Chunk Size | The number of rows which should be fetched from the database in a single backfill query.                                                    | integer | `50000`                     |
| `/advanced/skip_backfills`      | Skip Backfills      | A comma-separated list of fully-qualified table names which should not be backfilled.                                                       | string  |                            |
| `/advanced/source_tag` | Source Tag | This value is added as the property 'tag' in the source metadata of each document, when set. | string |  |
| `/advanced/rediscovery_interval` | Rediscovery Interval | How often the connector re-runs discovery while a capture is running, in order to notice schema changes and newly added tables. Accepts duration strings like `15m` or `1h`, from `1m` up to `8760h`. | string | `"15m"` |
| `/advanced/max_startup_delay` | Maximum Startup Delay | How long the connector waits at most before connecting to the database and replicating changes on startup. The actual wait is random between zero and this duration. This is useful when many captures against the same server start at once, because it spreads out the load on the database. Accepts duration strings like `30s`, `10m30s`, or `2h`. No delay when unspecified. | string |  |

#### Bindings

| Property         | Title             | Description                                                                                                                                                                                                               | Type    | Required/Default |
| ---------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- | ---------------- |
| **`/namespace`** | Table Schema      | The schema in which the table resides.                                                                                                                                                                                    | string  | Required         |
| **`/stream`**    | Table Name        | The name of the table to be captured.                                                                                                                                                                                     | string  | Required         |
| `/priority`      | Backfill Priority | An optional integer priority for this binding. The highest priority binding(s) will be backfilled completely before any others. The default priority is zero. Negative priorities will cause a binding to be backfilled after others. | integer |                  |
| `/advanced/additional_backfill_filter` | Additional Backfill Filter | Optional filter clause which will be applied to all backfill queries for this binding. Contact Estuary support for assistance before using this option. | string | |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: "ghcr.io/estuary/source-sqlserver-ct:v1"
        config:
          address: "<host>:1433"
          database: "my_db"
          user: "flow_capture"
          password: "secret"
    bindings:
      - resource:
          namespace: dbo
          stream: ${TABLE_NAME}
        target: ${PREFIX}/${COLLECTION_NAME}
```

Your capture definition will likely be more complex, with additional bindings for each table in the source database.

[Learn more about capture definitions.](/concepts/captures.md)
