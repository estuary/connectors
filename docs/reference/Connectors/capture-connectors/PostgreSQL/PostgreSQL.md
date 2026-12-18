---
description: Set up Estuary's PostgreSQL capture connector with CDC, logical replication, and proper permissions using self-hosted and cloud platform guides.
---

import ReactPlayer from "react-player";

# PostgreSQL

Estuary's PostgreSQL connector uses change data capture (CDC) to continuously capture updates from a PostgreSQL database into one or more data collections.

For managed PostgreSQL instances that do not support logical replication, we offer a [PostgreSQL Batch Connector](./postgres-batch/) as an alternative.

Postgres can also be used as a destination with the [PostgreSQL **materialization** connector](/reference/Connectors/materialization-connectors/PostgreSQL).

## Supported versions and platforms

This connector supports PostgreSQL versions 10.0 and later on major cloud platforms, as well as self-hosted instances.

Setup instructions are provided for the following platforms:

- [Self-hosted PostgreSQL](#self-hosted-postgresql)
- [AlloyDB](./alloydb.md)
- [Amazon Aurora](./amazon-aurora-postgres/)
- [Amazon RDS](./amazon-rds-postgres/)
- [Azure Database for PostgreSQL](#azure-database-for-postgresql)
- [Google Cloud SQL](./google-cloud-sql-postgres/)
- [Neon](./neon-postgres.md)
- [Supabase](./Supabase.md)

To use the connector with other platforms, follow the [generic setup instructions](#self-hosted-postgresql).

<ReactPlayer controls url="https://www.youtube.com/watch?v=10BLaiRc9uU?t=355" />

## Features

This connector and its variants include the following features:

| Feature | Availability | Notes |
| --- | --- | --- |
| Real-time capture | ✅ | Destination sync cadence can still be controlled on the materialization side |
| [Capture from standbys](#capturing-from-read-only-standbys) | ✅<br/>PostgreSQL version 16+ | Requires additional setup configuration |
| [IAM authentication](#iam-authentication) | ✅<br/>Cloud-based variants can use the IAM option for the relevant platform | AWS, Azure, and GCP IAM options |
| [SSH tunneling](/guides/connect-network) | ✅ | [Private and BYOC](/private-byoc) deployments can also support [reverse SSH](/guides/connect-network/#expose-ports-on-a-reverse-ssh-tunnel-bastion) |
| [PrivateLink](/private-byoc/privatelink) | ✅<br/>Only available for [private/BYOC](/private-byoc) deployments | Support for AWS PrivateLink, Azure Private Link, and GCP Private Service Connect |
| [Terraform configuration](/guides/terraform) | ✅<br/>Self-hosted, Aurora, and RDS connector tasks supported | Manage Postgres connector tasks with Terraform |
| Limit captured data | ✅ | Multiple configuration options are provided to [manage backfills](#backfills-and-performance-considerations) |
| [History mode](/guides/customize-dataflows/#history-mode) | ✅ | |
| [Source tag](/guides/customize-dataflows/#source-tag) | ✅ | |
| [Rediscovery interval](/guides/customize-dataflows/#rediscovery-interval) | ✅ | |

## Prerequisites

You'll need a PostgreSQL database setup with the following:

- [Logical replication enabled](https://www.postgresql.org/docs/current/runtime-config-wal.html) — `wal_level=logical`
- [User role](https://www.postgresql.org/docs/current/sql-createrole.html) with `REPLICATION` attribute
- A [replication slot](https://www.postgresql.org/docs/current/warm-standby.html#STREAMING-REPLICATION-SLOTS). This represents a “cursor” into the PostgreSQL write-ahead log from which change events can be read.
  - Optional; if none exists, the connector creates one. Whenever the capture starts without a saved position (on its first run, or after a full backfill), the connector drops and recreates the slot, including one you created yourself. To create and manage the slot yourself, set the `no_create_replication_slot` [feature flag](/guides/advanced-usage/feature-flags).
  - If you wish to run multiple captures from the same database, each must have its own slot.
    You can create these slots yourself, or by specifying a name other than the default in the advanced [configuration](#configuration).
- A [publication](https://www.postgresql.org/docs/current/sql-createpublication.html). This represents the set of tables for which change events will be reported.
  - This must be created manually; the connector doesn't create it.
- A watermarks table. The watermarks table is a small “scratch space” to which the connector occasionally writes a small amount of data to ensure accuracy when backfilling preexisting table contents.
  - In more restricted setups, this must be created manually, but can be created automatically if the connector has suitable permissions.
  - **For read-only environments**, the capture can operate in read-only mode which does not require a watermarks table. See [Read-Only Captures](#read-only-captures) for details.

:::tip Configuration Tip
To capture data from databases hosted on your internal network, you may need to
use [SSH tunneling](/guides/connect-network/). If you have a
[private deployment](/getting-started/deployment-options/#private-deployment),
you can also use private cloud networking features to reach your database.
:::

## Setup

### Self-hosted PostgreSQL

The simplest way to meet the above prerequisites is to change the WAL level and have the connector use a database superuser role.

For a more restricted setup, create a new user with just the required permissions as detailed in the following steps:

1. Connect to your instance and create a new user and password:

```sql
CREATE USER flow_capture WITH PASSWORD 'secret' REPLICATION;
```

2. Assign the appropriate role.

   1. If using PostgreSQL v14 or later:

   ```sql
   GRANT pg_read_all_data TO flow_capture;
   ```

   2. If using an earlier version:

   ```sql
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES to flow_capture;
   GRANT SELECT ON ALL TABLES IN SCHEMA public, <other_schema> TO flow_capture;
   GRANT SELECT ON ALL TABLES IN SCHEMA information_schema, pg_catalog TO flow_capture;
   ```

   where `<other_schema>` lists all schemas that will be captured from.
   :::info
   If an even more restricted set of permissions is desired, you can also grant SELECT on
   just the specific table(s) which should be captured from. The ‘information_schema’ and
   ‘pg_catalog’ access is required for stream auto-discovery, but not for capturing already
   configured streams.
   :::

3. Create the watermarks table, grant privileges, and create publication:

```sql
CREATE TABLE IF NOT EXISTS public.flow_watermarks (slot TEXT PRIMARY KEY, watermark TEXT);
GRANT ALL PRIVILEGES ON TABLE public.flow_watermarks TO flow_capture;
CREATE PUBLICATION flow_publication;
ALTER PUBLICATION flow_publication SET (publish_via_partition_root = true);
ALTER PUBLICATION flow_publication ADD TABLE public.flow_watermarks, <other_tables>;
```

where `<other_tables>` lists all tables that will be captured from. The `publish_via_partition_root`
setting is recommended (because most users will want changes to a partitioned table to be captured
under the name of the root table) but is not required.

:::tip
It is recommended that you only include tables you wish to capture in the
publication rather than creating a publication `FOR ALL TABLES`.
:::

4. Set WAL level to logical:

```sql
ALTER SYSTEM SET wal_level = logical;
```

5. Restart PostgreSQL to allow the WAL level change to take effect.

### Azure Database for PostgreSQL

1. Allow connections between the database and Estuary. There are two ways to do this: by granting direct access to Estuary's IP or by creating an SSH tunnel.

   1. To allow direct access:

      - Create a new [firewall rule](https://docs.microsoft.com/en-us/azure/postgresql/flexible-server/how-to-manage-firewall-portal#create-a-firewall-rule-after-server-is-created) that grants access to the [Estuary IP addresses](/reference/allow-ip-addresses).

   2. To allow secure connections via SSH tunneling:
      - Follow the guide to [configure an SSH server for tunneling](/guides/connect-network/)
      - When you configure your connector as described in the [configuration](#configuration) section above, including the additional `networkTunnel` configuration to enable the SSH tunnel. See [Connecting to endpoints on secure networks](/concepts/connectors.md#connecting-to-endpoints-on-secure-networks) for additional details and a sample.

2. In your Azure PostgreSQL instance's support parameters, [set replication to logical](https://docs.microsoft.com/en-us/azure/postgresql/single-server/concepts-logical#set-up-your-server) to enable logical replication.

3. In the PostgreSQL client, connect to your instance and run the following commands to create a new user for the capture with appropriate permissions.

   ```sql
   CREATE USER flow_capture WITH PASSWORD 'secret' REPLICATION;
   ```

   - If using PostgreSQL v14 or later:

   ```sql
   GRANT pg_read_all_data TO flow_capture;
   ```

   - If using an earlier version:

     ```sql
     ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES to flow_capture;
     GRANT SELECT ON ALL TABLES IN SCHEMA public, <others> TO flow_capture;
     GRANT SELECT ON ALL TABLES IN SCHEMA information_schema, pg_catalog TO flow_capture;
     ```

     where `<others>` lists all schemas that will be captured from.

     :::info
     If an even more restricted set of permissions is desired, you can also grant SELECT on
     just the specific table(s) which should be captured from. The ‘information_schema’ and ‘pg_catalog’ access is required for stream auto-discovery, but not for capturing already
     configured streams.
     :::

4. Set up the watermarks table and publication.

```sql
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES to flow_capture;
GRANT SELECT ON ALL TABLES IN SCHEMA public, <others> TO flow_capture;
GRANT SELECT ON information_schema.columns, information_schema.tables, pg_catalog.pg_attribute, pg_catalog.pg_class, pg_catalog.pg_index, pg_catalog.pg_namespace TO flow_capture;
CREATE TABLE IF NOT EXISTS public.flow_watermarks (slot TEXT PRIMARY KEY, watermark TEXT);
GRANT ALL PRIVILEGES ON TABLE public.flow_watermarks TO flow_capture;
CREATE PUBLICATION flow_publication;
ALTER PUBLICATION flow_publication SET (publish_via_partition_root = true);
ALTER PUBLICATION flow_publication ADD TABLE public.flow_watermarks, <other_tables>;
```

5. Note the following important items for configuration:

   - Find the instance's host under Server Name, and the port under Connection Strings (usually `5432`). Together, you'll use the host:port as the `address` property when you configure the connector.
   - Format `user` as `username@databasename`; for example, `flow_capture@myazuredb`.

### Tables without primary keys

:::warning
Adding a table without a primary key to the publication can break writes to that table in
your source database. Set a replica identity on the table **before** you add it to the
publication.
:::

A table without a primary key has no usable replica identity by default. With
`REPLICA IDENTITY DEFAULT`, PostgreSQL treats a table without a primary key like
`REPLICA IDENTITY NOTHING`. If that table is included in a publication that replicates
`UPDATE` or `DELETE` operations, those operations will error on the publisher until you
configure a suitable unique replica-identity index or use `REPLICA IDENTITY FULL`
([PostgreSQL docs](https://www.postgresql.org/docs/current/logical-replication-publication.html#LOGICAL-REPLICATION-PUBLICATION-REPLICA-IDENTITY)).
`INSERT` operations are not affected.

Applications writing to the table will see an error like:

```
cannot update table "my_table" because it does not have a replica identity and publishes updates
```

To capture a table without a primary key, choose one of the following before adding it to the publication:

1. **Add a primary key (recommended).** The default replica identity then works with no
   further changes, and Estuary uses the primary key as the collection key.

2. **Use a unique index as the replica identity.** If the table has a unique index on `NOT NULL` columns (not partial, not deferrable):

   ```sql
   ALTER TABLE <schema>.<table> REPLICA IDENTITY USING INDEX <index_name>;
   ```

    *Note:* When a table has no primary key, Estuary uses a unique index on non-nullable columns as
    the collection key. If the table has more than one such index, Estuary picks the first one
    alphabetically by name. If that isn't the index you set as the replica identity, set the
    collection key to that index's columns when you add the binding.

3. **Use `REPLICA IDENTITY FULL`.** If no suitable unique index exists:

   ```sql
   ALTER TABLE <schema>.<table> REPLICA IDENTITY FULL;
   ```

   This logs the entire old row for every `UPDATE` and `DELETE`, which increases WAL volume
   on wide or frequently updated tables. Without a unique key, Estuary cannot merge changes for
   the same row: each change event is captured as a separate document, and the table is
   backfilled using the [Without Primary Key](/reference/backfilling-data/#resource-configuration-backfill-modes)
   backfill mode.

### SSL Mode

Certain managed PostgreSQL implementations may require you to explicitly set the [SSL Mode](https://www.postgresql.org/docs/current/libpq-ssl.html#LIBPQ-SSL-PROTECTION) to connect with Estuary. One example is [Neon](https://neon.tech/docs/connect/connect-securely), which requires the setting `verify-full`. Check your managed PostgreSQL's documentation for details if you encounter errors related to the SSL mode configuration.

To verify the server's certificate, set the `sslmode` advanced option to one of:

- `verify-full` checks that the server's certificate is signed by a trusted CA and is valid for the configured server address. Through an SSH tunnel, the certificate is still checked against the configured server address, not against the tunnel.
- `verify-ca` checks only that the server's certificate is signed by a trusted CA, without checking the hostname. Use this when connecting by IP address, or when the certificate doesn't name the address you connect to.

In both modes the connector trusts public certificate authorities, the CAs of Amazon RDS and Aurora, and Google Cloud SQL's shared CA. It doesn't trust other private CAs, such as Cloud SQL's default per-instance CA, so these modes can't verify servers that use them.

## Backfills and performance considerations

When the PostgreSQL capture is initiated, by default, the connector first _backfills_, or captures the targeted tables in their current state. It then transitions to capturing change events on an ongoing basis.

This is desirable in most cases, as it ensures that a complete view of your tables is captured into Estuary.
However, you may find it appropriate to skip the backfill, especially for extremely large tables.

This connector provides a variety of ways to manage your backfilling preferences
and reduce a backfill's impact.

On a per-connector basis, you can:

* [Use `XID`s](/reference/backfilling-data/#postgresql-capture) to specify a minimum `XID` for your backfill
* Provide a list of table names to skip during backfills
* Set the backfill chunk size to tune backfill efficiency

On a per-binding basis, you can:

* Choose a [backfill mode](/reference/backfilling-data/#resource-configuration-backfill-modes)
* Set the backfill priority for the table
* Apply a SQL statement as an [additional backfill filter](/reference/backfilling-data/#additional-backfill-filters)

See endpoint and binding [properties](#properties) for additional usage details.

## Replication slot recovery

If the replication slot is dropped or invalidated — for example after a major version upgrade, a failover, or a WAL size limit being exceeded — the capture will fail and require manual recovery. See [PostgreSQL replication slot recovery](/guides/troubleshooting/postgres-replication-slot-recovery) for step-by-step instructions.

If the failover is planned and you can pause writes, you can re-establish the capture without a full backfill. See [Preventing backfills during database upgrades and failovers](/reference/backfilling-data/#preventing-backfills-during-database-upgrades-and-failovers).

## WAL Retention and Tuning Parameters

Postgres logical replication works by reading change events from the writeahead log,
reordering WAL events in memory on the server, and sending them to the client in the
order that transactions were committed. The replication slot used by the capture is
essentially a cursor into that logical sequence of changes.

Because of how Postgres reorders WAL events into atomic transactions, there are two
distinct LSNs which matter when it comes to WAL retention. The `confirmed_flush_lsn`
property of a replication slot represents the latest event in the WAL which has been
sent to and confirmed by the client. However there may be some number of uncommitted
changes prior to this point in the WAL which are still relevant and will be sent to
the client in later transactions. Thus there is also a `restart_lsn` property which
represents the point in the WAL from which logical decoding must resume in the future
if the replication connection is closed and restarted.

The server cannot clean up old WAL files so long as there are active replication slots
whose `restart_lsn` position requires them. There are two ways that `restart_lsn` might
get stuck at a particular point in the WAL:

1. When a capture is deleted, disabled, or repeatedly failing for other reasons,
   it is not able to advance the `confirmed_flush_lsn` and thus `restart_lsn` cannot
   advance either.
2. When a long-running transaction is open on the server the `restart_lsn` of a
   replication slot may be unable to advance even though `confirmed_flush_lsn` is.

By default Postgres will retain an unbounded amount of WAL data and fill up the entire
disk if a replication slot stops advancing. There are two ways to address this:

1. When deleting a capture, make sure that the replication slot is also successfully deleted.
   - You can list replication slots with the query `SELECT * FROM pg_replication_slots` and
     can drop the replication slot manually with `pg_drop_replication_slot('flow_slot')`.
2. The database setting `max_slot_wal_keep_size` can be used to bound the maximum amount of
   WAL data which a replication slot can force the database to retain.
   - This setting defaults to `-1` (unlimited) but should be set on production databases
     to protect them from unbounded WAL retention filling up the entire disk.
   - Proper sizing of this setting is complex for reasons discussed below, but a value
     of `50GB` should be enough for many databases.

When the `max_slot_wal_keep_size` limit is exceeded, Postgres will terminate any active
replication connections using that slot and invalidate the replication slot so that it
can no longer be used. If Postgres invalidates the replication slot, the Estuary capture
using that slot will fail and manual intervention will be required to restart the capture
and re-backfill all tables.

Setting too low of a limit for `max_slot_wal_keep_size` can cause additional failures
in the presence of long-running transactions. Even when a client is actively receiving
and acknowledging replication events, a long-running transaction can cause the `restart_lsn`
of the replication slot to remain stuck until that transaction commits. Thus the value of
`max_slot_wal_keep_size` needs to be set high enough to avoid this happening. The precise
value depends on the overall change rate of your database and worst-case transaction open
time, but there is no downside to using a larger value provided you have enough free disk
space.

## Read-Only Captures

The PostgreSQL CDC connector supports capturing data in "read-only" mode which does not
require a watermark table or watermark writes. This is not the default mode of operation
because it comes with one very significant caveat: you must ensure there are frequent
changes to at least one of the tables being captured.

:::warning
When using a read-only capture, you must either ensure that some table you are capturing
is modified regularly, or else create a dedicated "heartbeat" table which is updated
every few minutes and include that in the capture.
:::

PostgreSQL logical replication can only acknowledge changes which modify at least one
table in the publication. If all of the tables being captured are idle while there are
significant changes to other tables on the same server, the replication slot cannot
advance and PostgreSQL WAL retention will continue to grow, potentially without bound (see [WAL Retention and Tuning Parameters](#wal-retention-and-tuning-parameters)
for more information).

To enable read-only operation:

- In the Estuary dashboard: Select the "Read-Only Capture" checkbox in the "Advanced Options" section of the capture configuration.
- Or in the YAML configuration: Set `read_only_capture: true` in the advanced section of the config.

### Capturing from Read-Only Standbys

A read-only capture can be used to capture from a read-only standby replica. This feature can
be useful when you want to offload the impact of CDC operations from your primary database to
a replica.

:::warning PostgreSQL Version Requirement
The ability to perform logical decoding from read-only standby replicas was added in **PostgreSQL v16**.
Earlier versions will error out with the message:

```
ERROR: logical decoding cannot be used while in recovery
```

If you encounter this error, you have the following options:
- **Upgrade** your PostgreSQL database to version 16 or later
- **Capture from the primary instance** instead of the standby
- Use the [PostgreSQL Batch Connector](./postgres-batch/) to capture the data
:::

In addition to the read-only capture requirement that there be frequent writes to at least one
captured table, the `hot_standby_feedback` setting must be enabled on the standby from which
you intend to capture.

This setting prevents the primary database from vacuuming rows that are still needed by the
standby for logical decoding. If not enabled, catalog metadata may get vacuumed on the primary
DB while still needed for logical decoding on the standby. This is not a rare edge case, and
will frequently be observed if there are even a few minutes of downtime or replication lag.

This will cause the logical replication slot to be invalidated, breaking the capture process.

The solution is to set `hot_standby_feedback = on` so that the standby replica will keep the
upstream database informed about what catalog metadata needs to be retained. To enable hot
standby feedback on a self-managed PostgreSQL instance, run the following statements
(on the standby replica):

```sql
ALTER SYSTEM SET hot_standby_feedback = on;
SELECT pg_reload_conf();
```

You can verify whether the setting is enabled by running `SHOW hot_standby_feedback;`

Managed PostgreSQL instances from a cloud provider may require use of provider-specific
mechanisms to enable this setting and/or reload the modified configuration.

## IAM Authentication

Instead of username/password authentication, you may use an IAM role with your cloud provider for this connector.

See guides by provider for setup details:

* [AWS](/guides/iam-auth/aws)
* [GCP](/guides/iam-auth/gcp)
* [Azure](/guides/iam-auth/azure)

The connector will require [credentials](#authentication) based on your chosen authentication method, such as an AWS role ARN or GCP workload identity pool audience.

With AWS IAM authentication, RDS only accepts tokens generated for the database's own endpoint. If the connector reaches your database through a PrivateLink endpoint or a load balancer, set the RDS Endpoint field of the [AWS IAM authentication](#authentication) option to your RDS or Aurora endpoint.

## TOASTed values

PostgreSQL has a hard page size limit, usually 8 KB, for performance reasons.
If your tables contain values that exceed the limit, those values can't be stored directly.
PostgreSQL uses [TOAST](https://www.postgresql.org/docs/current/storage-toast.html) (The Oversized-Attribute Storage Technique) to
store them separately.

TOASTed values can sometimes present a challenge for systems that rely on the PostgreSQL write-ahead log (WAL), like this connector.
If a change event occurs on a row that contains a TOASTed value, _but the TOASTed value itself is unchanged_, it is omitted from the WAL.
As a result, the connector emits a row update with the value omitted, which might cause
unexpected results in downstream catalog tasks if adjustments are not made.

The PostgreSQL connector handles TOASTed values for you when you follow the [standard discovery workflow](/concepts/captures.md#discovery)
or use the [Estuary dashboard](/concepts/web-app.md) to create your capture.
It uses [merge](/reference/reduction-strategies/merge) [reductions](/concepts/schemas.md#reductions)
to fill in the previous known TOASTed value in cases when that value is omitted from a row update.

However, due to the event-driven nature of certain tasks in Estuary, it's still possible to see unexpected results in your data flow, specifically:

- When you materialize the captured data to another system using a connector that requires [delta updates](/concepts/materialization/#delta-updates)
- When you perform a [derivation](/concepts/derivations.md) that uses TOASTed values

## Restricting which data the connector reads

To keep specific columns, such as sensitive fields, out of a capture, use [redaction](/features/redaction/) rather than database-side column grants. If a value must never leave the source database, capture a table that contains only the permitted columns. See [Keeping a column out of a capture](#keeping-a-column-out-of-a-capture).

The rest of this section explains why the database-side controls customers reach for first, such as row-level security and column-level privileges, do not cover the whole capture.

The connector reads data by two different mechanisms, and database-side access controls do not apply to both of them equally:

- **Backfill**, the initial scan of an existing table, runs an ordinary `SELECT *` query as the capture user.
- **Replication**, the ongoing stream of changes, decodes PostgreSQL's write-ahead log (WAL) through a publication.

Any control you apply at the database must account for both.

### Row-level security does not restrict replication

[Row-level security](https://www.postgresql.org/docs/current/ddl-rowsecurity.html) (RLS) policies apply to the backfill query, but **they do not restrict the change events the connector receives through logical replication.** A policy that hides rows from the capture user during backfill will not stop those same rows from being streamed once replication begins.

:::warning
Do not rely on RLS alone to keep rows out of a capture. The capture will succeed, and the restricted rows will still arrive through replication.
:::

This holds even when the capture user is not the table owner and holds neither `SUPERUSER` nor `BYPASSRLS`. There is no RLS evaluation on the sending side of PostgreSQL logical replication.

To restrict rows at the database, use **both** mechanisms together:

- An RLS policy, which constrains the backfill.
- A publication [row filter](https://www.postgresql.org/docs/current/logical-replication-row-filter.html), which constrains replication.

```sql
ALTER PUBLICATION flow_publication ADD TABLE public.orders WHERE (region = 'EU');
```

A row filter used with `UPDATE` or `DELETE` may only reference columns covered by the table's [replica identity](https://www.postgresql.org/docs/current/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY).

Publication row filters require PostgreSQL 15 or later. On earlier versions there is no way to restrict which rows reach replication, so rows must be separated on the database side instead, for example by capturing a table that contains only the permitted rows.

If RLS is already enabled on a table you capture, note that a policy which admits no rows to the capture user produces an empty or partial backfill with no error. Compare `SELECT count(*)` as the table owner and as the capture user to confirm what the connector can see.

### Column-level privileges are not supported

The backfill query is `SELECT *`, so the capture user needs table-level `SELECT` on every captured table. Granting `SELECT` on a subset of columns instead does not narrow the capture; it fails outright:

```
ERROR:  permission denied for table customers
```

Use table-level grants, as shown in the [setup instructions](#setup):

```sql
GRANT SELECT ON ALL TABLES IN SCHEMA public TO flow_capture;
```

### Keeping a column out of a capture

A publication [column list](https://www.postgresql.org/docs/current/logical-replication-col-lists.html) (PostgreSQL 15 and later) limits which columns are sent through replication, but it has no effect on the backfill, which still reads every column. PostgreSQL also states that column lists should not be relied on as a security control.

To remove a sensitive field from a capture, use one of the following:

- [Redaction](/features/redaction/) with the `block` strategy, which removes the value in the Estuary runtime before any document is written to disk. This is the recommended option in most cases.
- A database-side table containing only the permitted columns, captured in place of the base table. Use this when the value must never leave the source database. The connector discovers ordinary and partitioned tables only, so a view cannot be captured.

:::info
Redaction applies only to documents captured after the rule is in place. Ensure any fields you redact are also redacted under `_meta/before`. See [Redacting CDC before-images](/features/redaction/#redacting-cdc-before-images).
:::

## Configuration

You configure connectors either in the Estuary dashboard, or by directly editing the catalog specification file.
See [connectors](/concepts/connectors.md#using-connectors) to learn more about using connectors.

PostgreSQL captures can be configured using the following properties.
* **Bolded** properties are required
* Other properties allow you to customize your configuration

### Properties

#### Endpoint

Endpoint properties let you connect to your endpoint system and provide
customization for the connector as a whole.

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/address`** | Address | The host or `host:port` at which the database can be reached. | string | Required |
| **`/database`** | Database | Logical database name to capture from. | string | Required, `"postgres"` |
| **`/user`** | User | The database user to authenticate as. | string | Required, `"flow_capture"` |
| **`/credentials`** | Authentication | [Authentication method](#authentication) and credentials that provide access to the database. | object | Required |
| `/historyMode` | History Mode | Capture each change event, without merging. | boolean | `false` |

##### Authentication

The connector must use one of the following authentication types:

**User/Password Authentication**

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/credentials/auth_type`** | Auth Type | The authentication method to use. Use `UserPassword`. | string | Required |
| **`/credentials/password`** | Password | Password for the specified database user. | string | Required |

**AWS IAM Authentication**

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/credentials/auth_type`** | Auth Type | The authentication method to use. Use `AWSIAM`. | string | Required |
| **`/credentials/aws_region`** | AWS Region | AWS region of your resource. | string | Required |
| **`/credentials/aws_role_arn`** | AWS Role ARN | AWS role for Estuary to use that has access to the resource. | string | Required |
| `/credentials/aws_rds_endpoint` | RDS Endpoint | The host or `host:port` of your RDS or Aurora endpoint. The connector generates its authentication tokens for this endpoint. Only needed when Server Address points at something in front of the database, such as a PrivateLink endpoint or a load balancer. Defaults to Server Address. | string |  |

**GCP IAM Authentication**

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/credentials/auth_type`** | Auth Type | The authentication method to use. Use `GCPIAM`. | string | Required |
| **`/credentials/gcp_service_account_to_impersonate`** | GCP Service Account | GCP service account email for Cloud SQL IAM authentication. | string | Required |
| **`/credentials/gcp_workload_identity_pool_audience`** | Workload Identity Pool Audience | GCP workload identity pool audience. The format should be similar to: `//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/test-pool/providers/test-provider`. | string | Required |

**Azure IAM Authentication**

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/credentials/auth_type`** | Auth Type | The authentication method to use. Use `AzureIAM`. | string | Required |
| **`/credentials/azure_client_id`** | Azure Client ID | Azure App Registration Client ID for Azure Active Directory authentication. | string | Required |
| **`/credentials/azure_tenant_id`** | Azure Tenant ID | Azure Tenant ID for Azure Active Directory authentication. | string | Required |

##### Discovery Filters

Options that restrict which tables are surfaced by discovery. These take effect
when discovery runs. If your capture has automatic discovery enabled, a table
these filters exclude will be deactivated the next time discovery runs.

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| `/discoveryFilters` | Discovery Filters | Options that restrict which tables are visible to discovery. | object | |
| `/discoveryFilters/include_schemas` | Include Schemas | If specified, only tables in the listed schemas are discovered. Combined as a union with the `Discovery Schema Selection` setting under Advanced Options. | string array | |
| `/discoveryFilters/exclude_schemas` | Exclude Schemas | Tables in the listed schemas are excluded from discovery. | string array | |
| `/discoveryFilters/table_patterns` | Table Patterns | If specified, only tables matching at least one of these glob patterns are discovered. A pattern containing a `.` matches against the qualified `schema.table` name. A pattern without a `.` matches the unqualified table name in any schema. Use `*` or `?` as wildcards. | string array | |
| `/discoveryFilters/discover_unpublished_tables` | Discover Unpublished Tables | When set, the capture discovers all tables, including those not currently in the publication. Combined as a union with the equivalent setting under Advanced Options. | boolean | |
| `/discoveryFilters/rules` | Discovery Rules | [Ordered rules](../sql-discovery-rules.md) that include or exclude tables or set their destination collections. | array of objects | |

##### Advanced options

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| `/advanced` | Advanced Options | Options for advanced users. You should not typically need to modify these. | object |  |
| `/advanced/backfill_chunk_size` | Backfill Chunk Size | The number of rows which should be fetched from the database in a single backfill query. | integer | `50000` |
| `/advanced/publicationName` | Publication Name | The name of the PostgreSQL publication to replicate from. | string | `"flow_publication"` |
| `/advanced/skip_backfills` | Skip Backfills | A comma-separated list of fully-qualified table names which should not be backfilled. | string |  |
| `/advanced/slotName` | Slot Name | The name of the PostgreSQL replication slot to replicate from. | string | `"flow_slot"` |
| `/advanced/watermarksTable` | Watermarks Table | The name of the table used for watermark writes during backfills. Must be fully-qualified in `<schema>.<table>` form. | string  | `"public.flow_watermarks"` |
| `/advanced/sslmode` | SSL Mode | Overrides SSL connection behavior by setting the 'sslmode' parameter. 'verify-ca' and 'verify-full' trust public certificate authorities and the CAs of Amazon RDS and Google Cloud SQL (shared CA). | string |  |
| `/advanced/discover_schemas` | Discovery Schema Selection | If this is specified, only tables in the selected schema(s) will be automatically discovered. | string array |  |
| `/advanced/min_backfill_xid` | Minimum Backfill XID | Only backfill rows with XMIN values greater (in a 32-bit modular comparison) than the specified XID. Helpful for reducing re-backfill data volume in certain edge cases. | string |  |
| `/advanced/read_only_capture` | Read-Only Capture | When set, the capture will operate in [read-only mode](#read-only-captures) and avoid operations such as watermark writes. | boolean | `false` |
| `/advanced/capture_as_partitions` | Capture Partitioned Tables As Partitions | When set, the capture will discover and capture partitioned tables as individual partitions rather than as a single root table. This requires the publication to be created without `publish_via_partition_root`. | boolean | `false` |
| `/advanced/discover_unpublished_tables` | Discover Unpublished Tables | If `true`, the capture discovers all tables, even ones not currently in the publication. | boolean |  |
| `/advanced/source_tag` | Source Tag | This value is added as the property 'tag' in the source metadata of each document. | string |  |
| `/advanced/statement_timeout` | Statement Timeout | Overrides the statement timeout used by the connector. Leave blank to use the default of 2 minutes. Set to `0` to disable statement timeouts entirely. Options include `""`, `0`, `30s`, `1m`, `2m`, `5m`, and `30m`. | string | `""` |
| `/advanced/rediscovery_interval` | Rediscovery Interval | How often the connector re-runs discovery while a capture is running, in order to notice schema changes and newly added tables. Accepts duration strings like `15m` or `1h`, from `1m` up to `8760h`. | string | `"15m"` |
| `/advanced/feature_flags` | Feature Flags | Provide settings to handle edge cases or try experimental features. See [feature flags](/guides/advanced-usage/feature-flags) for usage. Contact support before applying to any production workloads. | string |  |

##### Network Tunnel

You may use `networkTunnel` properties with this capture to configure an SSH
tunnel. See [secure networks](/concepts/connectors/#connecting-to-endpoints-on-secure-networks)
for property names and usage.

#### Bindings

Binding properties are configured on a per-resource basis. This is how you tell
Estuary to transfer data from specific tables to your data collections.

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/namespace`** | Namespace | The [namespace/schema](https://www.postgresql.org/docs/9.1/ddl-schemas.html) of the table. | string | Required |
| **`/stream`** | Stream | Table name. | string | Required |
| `/mode` | [Backfill Mode](/reference/backfilling-data/#resource-configuration-backfill-modes) | How the preexisting contents of the table should be backfilled. This should generally not be changed. | string | `""` |
| `/priority` | Backfill Priority | Optional priority for this binding. The highest priority binding(s) will be backfilled completely before any others. Negative priorities are allowed and will cause a binding to be backfilled after others. | integer | `0` |
| `/advanced/additional_backfill_filter` | Additional Backfill Filter | Optional filter clause which will be applied to all backfill queries for this binding. Contact Estuary support for assistance before using this option. | string | |

### Sample

A minimal capture definition will look like the following:

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-postgres:v3
        config:
          address: host:port
          database: postgres
          user: flow_capture
          credentials:
            auth_type: UserPassword
            password: <secret>
    bindings:
      - resource:
          stream: ${TABLE_NAME}
          namespace: ${TABLE_NAMESPACE}
        target: ${PREFIX}/${COLLECTION_NAME}
```

Use this as a reference if you plan to write your own specification and
publish it using [`flowctl`](/concepts/flowctl).
Your capture definition will likely be more complex, with additional bindings for each table in the source database.

[Learn more about capture definitions.](/concepts/captures.md)

## Troubleshooting

If you encounter an issue that you suspect is due to [TOASTed](#toasted-values) values, try the following:

- Ensure your collection's schema is using the merge [reduction strategy](/concepts/schemas.md#reduce-annotations).
- [Set REPLICA IDENTITY to FULL](https://www.postgresql.org/docs/9.4/sql-altertable.html) for the table. This circumvents the problem by forcing the
  WAL to record all values regardless of size. However, this can have performance impacts on your database and must be carefully evaluated.
- [Contact Estuary support](mailto:support@estuary.dev) for assistance.
