---
description: Publish the lineage of your Estuary pipeline to Snowflake, so each table Estuary writes shows its Estuary collection and upstream source in Snowsight's Lineage tab.
---

# OpenLineage

This connector publishes [OpenLineage](https://openlineage.io/) events describing your Estuary
pipeline to Snowflake's [external lineage](https://docs.snowflake.com/en/user-guide/external-lineage)
endpoint. In Snowsight, the Lineage tab of each table Estuary materializes then shows the Estuary
collection it was written from, with column-level detail, and the source system that collection was
captured from. When your pipeline changes, the connector updates the lineage and removes what no
longer applies.

It is an unusual materialization: **it has no bindings**, and reads no collection. Its endpoint
configuration lists **catalog prefixes**, and the connector publishes the lineage of everything under
them. See [Creating the materialization](#creating-the-materialization).

This connector is free: it doesn't accrue task hours, and because it moves no collection data, it
adds no data volume.

## Supported destinations

- **Snowflake external lineage**

## Prerequisites

- An Estuary **service account API key** with `read` access to the prefixes whose lineage you want to
  publish. Grant `read` only; see [Permissions](#permissions).
- A Snowflake account on Enterprise Edition or higher, which Snowflake requires for data lineage.
- A Snowflake user with key-pair (JWT) authentication. Username and password are not supported, because
  the external lineage endpoint requires a short-lived signed token.
- A warehouse the user can use. Snowflake needs one to read lineage back; see [Warehouse](#warehouse).
- Privileges on that user's **default role**. The lineage endpoint cannot be told to use another role,
  so the connector uses the default role for everything.

  ```sql
  -- Publish lineage, and remove it when your pipeline changes.
  GRANT INGEST LINEAGE ON ACCOUNT TO ROLE <role>;
  GRANT DELETE LINEAGE ON ACCOUNT TO ROLE <role>;

  -- Read back what has been published.
  GRANT USAGE ON WAREHOUSE <warehouse> TO ROLE <role>;

  -- See the tables Estuary materializes. Repeat for each database and schema.
  GRANT USAGE ON DATABASE <database> TO ROLE <role>;
  GRANT USAGE ON SCHEMA <database>.<schema> TO ROLE <role>;
  GRANT SELECT ON ALL TABLES IN SCHEMA <database>.<schema> TO ROLE <role>;
  GRANT SELECT ON FUTURE TABLES IN SCHEMA <database>.<schema> TO ROLE <role>;
  ```

  Snowflake rejects lineage for a table the role cannot see. Include the `FUTURE TABLES` grant: it
  covers tables you add later, and tables that a backfill drops and re-creates.

  If you also capture *from* tables in this Snowflake account, grant the role the same visibility on
  those. They are named in the lineage of whatever they feed, and Snowflake rejects a table's lineage
  whole if it cannot resolve one of the tables named in it.

  Reading lineage also takes `VIEW LINEAGE` on the account. Snowflake grants it to the `PUBLIC` role
  by default, so every role has it unless your account has revoked it. If it has:

  ```sql
  GRANT VIEW LINEAGE ON ACCOUNT TO ROLE <role>;
  ```

- If your Snowflake account or the lineage user has a
  [network policy](https://docs.snowflake.com/en/user-guide/network-policies), allow
  [Estuary's IP addresses](/reference/allow-ip-addresses), as you would for a Snowflake
  materialization. Both the lineage endpoint and the SQL API the connector reads with are served from
  your account's own host.
- A [Snowflake materialization](./Snowflake.md) under one of the prefixes, writing to the same account.
  Lineage is attached to the tables it writes.

## Creating the materialization

Fill in the endpoint configuration and **add no collections**. The web app shows a warning titled
**No collections**, saying the materialization will output no data. That is expected here: the
connector reads your catalog from Estuary's control plane, and writes lineage about your other
materializations' tables. Save and publish with the warning showing.

If you do add a collection, publishing fails with a message asking you to remove it. A binding would
give the connector nothing to do.

The materialization's **name is how it recognises its own lineage** in Snowflake. See
[Ownership](#ownership) before deleting it or creating a second one.

## How it works

Every poll interval, the connector reads the specs under each prefix from the Estuary control-plane
API and works out the lineage they describe: one event per Snowflake table, whose inputs are the
Estuary collection the table is written from and every source upstream of that collection, including
the inputs of any derivations in between.

The connector keeps no record of what it has published. Snowflake is the record. When the lineage
your catalog describes has changed, the connector asks Snowflake what this materialization has
published, publishes what is missing or different, and deletes what the catalog no longer describes.
A restart, or a new materialization created under the same name, picks up exactly where Snowflake is.

Only captures and derivations under the configured prefixes are traced, so list prefixes that cover
the whole pipeline, from capture to Snowflake materialization. Prefixes must not overlap: you cannot
list both `acmeCo/` and `acmeCo/prod/`.

### What appears in Snowsight

Snowsight shows one external hop out from a Snowflake object and does not traverse through an external
node. So the connector attaches every upstream source directly to the Snowflake table, alongside the
collection, and the table's Lineage tab shows both.

Each table also shows one more upstream node, in the namespace `estuary/published-by` and named after
this materialization. It marks the table's lineage as published by this materialization, and it is how
the connector finds its own lineage again; see [Ownership](#ownership).

Lineage is published for tables in the configured Snowflake account. A materialization to another
system, such as Postgres, is not published: Snowflake would store it against the account's edge quota,
but no Lineage tab would ever show it. A materialization to a *different* Snowflake account is not
published either, because Snowflake matches a table by its name alone and would attach the lineage to
a same-named table in this account. The one exception to the first rule is a pipeline that captures
from a table in the configured account: that table's Lineage tab shows where its data goes.

If the connector publishes nothing, it logs a warning that says why.

### Keeping lineage current

When your pipeline changes, the lineage in Snowflake follows within one poll interval:

- A new table, source or column is published.
- When you remove a binding from a materialization, change a capture's source, deselect a field,
  delete a materialization, remove a prefix from this connector, or turn off column-level lineage, the
  lineage that no longer applies is deleted from Snowflake.
- A disabled binding, or a disabled task, keeps its lineage: its table still holds what was written to
  it. Removing the binding is what removes the lineage.

Two things change in Snowflake without your catalog saying so, and the connector looks for them on its
own schedule:

- When a backfill drops and re-creates a table, Snowflake discards the lineage attached to the old
  table. The connector checks again about fifteen minutes after any change to your catalog, and
  publishes the lineage again.
- Every six hours it reads back which tables carry its lineage, which restores lineage on a table
  re-created by hand.

Snowflake cannot remove a single column from a table's lineage. So when a table's lineage changes,
the connector publishes the new lineage once to make sure Snowflake accepts it, deletes the edge from
the collection to the table along with any edge that no longer applies, and publishes again. For a
moment that table shows no upstream collection. If Snowflake does not accept the new lineage, nothing
is deleted and the table keeps the lineage it had.

### Ownership

Snowflake keeps one lineage edge per source and target, and records one thing about who published it:
the run ID of the last event that asserted it. The connector uses that in two ways.

- Every run ID it sends starts with a fingerprint of the materialization's name. An edge is this
  materialization's when its run ID starts with that fingerprint, and the connector deletes nothing
  else. Lineage another tool publishes into the same tables, from sources of its own, is never
  touched.
- Every event carries the `estuary/published-by` node described above. Snowflake cannot list the
  lineage in a namespace, but it can list what one node feeds, which is how the connector finds every
  table it has published into, including tables your catalog no longer mentions.

What follows from that:

- **Two OpenLineage materializations can publish to one Snowflake account.** Each finds and deletes
  only its own lineage. Give them prefixes that do not overlap. If two of them do cover the same
  table, each edge they share belongs to whichever published it last; when that one stops publishing
  the table it deletes the edge, and the other does not publish it again until that table's lineage
  next changes.
- **If another tool publishes the very same edge**, from the same source dataset into the same table,
  Snowflake holds one edge for both, and it belongs to whichever published it last. While it is the
  other tool's, the connector does not delete it. When the connector next publishes that table's
  lineage the edge becomes the connector's again, and it is deleted when your catalog drops it. Avoid
  having two tools publish identical edges.
- **A dropped field can stay on a shared edge for a while.** If the edge from a collection into a
  table was last published by another tool, or by a second OpenLineage materialization, and you then
  drop a field from that table or turn column lineage off, the connector publishes the table's
  lineage again without deleting the edge first, because the edge is not its own. Snowflake keeps the
  columns an event leaves out, so the dropped column's lineage stays until that table's lineage next
  changes.
- **A materialization created under a different name does not inherit lineage.** Retire the old one
  first; see below.

### Removing lineage

The connector deletes what it published as your catalog changes. Once the materialization itself is
deleted it can no longer clean up, and Snowflake keeps external lineage for one year.

**Before you delete the materialization**, or point it at a different Snowflake account, remove every
entry from `prefixes` and publish. The connector then deletes everything it published, logging
`Finished removing what this task published into table …` for each table, and its status changes to "No catalog
prefixes are configured, so this task publishes no lineage". Then delete it.

**If it is already deleted**, create a materialization with the same name, the same Snowflake
destination and no prefixes. It finds the lineage the old one published, because the name is the same,
and deletes it.

**To delete by hand**, list the tables the materialization published into:

```sql
SELECT TARGET_OBJECT_DATABASE, TARGET_OBJECT_SCHEMA, TARGET_OBJECT_NAME, PROCESS:query_id::STRING AS run_id
FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE(
  OBJECT_NAME => 'acmeCo/prod/lineage',   -- the materialization's name
  OBJECT_DOMAIN => 'EXTERNAL',
  DIRECTION => 'DOWNSTREAM',
  MAX_DISTANCE => 1,
  NAMESPACE => 'estuary/published-by'));
```

The first 18 characters of every `run_id`, such as `3b6a12a0-10ff-80f2`, are the same: they are the
materialization's fingerprint. For each table, list the edges that carry it:

```sql
SELECT SOURCE_DETAILS:namespace::STRING AS source_namespace, SOURCE_OBJECT_NAME AS source_name
FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE(
  OBJECT_NAME => 'ANALYTICS.PUBLIC.ORDERS',
  OBJECT_DOMAIN => 'TABLE',
  DIRECTION => 'UPSTREAM',
  MAX_DISTANCE => 1))
WHERE PROCESS:query_id::STRING LIKE '3b6a12a0-10ff-80f2%';
```

Then delete each with Snowflake's
[external lineage DELETE request](https://docs.snowflake.com/en/user-guide/external-lineage), leaving
the `estuary/published-by` edge until last so that the table stays in the first list until it is
clean:

```bash
curl -X DELETE -G "https://<host>/api/v2/lineage/external-lineage" \
  -H "Authorization: Bearer $JWT" -H "X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT" \
  --data-urlencode "sourceNamespace=<source_namespace>" \
  --data-urlencode "sourceName=<source_name>" \
  --data-urlencode "sourceDatasetType=External Node" \
  --data-urlencode "targetNamespace=snowflake://<account>" \
  --data-urlencode "targetName=ANALYTICS.PUBLIC.ORDERS" \
  --data-urlencode "targetDatasetType=TABLE"
```

Always include `sourceDatasetType` when you name a source: without it, Snowflake removes every edge
into the target table, including lineage from other tools.

## Warehouse

Snowflake reads lineage with the `SNOWFLAKE.CORE.GET_LINEAGE` function, which needs a running
warehouse and resumes a suspended one. The connector uses the warehouse you set in the destination, or
the user's default warehouse if you leave it blank. Publishing fails if there is neither.

The connector reads from Snowflake only when it has a reason to:

- when the materialization starts,
- when the lineage your catalog describes has changed, and once more about fifteen minutes later,
- every six hours,
- on every poll while it is retrying a table whose lineage did not go through.

Each read is one short query, plus one for each table whose lineage has changed. An X-Small warehouse
with auto-suspend is enough. Between reads the connector polls only Estuary's control plane, so a
shorter poll interval does not use more warehouse time.

## Permissions

Create a service account whose grant on your prefixes is `read`. An `admin` grant over a prefix that
covers the service account's own catalog name would let it mint and revoke its own API keys.

An API key stays valid for as long as it keeps being used, so a continuously running task does not
need its key rotated. A key that goes unused for longer than its validity period expires.

## Dataset naming

Snowflake tables are named `DATABASE.SCHEMA.TABLE`, and their columns by name, quoting each part only
where Snowflake requires it, so the lineage attaches to the table and columns Estuary created. A
Snowflake materialization's account is recognised from its host, so give the destination the same host
as your Snowflake materialization uses.

A Snowflake account can be reached under more than one host name, and the connector cannot tell that
two names are the same account. If the destination's host matches none of your Snowflake
materializations, the connector publishes nothing, and its status and a warning in its logs name
both accounts and the host to set.

In that case it also leaves alone the lineage it had already published, for every table your catalog
still materializes under the other account's name. Otherwise a change of host would delete all of it.
Two things follow:

- Once at least one Snowflake materialization matches the destination's host, a materialization that
  names another account is treated as writing somewhere else, and lineage is removed as usual.
- If all of your Snowflake materializations really have moved to another account, the lineage this
  task published in the old account stays there. Remove it as described under
  [Removing lineage](#removing-lineage).

## Configuration

Use the properties below to configure an OpenLineage materialization. It takes no bindings.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/control_plane`** | Estuary Control Plane | How the connector reads your catalog. It reads the specs under each prefix from the Estuary control plane, and never reads collection data. | object | Required |
| **`/control_plane/api_key`** | Control-Plane API Key | API key for a service account with read access to the prefixes you are publishing lineage for. Grant `read` only: a service account with `admin` over a prefix covering its own catalog name can mint and revoke its own keys. | string | Required |
| `/control_plane/endpoint` | API Endpoint | Estuary control-plane GraphQL endpoint, which must use https. Leave blank for the default. | string | `https://api.estuary.dev/api/graphql` |
| **`/prefixes`** | Catalog Prefixes | The catalog prefixes to publish lineage for. Prefixes must not overlap. Lineage this task published for a prefix you remove is deleted from the destination. | array | Required |
| **`/prefixes/-`** | Catalog Prefix | One catalog prefix to publish lineage for, and whether to publish it column by column. | object | |
| **`/prefixes/-/prefix`** | Catalog Prefix | Prefix whose lineage is published, for example `acmeCo/prod/`. Must end in a trailing `/`. | string | Required |
| `/prefixes/-/column_level_lineage` | Column-Level Lineage | Publish column-level lineage for materializations under this prefix. Turn it off to conserve a destination's edge budget, such as Snowflake's per-account cap. | boolean | `true` |
| **`/destination`** | Destination | The lineage catalog to publish events to. | [Destination](#destination) | Required |
| `/advanced/poll_interval` | Poll Interval | How often to check your catalog for changes, in whole minutes (`30m`) or hours (`6h`). Minimum `1m`. The destination is only read when the catalog has changed, and a few times a day. | string | `10m` |

`prefixes` may be an empty list, which publishes nothing and removes what the materialization has
published. See [Removing lineage](#removing-lineage).

#### Destination

**Snowflake External Lineage**

Publish to a Snowflake account, so that each table Estuary materializes there shows its upstream
collection and sources in Snowsight.

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/destination/type`** | | | string | `snowflake` |
| **`/destination/host`** | Host (Account URL) | Snowflake account hostname, for example `orgname-accountname.snowflakecomputing.com`. Use the same host as the Snowflake materializations whose lineage you are publishing. | string | Required |
| **`/destination/account`** | Account | Snowflake account identifier, for example `myorg-myaccount`. If you use a legacy account locator, exclude any region or cloud information from it. | string | Required |
| `/destination/warehouse` | Warehouse | Warehouse used to read back the lineage this task has published. Leave blank to use your Snowflake user's default warehouse. The default role of your user needs `USAGE` on it. | string | Your user's default warehouse |
| **`/destination/credentials`** | Authentication | Key-pair authentication for your Snowflake user. Its default role needs `INGEST LINEAGE` and `DELETE LINEAGE` on the account. | object | Required |
| **`/destination/credentials/auth_type`** | Authentication Type | Key-pair (JWT) authentication, the only method the lineage endpoint accepts. | string | Required: `jwt` |
| **`/destination/credentials/user`** | User | The Snowflake user login name. | string | Required |
| **`/destination/credentials/private_key`** | Private Key | Private key used to sign the JWT token, in PEM format. | string | Required |

#### Bindings

None. Publishing fails if the materialization has a binding. The resource configuration has one
field, `collection`, which is unused: it exists because Estuary requires every materialization
connector to have a field for a collection's name.

### Sample

```yaml
materializations:
  ${PREFIX}/${MATERIALIZATION_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/materialize-openlineage:v1
        config:
          control_plane:
            api_key: example-service-account-api-key
          prefixes:
            - prefix: ${PREFIX}/
          destination:
            type: snowflake
            host: orgname-accountname.snowflakecomputing.com
            account: orgname-accountname
            warehouse: LINEAGE_WH
            credentials:
              auth_type: jwt
              user: LINEAGE_SVC
              private_key: |
                -----BEGIN PRIVATE KEY-----
                ...
                -----END PRIVATE KEY-----
    bindings: []
```

## Notes and limits

- **Snowflake quotas apply**: 20,000 lineage edges per account, 15,000 per event, dataset names up to
  1,000 characters, and one-year retention. Each column of a table is its own edge, so use
  `column_level_lineage: false` on prefixes where table-level detail is enough. The
  `estuary/published-by` node adds one edge per table.
- **Derivations are table-level only.** Transforms are arbitrary SQL, TypeScript or Python, so column
  lineage through them is not derivable. A derivation's inputs still appear as upstreams of the tables
  it feeds.
- **Publishing checks your configuration.** A binding, a refused API key, a prefix the key cannot
  read, Snowflake credentials Snowflake refuses, and a user with no warehouse all fail the publication
  with a message saying which. A prefix with nothing under it, or with no materialization yet, is
  published with a warning in the logs. Some problems only show once the task runs: a role without
  `INGEST LINEAGE` or `DELETE LINEAGE`, and, for a materialization that has not published before, a
  role that may not read lineage.
- **Configuration problems fail the task.** If the control plane refuses the key or a prefix, or
  Snowflake refuses the credentials or a privilege, the task fails with an error naming what to check
  (the API key's grant, the user's public key, `INGEST LINEAGE`, `DELETE LINEAGE`, the warehouse, a
  network policy), and fails again each time it restarts until that is fixed. The task has no
  collections to wait on, so it fails as soon as it finds the problem.
- **The task reports its status as it starts and after every poll.** It names the prefixes and how
  many tables have lineage published, for example ``Lineage for 6 tables under `acmeCo/prod/` is
  published to Snowflake (orgname-accountname.snowflakecomputing.com).`` Until its first poll has
  finished it says that it is starting. When a table is being retried it names the table and gives
  Snowflake's reason. When nothing is published it says why and what to change, and when it is
  waiting on Estuary's control plane or on Snowflake it says which. Just after a publication the
  dashboard may show "waiting on connector status" for a minute or so. About a minute after the task
  starts, it may show `Waiting, no new collection data` for a few seconds, which is the status of any
  idle materialization, before the task's own status returns.
- **A table Snowflake cannot find does not stop the rest.** Snowflake gives the same answer for a table
  that does not exist yet and for one the role has not been granted. The connector publishes every
  other table and tries again on the next poll. If an active binding's table still cannot be found on
  the third poll in a row, and at least ten minutes after the first, the task fails with Snowflake's
  message, which names the role and the table. After you grant access, the lineage is published when the task next polls. Tables of disabled
  bindings are skipped quietly, since they may have been dropped.
- **Outages are retried, then fail the task.** Each call to Snowflake is retried, and a poll gives up
  early when Snowflake stops answering. If Snowflake or the control plane is still unavailable on the
  third poll in a row, and at least ten minutes after the first, the task fails, so ordinary task
  alerts fire. Nothing is lost: when the task
  runs again it reads what Snowflake holds and carries on.
- **Stale lineage on a table the role can no longer see stays.** If you revoke the role's access to a
  table before its lineage has been deleted, the connector logs a warning and tries again every six
  hours. A dropped table takes its lineage with it.
