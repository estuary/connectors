---
description: Stream MongoDB collections with Estuary using change streams or fall back to a batch capture mode. Configure cursor fields, batch polling schedules, and SSH tunneling.
---

# MongoDB

This connector captures data from your MongoDB collections into Estuary collections.

## Supported platforms

The MongoDB connector has a couple variants to support additional document-based database options. Continue reading this page for standard MongoDB setup or see one of the following:

* [Amazon DocumentDB](./amazon-documentdb.md)
* [Azure Cosmos DB](./azure-cosmosdb.md)

## Features

This connector supports the following features:

| Feature | Availability | Notes |
| --- | --- | --- |
| Real-time capture with change streams | ✅ | Destination sync cadence can still be controlled on the materialization side |
| [Batch capture mode](#capture-modes) | ✅ | Work with real-time and batch streams in the same connector task |
| [SSH tunneling](#ssh-tunneling) | ✅ | [Private and BYOC](/private-byoc) deployments can also support [reverse SSH](/guides/connect-network/#expose-ports-on-a-reverse-ssh-tunnel-bastion) |
| [Private networking](/private-byoc/privatelink) | ✅<br/>Only available for [private/BYOC](/private-byoc) deployments | Support for AWS PrivateLink, Azure Private Link, and GCP Private Service Connect |
| [Terraform configuration](/guides/terraform) | ✅<br/>MongoDB and DocumentDB supported | Manage MongoDB connector tasks with Terraform |

## Data model

MongoDB is a NoSQL database. Its [data
model](https://www.mongodb.com/docs/manual/core/data-modeling-introduction/) consists of
**documents** (lightweight records that contain mappings of fields and values) organized in
**collections**. MongoDB documents have a mandatory `_id` field that is used as the key of the
collection.

## Prerequisites

You'll need:

- Credentials for connecting to your MongoDB instance and database.

- Read access to your MongoDB database(s), see [Role-Based Access
  Control](https://www.mongodb.com/docs/manual/core/authorization/) for more information.

:::tip Configuration Tip
If you are using a user with access to all databases, then in your mongodb address, you must specify
`?authSource=admin` parameter so that authentication is done through your admin database.
:::

- If you are using MongoDB Atlas, or your MongoDB provider requires allowlisting of IPs, you need to
  [allowlist the Estuary IP addresses](/reference/allow-ip-addresses).

## Capture Modes

MongoDB [change streams](https://www.mongodb.com/docs/manual/changeStreams/) are
the preferred way to capture on-going changes to collections. Change streams
allow capturing real-time events representing new documents in your collections,
updates to existing documents, and deletions of documents. If change streams are
enabled on the MongoDB instance/deployment you are connecting to, they will be
used preferentially for capturing changes.

An alternate "batch" mode of capturing documents can be used for deployments
that do not support change streams, and for MongoDB collection types that do not
support change streams ([views](https://www.mongodb.com/docs/manual/core/views/)
and [time
series](https://www.mongodb.com/docs/manual/core/timeseries-collections/)
collections). The capture mode is configured on a per-collection level in the
**Bindings** configuration and can be one of the following:
- **Change Stream Incremental**: This is the preferred mode and uses change streams to capture change events.
- **Batch Snapshot**: Performs a "full refresh" by scanning the entire MongoDB
  collection on a set schedule. A cursor field must be configured, which should
  usually be the `_id` field.
- **Batch Incremental**: Performs a scan on a set schedule where only documents
  having a higher cursor field value than previously observed are captured. This
  mode should be used for append-only collections, or where a field value is
  known to be strictly increasing for all document insertions and updates.

:::tip Using Cursor Fields
For best performance the selected cursor field should have an
[index](https://www.mongodb.com/docs/manual/indexes/). This ensures backfill
queries are able to be run efficiently, since they require sorting the
collection based on the cursor field.
:::

:::tip Time Series Collections
Time series collections do _not_ have a default index on the `_id`, but do have
an index on the `timeField` for the collection. This makes the `timeField` a
good choice for an incremental cursor if new documents are only ever added to
the collection with strictly increasing values for the `timeField`. The capture
connector will automatically discover time series collections in **Batch
Incremental** mode with the cursor set to the collection's `timeField`.
:::

Only the **Change Stream Incremental** mode is capable of capturing deletion
events. **Batch Snapshot** will capture updates by virtue of it re-capturing the
entire source collection periodically. **Batch Incremental** _may_ capture
updates to documents if updated documents have strictly increasing values for
the cursor field.


## Configuration

You configure connectors either in the Estuary web app, or by directly editing the Data Flow specification
file. See [connectors](../../../../concepts/connectors.md#using-connectors) to learn more about using
connectors. The values and specification sample below provide configuration details specific to the
MongoDB source connector.

### Properties

#### Endpoint

| Property                | Title                                                              | Description                                                                                                                                                                                                                                                                                                     | Type    | Required/Default |
|-------------------------|--------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------|------------------|
| **`/address`**          | Address                                                            | Host and port of the database. Optionally can specify scheme for the URL such as mongodb+srv://host.                                                                                                                                                                                                            | string  | Required         |
| **`/user`**             | User                                                               | Database user to connect as.                                                                                                                                                                                                                                                                                    | string  | Required         |
| **`/password`**         | Password                                                           | Password for the specified database user.                                                                                                                                                                                                                                                                       | string  | Required         |
| `/database`             | Database                                                           | Optional comma-separated list of the databases to discover. If not provided will discover all available databases in the instance.                                                                                                                                                                              | string  |                  |
| `/batchAndChangeStream` | Capture Batch Collections in Addition to Change Stream Collections | Discover collections that can only be batch captured if the deployment supports change streams. Check this box to capture views and time series collections as well as change streams. All collections will be captured in batch mode if the server does not support change streams regardless of this setting. | boolean |                  |
| `/pollSchedule`         | Default Batch Collection Polling Schedule                          | When and how often to poll batch collections. Accepts a Go duration string like '5m' or '6h' for frequency-based polling or a string like 'daily at 12:34Z' to poll at a specific time (specified in UTC) every day. Defaults to '24h' if unset                                                                 | string  |                  |
| `/advanced/maxAwaitTime` | Max Await Time | Maximum time to wait for new change stream events before returning an empty batch. Defaults to 1 second. Accepts a Go duration string like '10s'. | string |  |
| `/advanced/disablePreImages` | Disable Pre-Images | Disable requesting pre-images even if the MongoDB deployment supports them and they are enabled for collections. | boolean |  |
| `/advanced/exclusiveCollectionFilter` | Change Stream Exclusive Collection Filter | Add a MongoDB pipeline filter to database change streams to exclusively match events having enabled capture bindings. Should only be used if a small number of bindings are enabled: the filter is evaluated against every oplog event with one clause per enabled binding, so with many bindings it can slow reads enough for change stream lag to grow; prefer `excludeCollections` in that case. | boolean |  |
| `/advanced/excludeCollections` | Exclude Collections | Comma-separated list of collections to exclude from database change streams. Each one should be formatted as `database_name:collection`. Cannot be set if `exclusiveCollectionFilter` is enabled. | string |  |
| `/advanced/skipBackfills` | Skip Backfills | Comma-separated list of collections which should not be backfilled. Each one should be formatted as `database_name:collection`. Use `*:*` to skip the backfill of every change stream collection. Only applies to bindings using the **Change Stream Incremental** capture mode. | string |  |

#### Bindings

| Property          | Title            | Description                                                                                                                                                                                                                                                                                | Type   | Required/Default |
|-------------------|------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------|------------------|
| **`/database`**   | Database         | Database name                                                                                                                                                                                                                                                                              | string | Required         |
| **`/collection`** | Stream           | Collection name                                                                                                                                                                                                                                                                            | string | Required         |
| `/captureMode`    | Capture Mode     | Either **Change Stream Incremental**, **Batch Snapshot**, or **Batch Incremental**                                                                                                                                                                                                         | string |                  |
| `/cursorField`    | Cursor Field     | The name of the field to use as a cursor for batch-mode bindings. For best performance this field should be indexed. When used with 'Batch Incremental' mode documents added to the collection are expected to always have the cursor field and for it to be strictly increasing.          | string |                  |
| `/pollSchedule`   | Polling Schedule | When and how often to poll batch collections (overrides the connector default setting). Accepts a Go duration string like '5m' or '6h' for frequency-based polling or a string like 'daily at 12:34Z' to poll at a specific time (specified in UTC) every day. Defaults to '24h' if unset. | string |                  |
| `/patchUpdates`   | Capture Updates as Patches | Capture only what an update changed, instead of the full document. Requires MongoDB 6.1 or later. See [Capturing Updates as Patches](#capturing-updates-as-patches). | boolean | |


### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-mongodb:v3
        config:
          address: "mongo:27017"
          password: "flow"
          user: "flow"
    bindings:
      - resource:
          collection: users
          database: test
        target: ${PREFIX}/users
```

## SSH Tunneling

As an alternative to connecting to your MongoDB instance directly, you can allow secure connections via SSH tunneling. To do so:

1. Refer to the [guide](../../../../guides/connect-network.md) to configure an SSH server on the cloud platform of your choice.

2. Configure your connector as described in the [configuration](#configuration) section above, with the addition of the `networkTunnel` stanza to enable the SSH tunnel, if using. See [Connecting to endpoints on secure networks](../../../../concepts/connectors.md#connecting-to-endpoints-on-secure-networks) for additional details and a sample.

## Backfill and real-time updates

When performing the initial database snapshot, the connector continuously reads from [**change
streams**](https://www.mongodb.com/docs/manual/changeStreams/) to capture change events while
executing collection scans to backfill pre-existing documents. After the initial snapshot, the
connector continues to read from the change streams indefinitely to capture all changes going
forward.

If the connector's process is paused for a while, it will attempt to resume capturing change events
from where it left off, however the connector's ability to do this depends on the size of the
[replica set oplog](https://www.mongodb.com/docs/manual/core/replica-set-oplog/), and in certain
circumstances, when the pause has been long enough for the oplog to have evicted old change events,
the connector will need to re-do the backfill to ensure data consistency. In these cases it is
necessary to [resize your
oplog](https://www.mongodb.com/docs/manual/tutorial/change-oplog-size/#c.-change-the-oplog-size-of-the-replica-set-member)
or [set a minimum retention
period](https://www.mongodb.com/docs/manual/reference/command/replSetResizeOplog/#minimum-oplog-retention-period)
for your oplog to be able to reliably capture data. The recommended minimum retention period is at
least 24 hours, but we recommend higher values to improve reliability.

## Change Event Pre- and Post-Images

Unless you [capture updates as patches](#capturing-updates-as-patches),
captured documents for change events from `update` operations will always
include a full post-image, since the change stream is configured with the [`{
fullDocument: 'updateLookup' }`
setting](https://www.mongodb.com/docs/manual/changeStreams/#lookup-full-document-for-update-operations).

Pre-images for `update`, `replace`, and `delete` operations will be captured if
they are available. For these pre-images to be captured, the source MongoDB
collection must have `changeStreamPreAndPostImages` enabled. See the [official
MongoDB
documentation](https://www.mongodb.com/docs/manual/changeStreams/#change-streams-with-document-pre--and-post-images)
for more information on how to enable this setting.

## Capturing Updates as Patches

By default, every update of a document captures all of it. If your documents are large and their updates
are small, set `/patchUpdates` on a [binding](#bindings) to capture only what each update changed. You can
turn it on or off without a backfill.

Standard materializations have the same documents either way, because Estuary
[reduces](/concepts/schemas/#reductions) patches into the stored document. Other readers of the collection
see the patches themselves: derivations, materializations with [delta
updates](/concepts/materialization/#delta-updates), and readers of the collection's journals or files.

A patch has the document's `_id`, the usual `_meta`, the fields that changed, and a root property
`_meta_mongo_patch`. An update becomes one or both of these, in this order:

* `"_meta_mongo_patch": "reset"` clears what the update removed or replaced. A `null` field was removed, and
  an empty object or array replaces the previous value.
* `"_meta_mongo_patch": "set"` has the new values.

In both, a `null` array item is one that didn't change. For example, this update:

```javascript
db.users.updateOne({_id: "u1"}, {$set: {address: {city: "Oslo"}, "tags.1": "new"}, $unset: {phone: ""}})
```

is captured as these two documents, without the rest of their `_meta`:

```json
{"_id": "u1", "_meta_mongo_patch": "reset", "phone": null, "address": {}}
{"_id": "u1", "_meta_mongo_patch": "set", "address": {"city": "Oslo"}, "tags": [null, "new"]}
```

Documents without `_meta_mongo_patch` are whole. These are inserts, replacements, deletions, documents from a
backfill, and the updates which can't be patches: those that shorten an array, set an array item to `null`,
or change an array item after the first 100.

Before you turn it on:

* The collection must use MongoDB 6.1 or later, and the **Change Stream Incremental** capture mode. Databases
  which are only compatible with MongoDB aren't supported.
* The collection's schema must have the reductions that patches need. [Discover](/concepts/captures/#discovery)
  the capture again if the collection was created before this setting existed. If you manage the write schema
  yourself, copy them from a newly discovered collection.
* A patch of a document that wasn't captured before is incomplete in your destination. During a backfill, that
  lasts until the backfill reaches the document. It can last if you [skip the backfill](#endpoint) of a collection
  that wasn't captured before, or if a materialization only reads the collection
  [from a later time](/reference/time-travel/) on.
* The collection's key must be `/_id`, and it can't be partitioned on a field of the document.
* Fields of the collection's inferred schema become optional and may be `null`, so the columns of a
  materialization may become nullable.
* For a materialization with delta updates, select the field `_meta_mongo_patch`. It isn't selected by
  default, and without it a patch looks like a whole document.
* `_meta_mongo_patch` is a reserved name. If your documents have a root field of that name, it isn't captured.

## Order of Changes

Each captured document has a `_meta.source.clusterTime`, an array of three integers which compare in
order. Use it to order the changes of a collection:

* Change events have `[seconds, increment, ordinal]`. The first two are the
  [timestamp](https://www.mongodb.com/docs/manual/reference/bson-types/#timestamps) MongoDB gave to the
  change. Changes can share a timestamp, such as those of one transaction, and `ordinal` counts them
  from zero.
* Documents read from the collection itself, by a backfill or a batch capture mode, have
  `[-1, row offset, 0]`, and are ordered before every change event.

Rows are counted from zero again by each backfill of a binding, and by each poll in Batch Snapshot
mode. After either, only compare documents which were captured since it started.

Collections which were discovered before this field was added don't have it until the capture is
[discovered](/concepts/captures/#discovery) again. If you manage a collection's write schema yourself,
add the property to its `_meta.source`.

## Duplicate Events with Delta Updates

Materializing data from a MongoDB capture using [Delta Updates](/concepts/materialization/#delta-updates)
may result in duplicate records during backfills since documents are not fully
[reduced](/concepts/schemas/#reductions). This occurs when change streams are
active during the backfill: a document inserted or updated before the backfill
scan reaches it may be emitted from both the change stream and the backfill.

Most CDC captures can get around this limitation by using [Precise mode](/reference/backfilling-data/#precise-mode)
for the backfill. The MongoDB connector, however, does not currently support
precise backfills.

[Reach out](/getting-started/support) if you need precise backfills for your
MongoDB use case to help us prioritize this feature based on interest.

In the meantime, depending on your use case, you may:

* Implement your own deduplication logic in your destination
* Skip backfills on change stream collections with the connector's
`/advanced/skipBackfills` [property](#endpoint)
* Use batch capture rather than change streams
