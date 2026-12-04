---
description: Capture OpenSearch index documents into Estuary collections with timestamp-based incremental polling.
---

# OpenSearch

This connector captures documents from [OpenSearch](https://opensearch.org/) indices into Estuary collections. It performs an initial backfill, then polls each index for new and updated documents using a date field that you configure.

## Supported data resources

Each concrete, open index is discovered as a separate binding. Indices whose names start with `.` or whose `index.hidden` setting is `true` are excluded. Aliases are not separate resources.

Discovery includes eligible indices even when they do not have the default `updated_at` cursor field. Configure the correct `cursor_field` for each binding before starting the capture. For example, an events index might use `ingested_at`.

## Prerequisites

- An OpenSearch cluster reachable over HTTPS. This connector is tested with OpenSearch 3.10.0.
- A username and password for HTTP Basic authentication, with permission to read index mappings and settings, search documents, and create and delete points in time (PITs).
- `_source` enabled on each captured index.
- A cursor field mapped as `date`, with doc values enabled. Every document must contain exactly one non-null cursor value; arrays are not supported for the cursor. Writers must advance this value on every update. Other source fields may contain arrays.
- `indices.id_field_data.enabled=true` on the cluster, so searches can sort by the literal `_id` field.

:::warning
Sorting on `_id` is [deprecated and consumes heap](https://docs.opensearch.org/latest/mappings/metadata-fields/id/). Have your cluster administrator review and enable `indices.id_field_data.enabled` before using this connector. The connector fails with an error if this sorting is unavailable and never changes cluster settings itself.
:::

Keep certificate verification enabled for production. `insecure_skip_verify` is intended only for a disposable test cluster using OpenSearch's demo certificate.

## Captured documents

The connector preserves the document's `_source` fields at the root, including nested objects and arrays. It replaces any source `_meta` field with metadata containing the OpenSearch document ID and concrete index name:

```json
{
  "_meta": {"id": "o1", "index": "orders"},
  "updated_at": "2024-01-01T00:01:00Z",
  "amount": 11,
  "customer": {"name": "Canary Ada", "address": {"city": "Cloud Cove"}},
  "tags": ["blue", "trial"]
}
```

Collections use `/_meta/id` as their key. Keep indices in separate collections. Indices with documents indexed using custom routing are not supported, because their `_id` values may repeat across shards. Indices whose mapping requires routing are rejected when validating bindings. Estuary may add other fields to `_meta`.

Discovery derives a loose schema from index mappings and enables schema inference. Mapped source fields are optional and allow nulls and scalar or array values, including nested arrays. Numeric and boolean mappings also allow strings, and `text`, `keyword`, `wildcard` and `constant_keyword` mappings allow strings, numbers and booleans, because OpenSearch keeps the original value in `_source`. Fields with `ignore_malformed` enabled (on the field, or through `index.mapping.ignore_malformed` for the types it covers) and objects with `enabled: false` accept any value. Objects retain their nested properties, and unknown fields and types remain allowed. Only `_meta` and its string `id` and `index` fields are required.

## Capture behavior and limitations

The initial backfill reads all documents in one PIT per binding. Incremental sweeps each open a fresh PIT and select documents whose cursor is greater than or equal to that binding's saved maximum minus the look-back window (`advanced/lookback`, five minutes by default). Saved cursors and range bounds use epoch milliseconds, including when the field has a custom date format. The first sweep runs immediately after starting or resuming a capture; subsequent sweeps wait for the configured interval after the previous sweep completes.

Each sweep sorts by the cursor and `_id` and pages until there are no more results. It renews the PIT's ten-minute keep-alive with each page and deletes the PIT when finished. The connector saves the maximum observed cursor only after the complete sweep has been emitted, together with its documents. Each binding has its own cursor; empty sweeps leave it unchanged, and re-reading the look-back window never lowers it. The saved cursor records its cursor field: changing a binding's `cursor_field` starts a full sweep.

Documents within the look-back window are intentionally captured again on every successful sweep, including unchanged documents, and update the same keys. This captures documents that become searchable after a sweep with a cursor up to the look-back window below the saved maximum, for example on shards that refresh later or from writers with clock differences. Each matching document is emitted once within a successful sweep. Expired PITs, search timeouts, shard failures, circuit-breaker trips, and requests OpenSearch does not answer within seven minutes (for example while it rejects requests with HTTP 429) cause an incomplete sweep to be discarded and retried from the saved cursor with a fresh PIT. Repeated failures stop the capture visibly. Recovery after a failure can replay an uncommitted sweep, providing at-least-once delivery.

- Writes that become searchable with a cursor more than the look-back window below the saved maximum are missed. Writers must advance the cursor on updates; increase the look-back window if writes can become searchable later than that.
- Intermediate versions of a document between sweeps are not preserved.
- Deletes are not captured in v1. Deleting a document from OpenSearch does not remove it from an Estuary collection.
- A missing, null, or multi-valued cursor, disabled `_source`, or an unsuitable cursor mapping causes the capture to fail. Mapping requirements are checked when validating bindings; each fresh PIT is checked for documents without indexed cursor values before reading pages, and cursor values are also checked while reading documents.
- Each sweep checks for documents indexed with custom routing and fails before checkpointing if it finds one.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification files.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/url`** | URL | HTTPS URL of your OpenSearch cluster. | string | Required |
| **`/username`** | Username | Username for HTTP Basic authentication. | string | Required |
| **`/password`** | Password | Password for HTTP Basic authentication. Stored as a secret. | string | Required |
| `/insecure_skip_verify` | Skip Certificate Verification | Disable certificate verification for a test cluster's demo certificate. | boolean | `false` |
| `/advanced/page_size` | Page Size | Maximum documents per search request, from 1 to 10000. | integer | `1000` |
| `/advanced/lookback` | Look-back Window | ISO 8601 duration below the saved cursor that each sweep re-reads, so documents that become searchable late are not missed. | string | `PT5M` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Name | Resource name; must equal the index name. | string | Required |
| **`/index`** | Index | Concrete OpenSearch index to capture. | string | Required |
| `/cursor_field` | Cursor Field | Single-valued `date` field with doc values that advances on every update. Dot-separated paths can select fields within objects. | string | `updated_at` |
| `/interval` | Interval | Positive ISO 8601 duration to wait between sweeps of this index. | string | `PT5M` |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-opensearch:v1
        config:
          url: https://opensearch.example.com:9200
          username: <username>
          password: <secret>
          advanced:
            page_size: 1000
    bindings:
      - resource:
          name: orders
          index: orders
          cursor_field: updated_at
          interval: PT5M
        target: ${PREFIX}/orders
      - resource:
          name: events
          index: events
          cursor_field: ingested_at
          interval: PT5M
        target: ${PREFIX}/events
```
