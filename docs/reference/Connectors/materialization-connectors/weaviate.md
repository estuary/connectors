---
description: Materialize Estuary collections into Weaviate objects with supplied vectors, nested properties, and optional hard deletes.
---

# Weaviate

This connector materializes Estuary collections into Weaviate collections. Each collection key
identifies one object. You can supply vectors from your documents or store objects without vectors.

## Prerequisites

* A Weaviate REST endpoint reachable from your Estuary data plane over HTTP or HTTPS.
* An API key with permission to read collection schemas, create collections, add properties, and
  write objects. Hard deletes require permission to delete objects; backfills require permission
  to delete and recreate collections.
* Source collections with explicit property schemas and complete documents for every upsert.
* For vector search, a field containing a nonempty array of finite numbers with consistent dimensions.

Use HTTPS for hosted endpoints. The connector authenticates with a Bearer API key and uses the REST
API; it does not require a gRPC port. The integration fixture targets Weaviate 1.40.7.

## Properties

### Endpoint

| Property | Title | Description | Type | Required/Default |
| -------- | ----- | ----------- | ---- | ---------------- |
| **`/endpoint`** | Endpoint | HTTP or HTTPS URL of the Weaviate instance, without `/v1`. | string | Required |
| **`/apiKey`** | API Key | Secret API key for Bearer authentication. | string | Required |
| `/hardDelete` | Hard Delete | Remove objects when the source document has `_meta.op: d`. | boolean | `false` |
| `/advanced/feature_flags` | Feature Flags | Advanced options to change only as directed by Estuary support. | string | Optional |

### Bindings

| Property | Title | Description | Type | Required/Default |
| -------- | ----- | ----------- | ---- | ---------------- |
| **`/collection`** | Collection | Destination collection name, used exactly as provided. Must match `[A-Z][A-Za-z0-9_]*`. | string | Required |
| `/vectorField` | Vector Field | JSON Pointer to the supplied vector, such as `/embedding` or `/details/embedding`. | string | Optional |

Each binding must use a different destination collection. The root document and all collection key
projections are required. Other projections cannot be selected separately: their values are written
from the root document.

### Example

```yaml
materializations:
  acmeCo/search:
    endpoint:
      connector:
        image: ghcr.io/estuary/materialize-weaviate:v1
        config:
          endpoint: https://weaviate.example.com
          apiKey: <YOUR_WEAVIATE_API_KEY>
          hardDelete: true
    bindings:
      - resource:
          collection: Articles
        source: acmeCo/articles
      - resource:
          collection: Embeddings
          vectorField: /embedding
        source: acmeCo/embeddings
```

## Objects and schemas

All business fields become Weaviate properties, including the supplied vector field. The connector
removes Flow's top-level `_meta` field and omits null-valued properties. Nested objects, homogeneous
arrays, and field spelling are preserved.

The connector creates missing destination collections from the source schema, including nested
properties. Supported types are:

| Source type | Weaviate type |
| ----------- | ------------- |
| `string` | `text` |
| `integer` | `int` |
| `number` | `number` |
| `boolean` | `boolean` |
| `object` with declared properties | `object` with nested properties |
| Homogeneous array of a supported type | Corresponding array type, such as `number[]` or `object[]` |

A property may also allow `null`, but must otherwise have one type. Mixed-type fields, mixed-type
arrays, arrays of arrays, null array elements, undeclared document fields, and recursive schemas are
unsupported. Declare each property's type and each array's item type explicitly. Schema composition
with `allOf`, `anyOf`, or `oneOf`, and `patternProperties`, is unsupported.

Property names must match `[a-z_][A-Za-z0-9_]*`. Names starting with an uppercase letter are rejected
because Weaviate would change their spelling. The reserved names `id`, `_id`, and `_additional` are
rejected at every nesting level. Transform unsupported fields upstream before materializing them.

Reapplying a binding preserves compatible collections and their objects. The connector adds new
top-level properties in place through the schema API. Adding any field inside an existing object
or object-array property requires a backfill. Weaviate cannot add nested fields through its schema
API, and its auto-schema infers their types from the first value written.

Changing a property's type, the vector settings, or the vector dimensions requires a
[backfill](/reference/backfilling-data/#materialization-backfill), which recreates the destination collection. A new binding to an
existing compatible collection requires `allow_existing_tables_for_new_bindings` in
`advanced.feature_flags`; enable it only for a collection this materialization should manage.

## Vectors

With `vectorField`, every upsert must include a nonempty array of finite numbers representable as
float32. Dimensions must stay consistent. You can declare matching `minItems` and `maxItems` in the
source schema to enforce a fixed dimension from the first document. Missing, null, invalid, or
changed-dimension vectors fail the write.

Collections use `vectorizer: none`, HNSW indexing, and replication factor 1. With supplied vectors,
the distance metric is cosine. Without `vectorField`, vector indexing is skipped. The connector does
not generate embeddings and does not support named vectors, multi-tenancy, or cross-references.

## Updates, deletes, and recovery

This connector always uses [delta updates](/concepts/materialization/#delta-updates). Send complete
replacement documents: fields omitted from an update are removed from the stored object. The
connector does not load previous destination values, apply partial patches, or reduce new data
against stored documents.

Object UUIDs are deterministic UUIDv5 values derived from the destination collection name and the
Flow collection key. Replaying the same key replaces the same object. Changing the document's
business fields does not change its UUID. Changing the collection name or key creates a different
identity.

With `hardDelete: true`, deletion documents need only their collection key and `_meta.op: d`; no
vector is required. Deleting an object that is already absent succeeds. With `hardDelete: false`,
the deletion document replaces the object like any other document, including normal vector
validation when `vectorField` is configured.

### Backfills and inferred deletes

When a source backfill completes, inferred deletes remove objects published before the backfill
began, or mark them as deleted when `hardDelete` is off. Delta updates skip this step. Because
Weaviate uses delta updates for every binding, an object omitted from a source backfill stays in
Weaviate even if you enable `inferred_deletes` (formerly `truncate_after_backfill`).
To rebuild the destination collection, backfill the materialization binding itself.

### Recovery

Weaviate does not provide multi-object transactions. Writes and deletes can become visible before
an entire Flow transaction finishes, and bindings do not have atomic visibility together. Estuary
acknowledges a checkpoint only after all writes and deletes succeed. After an interruption, replay
replaces the same UUIDs and repeats deletes without creating duplicates. Each task must run as a
single shard.
