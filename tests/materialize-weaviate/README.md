# Weaviate materialization tests

Build the connector image, then run the repository materialization suite:

```bash
./build-local.sh materialize-weaviate
CONNECTOR=materialize-weaviate VERSION=local ./tests/materialize/run.sh
```

`TestIntegration` starts `materialize-weaviate/docker-compose.yaml` using `setup.sh` and removes its
containers and data volume using `cleanup.sh`. It needs Docker, Go, `flowctl`, and `flow-parser` on
`PATH`. Host port 8089 must be free. All credentials and documents are made up. The suite recreates
its fixture independently of the factory harness.

To run only this connector's tests against its Compose fixture:

```bash
WEAVIATE_INTEGRATION=yes go test -v ./materialize-weaviate/... -timeout 20m
```

Live tests skip with `-short`, or when neither `WEAVIATE_INTEGRATION=yes` nor `VERSION=local` is set.
CI enables the live tests for both runtime-next and runtime v1. Offline unit tests use an isolated
HTTP transport and require no server.

The catalog and fixtures are in `materialize-weaviate/testdata/`. Two previews cover nested objects,
composite keys, supplied vectors, multiple commits, replacement updates, and key-only hard deletes.
A third preview replays updates and missing deletes. Readback pages through each collection with
`limit=2` and includes vectors. Snapshots compare complete properties, UUIDs, and exact row counts.

Snapshots live in `materialize-weaviate/.snapshots/`. Regenerate intentional changes by setting
`UPDATE_SNAPSHOTS=true` with the live test command, and review the full diff. Mismatches also write
`.actual` files for the CI artifact upload.

## Nested schema evolution

The Compose fixture leaves `AUTOSCHEMA_ENABLED=true`. Weaviate 1.40.7 cannot add nested fields
through its REST schema endpoints. Apply checks nested compatibility without changing existing
object properties; Weaviate adds the new nested fields when the first document includes them.
New top-level properties still use the schema API.

`TestIntegration/apply` checks that Apply preserves existing rows, adds a top-level field, and
leaves `details.country` absent until Store. It then checks the complete schema and snapshots
every object after the write, re-Apply, and replay. Incompatible types must fail without changing
rows, and an explicit backfill must recreate only the requested collection.

Offline tests check nested-only Apply and Open without schema writes for objects and object
arrays at multiple depths. Simulated write errors, including rejection with auto-schema disabled,
must fail Store with the server's message. `TestApplyPropertyConflict` retains coverage for
top-level schema conflicts on retry, preservation of schemas and objects, and explicit backfills.
