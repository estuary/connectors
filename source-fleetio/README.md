# Fleetio

Captures eight resources incrementally and takes full snapshots of vehicles, contacts, and parts.

See the [connector documentation](../docs/reference/Connectors/capture-connectors/fleetio.md) for supported resources, configuration, and limitations.

## How it works

- `models.py` defines the config, the stream models, and the `updated_at` filters.
- `resources.py` checks permissions and configures the bindings. Discovery skips endpoints that return 403.
- `api.py` paces requests and reads up to 100 records per page.
- `backfill_resources` reads `[start_date, cutoff)` and saves Fleetio's next page cursor after each page.
- `fetch_resources` reads `(cursor, upper]` windows of up to 30 days. It advances the cursor only after reading the entire window.
- `__init__.py` defines the CDK entry points and handles `Retry-After` on HTTP 429.

## Tests

```shell
uv sync --locked --package source-fleetio --all-extras --group dev --group lint
uv run --no-sync pytest source-fleetio
uvx ruff@0.16.9 check source-fleetio
```

Unit tests use fake credentials and an in-memory transport. The restart test reopens a capture from the first page checkpoint and checks the combined output against the repository snapshot.

The repository end-to-end test uses a standalone, deterministic Fleetio mock and needs no Fleetio account:

```shell
./build-local.sh source-fleetio
CONNECTOR=source-fleetio VERSION=local ./tests/run.sh
```

Setup starts the `db` service in `docker-compose.yaml` on the `flow-test` network. The mock allows accidents, fuel entries, vehicles, contacts, and parts. It returns 403 for the other six resources.
The shared test runner captures 101 accidents across two pages. The last two records share an update timestamp across the page boundary.
The runner compares every field and CDK metadata against `tests/source-fleetio/snapshot.jsonl`. An older accident falls before `start_date`.

The mock's cursor format, ordering of tied records, and response metadata are fixture choices.
