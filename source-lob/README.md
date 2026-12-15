# Lob

Captures Lob mail pieces with a rolling creation-time lookback, and addresses, templates, campaigns, buckslips, cards, uploads, and billing groups as snapshots.

See [connector documentation](../docs/reference/Connectors/capture-connectors/lob.md) for streams, configuration, and replication limits.

## How it works

1. `resources.py` `all_resources` probes every resource in `models.py` order and drops the ones the account can't use.
2. Each mail stream opens with `_open_mail`: `api.py` `backfill_mail` reads from `start_date` up to a fixed cutoff, checkpointing creation timestamps.
3. `fetch_mail` polls each interval, re-reading mail created from `lookback_days` before the previous poll's upper bound. It stays shut until that binding's backfill has committed.
4. Other resources open with `_open_snapshot` and are re-read whole each interval by `snapshot_resources`.
5. `LobHTTPMixin` handles 429 waits and refuses redirects; `LobClient.pages` follows `next_url` only on the configured origin and base path.

## Development

This connector uses the root uv workspace and `estuary-cdk/common.Dockerfile`, like `source-pylon` and `source-hibob`.

From the repository root:

```shell
uv sync --locked --package source-lob --all-extras --group dev --group lint
uv run --no-sync pytest source-lob
uvx ruff@0.16.9 check source-lob
./build-local.sh source-lob
```

The tests use synthetic credentials and responses without a server, Docker, or network access. Protocol snapshots live in `tests/snapshots/`, following `source-pylon/tests/test_snapshots.py`. Capture tests run the CDK tasks and resume from their emitted checkpoints. Python captures use pytest snapshots instead of the Go `tests/run.sh` fixture layout.

## API compatibility

Mail lists use JSON-encoded `date_created` and `sort_by` filters and follow continuation URLs. Uploads use a plain GET without query parameters and return a bare array. Discovery omits account-unavailable resources on HTTP 403, 404, or 422 with an `error.code` ending in `_not_allowed`. The test account denied access to billing groups, so live billing groups pagination remains unverified.
