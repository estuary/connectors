# materialize-elasticsearch

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-25

### Changed
- Starting a task no longer fetches the metadata of every index.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-11-17

### Added
- A completed backfill now deletes an index's documents published before the backfill began.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## 2026-10-22

### Fixed
- Retried requests, such as Loads retried after Elasticsearch pushes back with a 429, sent an empty body and failed the task.

## v3, 2023-08-21
- Create index mappings based on field selection.
- Move "number of replicas" configuration for new indices to an advanced, optional, endpoint-level configuration.
- Make "number of shards" resource configuration optional.

## v2, 2023-04-24
- Use dynamic runtime mappings.
- Allow authentication using API keys.

## v1, 2022-07-27
- Beginning of changelog.
