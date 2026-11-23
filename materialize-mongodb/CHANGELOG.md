# materialize-mongodb

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-12-11

### Changed
- When hard deletes are disabled, documents a completed backfill did not
  re-send are now marked deleted with `_meta/op` set to `d` instead of being
  removed.

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-25

### Changed
- Starting a task no longer lists the database's collections.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## 2026-10-07

### Added
- When a collection is backfilled, documents the backfill did not re-send are
  deleted from standard-updates collections once it completes, so documents
  removed from the source no longer linger in the destination. Delta-updates
  collections keep every document. Each stored document now carries its
  publication time in a `_flow_published_at` field. Documents stored before
  this version have no such field, and the first completed backfill deletes
  them along with the others the backfill did not re-send.
  Disable it with the `no_truncate_after_backfill` feature flag.

## 2026-09-25

### Fixed

- Connection errors no longer include the password when one was entered as part
  of the address. The address is shown with the password masked, and address
  parsing errors no longer repeat the address.

## v1, 2023-03-01
- Beginning of changelog.
