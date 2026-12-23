# materialize-sqlserver

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now numeric.

### Fixed
- A `varchar` or `nvarchar` column shorter than `MAX` is now widened when its field starts to allow multiple types.
- An existing string or JSON column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-12-03

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

### Changed
- When using soft deletes, inferred deletes now set `_meta/op` to `d` on the
  rows published before a completed backfill instead of deleting them.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

### Fixed
- Tables with an apostrophe in their name or schema can now be created.
- With Exclude Flow Document enabled, binary fields with an apostrophe in
  their name now load correctly.

## 2026-11-13

### Fixed
- The materialization now reconnects when the database closes an idle
  connection, instead of failing with "driver: bad connection". This mostly
  affected low-volume tasks on Azure SQL.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## 2026-11-02

### Fixed
- With Exclude Flow Document enabled, documents now load correctly when a
  top-level field contains a dot or has a custom projection name.

## 2026-10-22

### Added
- The connector status on the task page now shows what the materialization is
  doing, such as loading, staging or committing data, or waiting for its next
  scheduled sync.

### Changed
- The warning about rows a backfill did not delete now names every affected
  table instead of only the latest one.

## 2026-10-12

### Fixed
- A connection or login failure is now reported as that, instead of as a
  collation check error. This also applies when the materialization is saved,
  so messages such as "host cannot be found" are shown again.

## 2026-10-01

### Added
- When a collection is backfilled, rows the backfill did not re-send are deleted
  from standard-updates tables once it completes, so documents removed from the
  source no longer linger in the destination. Delta-updates tables keep every
  row. A table that excludes the `flow_published_at` field is left unchanged,
  and a warning on the task page explains why.
  Disable it with the `no_truncate_after_backfill` feature flag. It is also
  disabled while `retain_existing_data_on_backfill` is enabled.

## v1, 2023-09-01
- Beginning of changelog.
