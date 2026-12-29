# Changelog

## 2026-12-17

### Added
- Backfills of bindings without a query template override can be set to delete the destination rows they don't capture again.
- FEATURE FLAG SWITCH: Starting 2026-12-18 the feature flag emit_backfill_signals will be on by default for new tasks, while existing tasks created at or before 2026-12-17 will keep their existing behaviour. Backfills of bindings without a query template override delete the destination rows they don't capture again.
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

### Fixed
- An incremental binding no longer skips rows that share a cursor value with the last row it captured before restarting partway through a query.
- An incremental binding no longer stops capturing new rows when only some of the rows it captures have a NULL cursor value.
- An incremental binding no longer skips rows when it restarts partway through a query whose rows include NULL cursor values.

## 2026-12-15

### Added
- Support for capture specs that list each collection once and refer to it from each binding.

## 2026-11-24

### Changed
- A publish now fails when a binding's query template override uses cursor values but the binding has no cursor columns.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

### Changed
- Polling schedules no longer accept negative intervals.

## 2026-11-02

### Changed
- Transactions containing sourced schemas are checkpointed immediately instead of after the connector's first poll. This may make task publications more responsive in certain setups.
