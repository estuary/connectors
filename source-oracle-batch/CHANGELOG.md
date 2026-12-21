# Changelog

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-12-16

### Added
- Backfills of bindings without a query template override can be set to delete the destination rows they don't capture again.
- FEATURE FLAG SWITCH: Starting 2026-12-18 the feature flag emit_backfill_signals will be on by default for new tasks, while existing tasks created at or before 2026-12-17 will keep their existing behaviour. Backfills of bindings without a query template override delete the destination rows they don't capture again.

### Changed
- An incremental binding without a query template override now compares a `DATE` or `TIMESTAMP` cursor column with a value of the column's own type, so Oracle can use an index on that column.

### Fixed
- An incremental binding no longer stops capturing new rows when only some of the rows it captures have a NULL cursor value.
- An incremental binding no longer skips rows with a NULL cursor value when it restarts partway through a query.
- An incremental binding no longer stops capturing the rest of the table when it restarts partway through a query right after a row with a NULL cursor value.
- An incremental binding with a `DATE` or `TIMESTAMP` cursor column and no query template override no longer fails with `ORA-01861` or `ORA-01843` after the capture restarts.

## 2026-11-24

### Changed
- A publish now fails when a binding's query template override uses cursor values but the binding has no cursor columns.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

### Changed
- Polling schedules no longer accept negative intervals.

## 2026-11-19

### Fixed
- Table discovery now passes `discover_schemas` entries as bound parameters, so a schema name containing `'` can be selected.

## 2026-11-02

### Changed
- Transactions containing sourced schemas are checkpointed immediately instead of after the connector's first poll. This may make task publications more responsive in certain setups.
