# source-sqlserver-ct

## 2026-12-21

### Added
- Backfills that read every row of a table can be set to delete the destination rows they don't capture again.
- FEATURE FLAG SWITCH: Starting 2027-01-09 the feature flag emit_backfill_signals will be on by default for new tasks, while existing tasks created at or before 2027-01-08 will keep their existing behaviour. Backfills that read every row of a table delete the destination rows they don't capture again.

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-12-14

### Changed
- Primary-key discovery reads each key from its index instead of its constraint. This may make discovery much cheaper on databases where SQL Server picks a slow plan for the previous query.

## 2026-11-30

### Added
- Discovery rules can include or exclude tables and map multiple tables
  to a shared collection. Configure them with `discoveryFilters.rules`.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

## 2026-11-19

### Fixed
- Backfill queries now escape `]` in schema and table names, so a table whose name contains `]` can be backfilled.

## 2026-10-30

### Changed
- Captures now report that they have started before waiting out `max_startup_delay`, connecting to the database, or running prerequisite checks.

## 2026-10-28

### Added
- New `max_startup_delay` advanced option makes a capture wait a random time before connecting to the database on startup.

### Changed
- Starting a capture now reads table schemas from the source database once instead of twice.

## 2026-10-21

### Changed
- Backfill progress in the connector status now counts tables which finished
  backfilling since the capture last restarted, and includes an approximate
  time remaining.

## 2026-10-02

### Fixed
- Primary key discovery now reads the `sys` catalog views directly instead of
  `INFORMATION_SCHEMA.KEY_COLUMN_USAGE`. This may reduce database locking in some setups.

## 2026-08-18

### Added
- New `additional_backfill_filter` advanced option on each binding. When set,
  the filter clause is applied to all backfill queries for that table, so rows
  which the filter excludes are never backfilled. Setting or changing the
  filter requires re-backfilling the binding, while clearing it does not.
  Filters cannot be combined with the `Precise` backfill mode.

## 2026-07-30

### Added
- New `rediscovery_interval` advanced option controls how often the connector
  re-runs discovery while a capture is running, to notice schema changes and
  newly added tables. It defaults to 15 minutes.

### Fixed
- Discovery queries are now shaped so that SQL Server reuses a single cached
  query plan across repeated discovery passes, rather than compiling a new plan
  for every chunk of tables every time. On instances hosting many databases the
  previous behavior could exhaust query compile memory and drive the server to
  sustained high CPU, blocking unrelated queries.

### Changed
- Backfill resume keys for `DATETIME2`, `SMALLDATETIME`, `DATETIMEOFFSET` and `DATE`
  primary-key columns are now bound as typed datetime parameters rather than as
  formatted strings. Comparing a datetime column against a string parameter left an
  implicit conversion inside the chunk query's resume predicate, which prevented SQL
  Server from using an index seek on tables whose primary key has more than one
  column. Each chunk instead rescanned every row it had already read, so backfills of
  large tables progressed more and more slowly as they went on.
- Captures no longer run discovery twice when they start up.
- The timing of mid-capture rediscovery is now spread out rather than fixed, so
  captures which started at the same moment no longer query the catalog in
  lockstep every interval. The average rate of rediscovery is unchanged.

## 2026-07-22

### Added
- New "Discovery Filters" configuration section which controls the set of
  tables visible to discovery. Where these filters overlap with existing
  Advanced Options, the settings are combined as a union.

### Changed
- Discovery fetches per-table metadata in chunks, so discovery of databases with
  very large numbers of tables no longer times out or exhausts memory.

## 2026-07-22

### Changed

- Change polling now uses a single batched query to identify tables with new changes prior
  to reading out those changes. This improves efficiency when capturing mostly-idle tables.
