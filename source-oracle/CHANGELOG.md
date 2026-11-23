# Changelog

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-12-09

### Fixed
- Captures no longer crash with `strings: negative Repeat count` when an integer `NUMBER` key column holds a negative value that uses every digit, such as -12345 in a `NUMBER(5)` column.

## 2026-12-08

### Fixed
- Backfills no longer fail with `ORA-01861` or `ORA-01843` after their first chunk when the backfill key includes a `DATE` or `TIMESTAMP` column.

## 2026-12-03

### Fixed
- The connector reads archived redo logs from every working local archive destination, and keeps reading a redo log from its online file until one of them has a copy.

## 2026-12-02

### Fixed
- Backfills no longer fail with `converting NULL to string is unsupported` when a table without a primary key is empty.

## 2026-11-30

### Added
- Discovery rules can include or exclude tables and map multiple tables
  to a shared collection. Configure them with `discoveryFilters.rules`.

## 2026-11-25

### Changed
- Backfills of tables without a primary key now read 64 MiB of table data at a time instead of 256 MiB.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

## 2026-11-21

### Fixed
- Captures and discovery no longer fail with `converting NULL to int is unsupported` when a schema contains a table that discovery skips, such as a partitioned table. The 2026-11-19 release introduced this error.

### Changed
- Replication closes its database sessions when it stops, instead of leaving them open until the connector exits.

## 2026-11-19

### Fixed
- Backfill queries now quote every column name. This lets the connector backfill a column whose uppercase name isn't a valid unquoted Oracle identifier, such as `_ID`.
- Discovery and backfill queries now pass schema and table names as bound parameters, so a name containing `'` no longer breaks them.

### Changed
- The connector now fails at startup if `watermarksTable` isn't two valid unquoted Oracle identifiers joined by a dot.

## 2026-10-30

### Changed
- Captures now report that they have started before connecting to the database or running prerequisite checks.

## 2026-10-28

### Changed
- Starting a capture now reads table schemas from the source database once instead of twice.

## 2026-10-21

### Changed
- Backfill progress in the connector status now counts tables which finished
  backfilling since the capture last restarted.

## 2026-09-29

### Changed
- An UPDATE which changes a row's primary key (or the capture's custom key
  columns) is now captured as a delete of the old row followed by an insert of
  the new row, instead of a single update at the new key. Destinations no longer
  keep an orphaned row under the old key. This requires the key columns to
  appear in LogMiner's undo SQL, which primary-key or all-column supplemental
  logging provides. When they are missing the change is captured as an update,
  as before.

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

### Changed
- Captures no longer run discovery twice when they start up. Every restart
  previously issued two rounds of catalog queries in quick succession, which was
  most noticeable when many captures sharing a database all restarted at once.
- The timing of mid-capture rediscovery is now spread out rather than fixed, so
  captures which started at the same moment no longer query the catalog in
  lockstep every interval. The average rate of rediscovery is unchanged.
