# Changelog

## 2026-12-28

### Fixed
- When the database or a proxy closes the replication connection between
  transactions, as can happen during a failover, the capture now restarts
  cleanly from its last checkpoint instead of failing. A connection that
  closes before the capture has caught up, or partway through a transaction,
  still fails the task.

## 2026-12-18

### Fixed
- The connector can capture tables whose `numeric` key columns hold `NaN`,
  `Infinity`, or `-Infinity`.
- The connector can capture tables whose `timestamp`, `timestamptz`, or
  `date` key columns hold `infinity` or `-infinity`.

## 2026-12-17

### Added
- New optional `aws_rds_endpoint` field in the AWS IAM authentication
  option makes the connector generate its tokens for the given host and
  port instead of `address`.
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

### Fixed
- If PostgreSQL doesn't answer `START_REPLICATION` within two minutes, the
  capture now fails and restarts instead of waiting indefinitely.

## 2026-12-09

### Added
- The `truncate_deeply_nested_json` feature flag replaces any part of a
  `json` or `jsonb` value nested more than 122 levels deep with
  `{"flow_truncated":true}`.

## 2026-12-01

### Fixed
- With AWS IAM authentication, the connector creates a new authentication
  token for each database connection it opens.

## 2026-11-30

### Added
- Discovery rules can include or exclude tables and map multiple tables
  to a shared collection. Configure them with `discoveryFilters.rules`.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

## 2026-11-19

### Fixed
- Backfill queries and table prerequisite checks now escape `"` in schema and table names, so a table whose name contains `"` can be captured.
- Prerequisite checks now pass `user`, `slotName`, and `publicationName` as bound parameters, and `START_REPLICATION` escapes `'` in the publication name, so a `'` in those values no longer breaks those queries.

### Changed
- The connector now rejects a `slotName` or `watermarksTable` that isn't made of valid unquoted identifiers, and a `min_backfill_xid` that isn't an integer. Read-only captures skip the `watermarksTable` check.

## 2026-11-09

### Fixed
- The `verify-ca` and `verify-full` SSL modes now work with Amazon RDS, Aurora, and Google Cloud SQL instances that use the shared CA.
- The `verify-full` SSL mode now works through an SSH tunnel.

## 2026-11-04

### Added
- The `activate_streams_before_catchup` feature flag activates new and
  re-backfilled bindings for replication before the initial catch-up stream,
  so changes since the checkpointed cursor are replicated for them.

## 2026-10-30

### Changed
- Captures now report that they have started before connecting to the database or running prerequisite checks.

## 2026-10-28

### Changed
- Starting a capture now reads table schemas from the source database once instead of twice.

## 2026-10-21

### Added
- The `extended_field_truncation_threshold` feature flag raises the per-field
  truncation threshold from 8 MiB to 32 MiB for text, bytea, and JSON values.
  Enable it in `advanced.feature_flags` for captures with a single large column
  per row. Documents remain subject to the platform's 64 MiB message limit.

### Changed
- Backfill progress in the connector status now counts tables which finished
  backfilling since the capture last restarted, and includes an approximate
  time remaining.

## 2026-10-12

### Fixed
- An unreachable database or an incorrect password is now reported as that,
  instead of as a list of failed prerequisite checks.

## 2026-09-14

### Fixed
- Stream Abort replication messages are now logged and ignored instead of
  failing the capture. PostgreSQL 18 can send one for a subtransaction of a
  large, rolled back transaction even though the connector never enables
  streaming of in-progress transactions.

## 2026-08-18

### Added
- New `additional_backfill_filter` advanced option on each binding. When set,
  the filter clause is applied to all backfill queries for that table, so rows
  which the filter excludes are never backfilled. Setting or changing the
  filter requires re-backfilling the binding, while clearing it does not.
  Filters cannot be combined with the `Precise` backfill mode. The filter
  combines with the `min_backfill_xid` setting when both are in use.

## 2026-07-30

### Added
- New `rediscovery_interval` advanced option controls how often the connector
  re-runs discovery while a capture is running, to notice schema changes and
  newly added tables. It defaults to 15 minutes.

### Changed
- Captures no longer run discovery twice when they start up.
- The timing of mid-capture rediscovery is now spread out rather than fixed, so
  captures which started at the same moment no longer query the catalog in
  lockstep every interval. The average rate of rediscovery is unchanged.

## 2026-07-21

### Added
- New "Discovery Filters" configuration section which controls the set of
  tables visible to discovery. Where these filters overlap with existing
  Advanced Options, the settings are combined as a union.

### Changed
- Discovery fetches per-table metadata in chunks, so discovery of databases with
  very large numbers of tables no longer times out or exhausts memory.

## 2026-07-20

### Fixed
- Replication slot creation and deletion now use replication protocol commands
  instead of SQL functions. This avoids holding a transaction snapshot while
  slot creation blocks waiting for a consistent point.

## 2026-07-16

### Changed
- Replication slot creation is exempted from `statement_timeout`, slot creation
  blocks indefinitely rather than timing out in the presence of long-running
  transactions.

## 2026-07-14

### Changed
- Queries now use a default `statement_timeout` of 2 minutes when the
  `statement_timeout` advanced option is left blank. Set to `0` for the
  previous behavior of disabling timeouts.
