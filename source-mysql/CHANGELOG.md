# source-mysql

## 2026-12-28

### Fixed
- When a capture starts, the connector retries a failed connection for about
  two minutes if the failure looks temporary, such as a reset connection, a
  timeout or the server refusing new connections with "Too many connections".
  Access denied, an unknown database or a missing privilege still fails
  straight away. Validation and discovery don't retry.

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-12-12

### Fixed
- Backfills now capture an empty `BLOB`, `TINYBLOB`, `MEDIUMBLOB` or `LONGBLOB` value as `""`. Before, some of them came out as `null`. Backfill the affected bindings to correct documents that were captured before this fix.

## 2026-12-09

### Fixed
- Captures no longer fail with `failed to encode column of type "set" as backfill key` on tables whose key includes a `SET` column with 53 or fewer members.

## 2026-11-30

### Added
- Discovery rules can include or exclude tables and map multiple tables
  to a shared collection. Configure them with `discoveryFilters.rules`.

### Fixed
- Captures no longer fail with `replication became idle` when an XA transaction is the last thing written to the binlog.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

## 2026-11-19

### Fixed
- Backfill queries and table prerequisite checks now escape backticks in schema and table names, so a table whose name contains a backtick can be captured.
- The prerequisite check for `DATETIME` columns now passes schema and table names as bound parameters, so it works for a table whose name contains `'`. That check only runs when the database time zone is unknown.

## 2026-10-30

### Changed
- Captures now report that they have started before connecting to the database or running prerequisite checks.

## 2026-10-28

### Changed
- Starting a capture now reads table schemas from the source database once instead of twice.

### Fixed
- A replication connection drop in the middle of a transaction no longer leaves the capture in a state where every restart fails.

## 2026-10-21

### Changed
- Backfill progress in the connector status now counts tables which finished
  backfilling since the capture last restarted, and includes an approximate
  time remaining.

## 2026-09-29

### Changed
- An unset `sslmode` now defaults to `required` rather than `preferred`, so a
  connection must be encrypted and never falls back to plaintext. Capture tasks
  that were relying on the previous `preferred` default before this change have
  been updated to set `sslmode: preferred` explicitly, preserving their behavior.
  A new capture against a server without TLS must set `sslmode` explicitly.
- With `ssl_server_ca` empty, `verify_identity` trusts the CAs of Amazon RDS
  (commercial and GovCloud regions) and Google Cloud SQL's shared CA, in
  addition to public certificate authorities.
- A certificate verification failure now explains whether the certificate's
  issuer, host name, or validity was rejected, and which setting fixes it.

## 2026-09-17

### Added
- New `sslmode` advanced option (`disabled`, `preferred`, `required`,
  `verify_ca`, `verify_identity`) with accompanying `ssl_server_ca`,
  `ssl_client_cert`, and `ssl_client_key` options, so that the server's TLS
  certificate can be verified against a CA and, with `verify_identity`, the
  configured hostname. Verification applies to both query and binlog
  replication connections and works through SSH network tunnels.

## 2026-09-04

### Added
- MariaDB system-versioned tables can be discovered and captured, including
  historical row versions, when the `system_versioned_tables` feature flag
  is set.

## 2026-09-03

### Added
- The `credentials` configuration union now also supports Google Cloud IAM
  authentication, for Cloud SQL for MySQL instances with the
  `cloudsql_iam_authentication` flag enabled. The access token obtained through
  the workload identity pool is presented as the database password.

## 2026-09-01

### Added
- The `credentials` configuration union now also supports AWS IAM
  authentication, for Amazon RDS and Aurora instances with IAM database
  authentication enabled. A fresh RDS auth token is minted from the assumed
  role's session credentials for each connection attempt.

## 2026-08-28

### Added
- New `credentials` configuration union supporting username/password and Azure
  IAM authentication, the latter using an Entra access token obtained through
  an Azure App Registration. Existing configs with the legacy top-level
  `password` field keep working and are folded into the new shape
  automatically.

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
- Captures no longer run discovery twice when they start up.
- The timing of mid-capture rediscovery is now spread out rather than fixed, so
  captures which started at the same moment no longer query the catalog in
  lockstep every interval. The average rate of rediscovery is unchanged.

