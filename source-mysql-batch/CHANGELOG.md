# source-mysql-batch

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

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

## 2026-10-19

### Added
- Bindings without a query template override now signal when a backfill re-reads their whole table or view. This allows materializations to remove rows that have been deleted from the source. Signals are on by default for new captures created on or after 2026-10-21, and existing captures can turn them on with the `emit_backfill_signals` feature flag.

### Fixed
- An incremental binding no longer stops capturing the rest of the table when it restarts during its initial backfill right after a long run of rows whose cursor is NULL.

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
  configured hostname. When unset the connector keeps its previous behaviour
  of attempting TLS without verification and falling back to an unencrypted
  connection.

## v1, 2023-09-28
- Beginning of changelog.
