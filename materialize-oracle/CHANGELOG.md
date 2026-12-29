# materialize-oracle

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

## 2026-12-11

### Added
- Support for Oracle Database 19c and 21c.

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-11-26

### Added
- New connector that materializes collections into Oracle Database 23ai and
  later.
