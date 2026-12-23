# Changelog

## 2026-12-23

### Fixed
- Documents that change while a capture starts are no longer sometimes captured only as they were before the change.
- A capture that stops on an error no longer sometimes crashes before reporting it.

## 2026-12-17

### Added
- New `skipHostKeyVerification` network tunnel option connects without verifying the SSH server's host key.

### Changed
- Network tunnels now require `knownHosts` unless `skipHostKeyVerification` is set.

### Fixed
- Captures of busy databases no longer sometimes restart without pre-images.

## 2026-11-23

### Added
- New `knownHosts` network tunnel option makes the connector verify the SSH server's host key.

### Changed
- Polling schedules no longer accept negative intervals.

## 2026-09-25

### Fixed

- Connection errors no longer include the password when one was entered as part
  of the address. The address is shown with the password masked, and address
  parsing errors no longer repeat the address.

## 2026-08-26

### Fixed

- Captures of databases with pre-images enabled no longer fail permanently with
  `received fragment N without first fragment`. MongoDB delivers change events
  larger than 16MB as a series of fragments, and the connector could checkpoint
  a resume token pointing partway through one of them. Restarting from that
  position delivers only the remaining fragments, which cannot be reassembled
  into the original event, so every subsequent restart failed the same way.
  Resume tokens are now only checkpointed at a position between whole events.

## 2026-08-17

### Fixed

- Servers that report a recent version but reject the
  `$changeStreamSplitLargeEvent` pipeline stage, such as Amazon DocumentDB 8, no
  longer fail the capture at startup. They are now captured without pre-images,
  matching the existing behavior for MongoDB Atlas deployments that reject the
  stage.

## 2026-08-12

### Added

- New `skipBackfills` advanced option: a comma-separated list of collections,
  whose backfill is skipped so that only their change events are captured.

## 2026-08-05

### Fixed

- Captures now report an `unsupported collection type` error at startup when a
  captured database contains a collection of a type the connector does not
  recognize, instead of silently treating it as a standard collection.
