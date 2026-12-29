# materialize-openlineage

## 2026-12-14

### Changed
- The Snowflake setup form now uses key-pair authentication automatically.
- The form now shows examples of catalog prefixes and explains the read-only access the API key needs.

## 2026-12-01

### Added
- Initial release of the OpenLineage materialization connector. It publishes
  the lineage of the Estuary catalog prefixes in its endpoint config to
  Snowflake external lineage, and removes lineage again when the catalog no
  longer describes it. A task takes no bindings and keeps no connector state:
  it reads what it has published back from Snowflake. It doesn't accrue task
  hours.
