# materialize-kafka

## 2026-12-17

### Added
- New `avro_record_name` binding configuration field sets the full name of
  the binding's Avro records, such as `com.acme.orders.Order`, so consumers
  that use generated classes can read them. The key record is then named
  `com.acme.orders.OrderKey`. Changing it on a live binding leaves the topic
  with messages under both the old and new names.
- Materializations created on or after 2027-01-01 name a binding's Avro records
  after its collection when `avro_record_name` is empty, such as
  `dev.estuary.acmeco.prod.orders` for `acmeCo/prod/orders`. Older
  materializations keep the name `root`, and any binding can set
  `avro_record_name` to `root` to keep it too.
- New `subject_name_strategy` setting, on the schema registry or a binding.
  `TopicNameStrategy` registers schemas under `<topic>-key` and
  `<topic>-value`, and builds each new version from the subject's latest so
  that it passes `BACKWARD` compatibility. The default, `Unique`, keeps
  registering each schema under its own subject.
- Materializations created on or after 2027-01-01 fail to publish when a
  binding's collection key changes.
### Changed
- Messages larger than 1 MB are no longer rejected unless they exceed the
  topic's own `max.message.bytes` limit.

## 2026-12-15

### Fixed
- A materialization no longer fails on every start when it selects a
  user-defined projection of an object, an array, or a field of several types.

## 2026-12-03

### Added
- Materializations can run with the `indirect-specs` shard flag. Flow then
  sends each collection once, even when several bindings read from it.

## 2026-11-13

### Changed
- Task logs no longer report an error each time a Kafka broker closes a
  connection that the connector then reopens on its own.

### Fixed
- A materialization could stop committing indefinitely, with no error, until
  its shard restarted. The connector could miss the notification that the
  last message of a transaction had been delivered.
- A materialization could also stop indefinitely while it waited for room in
  the Kafka client's send queue. That wait is now bounded and retried.

## 2026-09-22

### Added
- New `avro_logical_types` endpoint configuration field, enabled by default
  for new materializations. When enabled, registered Avro schemas carry their
  Avro logical types: `flow_published_at`, and any other selected field with
  `format: date-time`, is registered as a `long` with `logicalType:
  timestamp-micros` instead of a plain `string`, so consumers can read it as a
  timestamp. Materializations created before this field existed do not have
  it set and keep their current schemas, so consumers reading those topics are
  unaffected. Enabling it on an existing materialization changes the type of
  those fields in its topics.
