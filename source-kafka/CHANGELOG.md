# Changelog

## 2026-12-14

### Fixed
- JSON messages nested 128 or more levels deep are captured with any object or array below the 125th level replaced by `{"flow_truncated": true}`, instead of failing the capture on every restart.

## 2026-12-01

### Fixed
- Captures fail with an error if the connector can't connect to Kafka within 60 seconds of starting, such as when Kafka rejects the credentials.

## 2026-11-23

### Fixed
- Keys shorter than 5 bytes that start with a 0 byte are captured as base64 under `_key` instead of crashing the connector. So are empty keys.
- Protobuf messages with an invalid message index count fail with an error instead of crashing the connector.

## 2026-11-03

### Fixed
- The connector keeps reading while the Kafka client reconnects to a disconnected broker instead of exiting. This may reduce task failures on clusters whose brokers sometimes close connections.

## 2026-11-02

### Changed
- Sharded captures now spread each topic's partitions evenly across shards.

### Fixed
- Captures now pick up partitions added to a topic within minutes instead of after their next restart.
