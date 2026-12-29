use crate::{
    configuration::{EndpointConfig, FlowConsumerContext, Resource, SchemaRegistryConfig},
    document::MergeSerializer,
    schema_registry::{RegisteredSchema, SchemaRegistryClient},
    write_captured, KAFKA_METADATA_TIMEOUT,
};
use anyhow::{anyhow, Context, Result};
use apache_avro::{types::Value as AvroValue, Schema as AvroSchema};
use base64::engine::general_purpose::STANDARD as base64;
use base64::Engine;
use bigdecimal::BigDecimal;
use hex::decode;
use highway::{HighwayHash, HighwayHasher, Key};
use lazy_static::lazy_static;
use proto_flow::{
    capture::request::Open,
    flow::{capture_spec::Binding, RangeSpec},
};
use prost_reflect::DynamicMessage;
use rdkafka::{
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode},
    message::Headers,
    metadata::MetadataPartition,
    Message, Offset, Timestamp, TopicPartitionList,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map};
use std::collections::{hash_map::Entry, HashMap};
use std::io::{BufWriter, Stdout, Write};
use time::{format_description, OffsetDateTime};

#[derive(Debug, Deserialize, Serialize, Default)]
struct CaptureState {
    #[serde(rename = "bindingStateV1")]
    resources: HashMap<String, ResourceState>,
}

impl CaptureState {
    /// The checkpoint `write_checkpoint` writes, as a struct. Used by the tests
    /// as the oracle for the raw bytes.
    #[cfg(test)]
    fn state_slice(state_key: &str, partition: i32, offset: i64) -> Self {
        let mut partitions = HashMap::new();
        partitions.insert(partition, offset);
        let mut resources = HashMap::new();
        resources.insert(state_key.to_string(), ResourceState { partitions });
        Self { resources }
    }
}

#[derive(Debug, Deserialize, Serialize, Default)]
struct ResourceState {
    partitions: HashMap<i32, i64>,
}

struct BindingInfo {
    binding_index: u32,
    state_key: String,
    // The topic's partition count when `setup_consumer` assigned partitions.
    // Partitions added to the topic later aren't assigned until the connector
    // restarts.
    partition_count: usize,
}

#[derive(Serialize, Deserialize, Default)]
struct Meta {
    topic: String,
    partition: i32,
    offset: i64,
    op: String,
    headers: Option<serde_json::Map<String, serde_json::Value>>,
    timestamp: Option<MetaTimestamp>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum MetaTimestamp {
    CreationTime(String),
    LogAppendTime(String),
}

/// The result of parsing a message payload or key. Protobuf payloads are kept
/// as a `DynamicMessage` so they can be streamed straight to output without an
/// intermediate `serde_json::Value` DOM; everything else is parsed to a `Value`.
enum Parsed {
    Message(DynamicMessage),
    Value(serde_json::Value),
}

// With no timeout, `poll` returns only for a message or an error. So the
// loop can't run between messages while every assigned partition is idle.
// rdkafka already wakes up once a second while it waits, so a one-second
// timeout adds no wake-ups.
const POLL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

// How often the poll loop checks the bound topics for partitions added since
// startup. Each check is one metadata request for every topic in the cluster,
// and it blocks the polling thread, so it's kept infrequent.
const PARTITION_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10 * 60);
// Bounds how long an unresponsive broker can hold up a partition check.
const PARTITION_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub async fn do_pull(req: Open, mut stdout: BufWriter<Stdout>) -> Result<()> {
    let spec = req.capture.expect("open must contain a capture spec");

    let state = if req.state_json == "{}" {
        CaptureState::default()
    } else {
        serde_json::from_slice(&req.state_json)?
    };

    let config: EndpointConfig = serde_json::from_slice(&spec.config_json)?;
    let mut consumer = config.to_consumer().await?;
    let schema_client = match config.schema_registry {
        SchemaRegistryConfig::ConfluentSchemaRegistry {
            endpoint,
            username,
            password,
        } => Some(SchemaRegistryClient::new(endpoint, username, password)),
        SchemaRegistryConfig::NoSchemaRegistry { .. } => None,
    };
    let mut schema_cache: HashMap<u32, RegisteredSchema> = HashMap::new();

    let topics_to_bindings =
        setup_consumer(&mut consumer, state, &spec.bindings, &req.range).await?;
    let mut next_partition_check = std::time::Instant::now() + PARTITION_CHECK_INTERVAL;

    loop {
        if std::time::Instant::now() >= next_partition_check {
            next_partition_check = std::time::Instant::now() + PARTITION_CHECK_INTERVAL;

            match consumer.fetch_metadata(None, PARTITION_CHECK_TIMEOUT) {
                Ok(metadata) => {
                    for topic in metadata.topics() {
                        let Some(binding) = topics_to_bindings.get(topic.name()) else {
                            continue;
                        };
                        let partitions = topic.partitions().len();
                        if partitions > binding.partition_count {
                            // A clean exit makes the runtime start a new
                            // session, and `setup_consumer` then assigns the
                            // added partitions. Every shard restarts, which
                            // leaves `setup_consumer` as the only place that
                            // decides ownership. Checking here before the next
                            // poll means the previous message's checkpoint has
                            // already been written.
                            tracing::info!(
                                eventType = "connectorStatus",
                                topic = topic.name(),
                                partitions_at_startup = binding.partition_count,
                                partitions,
                                "Restarting to capture new partitions of topic {}",
                                topic.name(),
                            );
                            return Ok(());
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "couldn't fetch metadata to check for added partitions");
                }
            }
        }

        let Some(result) = consumer.poll(POLL_TIMEOUT) else {
            continue;
        };
        let msg = match result {
            Ok(msg) => msg,
            // The Kafka client reconnects on its own after a broker connection
            // drops, so the connector keeps polling. We can't assume other
            // non-fatal errors are safe to skip because some of them stop the
            // client from fetching a partition.
            Err(KafkaError::MessageConsumption(RDKafkaErrorCode::BrokerTransportFailure)) => {
                continue;
            }
            Err(err) => return Err(err).context("receiving next message"),
        };

        let mut op = "u";
        let payload = match msg.payload() {
            Some(bytes) => parse_datum(bytes, false, &mut schema_cache, schema_client.as_ref())
                .await
                .with_context(|| {
                    // The first 64 bytes are enough to inspect the schema
                    // registry framing (magic byte, schema ID, and protobuf
                    // message indexes) of an unparseable message.
                    format!(
                        "parsing message payload for topic {} (partition {}, offset {}, payload length {}, first bytes {})",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        bytes.len(),
                        hex::encode(&bytes[..bytes.len().min(64)]),
                    )
                })?,
            None => {
                // We interpret an absent message payload as a deletion
                // tombstone. The captured document will otherwise be empty
                // except for the _meta field and the message key (if present).
                op = "d";
                Parsed::Value(json!({}))
            }
        };

        let mut meta = Meta {
            topic: msg.topic().to_string(),
            partition: msg.partition(),
            offset: msg.offset(),
            op: op.to_string(),
            ..Default::default()
        };

        if let Some(headers) = msg.headers() {
            meta.headers = Some(
                headers
                    .iter()
                    .map(|h| {
                        let value = match h.value {
                            Some(v) => match std::str::from_utf8(v) {
                                // Prefer capturing header byte values as UTF-8
                                // strings if possible, otherwise base64 encode
                                // them.
                                Ok(v) => json!(v),
                                Err(_) => json!(base64.encode(v)),
                            },
                            None => json!(null),
                        };
                        (h.key.to_string(), value)
                    })
                    .collect(),
            )
        }

        meta.timestamp = match msg.timestamp() {
            Timestamp::NotAvailable => None,
            Timestamp::CreateTime(ts) => {
                Some(MetaTimestamp::CreationTime(unix_millis_to_rfc3339(ts)?))
            }
            Timestamp::LogAppendTime(ts) => {
                Some(MetaTimestamp::LogAppendTime(unix_millis_to_rfc3339(ts)?))
            }
        };

        // Parse the message key into a map so its fields can be merged
        // over the payload.
        let key_fields: Option<Map<String, serde_json::Value>> = match msg.key() {
            Some(key_bytes) => {
                let parsed = parse_datum(key_bytes, true, &mut schema_cache, schema_client.as_ref())
                    .await
                    .with_context(|| format!("parsing message key for topic {}", msg.topic()))?;
                match parsed {
                    Parsed::Value(serde_json::Value::Object(map)) => Some(map),
                    Parsed::Value(other) => anyhow::bail!(
                        "message key for topic {} did not parse to a JSON object: {}",
                        msg.topic(),
                        other
                    ),
                    Parsed::Message(_) => unreachable!("keys are parsed with is_key = true"),
                }
            }
            None => None,
        };

        // Build the captured document's JSON bytes. Protobuf payloads are
        // streamed straight into the buffer with the key and _meta merged in.
        // Other payloads are already a Value.
        let doc_bytes: Vec<u8> = match payload {
            Parsed::Message(message) => {
                let mut buf = Vec::new();
                {
                    let mut ser = serde_json::Serializer::new(&mut buf);
                    message
                        .serialize_with_options(
                            MergeSerializer::new(&mut ser, key_fields.as_ref(), &meta),
                            &prost_reflect::SerializeOptions::new().use_proto_field_name(true),
                        )
                        .context("serializing protobuf message")?;
                }
                buf
            }
            Parsed::Value(mut doc) => {
                let captured = doc
                    .as_object_mut()
                    .context("captured document must be a JSON object")?;
                captured.insert("_meta".to_string(), serde_json::to_value(&meta)?);
                if let Some(mut key_fields) = key_fields {
                    // Add key/val pairs from the "key" to root of the captured
                    // document, which will clobber any collisions with keys from
                    // the parsed payload.
                    captured.append(&mut key_fields);
                }
                serde_json::to_vec(&doc)?
            }
        };

        let binding_info = topics_to_bindings
            .get(msg.topic())
            .with_context(|| format!("got a message for unknown topic {}", msg.topic()))?;

        write_captured(binding_info.binding_index, &doc_bytes, &mut stdout)?;
        write_checkpoint(
            &binding_info.state_key,
            msg.partition(),
            msg.offset(),
            &mut stdout,
        )?;
    }
}

/// Write the merge-patch `Checkpoint` response that records `offset` for one
/// partition, as raw bytes. Byte-identical to serializing a `CaptureState`
/// slice through `Response`, which built two maps and serialized the state
/// twice per message. Flushes, pushing the buffered documents to the runtime.
pub fn write_checkpoint<W: Write>(
    state_key: &str,
    partition: i32,
    offset: i64,
    out: &mut W,
) -> Result<()> {
    use serde_json::ser::{CompactFormatter, Formatter};

    out.write_all(b"{\"checkpoint\":{\"state\":{\"updated\":{\"bindingStateV1\":{")?;
    serde_json::to_writer(&mut *out, state_key).context("writing checkpoint state key")?;
    // Map keys are strings in JSON, so the partition number is quoted.
    out.write_all(b":{\"partitions\":{\"")?;
    CompactFormatter.write_i32(out, partition)?;
    out.write_all(b"\":")?;
    CompactFormatter.write_i64(out, offset)?;
    out.write_all(b"}}}},\"mergePatch\":true}}}\n")
        .context("writing checkpoint response")?;
    out.flush().context("flushing output")
}

fn unix_millis_to_rfc3339(millis: i64) -> Result<String> {
    let time = OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(millis);
    Ok(time.format(&format_description::well_known::Rfc3339)?)
}

async fn setup_consumer(
    consumer: &mut BaseConsumer<FlowConsumerContext>,
    state: CaptureState,
    bindings: &[Binding],
    range: &Option<RangeSpec>,
) -> Result<HashMap<String, BindingInfo>> {
    let meta = consumer
        .fetch_metadata(None, KAFKA_METADATA_TIMEOUT)
        .context("Could not connect to bootstrap server with the provided configuration. This may be due to an incorrect configuration for authentication or bootstrap servers. Double check your configuration and try again.")?;

    let extant_partitions: HashMap<String, &[MetadataPartition]> = meta
        .topics()
        .iter()
        .map(|t| (t.name().to_string(), t.partitions()))
        .collect();

    let mut topics_to_bindings: HashMap<String, BindingInfo> = HashMap::new();
    let mut topic_partition_list = TopicPartitionList::new();

    for (idx, binding) in bindings.iter().enumerate() {
        let res: Resource = serde_json::from_slice(&binding.resource_config_json)?;

        let state_key = &binding.state_key;
        let topic = &res.topic;

        let default_state = ResourceState::default();
        let resource_state = state.resources.get(state_key).unwrap_or(&default_state);

        let partition_info = extant_partitions
            .get(topic)
            .ok_or(anyhow!("configured topic {} does not exist", topic))?;

        for partition in partition_info.iter() {
            let partition = partition.id();
            if !responsible_for_partition(range, &res.topic, partition) {
                continue;
            }

            let offset = match resource_state.partitions.get(&partition) {
                Some(o) => Offset::Offset(*o + 1), // Don't read the same offset again.
                None => Offset::Beginning,
            };
            topic_partition_list.add_partition_offset(topic, partition, offset)?;
        }

        topics_to_bindings.insert(
            topic.to_string(),
            BindingInfo {
                binding_index: idx as u32,
                state_key: state_key.to_string(),
                partition_count: partition_info.len(),
            },
        );
    }

    consumer
        .assign(&topic_partition_list)
        .context("could not assign consumer to topic_partition_list")?;

    Ok(topics_to_bindings)
}

lazy_static! {
    // HIGHWAY_HASH_KEY is a fixed 32 bytes (as required by HighwayHash) read from /dev/random.
    // DO NOT MODIFY this value, as it is required to have consistent hash results.
    // This value is copied from the Go connector source-boilerplate.
    static ref HIGHWAY_HASH_KEY: Vec<u8> = {
        decode("332757d16f0fb1cf2d4f676f85e34c6a8b85aa58f42bb081449d8eb2e4ed529f")
            .expect("invalid hex string for HIGHWAY_HASH_KEY")
    };
}

fn bytes_to_key(key: &[u8]) -> Key {
    assert!(key.len() == 32, "The key must be exactly 32 bytes long.");

    Key([
        u64::from_le_bytes(key[0..8].try_into().unwrap()),
        u64::from_le_bytes(key[8..16].try_into().unwrap()),
        u64::from_le_bytes(key[16..24].try_into().unwrap()),
        u64::from_le_bytes(key[24..32].try_into().unwrap()),
    ])
}

fn responsible_for_partition(range: &Option<RangeSpec>, topic: &str, partition: i32) -> bool {
    let range = match range {
        None => return true,
        Some(r) => r,
    };

    let hash = partition_key(topic, partition);

    hash >= range.key_begin && hash <= range.key_end
}

// Reversing the partition number's bits gives both halves of every midpoint
// split the same number of a topic's partitions, give or take one. The topic's
// hash keeps different topics from favoring the same shards. A partition's key
// depends only on its topic and number, so adding partitions never moves
// existing ones.
fn partition_key(topic: &str, partition: i32) -> u32 {
    let mut hasher = HighwayHasher::new(bytes_to_key(&HIGHWAY_HASH_KEY));
    hasher.append(topic.as_bytes());
    let topic_hash = (hasher.finalize64() >> 32) as u32;
    topic_hash ^ (partition as u32).reverse_bits()
}

/// Levels of a JSON payload that `parse_json` keeps. Flow's runtime empties any
/// object or array nested more than 126 levels deep in a captured document, and
/// a payload is the document root, so a placeholder at level 126 is the deepest
/// one that survives.
const MAX_JSON_DEPTH: usize = 125;

/// Parses a JSON payload, cutting anything nested past `MAX_JSON_DEPTH` if
/// serde_json's recursion limit rejects it. A single such message would
/// otherwise fail the capture on every restart, since restarts resume at that
/// same offset.
fn parse_json(bytes: &[u8]) -> serde_json::Result<serde_json::Value> {
    match serde_json::from_slice(bytes) {
        Ok(value) => Ok(value),
        // serde_json has no public error variant for this, only its message.
        Err(err) if err.to_string().starts_with("recursion limit exceeded") => {
            match truncate_deeply_nested_json(bytes, MAX_JSON_DEPTH) {
                // Report the original error if the cut text still isn't valid
                // JSON, so malformed payloads fail the same way they always have.
                Some(truncated) => serde_json::from_slice(&truncated).map_err(|_| err),
                None => Err(err),
            }
        }
        Err(err) => Err(err),
    }
}

/// Replaces each object or array nested deeper than `max_depth` levels with
/// `{"flow_truncated":true}`, or returns None if nothing is that deep. This
/// works on the raw bytes because parsing such a value at all is what fails.
/// Brackets inside strings are skipped, and no byte of a multi-byte UTF-8
/// character can be a quote, backslash or bracket, so each cut swaps one whole
/// value for another and the result stays valid JSON.
fn truncate_deeply_nested_json(value: &[u8], max_depth: usize) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(value.len());
    let mut copied = 0; // `value[..copied]` is already in `out` or cut.
    let mut depth = 0usize;
    let mut cut = false;
    let mut in_string = false;
    let mut escaped = false;

    for (i, &b) in value.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                if depth == max_depth + 1 {
                    out.extend_from_slice(&value[copied..i]);
                    out.extend_from_slice(br#"{"flow_truncated":true}"#);
                    copied = i;
                    cut = true;
                }
            }
            b'}' | b']' => {
                if depth == max_depth + 1 {
                    copied = i + 1;
                }
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
    }

    if !cut {
        return None;
    }
    out.extend_from_slice(&value[copied..]);
    Some(out)
}

async fn parse_datum(
    datum: &[u8],
    is_key: bool,
    schema_cache: &mut HashMap<u32, RegisteredSchema>,
    schema_client: Option<&SchemaRegistryClient>,
) -> Result<Parsed> {
    // Data encoded with a registered schema starts with a 0 byte and a 4-byte
    // schema ID. Data shorter than 5 bytes, such as an empty key, can't have
    // that header.
    let has_schema_header = datum.len() >= 5 && datum[0] == 0;

    match (schema_client, has_schema_header) {
        (Some(schema_client), true) => {
            // Schema registry is available, and this message was encoded with a
            // schema.
            let schema_id = u32::from_be_bytes(datum[1..5].try_into()?);
            if let Entry::Vacant(e) = schema_cache.entry(schema_id) {
                e.insert(schema_client.fetch_schema(schema_id).await?);
            }

            match schema_cache.get(&schema_id).unwrap() {
                RegisteredSchema::Avro(avro_schema) => {
                    let avro_value =
                        apache_avro::from_avro_datum(avro_schema, &mut &datum[5..], None)?;

                    let is_doc = matches!(avro_value, AvroValue::Map(_) | AvroValue::Record(_));
                    let json_value = avro_to_json(avro_value, avro_schema)?;

                    if is_key && !is_doc {
                        // Handle cases where there is an Avro schema, but it's
                        // not a record type. I'm not sure how common this is in
                        // practice but it's the first thing I tried to do.
                        Ok(Parsed::Value(
                            serde_json::Map::from_iter([("_key".to_string(), json_value)]).into(),
                        ))
                    } else {
                        Ok(Parsed::Value(json_value))
                    }
                }
                RegisteredSchema::Json(_) => Ok(Parsed::Value(parse_json(&datum[5..])?)),
                RegisteredSchema::Protobuf(proto_schema) => {
                    // Parse message indexes (bytes after schema ID)
                    let (indexes, payload_offset) = crate::protobuf::parse_message_indexes(&datum[5..])?;

                    // Resolve message descriptor using indexes
                    let descriptor = crate::protobuf::resolve_message_from_indexes(
                        &proto_schema.descriptor_pool,
                        &proto_schema.message_name,
                        &indexes,
                    )?;

                    // Decode to DynamicMessage
                    let message = crate::protobuf::decode_protobuf_message(&descriptor, &datum[5 + payload_offset..])?;

                    if is_key {
                        // Convert to JSON using proto field names to match discovered schemas.
                        let json_value: serde_json::Value = message.serialize_with_options(
                            serde_json::value::Serializer,
                            &prost_reflect::SerializeOptions::new().use_proto_field_name(true),
                        )?;

                        // For keys that are not objects, wrap in a synthetic _key field
                        if json_value.is_object() {
                            Ok(Parsed::Value(json_value))
                        } else {
                            Ok(Parsed::Value(
                                serde_json::Map::from_iter([("_key".to_string(), json_value)])
                                    .into(),
                            ))
                        }
                    } else {
                        // Payloads are streamed straight to output by do_pull,
                        // so keep the decoded message rather than build a DOM.
                        Ok(Parsed::Message(message))
                    }
                }
            }
        }
        (None, true) => {
            // Schema registry is not available, but the data was encoded with a
            // schema. We might as well try to see if the data is a valid JSON
            // document.
            Ok(Parsed::Value(parse_json(&datum[5..]).context(
                "received a message with a schema magic byte, but schema registry is not configured and the message is not valid JSON"
            )?))
        }
        (_, false) => {
            // If there is no schema information available for how to parse the
            // document, we make our best guess at parsing into something that
            // would be useful. A present key will always be able to be captured
            // as a base64-encoded string of its bytes. The most reasonable
            // thing to do for a "payload" is to try to parse it as a JSON
            // document.
            if is_key {
                Ok(Parsed::Value(
                    serde_json::Map::from_iter([("_key".to_string(), base64.encode(datum).into())])
                        .into(),
                ))
            } else {
                Ok(Parsed::Value(parse_json(datum)?))
            }
        }
    }
}

pub fn avro_to_json(value: AvroValue, schema: &AvroSchema) -> Result<serde_json::Value> {
    Ok(match value {
        AvroValue::Null => json!(null),
        AvroValue::Boolean(v) => json!(v),
        AvroValue::Int(v) => json!(v),
        AvroValue::Long(v) => json!(v),
        AvroValue::Float(v) => match v.is_nan() || v.is_infinite() {
            true => json!(v.to_string()),
            false => json!(v),
        },
        AvroValue::Double(v) => match v.is_nan() || v.is_infinite() {
            true => json!(v.to_string()),
            false => json!(v),
        },
        AvroValue::Bytes(v) => json!(base64.encode(v)),
        AvroValue::String(v) => json!(v),
        AvroValue::Fixed(_, v) => json!(base64.encode(v)),
        AvroValue::Enum(_, v) => json!(v),
        AvroValue::Union(idx, v) => match schema {
            AvroSchema::Union(s) => avro_to_json(*v, &s.variants()[idx as usize])
                .context("failed to decode union value")?,
            _ => anyhow::bail!(
                "expected a union schema for a union value but got {}",
                schema
            ),
        },
        AvroValue::Array(v) => match schema {
            AvroSchema::Array(s) => json!(v
                .into_iter()
                .map(|v| avro_to_json(v, &s.items))
                .collect::<Result<Vec<_>>>()?),
            _ => anyhow::bail!(
                "expected an array schema for an array value but got {}",
                schema
            ),
        },
        AvroValue::Map(v) => match schema {
            AvroSchema::Map(s) => json!(v
                .into_iter()
                .map(|(k, v)| Ok((k, avro_to_json(v, &s.types)?)))
                .collect::<Result<Map<_, _>>>()?),
            _ => anyhow::bail!("expected a map schema for a map value but got {}", schema),
        },
        AvroValue::Record(v) => match schema {
            AvroSchema::Record(s) => json!(v
                .into_iter()
                .zip(s.fields.iter())
                .map(|((k, v), field)| {
                    if k != field.name {
                        anyhow::bail!(
                            "expected record field value with name '{}' but schema had name '{}'",
                            k,
                            field.name,
                        )
                    }
                    Ok((k, avro_to_json(v, &field.schema)?))
                })
                .collect::<Result<Map<_, _>>>()?),
            _ => anyhow::bail!(
                "expected a record schema for a record value but got {}",
                schema
            ),
        },
        AvroValue::Date(v) => {
            let date = OffsetDateTime::UNIX_EPOCH + time::Duration::days(v.into());
            json!(format!(
                "{}-{:02}-{:02}",
                date.year(),
                date.month() as u8,
                date.day()
            ))
        }
        AvroValue::Decimal(v) => match schema {
            AvroSchema::Decimal(s) => json!(BigDecimal::new(v.into(), s.scale as i64).to_string()),
            _ => anyhow::bail!(
                "expected a decimal schema for a decimal value but got {}",
                schema
            ),
        },
        AvroValue::BigDecimal(v) => json!(v.to_string()),
        AvroValue::TimeMillis(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(v as i64);
            json!(format!(
                "{:02}:{:02}:{:02}.{:03}",
                time.hour(),
                time.minute(),
                time.second(),
                time.millisecond()
            ))
        }
        AvroValue::TimeMicros(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::microseconds(v);
            json!(format!(
                "{:02}:{:02}:{:02}.{:06}",
                time.hour(),
                time.minute(),
                time.second(),
                time.microsecond()
            ))
        }
        AvroValue::TimestampMillis(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(v);
            json!(time
                .format(&format_description::well_known::Rfc3339)
                .unwrap())
        }
        AvroValue::TimestampMicros(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::microseconds(v);
            json!(time
                .format(&format_description::well_known::Rfc3339)
                .unwrap())
        }
        AvroValue::TimestampNanos(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::nanoseconds(v);
            json!(time
                .format(&format_description::well_known::Rfc3339)
                .unwrap())
        }
        AvroValue::LocalTimestampMillis(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::milliseconds(v);
            json!(time
                .format(&format_description::well_known::Rfc3339)
                .unwrap())
        }
        AvroValue::LocalTimestampMicros(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::microseconds(v);
            json!(time
                .format(&format_description::well_known::Rfc3339)
                .unwrap())
        }
        AvroValue::LocalTimestampNanos(v) => {
            let time = OffsetDateTime::UNIX_EPOCH + time::Duration::nanoseconds(v);
            json!(time
                .format(&format_description::well_known::Rfc3339)
                .unwrap())
        }
        AvroValue::Duration(v) => {
            json!(duration_to_duration_string(
                v.months().into(),
                v.days().into(),
                v.millis().into()
            ))
        }
        AvroValue::Uuid(v) => json!(v.to_string()),
    })
}

fn duration_to_duration_string(months: u32, days: u32, total_milliseconds: u32) -> String {
    let total_seconds = total_milliseconds / 1000;
    let hours = total_seconds / 3600;
    let minutes = (total_seconds % 3600) / 60;
    let seconds = total_seconds % 60;
    let milliseconds = total_milliseconds % 1000;

    let mut duration = String::from("P");
    if months > 0 {
        duration.push_str(&format!("{}M", months));
    }
    if days > 0 {
        duration.push_str(&format!("{}D", days));
    }

    if hours > 0 || minutes > 0 || seconds > 0 || milliseconds > 0 {
        duration.push('T');
        if hours > 0 {
            duration.push_str(&format!("{}H", hours));
        }
        if minutes > 0 {
            duration.push_str(&format!("{}M", minutes));
        }
        if seconds > 0 || milliseconds > 0 {
            if milliseconds > 0 {
                duration.push_str(&format!("{}.{:03}S", seconds, milliseconds));
            } else {
                duration.push_str(&format!("{}S", seconds));
            }
        }
    }

    duration
}

#[cfg(test)]
mod tests {
    use core::{f32, f64};
    use std::{collections::HashMap, i64};

    use super::*;
    use crate::write_capture_response;
    use proto_flow::capture::{
        response::{self, Checkpoint},
        Response,
    };
    use proto_flow::flow::ConnectorState;
    use apache_avro::{
        types::{Record, Value as AvroValue},
        Days, Decimal, Duration, Millis, Months,
    };
    use bigdecimal::num_bigint::ToBigInt;
    use insta::assert_json_snapshot;
    use serde_json::json;

    #[test]
    fn test_avro_to_json() {
        let record_schema_raw = json!({
          "type": "record",
          "name": "test",
          "fields": [
            {"name": "nullField", "type": "null"},
            {"name": "boolField", "type": "boolean"},
            {"name": "intField", "type": "int"},
            {"name": "longField", "type": "long"},
            {"name": "floatField", "type": "float"},
            {"name": "floatFieldNaN", "type": "float"},
            {"name": "floatFieldPosInf", "type": "float"},
            {"name": "floatFieldNegInf", "type": "float"},
            {"name": "doubleField", "type": "double"},
            {"name": "doubleFieldNaN", "type": "double"},
            {"name": "doubleFieldPosInf", "type": "double"},
            {"name": "doubleFieldNegInf", "type": "double"},
            {"name": "bytesField", "type": "bytes"},
            {"name": "stringField", "type": "string"},
            {"name": "nullableStringField", "type": ["null", "string"]},
            {"name": "fixedBytesField", "type": {"type": "fixed", "name": "foo", "size": 5}},
            {"name": "enumField", "type": {"type": "enum", "name": "foo", "symbols": ["a", "b", "c"]}},
            {"name": "arrayField", "type": "array", "items": "string"},
            {"name": "mapField", "type": "map", "values": "string"},
            {"name": "dateField", "type": "int", "logicalType": "date"},
            {"name": "decimalField", "type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 3},
            {"name": "fixedDecimalField", "type":{"type": "fixed", "size": 2, "name": "decimal"}, "logicalType": "decimal", "precision": 4, "scale": 2},
            {"name": "timeMillisField", "type": "int", "logicalType": "time-millis"},
            {"name": "timeMicrosField", "type": "long", "logicalType": "time-micros"},
            {"name": "timestampMillisField", "type": "long", "logicalType": "timestamp-millis"},
            {"name": "timestampMicrosField", "type": "long", "logicalType": "timestamp-micros"},
            {"name": "localTimestampMillisField", "type": "long", "logicalType": "local-timestamp-millis"},
            {"name": "localTimestampMicrosField", "type": "long", "logicalType": "local-timestamp-micros"},
            {"name": "durationField", "type": {"type": "fixed", "size": 12, "name": "duration"}, "logicalType": "duration"},
            {"name": "uuidField", "type": "string", "logicalType": "uuid"},
            {"name": "nestedRecordField", "type": {"type": "record", "name": "nestedRecord", "fields": [
                {"name": "nestedStringField", "type": "string"},
                {"name": "nestedLongField", "type": "long"},
            ]}}
          ]
        });

        let nested_record_schema_raw = json!({
          "type": "record",
          "name": "nestedRecord",
          "fields": [
            {"name": "nestedStringField", "type": "string"},
            {"name": "nestedLongField", "type": "long"},
          ]
        });

        let record_schema_parsed = AvroSchema::parse(&record_schema_raw).unwrap();
        let nested_record_schema_parsed = AvroSchema::parse(&nested_record_schema_raw).unwrap();
        let mut nested_record = Record::new(&nested_record_schema_parsed).unwrap();
        nested_record.put("nestedStringField", "nested string value");
        nested_record.put("nestedLongField", 123);

        let mut record = Record::new(&record_schema_parsed).unwrap();
        record.put("nullField", AvroValue::Null);
        record.put("boolField", true);
        record.put("intField", i32::MAX);
        record.put("longField", i64::MAX);
        record.put("floatField", f32::MAX);
        record.put("floatFieldNaN", f32::NAN);
        record.put("floatFieldPosInf", f32::INFINITY);
        record.put("floatFieldNegInf", f32::NEG_INFINITY);
        record.put("doubleField", f32::MAX);
        record.put("doubleFieldNaN", f64::NAN);
        record.put("doubleFieldPosInf", f64::INFINITY);
        record.put("doubleFieldNegInf", f64::NEG_INFINITY);
        record.put("bytesField", vec![104, 101, 108, 108, 111]);
        record.put("stringField", "hello");
        record.put("nullableStringField", AvroValue::Null);
        record.put("fixedBytesField", vec![104, 101, 108, 108, 111]);
        record.put("enumField", "b");
        record.put(
            "arrayField",
            AvroValue::Array(vec![
                AvroValue::String("first".into()),
                AvroValue::String("second".into()),
            ]),
        );
        record.put(
            "mapField",
            HashMap::from([("key".to_string(), "value".to_string())]),
        );
        record.put("dateField", 123);
        record.put(
            "decimalField",
            Decimal::from((-32442.to_bigint().unwrap()).to_signed_bytes_be()),
        );
        record.put(
            "fixedDecimalField",
            Decimal::from(9936.to_bigint().unwrap().to_signed_bytes_be()),
        );
        record.put("timeMillisField", AvroValue::TimeMillis(73_800_000));
        record.put("timeMicrosField", AvroValue::TimeMicros(73_800_000 * 1000));
        record.put(
            "timestampMillisField",
            AvroValue::TimestampMillis(1_730_233_606 * 1000),
        );
        record.put(
            "timestampMicrosField",
            AvroValue::TimestampMicros(1_730_233_606 * 1000 * 1000),
        );
        record.put(
            "localTimestampMillisField",
            AvroValue::TimestampMillis(1_730_233_606 * 1000),
        );
        record.put(
            "localTimestampMicrosField",
            AvroValue::TimestampMicros(1_730_233_606 * 1000 * 1000),
        );
        record.put(
            "durationField",
            Duration::new(Months::new(6), Days::new(14), Millis::new(73_800_000)),
        );
        record.put("uuidField", uuid::Uuid::nil());
        record.put("nestedRecordField", nested_record);

        assert_json_snapshot!(avro_to_json(record.into(), &record_schema_parsed).unwrap());
    }

    #[test]
    fn test_duration_to_duration_string() {
        let test_cases = [
            (2, 0, 0, "P2M"),
            (0, 5, 0, "P5D"),
            (0, 8, 0, "P8D"),
            (0, 0, 3661001, "PT1H1M1.001S"),
            (1, 2, 3661001, "P1M2DT1H1M1.001S"),
            (1, 2, 3661000, "P1M2DT1H1M1S"),
            (0, 0, 3000, "PT3S"),
            (0, 0, 120000, "PT2M"),
            (0, 0, 3600000, "PT1H"),
        ];

        for (months, days, milliseconds, want) in test_cases {
            assert_eq!(
                duration_to_duration_string(months, days, milliseconds),
                want
            )
        }
    }

    #[derive(Default)]
    struct FlushCountingWriter {
        buf: Vec<u8>,
        flushes: usize,
    }

    impl std::io::Write for FlushCountingWriter {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.buf.extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.flushes += 1;
            Ok(())
        }
    }

    #[test]
    fn test_write_capture_response_buffering() {
        let mut out = FlushCountingWriter::default();

        // A captured document is buffered (not flushed) and written as exactly
        // one newline-terminated line.
        write_capture_response(
            Response {
                captured: Some(response::Captured {
                    binding: 0,
                    doc_json: r#"{"a":1}"#.to_string().into(),
                }),
                ..Default::default()
            },
            &mut out,
        )
        .unwrap();
        assert_eq!(out.flushes, 0, "captured documents must not flush");
        let text = String::from_utf8(out.buf.clone()).unwrap();
        assert_eq!(text.matches('\n').count(), 1);
        assert!(text.ends_with('\n'));

        // A checkpoint flushes, pushing itself and all preceding buffered
        // documents to the runtime.
        write_capture_response(
            Response {
                checkpoint: Some(Checkpoint {
                    state: Some(ConnectorState {
                        updated_json: "{}".to_string().into(),
                        merge_patch: true,
                    }),
                }),
                ..Default::default()
            },
            &mut out,
        )
        .unwrap();
        assert_eq!(out.flushes, 1, "a checkpoint must flush");
    }

    fn checkpoint_via_response(state_key: &str, partition: i32, offset: i64) -> Vec<u8> {
        let state = CaptureState::state_slice(state_key, partition, offset);
        let mut out = Vec::new();
        write_capture_response(
            Response {
                checkpoint: Some(Checkpoint {
                    state: Some(ConnectorState {
                        updated_json: serde_json::to_string(&state).unwrap().into(),
                        merge_patch: true,
                    }),
                }),
                ..Default::default()
            },
            &mut out,
        )
        .unwrap();
        out
    }

    fn checkpoint_via_raw(state_key: &str, partition: i32, offset: i64) -> Vec<u8> {
        let mut out = Vec::new();
        write_checkpoint(state_key, partition, offset, &mut out).unwrap();
        out
    }

    const STATE_KEYS: &[&str] = &[
        "topic",
        "",
        "näme/with \"quotes\" and \\ and a\u{0}control\ttab",
        "☃ 🦀",
    ];

    #[test]
    fn checkpoint_matches_response_serialization() {
        for state_key in STATE_KEYS {
            for partition in [0, 11, i32::MAX, -1] {
                for offset in [0i64, 1_234_567_890, i64::MAX, -1] {
                    assert_eq!(
                        String::from_utf8_lossy(&checkpoint_via_raw(state_key, partition, offset)),
                        String::from_utf8_lossy(&checkpoint_via_response(
                            state_key, partition, offset
                        )),
                        "{state_key:?} {partition} {offset}"
                    );
                }
            }
        }
    }

    /// The runtime's own decoder must read back exactly what was written.
    #[test]
    fn checkpoint_round_trips_through_the_response_decoder() {
        for state_key in STATE_KEYS {
            let line = checkpoint_via_raw(state_key, 7, 99);
            let response: Response = serde_json::from_slice(&line).unwrap();
            let state = response.checkpoint.unwrap().state.unwrap();
            assert!(state.merge_patch);
            let parsed: CaptureState = serde_json::from_slice(&state.updated_json).unwrap();
            assert_eq!(parsed.resources.len(), 1);
            assert_eq!(
                parsed.resources[*state_key].partitions,
                HashMap::from([(7, 99)])
            );
        }
    }

    #[test]
    fn checkpoint_flushes() {
        let mut out = FlushCountingWriter::default();
        write_checkpoint("t", 0, 0, &mut out).unwrap();
        assert_eq!(out.flushes, 1, "a checkpoint must flush");
    }

    fn full_range() -> RangeSpec {
        RangeSpec {
            key_begin: 0,
            key_end: u32::MAX,
            r_clock_begin: 0,
            r_clock_end: u32::MAX,
        }
    }

    // Flow splits a shard's key range at this midpoint (`map_shard_to_split`
    // in Flow's activate crate). The tests must match it to model real splits.
    fn split(range: &RangeSpec) -> (RangeSpec, RangeSpec) {
        let pivot = (range.key_begin as u64 + range.key_end as u64).div_ceil(2) as u32;
        (
            RangeSpec {
                key_end: pivot - 1,
                ..*range
            },
            RangeSpec {
                key_begin: pivot,
                ..*range
            },
        )
    }

    fn equal_shards(count: usize) -> Vec<RangeSpec> {
        let mut shards = vec![full_range()];
        while shards.len() < count {
            shards = shards
                .iter()
                .flat_map(|range| {
                    let (lhs, rhs) = split(range);
                    [lhs, rhs]
                })
                .collect();
        }
        shards
    }

    fn partitions_per_shard(topic: &str, partitions: i32, shards: &[RangeSpec]) -> Vec<usize> {
        shards
            .iter()
            .map(|range| {
                (0..partitions)
                    .filter(|p| responsible_for_partition(&Some(*range), topic, *p))
                    .count()
            })
            .collect()
    }

    // Changing a partition's key moves it to a different shard once a capture
    // has been split, so the keys must never change by accident.
    #[test]
    fn partition_key_placement() {
        let mut out = String::new();
        for partition in 0..16 {
            out.push_str(&format!(
                "partition {partition:>2}: {:08x}\n",
                partition_key("orders", partition)
            ));
        }
        for count in [2, 4, 8] {
            out.push_str(&format!(
                "{count} shards: {:?}\n",
                partitions_per_shard("orders", 16, &equal_shards(count))
            ));
        }
        insta::assert_snapshot!(out);
    }

    #[test]
    fn partition_key_balance() {
        for topic in ["orders", "events", "a", ""] {
            for partitions in 1..=40 {
                for count in [2, 4, 8, 16] {
                    let per_shard = partitions_per_shard(topic, partitions, &equal_shards(count));
                    let floor = partitions as usize / count;
                    assert!(
                        per_shard.iter().all(|&n| n == floor || n == floor + 1),
                        "topic {topic:?}, {partitions} partitions, {count} shards: {per_shard:?}"
                    );
                }
            }
        }
    }

    // A key on the edge of a shard's range must belong to that shard. An
    // exclusive bound would leave the partition with no owner, or give it two.
    #[test]
    fn key_range_bounds_are_inclusive() {
        let key = partition_key("orders", 0);
        let owns = |key_begin, key_end| {
            let range = RangeSpec {
                key_begin,
                key_end,
                ..full_range()
            };
            responsible_for_partition(&Some(range), "orders", 0)
        };
        assert!(owns(key, key));
        assert!(!owns(0, key - 1));
        assert!(!owns(key + 1, u32::MAX));
    }

    #[tokio::test]
    async fn short_keys_are_captured_as_base64() {
        let client = SchemaRegistryClient::new(String::new(), String::new(), String::new());

        for schema_client in [None, Some(&client)] {
            // An empty key and the integer 1000 as a 4-byte big-endian key.
            for (key, want) in [(&[][..], ""), (&[0, 0, 3, 232][..], "AAAD6A==")] {
                let Parsed::Value(parsed) =
                    parse_datum(key, true, &mut HashMap::new(), schema_client)
                        .await
                        .unwrap()
                else {
                    panic!("keys are parsed to a Value");
                };
                assert_eq!(parsed, json!({ "_key": want }));
            }
        }
    }

    /// A JSON object `{"a":{"a":...{"a":1}...}}` with `levels` levels of objects.
    fn nested_object(levels: usize) -> String {
        format!("{}1{}", r#"{"a":"#.repeat(levels), "}".repeat(levels))
    }

    /// The number of levels of objects and arrays in `value`.
    fn json_depth(value: &serde_json::Value) -> usize {
        match value {
            serde_json::Value::Object(m) => 1 + m.values().map(json_depth).max().unwrap_or(0),
            serde_json::Value::Array(a) => 1 + a.iter().map(json_depth).max().unwrap_or(0),
            _ => 0,
        }
    }

    #[tokio::test]
    async fn deeply_nested_payloads_are_truncated() {
        for levels in [MAX_JSON_DEPTH + 5, 1000] {
            let payload = nested_object(levels);
            let Parsed::Value(parsed) =
                parse_datum(payload.as_bytes(), false, &mut HashMap::new(), None)
                    .await
                    .unwrap()
            else {
                panic!("JSON payloads are parsed to a Value");
            };

            // The payload keeps MAX_JSON_DEPTH levels, and the placeholder is the
            // last one, so the whole document survives the runtime's depth limit.
            assert_eq!(json_depth(&parsed), MAX_JSON_DEPTH + 1);
            let pointer = "/a".repeat(MAX_JSON_DEPTH);
            assert_eq!(
                parsed.pointer(&pointer),
                Some(&json!({"flow_truncated": true}))
            );
        }
    }

    #[tokio::test]
    async fn payloads_serde_json_accepts_are_not_truncated() {
        // serde_json rejects 128 levels, so only payloads at least that deep
        // are cut. Anything shallower parses exactly as before.
        for (levels, want_depth) in [(126, 126), (127, 127), (128, MAX_JSON_DEPTH + 1)] {
            let payload = nested_object(levels);
            let Parsed::Value(parsed) =
                parse_datum(payload.as_bytes(), false, &mut HashMap::new(), None)
                    .await
                    .unwrap()
            else {
                panic!("JSON payloads are parsed to a Value");
            };
            assert_eq!(json_depth(&parsed), want_depth, "{levels} levels");
        }
    }

    #[test]
    fn truncation_keeps_shallow_json_and_strings() {
        // Nothing deep enough to cut.
        assert_eq!(
            truncate_deeply_nested_json(nested_object(MAX_JSON_DEPTH).as_bytes(), MAX_JSON_DEPTH),
            None
        );

        // Brackets and escaped quotes inside strings are text, not nesting.
        let shallow = r#"{"s":"[[[{{{\"]]]}}}","t":["x"]}"#;
        assert_eq!(truncate_deeply_nested_json(shallow.as_bytes(), 2), None);

        // Siblings past the limit are each replaced, and the text around them is kept.
        let doc = r#"{"a":[{"b":"}]\"{"},[1,[2]]],"c":{"d":{}},"e":"[{"}"#;
        let cut = truncate_deeply_nested_json(doc.as_bytes(), 2).unwrap();
        let cut: serde_json::Value = serde_json::from_slice(&cut).unwrap();
        assert_eq!(
            cut,
            json!({
                "a": [{"flow_truncated": true}, {"flow_truncated": true}],
                "c": {"d": {"flow_truncated": true}},
                "e": "[{",
            })
        );
    }

    #[test]
    fn malformed_json_is_still_an_error() {
        // Invalid JSON that is not deeply nested fails as before.
        assert!(parse_json(br#"{"a":[1,}"#).is_err());

        // So does deeply nested JSON whose invalid part is outside the cut.
        let bad = format!("{},]", &nested_object(200)[..nested_object(200).len() - 1]);
        let err = parse_json(bad.as_bytes()).unwrap_err();
        assert!(
            err.to_string().starts_with("recursion limit exceeded"),
            "{err}"
        );
    }
}
