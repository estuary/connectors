use anyhow::Result;
use rdkafka::{
    admin::AdminClient,
    client::{ClientContext, DefaultClientContext},
    error::KafkaError,
    producer::{DeliveryResult, ProducerContext, ThreadedProducer},
    types::RDKafkaErrorCode,
    ClientConfig,
};
use schemars::{schema::RootSchema, JsonSchema};
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Condvar, Mutex,
};

/// The largest `message.max.bytes` librdkafka accepts.
const MAX_MESSAGE_BYTES: usize = 1_000_000_000;

#[derive(Serialize, Deserialize)]
pub struct EndpointConfig {
    pub bootstrap_servers: String,
    pub credentials: Option<Credentials>,
    pub tls: Option<TlsSettings>,
    pub message_format: MessageFormat,
    #[serde(default)]
    pub compression: Compression,
    pub schema_registry: Option<SchemaRegistryConfig>,
    pub topic_partitions: i32,
    pub topic_replication_factor: i32,
    /// Absent from configurations written before the field existed, and
    /// false then, so that those materializations keep the Avro schemas
    /// their topics already carry. The JSON Schema default is true.
    #[serde(default)]
    pub avro_logical_types: bool,
    #[serde(default)]
    pub advanced: Advanced,
}

#[derive(Serialize, Deserialize, Default)]
pub struct Advanced {
    #[serde(default)]
    pub feature_flags: String,
}

/// Tasks created on or after this date, a UTC date in the same form as a
/// spec's `created_at`, default to rejecting a change of a binding's
/// collection key.
const REJECT_KEY_CHANGES_FROM: &str = "2027-01-01";

/// Per-task behavior switches, parsed from `advanced.feature_flags`, a
/// comma-separated list of flag names where a `no_` prefix turns a flag off.
#[derive(Debug, PartialEq)]
pub struct FeatureFlags {
    /// Rejects a change of a binding's collection key, since the key decides
    /// each message's partition.
    pub reject_key_changes: bool,
    /// Let a binding newly using [`SubjectNameStrategy::TopicName`] register
    /// into subjects that already exist.
    pub allow_existing_subjects: bool,
}

impl FeatureFlags {
    /// Resolves the flags of a task created on `created_at`. An empty date
    /// counts as new.
    pub fn resolve(raw: &str, created_at: &str) -> Self {
        let mut flags = Self {
            // Dates in this form are fixed-width, so they order as strings.
            reject_key_changes: created_at.is_empty() || created_at >= REJECT_KEY_CHANGES_FROM,
            allow_existing_subjects: false,
        };
        for name in raw.split(',').map(str::trim) {
            let (name, value) = match name.strip_prefix("no_") {
                Some(name) => (name, false),
                None => (name, true),
            };
            match name {
                "reject_key_changes" => flags.reject_key_changes = value,
                "allow_existing_subjects" => flags.allow_existing_subjects = value,
                _ => (),
            }
        }
        flags
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(tag = "auth_type")]
#[serde(rename_all = "snake_case")]
pub enum Credentials {
    UserPassword {
        mechanism: SaslMechanism,
        username: String,
        password: String,
    },
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "SCREAMING-KEBAB-CASE")]
pub enum SaslMechanism {
    Plain,
    #[serde(rename = "SCRAM-SHA-256")]
    ScramSha256,
    #[serde(rename = "SCRAM-SHA-512")]
    ScramSha512,
}

#[derive(Serialize, Deserialize)]
pub enum MessageFormat {
    Avro,
    JSON,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl std::fmt::Display for Compression {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Compression::None => write!(f, "none"),
            Compression::Gzip => write!(f, "gzip"),
            Compression::Snappy => write!(f, "snappy"),
            Compression::Lz4 => write!(f, "lz4"),
            Compression::Zstd => write!(f, "zstd"),
        }
    }
}

impl std::default::Default for Compression {
    fn default() -> Self {
        Compression::Lz4
    }
}

impl std::fmt::Display for SaslMechanism {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SaslMechanism::Plain => write!(f, "PLAIN"),
            SaslMechanism::ScramSha256 => write!(f, "SCRAM-SHA-256"),
            SaslMechanism::ScramSha512 => write!(f, "SCRAM-SHA-512"),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TlsSettings {
    SystemCertificates,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct SchemaRegistryConfig {
    pub endpoint: String,
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub subject_name_strategy: SubjectNameStrategy,
}

/// How a binding names the schema registry subjects of its key and value
/// schemas.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub enum SubjectNameStrategy {
    /// A new subject `<topic>-<hash of the schema>` for each distinct schema.
    #[default]
    Unique,
    /// Subjects `<topic>-key` and `<topic>-value`, holding each schema as a
    /// version evolved from the subject's latest.
    #[serde(rename = "TopicNameStrategy")]
    TopicName,
}

impl JsonSchema for EndpointConfig {
    fn schema_name() -> String {
        "EndpointConfig".to_owned()
    }

    fn json_schema(_gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        serde_json::from_value(serde_json::json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "title": "Kafka Materialization Configuration",
            "type": "object",
            "required": [
                "bootstrap_servers",
                "credentials"
            ],
            "properties": {
                "bootstrap_servers": {
                    "title": "Bootstrap Servers",
                    "description": "The initial servers in the Kafka cluster to initially connect to, separated by commas. The Kafka client will be informed of the rest of the cluster nodes by connecting to one of these nodes.",
                    "type": "string",
                    "order": 0
                },
                "credentials": {
                    "title": "Credentials",
                    "description": "The connection details for authenticating a client connection to Kafka via SASL. When not provided, the client connection will attempt to use PLAINTEXT (insecure) protocol. This must only be used in dev/test environments.",
                    "type": "object",
                    "order": 1,
                    "discriminator": {
                        "propertyName": "auth_type"
                    },
                    "oneOf": [{
                        "title": "SASL (User & Password)",
                        "properties": {
                            "auth_type": {
                                "type": "string",
                                "default": "user_password",
                                "const": "user_password",
                                "order": 0
                            },
                            "mechanism": {
                                "description": "The SASL Mechanism describes how to exchange and authenticate clients/servers.",
                                "enum": [
                                    "PLAIN",
                                    "SCRAM-SHA-256",
                                    "SCRAM-SHA-512"
                                ],
                                "title": "SASL Mechanism",
                                "type": "string",
                                "default": "PLAIN",
                                "order": 1
                            },
                            "username": {
                                "order": 2,
                                "title": "Username",
                                "type": "string"
                            },
                            "password": {
                                "order": 3,
                                "secret": true,
                                "title": "Password",
                                "type": "string"
                            }
                        },
                        "required": [
                            "auth_type",
                            "mechanism",
                            "password",
                            "username"
                        ]
                    }]
                },
                "tls": {
                    "default": "system_certificates",
                    "description": "Controls how should TLS certificates be found or used.",
                    "enum": [
                        "system_certificates"
                    ],
                    "title": "TLS Settings",
                    "type": "string",
                    "order": 2
                },
                "message_format": {
                    "description": "Format for materialized messages. Avro format requires a schema registry configuration. Messages in JSON format do not use a schema registry.",
                    "enum": [
                        "Avro",
                        "JSON",
                    ],
                    "title": "Message Format",
                    "type": "string",
                    "order": 3,
                    "nonsensitive": true
                },
                "compression": {
                    "description": "Compression algorithm to use for messages. Note that not all Kafka brokers support all compression algorithms.",
                    "enum": [
                        "none",
                        "gzip",
                        "lz4",
                        "snappy",
                        "zstd"
                    ],
                    "title": "Compression",
                    "type": "string",
                    "default": "lz4",
                    "order": 4,
                    "nonsensitive": true
                },
                "schema_registry": {
                    "title": "Schema Registry",
                    "description": "Connection details for interacting with a schema registry. This is necessary for materializing messages with Avro encoding.",
                    "type": "object",
                    "properties": {
                        "endpoint": {
                            "type": "string",
                            "title": "Schema Registry Endpoint",
                            "description": "Schema registry API endpoint. For example: https://registry-id.us-east-2.aws.confluent.cloud",
                            "order": 0 
                        },
                        "username": {
                            "type": "string",
                            "title": "Schema Registry Username",
                            "description": "Schema registry username to use for authentication. If you are using Confluent Cloud, this will be the 'Key' from your schema registry API key.",
                            "order": 1
                        },
                        "password": {
                            "type": "string",
                            "title": "Schema Registry Password",
                            "description": "Schema registry password to use for authentication. If you are using Confluent Cloud, this will be the 'Secret' from your schema registry API key.",
                            "order": 2,
                            "secret": true
                        },
                        "subject_name_strategy": {
                            "type": "string",
                            "title": "Subject Name Strategy",
                            "description": "How schema registry subjects are named. Unique registers each distinct schema under a new subject named for the topic and a hash of the schema. TopicNameStrategy registers schemas under <topic>-key and <topic>-value, as new versions of those subjects. Bindings can override this.",
                            "enum": ["Unique", "TopicNameStrategy"],
                            "default": "Unique",
                            "order": 3,
                            "nonsensitive": true
                        }
                    },
                    "required": [
                        "endpoint",
                        "username",
                        "password"
                    ],
                    "order": 5
                },
                "topic_partitions": {
                    "title": "Topic Partitions",
                    "description": "The number of partitions to create new topics with.",
                    "type": "integer",
                    "default": 6,
                    "order": 6,
                    "nonsensitive": true
                },
                "topic_replication_factor": {
                    "title": "Topic Replication Factor",
                    "description": "The replication factor to create new topics with.",
                    "type": "integer",
                    "default": 3,
                    "order": 7,
                    "nonsensitive": true
                },
                "avro_logical_types": {
                    "title": "Avro Logical Types",
                    "description": "Register Avro schemas with logical types, so that date-time fields such as flow_published_at are timestamps rather than strings. Changing this on an existing materialization changes the type of those fields in its topics.",
                    "type": "boolean",
                    "default": true,
                    "order": 8,
                    "nonsensitive": true
                },
                "advanced": {
                    "title": "Advanced Options",
                    "description": "Options for advanced users. You should not typically need to modify these.",
                    "type": "object",
                    "properties": {
                        "feature_flags": {
                            "type": "string",
                            "title": "Feature Flags",
                            "description": "This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support.",
                            "nonsensitive": true
                        }
                    },
                    "advanced": true,
                    "order": 9
                },
            }
        }))
        .unwrap()
    }
}

impl EndpointConfig {
    pub fn validate(&self) -> Result<()> {
        if matches!(self.message_format, MessageFormat::Avro) && self.schema_registry.is_none() {
            anyhow::bail!("Avro messages require a schema registry");
        }

        Ok(())
    }

    pub fn to_producer(&self) -> Result<ThreadedProducer<AckTrackingContext>> {
        let mut config = self.common_config()?;
        config.set("compression.type", self.compression.to_string());
        config.set("enable.idempotence", "true"); // Ensure message ordering and minimize duplication
        // librdkafka checks this limit against a message's uncompressed size
        // when it is enqueued, while the broker applies the topic's
        // max.message.bytes to the compressed batch. A message can exceed the
        // document it was built from, since it may carry the document as an
        // escaped JSON string alongside its projected fields, so the limit is
        // set as high as librdkafka allows and the topic's limit decides.
        // Batches stay bounded by batch.size.
        config.set("message.max.bytes", MAX_MESSAGE_BYTES.to_string());
        Ok(config.create_with_context(AckTrackingContext::new())?)
    }

    pub fn to_admin(&self) -> Result<AdminClient<DefaultClientContext>> {
        let config = self.common_config()?;
        Ok(config.create()?)
    }

    fn common_config(&self) -> Result<ClientConfig> {
        let mut config = ClientConfig::new();

        config.set("bootstrap.servers", self.bootstrap_servers.clone());
        config.set("security.protocol", self.security_protocol());
        // A broker closing a connection is routine, because the client
        // reconnects on its own.
        config.set("log.connection.close", "false");

        match &self.credentials {
            Some(Credentials::UserPassword {
                mechanism,
                username,
                password,
            }) => {
                config.set("sasl.mechanism", mechanism.to_string());
                config.set("sasl.username", username);
                config.set("sasl.password", password);
            }
            None => (),
        }

        Ok(config)
    }

    fn security_protocol(&self) -> &'static str {
        match (&self.credentials, &self.tls) {
            (None, Some(TlsSettings::SystemCertificates)) => "SSL",
            (None, None) => "PLAINTEXT",
            (Some(_), Some(TlsSettings::SystemCertificates)) => "SASL_SSL",
            (Some(_), None) => "SASL_PLAINTEXT",
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct Resource {
    pub topic: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avro_record_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject_name_strategy: Option<SubjectNameStrategy>,
}

/// How a binding names its top-level Avro record.
#[derive(Debug, PartialEq)]
pub enum RecordNaming {
    /// No name was configured, so the task's creation date decides.
    Default,
    /// The name `root`, with the key record `root.Key` and nested records
    /// named by their location under `root`.
    Legacy,
    /// The configured fullname.
    Named(avro::RecordName),
}

/// The configured name that selects [`RecordNaming::Legacy`].
const LEGACY_RECORD_NAME: &str = "root";

/// Avro's primitive type names, which a schema may not redefine as the name of
/// a record without a namespace.
const AVRO_PRIMITIVES: [&str; 8] = [
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

impl Resource {
    /// The subject name strategy of this binding, given the endpoint's.
    pub fn subject_name_strategy(&self, endpoint: SubjectNameStrategy) -> SubjectNameStrategy {
        self.subject_name_strategy.unwrap_or(endpoint)
    }

    pub fn record_naming(&self) -> Result<RecordNaming> {
        let name = match self.avro_record_name.as_deref() {
            None | Some("") => return Ok(RecordNaming::Default),
            Some(LEGACY_RECORD_NAME) => return Ok(RecordNaming::Legacy),
            Some(name) => name,
        };
        if AVRO_PRIMITIVES.contains(&name) {
            anyhow::bail!(
                "invalid Avro record name {name:?}: it is an Avro type name, so give it a \
                 namespace, such as com.acme.{name}"
            );
        }
        avro::RecordName::new(name)
            .map(RecordNaming::Named)
            .map_err(|_| {
                anyhow::anyhow!(
                    "invalid Avro record name {name:?}: use names of letters, digits and \
                     underscores joined by dots, none starting with a digit, such as \
                     com.acme.orders.Order"
                )
            })
    }
}

impl JsonSchema for Resource {
    fn schema_name() -> String {
        "ResourceConfig".to_owned()
    }

    fn json_schema(_gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        serde_json::from_value(serde_json::json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "title": "Kafka Resource Configuration",
            "type": "object",
            "required": [
                "topic",
            ],
            "properties": {
                "topic": {
                    "title": "Topic",
                    "description": "Name of the Kafka topic to materialize to.",
                    "type": "string",
                    "x-collection-name": true
                },
                "avro_record_name": {
                    "title": "Avro Record Name",
                    "description": "Full name of the Avro record for this topic's messages, such as com.acme.orders.Order. Leave empty for the default name, and see the connector documentation for what that is. Changing this on a live binding means the topic will hold messages under both the old and new names.",
                    "type": "string"
                },
                "subject_name_strategy": {
                    "title": "Subject Name Strategy",
                    "description": "How schema registry subjects for this topic are named. Leave empty to use the endpoint's setting.",
                    "type": "string",
                    "enum": ["Unique", "TopicNameStrategy"],
                    "nonsensitive": true
                }
            }
        }))
        .unwrap()
    }
}

pub struct AckTrackingContext {
    pending_messages: AtomicUsize,
    completed_messages: AtomicUsize,
    state: Mutex<Option<(KafkaError, usize)>>,
    notify: Condvar,
}

impl AckTrackingContext {
    pub fn new() -> Self {
        Self {
            pending_messages: AtomicUsize::new(0),
            completed_messages: AtomicUsize::new(0),
            state: Mutex::new(None),
            notify: Condvar::new(),
        }
    }

    pub fn increment_pending(&self) {
        self.pending_messages.fetch_add(1, Ordering::SeqCst);
    }

    pub fn wait_for_all_successful_acks(
        &self,
        bindings: &[crate::binding_info::BindingInfo],
    ) -> Result<()> {
        let mut guard = self.state.lock().unwrap();

        loop {
            // Check for failure (fail-fast)
            if let Some((ref error, binding_index)) = *guard {
                let topic = &bindings[binding_index].topic;
                let err = anyhow::anyhow!(
                    "Message delivery failed for topic '{}' (binding {}): {:?}",
                    topic,
                    binding_index,
                    error
                );
                if matches!(
                    error,
                    KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge)
                ) {
                    return Err(err.context(format!(
                        "a message is larger than topic '{topic}' accepts; raise the topic's max.message.bytes setting to allow larger messages"
                    )));
                }
                return Err(err);
            }

            // Check if all pending messages have been successfully delivered
            let pending = self.pending_messages.load(Ordering::SeqCst);
            let completed_count = self.completed_messages.load(Ordering::SeqCst);

            if pending == completed_count {
                break; // All messages successfully delivered
            }

            // Wait for more deliveries
            guard = self.notify.wait(guard).unwrap();
        }

        Ok(())
    }
}

impl ClientContext for AckTrackingContext {}

impl ProducerContext for AckTrackingContext {
    type DeliveryOpaque = usize;

    fn delivery(&self, delivery_result: &DeliveryResult, binding_index: Self::DeliveryOpaque) {
        match delivery_result {
            Ok(_) => {
                let completed = self.completed_messages.fetch_add(1, Ordering::SeqCst) + 1;
                let pending = self.pending_messages.load(Ordering::SeqCst);

                // Only notify when all messages are acknowledged
                if completed == pending {
                    // A waiter holds the lock from reading the counters
                    // until it begins waiting, so notifying under the lock
                    // cannot fall between those two steps.
                    let _guard = self.state.lock().unwrap();
                    self.notify.notify_all();
                }
            }
            Err((err, _)) => {
                // Store error with binding context and notify for fail-fast behavior
                let mut state = self.state.lock().unwrap();
                if state.is_none() {
                    *state = Some((err.clone(), binding_index));
                }
                self.notify.notify_all();
            }
        }
    }
}

pub fn schema_for<T: JsonSchema>() -> RootSchema {
    schemars::gen::SchemaSettings::draft2019_09()
        .into_generator()
        .into_root_schema_for::<T>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::producer::BaseRecord;

    // The producer checks a message's size when it is enqueued, so these sends
    // succeed without reaching a broker.
    #[test]
    fn producer_accepts_large_messages() {
        let config: EndpointConfig = serde_json::from_value(serde_json::json!({
            "bootstrap_servers": "localhost:0",
            "message_format": "JSON",
            "topic_partitions": 1,
            "topic_replication_factor": 1,
        }))
        .unwrap();
        let producer = config.to_producer().unwrap();

        let payload = vec![b'x'; 2_000_000];
        producer
            .send(BaseRecord::with_opaque_to("topic", 0).key("k").payload(&payload))
            .map_err(|(err, _)| err)
            .expect("a message over librdkafka's default limit is accepted");

        let payload = vec![b'x'; 65 * 1024 * 1024];
        producer
            .send(BaseRecord::with_opaque_to("topic", 0).key("k").payload(&payload))
            .map_err(|(err, _)| err)
            .expect("a message over the largest document size is accepted");
    }

    #[test]
    fn test_feature_flags() {
        let flags = |reject_key_changes, allow_existing_subjects| FeatureFlags {
            reject_key_changes,
            allow_existing_subjects,
        };
        for (raw, created_at, want) in [
            ("", "", flags(true, false)),
            ("", "2026-12-31", flags(false, false)),
            ("", "2027-01-01", flags(true, false)),
            ("reject_key_changes", "2026-12-31", flags(true, false)),
            ("no_reject_key_changes", "2027-01-01", flags(false, false)),
            (
                " allow_existing_subjects ,other",
                "2027-01-01",
                flags(true, true),
            ),
        ] {
            assert_eq!(
                FeatureFlags::resolve(raw, created_at),
                want,
                "{raw:?} {created_at:?}"
            );
        }
    }

    #[test]
    fn test_subject_name_strategy() {
        let endpoint: SchemaRegistryConfig = serde_json::from_value(serde_json::json!({
            "endpoint": "http://localhost:8081",
            "username": "user",
            "password": "password",
        }))
        .unwrap();
        assert_eq!(endpoint.subject_name_strategy, SubjectNameStrategy::Unique);

        let resource = |strategy: Option<&str>| -> Resource {
            serde_json::from_value(serde_json::json!({
                "topic": "orders",
                "subject_name_strategy": strategy,
            }))
            .unwrap()
        };
        use SubjectNameStrategy::{TopicName, Unique};
        for (strategy, endpoint, want) in [
            (None, Unique, Unique),
            (None, TopicName, TopicName),
            (Some("Unique"), TopicName, Unique),
            (Some("TopicNameStrategy"), Unique, TopicName),
        ] {
            assert_eq!(
                resource(strategy).subject_name_strategy(endpoint),
                want,
                "{strategy:?}"
            );
        }
    }
}
