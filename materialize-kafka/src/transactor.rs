use anyhow::{Context, Result};
use avro::{encode, encode_key};
use bytes::Bytes;
use proto_flow::materialize::{
    request::{self, Open, Store},
    response::{self, Acknowledged, Flushed, Opened, StartedCommit},
    Response,
};
use rdkafka::{
    error::KafkaError,
    producer::{BaseRecord, Producer, ThreadedProducer},
    types::RDKafkaErrorCode,
};
use std::time::Duration;
use tuple::Element;

use crate::{
    binding_info::{get_binding_info, BindingInfo},
    configuration::{AckTrackingContext, EndpointConfig, MessageFormat},
    Input, Output,
};

pub async fn run_transactions(input: &mut Input, output: &mut Output, open: Open) -> Result<()> {
    let spec = open
        .materialization
        .expect("must have a materialization spec");

    let config: EndpointConfig = serde_json::from_slice(&spec.config_json)?;
    let producer = config.to_producer()?;
    let producer_context = producer.context();

    output.send(Response {
        kind: Some(response::Kind::Opened(Opened {
            runtime_checkpoint: None,
            ..Default::default()
        })),
        ..Default::default()
    })?;

    let bindings = get_binding_info(
        &spec.bindings,
        &config.message_format,
        config.schema_registry.as_ref(),
        config.avro_logical_types,
    )
    .await?;

    let mut key_buf = Vec::new();
    let mut payload_buf = Vec::new();

    loop {
        let request = match input.read()? {
            Some(req) => req,
            None => return Ok(()),
        };

        match request.kind {
            Some(request::Kind::Flush(_)) => {
                output.send(Response {
                    kind: Some(response::Kind::Flushed(Flushed { state: None })),
                    ..Default::default()
                })?;
                tracing::debug!("wrote Flushed");
            }
            Some(request::Kind::Store(store)) => {
                let msg = msg_for_store(
                    &config.message_format,
                    &mut key_buf,
                    &mut payload_buf,
                    store,
                    &bindings,
                )?;
                producer_context.increment_pending();
                send_when_queue_has_room(&producer, msg)?;
            }
            Some(request::Kind::StartCommit(_)) => {
                // Wait for explicit delivery confirmations for all messages,
                // or fail-fast on first delivery failure.
                producer_context.wait_for_all_successful_acks(&bindings)?;

                output.send(Response {
                    kind: Some(response::Kind::StartedCommit(StartedCommit { state: None })),
                    ..Default::default()
                })?;
                tracing::debug!("wrote StartedCommit");
            }
            Some(request::Kind::Acknowledge(_)) => {
                output.send(Response {
                    kind: Some(response::Kind::Acknowledged(Acknowledged { state: None })),
                    ..Default::default()
                })?;
                tracing::debug!("wrote Acknowledged");
            }
            _ => {}
        }

        key_buf.clear();
        payload_buf.clear();
    }
}

const QUEUE_FULL_POLL_TIMEOUT: Duration = Duration::from_millis(10);

/// Enqueues `msg` on `producer`, retrying for as long as the producer's queue
/// is full.
pub fn send_when_queue_has_room(
    producer: &ThreadedProducer<AckTrackingContext>,
    mut msg: BaseRecord<'_, Vec<u8>, Vec<u8>, usize>,
) -> Result<()> {
    loop {
        match producer.send(msg) {
            Ok(_) => return Ok(()),
            Err((err, original_message)) => match err {
                KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull) => {
                    tracing::debug!("polling producer since queue is full");
                    // The producer's own polling thread may serve every
                    // delivery report, so this poll must not wait without
                    // bound for an event.
                    producer.poll(QUEUE_FULL_POLL_TIMEOUT);
                    msg = original_message;
                }
                _ => {
                    anyhow::bail!(
                        "failed to send store message to topic {}: {}",
                        original_message.topic,
                        err
                    )
                }
            },
        }
    }
}

fn msg_for_store<'a>(
    message_format: &MessageFormat,
    key_buf: &'a mut Vec<u8>,
    payload_buf: &'a mut Vec<u8>,
    store: Store,
    bindings: &'a [BindingInfo],
) -> Result<BaseRecord<'a, Vec<u8>, Vec<u8>, usize>> {
    let Store {
        binding,
        key_packed,
        values_packed,
        doc_json,
        delete,
        ..
    } = store;

    let b = &bindings[binding as usize];

    let converted_key = convert_tuple(&key_packed);
    let mut converted_values = if !values_packed.is_empty() {
        convert_tuple(&values_packed)
    } else {
        vec![]
    };
    if !doc_json.is_empty() {
        // The root document field, if selected, is always materialized as a
        // string.
        converted_values.push(serde_json::Value::String(String::from_utf8(doc_json.to_vec()).expect("doc_json must be valid UTF-8")));
    }

    Ok(match message_format {
        MessageFormat::JSON => {
            let key_doc = converted_key
                .clone()
                .into_iter()
                .enumerate()
                .map(|(i, value)| (b.field_names[i].clone(), value))
                .collect::<serde_json::Value>();

            let doc = converted_key
                .into_iter()
                .chain(converted_values)
                .enumerate()
                .map(|(i, value)| (b.field_names[i].clone(), value))
                .collect::<serde_json::Value>();

            serde_json::to_writer(&mut *key_buf, &key_doc)?;
            let mut rec = BaseRecord::with_opaque_to(&b.topic, binding as usize).key(key_buf);

            if !delete {
                serde_json::to_writer(&mut *payload_buf, &doc)?;
                rec = rec.payload(payload_buf);
            }

            rec
        }
        MessageFormat::Avro => {
            let doc = converted_key
                .into_iter()
                .chain(converted_values)
                .enumerate()
                .map(|(i, value)| (b.field_names[i].clone(), value))
                .collect::<serde_json::Value>();

            let schema = b
                .schema
                .as_ref()
                .expect("schema must be available for Avro encoding");

            key_buf.push(0);
            key_buf.extend(schema.key_schema_id.to_be_bytes());
            encode_key(key_buf, &schema.key_schema, &doc, &b.key_ptr).context("encoding key")?;
            let mut rec = BaseRecord::with_opaque_to(&b.topic, binding as usize).key(key_buf);

            if !delete {
                payload_buf.push(0);
                payload_buf.extend(schema.schema_id.to_be_bytes());
                encode(payload_buf, &schema.schema, &doc).context("encoding payload")?;
                rec = rec.payload(payload_buf);
            }

            rec
        }
    })
}

fn convert_tuple(packed: &Bytes) -> Vec<serde_json::Value> {
    tuple::unpack::<Vec<_>>(packed)
        .expect("tuple must unpack")
        .iter()
        .map(|element| match element {
            Element::Bool(v) => serde_json::json!(v),
            Element::Int(v) => serde_json::json!(v),
            Element::Float(v) => serde_json::json!(v),
            Element::Double(v) => serde_json::json!(v),
            Element::String(v) => serde_json::json!(v),
            Element::Bytes(v) => serde_json::from_slice(v).expect("bytes must be valid json"),
            Element::Nil => serde_json::json!(null),
            _ => panic!("received unexpected tuple element {:?}", element),
        })
        .collect()
}
