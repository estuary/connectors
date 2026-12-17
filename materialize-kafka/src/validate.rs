use anyhow::{Context, Result};
use futures::stream::{self, StreamExt, TryStreamExt};
use proto_flow::{
    flow::{MaterializationSpec, Projection, SerPolicy},
    materialize::{
        request::Validate,
        response::validated::{constraint, Binding, Constraint, ProjectionConstraint},
    },
};
use rdkafka::producer::Producer;

use crate::{
    binding_info::CONCURRENT_SCHEMA_REQUESTS,
    configuration::{
        EndpointConfig, FeatureFlags, MessageFormat, Resource, SchemaRegistryConfig,
        SubjectNameStrategy,
    },
    KAFKA_TIMEOUT,
};

pub async fn do_validate(req: Validate) -> Result<Vec<Binding>> {
    let config: EndpointConfig = serde_json::from_slice(&req.config_json)?;
    config.validate()?;
    let producer = config.to_producer()?;

    // Kafka connectivity check.
    producer.client()
        .fetch_metadata(None, KAFKA_TIMEOUT)
        .context("Could not connect to bootstrap server with the provided configuration. This may be due to an incorrect configuration for authentication or bootstrap servers. Double check your configuration and try again.")?;

    // Schema registry connectivity check.
    if let Some(SchemaRegistryConfig {
        endpoint,
        username,
        password,
        ..
    }) = &config.schema_registry
    {
        reqwest::Client::new()
            .get(format!("{endpoint}/config"))
            .basic_auth(username, Some(password))
            .timeout(KAFKA_TIMEOUT)
            .send()
            .await?
            .error_for_status()
            .context("Could not connect to the configured schema registry. Double check your configuration and try again.")?;
    }

    let last = req.last_materialization.as_ref();
    let flags = FeatureFlags::resolve(
        &config.advanced.feature_flags,
        last.map_or("", |last| last.created_at.as_str()),
    );

    if let (MessageFormat::Avro, Some(registry)) = (&config.message_format, &config.schema_registry)
    {
        if !flags.allow_existing_subjects {
            let http = reqwest::Client::new();
            let existing = stream::iter(new_topic_name_subjects(&req, registry)?)
                .map(|(topic, subject)| {
                    let http = &http;
                    async move {
                        let exists = subject_exists(http, registry, &subject).await?;
                        Ok::<_, anyhow::Error>(exists.then_some((topic, subject)))
                    }
                })
                .buffered(CONCURRENT_SCHEMA_REQUESTS)
                .try_collect::<Vec<_>>()
                .await?;
            if let Some((topic, subject)) = existing.into_iter().flatten().next() {
                anyhow::bail!(
                    "binding for topic {topic:?}: schema registry subject {subject} already \
                     exists, and the binding's last published spec didn't register Avro schemas \
                     under TopicNameStrategy. To register into it anyway, add \
                     allow_existing_subjects to the endpoint's advanced feature flags"
                );
            }
        }
    }

    req.resolved_bindings()
        .map(|(binding, resolved)| {
            let res: Resource = serde_json::from_slice(&binding.resource_config_json)?;
            res.record_naming()
                .with_context(|| format!("binding for topic {:?}", res.topic))?;
            let (collection, _) = resolved.with_context(|| {
                format!("binding for topic {:?} must have a collection spec", res.topic)
            })?;

            if flags.reject_key_changes {
                check_key_unchanged(last, &res.topic, &collection.key)?;
            }

            Ok(Binding {
                projection_constraints: collection
                    .projections
                    .iter()
                    .map(|p| ProjectionConstraint {
                        field: p.field.clone(),
                        constraint: Some(constraint_for_projection(
                            p,
                            &res,
                            req.last_materialization.as_ref(),
                        )),
                    })
                    .collect(),
                resource_path: vec![res.topic],
                delta_updates: true,
                case_insensitive_fields: false,
                ser_policy: Some(SerPolicy {
                    str_truncate_after: 1 << 16,
                    nested_obj_truncate_after: 1000,
                    array_truncate_after: 1000,
                }),
            })
        })
        .collect::<Result<Vec<Binding>>>()
}

/// Fails if the last materialization's binding to `topic` read a collection
/// with a key other than `key`, since the key decides each message's
/// partition.
fn check_key_unchanged(
    last: Option<&MaterializationSpec>,
    topic: &str,
    key: &[String],
) -> Result<()> {
    let last_key = last
        .and_then(|last| {
            last.resolved_all_bindings()
                .find(|(b, _)| b.resource_path[0] == topic)
        })
        .and_then(|(_, resolved)| resolved)
        .map(|(collection, _)| &collection.key);
    match last_key {
        Some(last_key) if last_key != key => anyhow::bail!(
            "binding for topic {topic:?}: the collection key changed from {last_key:?} to \
             {key:?}. The key decides each message's partition, so materialize the collection to \
             a new topic instead, or add no_reject_key_changes to the endpoint's advanced \
             feature flags to allow the change"
        ),
        _ => Ok(()),
    }
}

/// The subjects of each binding that uses [`SubjectNameStrategy::TopicName`]
/// and didn't in the last materialization, as (topic, subject) pairs.
fn new_topic_name_subjects(
    req: &Validate,
    registry: &SchemaRegistryConfig,
) -> Result<Vec<(String, String)>> {
    let strategy_of = |res: &Resource, endpoint: Option<SubjectNameStrategy>| {
        res.subject_name_strategy(endpoint.unwrap_or_default())
    };
    let last_endpoint = req
        .last_materialization
        .as_ref()
        .map(|last| serde_json::from_slice::<LastEndpointConfig>(&last.config_json))
        .transpose()
        .context("parsing the last materialization's endpoint configuration")?;
    // A materialization that wrote JSON registered no subjects.
    let last = req.last_materialization.as_ref().filter(|_| {
        matches!(
            last_endpoint,
            Some(LastEndpointConfig {
                message_format: Some(MessageFormat::Avro),
                ..
            })
        )
    });
    let last_endpoint = last_endpoint
        .and_then(|cfg| cfg.schema_registry)
        .map(|registry| registry.subject_name_strategy);

    let mut subjects = Vec::new();
    for binding in &req.bindings {
        let res: Resource = serde_json::from_slice(&binding.resource_config_json)?;
        if strategy_of(&res, Some(registry.subject_name_strategy)) != SubjectNameStrategy::TopicName
        {
            continue;
        }
        let last_res = last
            .and_then(|last| {
                last.resolved_all_bindings()
                    .find(|(b, _)| b.resource_path[0] == res.topic)
            })
            .map(|(b, _)| serde_json::from_slice::<Resource>(&b.resource_config_json))
            .transpose()?;
        if matches!(&last_res, Some(last_res)
            if strategy_of(last_res, last_endpoint) == SubjectNameStrategy::TopicName)
        {
            continue;
        }
        for suffix in ["key", "value"] {
            subjects.push((res.topic.clone(), format!("{}-{suffix}", res.topic)));
        }
    }
    Ok(subjects)
}

/// The part of an endpoint configuration that names subjects.
#[derive(serde::Deserialize)]
struct LastEndpointConfig {
    message_format: Option<MessageFormat>,
    schema_registry: Option<LastSchemaRegistryConfig>,
}

#[derive(serde::Deserialize)]
struct LastSchemaRegistryConfig {
    #[serde(default)]
    subject_name_strategy: SubjectNameStrategy,
}

async fn subject_exists(
    http: &reqwest::Client,
    registry: &SchemaRegistryConfig,
    subject: &str,
) -> Result<bool> {
    let url = format!("{}/subjects/{subject}/versions", registry.endpoint);
    let res = http
        .get(&url)
        .basic_auth(&registry.username, Some(&registry.password))
        .timeout(KAFKA_TIMEOUT)
        .send()
        .await?;
    if res.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(false);
    }
    res.error_for_status()
        .with_context(|| format!("request GET {url} failed"))?;
    Ok(true)
}

fn constraint_for_projection(
    p: &Projection,
    res: &Resource,
    last_spec: Option<&MaterializationSpec>,
) -> Constraint {
    let mut constraint = if p.is_primary_key {
        Constraint {
            r#type: constraint::Type::LocationRecommended.into(),
            reason: "Primary key locations should usually be materialized".to_string(),
            ..Default::default()
        }
    } else if p.ptr.is_empty() {
        Constraint {
            r#type: constraint::Type::FieldOptional.into(),
            reason: "The root document may be materialized".to_string(),
            ..Default::default()
        }
    } else if p.field == "flow_published_at" || !p.ptr.strip_prefix("/").unwrap().contains("/") {
        Constraint {
            r#type: constraint::Type::LocationRecommended.into(),
            reason: "Top-level locations should usually be materialized".to_string(),
            ..Default::default()
        }
    } else {
        Constraint {
            r#type: constraint::Type::FieldOptional.into(),
            reason: "This field may be materialized".to_string(),
            ..Default::default()
        }
    };

    // Continue to recommend previously selected fields even if they would have
    // otherwise been optional.
    if let Some(last_spec) = last_spec {
        let last_binding = last_spec
            .bindings
            .iter()
            .find(|b| b.resource_path[0] == res.topic);

        if let Some(last_binding) = last_binding {
            let last_field_selection = last_binding
                .field_selection
                .as_ref()
                .expect("prior binding must have field selection");

            if p.ptr.is_empty() && !last_field_selection.document.is_empty() {
                constraint = Constraint {
                    r#type: constraint::Type::LocationRecommended.into(),
                    reason: "This location is the document of the current materialization"
                        .to_string(),
            ..Default::default()
                }
            } else if last_field_selection.values.binary_search(&p.field).is_ok() {
                constraint = Constraint {
                    r#type: constraint::Type::LocationRecommended.into(),
                    reason: "This location is part of the current materialization".to_string(),
            ..Default::default()
                }
            }
        };
    };

    constraint
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto_flow::flow::{materialization_spec, CollectionSpec};
    use serde_json::json;

    fn spec(
        config: serde_json::Value,
        bindings: &[(serde_json::Value, &[&str])],
    ) -> MaterializationSpec {
        MaterializationSpec {
            config_json: config.to_string().into(),
            bindings: bindings
                .iter()
                .map(|(resource, key)| materialization_spec::Binding {
                    resource_config_json: resource.to_string().into(),
                    resource_path: vec![resource["topic"].as_str().unwrap().to_string()],
                    collection: Some(
                        CollectionSpec {
                            key: key.iter().map(|k| k.to_string()).collect(),
                            ..Default::default()
                        }
                        .into(),
                    ),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn test_check_key_unchanged() {
        let last = spec(json!({}), &[(json!({"topic": "orders"}), &["/id"])]);
        assert!(check_key_unchanged(None, "orders", &["/other".into()]).is_ok());
        assert!(check_key_unchanged(Some(&last), "orders", &["/id".into()]).is_ok());
        assert!(check_key_unchanged(Some(&last), "new", &["/other".into()]).is_ok());
        insta::assert_snapshot!(check_key_unchanged(
            Some(&last),
            "orders",
            &["/id".into(), "/region".into()]
        )
        .unwrap_err()
        .to_string());

        // A disabled binding, and a spec whose bindings index its collections.
        let mut disabled = last.clone();
        disabled.inactive_bindings = std::mem::take(&mut disabled.bindings);
        let mut indirect = last.clone();
        indirect.linked_collections = vec![indirect.bindings[0].collection.take().unwrap()];
        for last in [disabled, indirect] {
            assert!(check_key_unchanged(Some(&last), "orders", &["/region".into()]).is_err());
        }
    }

    #[test]
    fn test_new_topic_name_subjects() {
        let registry = |strategy: &str| {
            json!({"message_format": "Avro", "schema_registry": {"endpoint": "http://localhost:8081",
                "username": "user", "password": "password", "subject_name_strategy": strategy}})
        };
        let bindings = [
            (json!({"topic": "a"}), &["/id"][..]),
            (
                json!({"topic": "b", "subject_name_strategy": "TopicNameStrategy"}),
                &["/id"][..],
            ),
            (
                json!({"topic": "c", "subject_name_strategy": "Unique"}),
                &["/id"][..],
            ),
        ];
        let subjects = |config: serde_json::Value, last: Option<MaterializationSpec>| {
            let registry: SchemaRegistryConfig =
                serde_json::from_value(config["schema_registry"].clone()).unwrap();
            let req = Validate {
                bindings: spec(json!({}), &bindings)
                    .bindings
                    .into_iter()
                    .map(|b| proto_flow::materialize::request::validate::Binding {
                        resource_config_json: b.resource_config_json,
                        ..Default::default()
                    })
                    .collect(),
                last_materialization: last,
                ..Default::default()
            };
            new_topic_name_subjects(&req, &registry)
                .unwrap()
                .into_iter()
                .map(|(_, subject)| subject)
                .collect::<Vec<_>>()
        };

        // A new task names subjects for every binding that resolves to TopicNameStrategy.
        assert_eq!(
            subjects(registry("TopicNameStrategy"), None),
            ["a-key", "a-value", "b-key", "b-value"]
        );
        assert_eq!(subjects(registry("Unique"), None), ["b-key", "b-value"]);
        // A binding that already used TopicNameStrategy has registered its subjects.
        assert_eq!(
            subjects(
                registry("TopicNameStrategy"),
                Some(spec(registry("Unique"), &bindings))
            ),
            ["a-key", "a-value"]
        );
        assert!(subjects(
            registry("TopicNameStrategy"),
            Some(spec(registry("TopicNameStrategy"), &bindings))
        )
        .is_empty());
        // One whose last materialization wrote JSON has registered nothing.
        let mut json_config = registry("TopicNameStrategy");
        json_config["message_format"] = json!("JSON");
        assert_eq!(
            subjects(
                registry("TopicNameStrategy"),
                Some(spec(json_config, &bindings))
            ),
            ["a-key", "a-value", "b-key", "b-value"]
        );
        // One that was disabled since has.
        let mut disabled = spec(registry("TopicNameStrategy"), &bindings);
        disabled.inactive_bindings = std::mem::take(&mut disabled.bindings);
        assert!(subjects(registry("TopicNameStrategy"), Some(disabled)).is_empty());
    }
}
