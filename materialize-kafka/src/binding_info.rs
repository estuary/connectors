use crate::configuration::{MessageFormat, SchemaRegistryConfig};
use anyhow::{Context, Result};
use doc::{shape::ObjProperty, Shape};
use json::{ptr::Token, Pointer};
use futures::stream::{self, StreamExt};
use json::schema::{
    self,
    types::{self},
};
use proto_flow::flow::{
    inference, materialization_spec::Binding, CollectionSpec, MaterializationSpec, Projection,
};
use reqwest::Client;
use serde::Deserialize;
use xxhash_rust::xxh3::xxh3_64;

const CONCURRENT_SCHEMA_REQUESTS: usize = 10;

pub struct BindingInfo {
    pub topic: String,
    pub schema: Option<BindingSchema>,
    pub key_ptr: Vec<Pointer>,
    pub field_names: Vec<String>,
}

pub struct BindingSchema {
    pub key_schema: avro::Schema,
    pub key_schema_id: u32,
    pub schema: avro::Schema,
    pub schema_id: u32,
}

pub async fn get_binding_info(
    spec: &MaterializationSpec,
    message_format: &MessageFormat,
    schema_registry_config: Option<&SchemaRegistryConfig>,
    avro_logical_types: bool,
) -> Result<Vec<BindingInfo>> {
    let computed = spec
        .resolved_bindings()
        .map(|(binding, resolved)| {
            let (collection, _) = resolved.with_context(|| {
                format!(
                    "binding {:?} must have a collection spec",
                    binding.resource_path
                )
            })?;
            binding_info(binding, collection, avro_logical_types)
        })
        .collect::<Result<Vec<_>>>()?;

    if matches!(message_format, MessageFormat::JSON) {
        return Ok(computed
            .into_iter()
            .map(|binding| BindingInfo {
                topic: binding.topic,
                schema: None,
                key_ptr: binding.key_ptr,
                field_names: binding.field_names,
            })
            .collect());
    }

    let http = Client::new();
    let cfg =
        schema_registry_config.expect("schema registry config must be provided for Avro encoding");

    // Get the schema ID for each binding, registering it if necessary. The
    // subject name is synthesized from a hash of the schema itself, and uses
    // what amounts to a TopicRecordNameStrategy, where the record name is the
    // hash of the schema. In this way a schema change is treated as a new type
    // of record.
    let schema_ids = stream::iter(
        computed
            .iter()
            .map(|binding| {
                let key_schema = binding.key_schema.clone();
                let schema = binding.schema.clone();
                let http = http.clone();
                let SchemaRegistryConfig {
                    endpoint,
                    username,
                    password,
                } = cfg.clone();

                async move {
                    let mut key_and_sch = [0; 2];
                    for (idx, sch) in [key_schema, schema].iter().enumerate() {
                        // Parsing Canonical Form strips logicalType
                        // annotations, so a schema carrying them is
                        // registered as serialized.
                        let schema_str = if avro_logical_types {
                            serde_json::to_string(sch)?
                        } else {
                            sch.canonical_form()
                        };
                        let subject = subject_for_schema(&binding.topic, &schema_str);
                        let schema_id = upsert_schema(
                            http.clone(),
                            &endpoint,
                            &username,
                            &password,
                            &subject,
                            &schema_str,
                        )
                        .await?;

                        key_and_sch[idx] = schema_id;
                    }

                    Ok((key_and_sch[0], key_and_sch[1]))
                }
            })
            .collect::<Vec<_>>(),
    )
    .buffered(CONCURRENT_SCHEMA_REQUESTS)
    .collect::<Vec<_>>()
    .await
    .into_iter()
    .collect::<Result<Vec<_>>>()?;

    Ok(computed
        .into_iter()
        .zip(schema_ids)
        .map(|(binding, (key_schema_id, schema_id))| BindingInfo {
            topic: binding.topic,
            schema: Some(BindingSchema {
                key_schema: binding.key_schema,
                key_schema_id,
                schema: binding.schema,
                schema_id,
            }),
            key_ptr: binding.key_ptr,
            field_names: binding.field_names,
        })
        .collect())
}

fn subject_for_schema(topic: &str, schema_str: &str) -> String {
    let schema_hash = xxh3_64(schema_str.as_bytes());
    format!("{}-{:016x}", topic, schema_hash)
}

#[derive(Deserialize, Debug)]
struct SchemaId {
    id: u32,
}

async fn upsert_schema(
    http: Client,
    endpoint: &str,
    username: &str,
    password: &str,
    subject: &str,
    schema_str: &str,
) -> Result<u32> {
    let url = format!("{}/subjects/{}/versions?normalize=true", endpoint, subject);

    let res = http
        .post(&url)
        .basic_auth(username, Some(&password))
        .json(&serde_json::json!({
            "schema": schema_str,
            "schemaType": "AVRO"
        }))
        .send()
        .await?;

    if !res.status().is_success() {
        let status = res.status();
        let body = res.text().await?;
        anyhow::bail!(
            "request POST {} failed with status {}: {}",
            url,
            status,
            body
        );
    }

    let res: SchemaId = res.json().await?;
    Ok(res.id)
}

struct ComputedBinding {
    topic: String,
    key_schema: avro::Schema,
    schema: avro::Schema,
    key_ptr: Vec<Pointer>,
    field_names: Vec<String>,
}

fn binding_info(
    binding: &Binding,
    collection: &CollectionSpec,
    avro_logical_types: bool,
) -> Result<ComputedBinding> {
    let field_selection = binding.field_selection.to_owned().unwrap();
    let mut fields: Vec<String> = field_selection
        .keys
        .iter()
        .chain(field_selection.values.clone().iter())
        .map(|f| f.to_owned())
        .collect();
    if !field_selection.document.is_empty() {
        fields.push(field_selection.document);
    }

    let collection_schema = if collection.read_schema_json.is_empty() {
        &collection.write_schema_json
    } else {
        &collection.read_schema_json
    };

    let json_schema = doc::validation::build_bundle(collection_schema)?;
    let validator = doc::Validator::new(json_schema)?;
    let collection_shape = Shape::infer(validator.schema(), validator.schema_index());
    let collection_locations = collection_shape.locations();
    let collection_projections = &collection.projections;

    // The fields in the schema must be sorted to match the ordering of
    // constructed values for Avro serialization to work.
    let mut fields_sorted = fields.clone();
    fields_sorted.sort();

    // Create a Shape based on the selected fields and their projections which
    // will be used to generate an appropriate schema.
    let mut shape = Shape::nothing();
    shape.type_ = schema::types::OBJECT;
    shape.object.properties = fields_sorted
        .iter()
        .map(|field| {
            let (shape, is_required) = field_to_shape(
                field,
                collection_projections,
                &collection_shape,
                &collection_locations,
                avro_logical_types,
            );

            ObjProperty {
                name: field.clone().into(),
                is_property: true,
                is_required,
                shape,
            }
        })
        .collect();

    let key_ptr = field_selection
        .keys
        .iter()
        .map(|k| {
            // The selected key fields are treated as unescaped strings. For
            // example, a key field like `some/nested~1key` is taken directly as
            // a property named "some/nested~1key" with that pointer rather than
            // unescaping the ~1 into a nested pointer of ("some", "nested/key").
            let mut ptr = Pointer::empty();
            ptr.push(Token::from_str(k));
            ptr
        })
        .collect::<Vec<Pointer>>();

    let key_schema = avro::key_to_avro(&key_ptr, shape.clone());
    let schema = avro::shape_to_avro(shape);

    Ok(ComputedBinding {
        topic: binding.resource_path[0].to_string(),
        key_schema,
        schema,
        key_ptr,
        field_names: fields,
    })
}

/// Returns the shape of a selected field and whether it is required.
///
/// The shape is built from the projection's inference, whatever the field's name. Projection
/// inference doesn't describe nested properties or items, so for an object or an array the shape is
/// instead copied from the collection schema at the projection's location.
///
/// When `avro_logical_types` is false, the shape of a field named for a location the
/// collection schema declares is copied from that location, and other scalar fields ignore the
/// format in their inference. This preserves backwards compatible behavior for these tasks.
fn field_to_shape(
    field: &str,
    collection_projections: &[Projection],
    collection_shape: &Shape,
    collection_locations: &[(Pointer, bool, &Shape, doc::shape::location::Exists)],
    avro_logical_types: bool,
) -> (Shape, bool) {
    if !avro_logical_types {
        let name_ptr = Pointer::from_str(field);
        if let Ok(idx) =
            collection_locations.binary_search_by_key(&name_ptr, |(loc_ptr, ..)| loc_ptr.clone())
        {
            let (_, _, shape, exists) = collection_locations[idx];
            return (shape.to_owned(), exists.must());
        }
    }

    let projection = match collection_projections
        .binary_search_by_key(&field, |projection| projection.field.as_str())
    {
        Ok(idx) => &collection_projections[idx],
        Err(_) => panic!("projection for field {} not found", field),
    };

    let mut shape = Shape::nothing();
    let inference = projection.inference.to_owned().unwrap();

    if let Some(inf) = &inference.string {
        if !inf.content_encoding.is_empty() {
            shape.string.content_encoding = Some(inf.content_encoding.clone().into());
        }
        if !inf.content_type.is_empty() {
            shape.string.content_encoding = Some(inf.content_type.clone().into());
        }
        if avro_logical_types && !inf.format.is_empty() {
            shape.string.format =
                serde_json::from_value(serde_json::Value::String(inf.format.clone()))
                    .expect("projection format must be a known JSON Schema format");
        }
        if inf.max_length > 0 {
            shape.string.max_length = Some(inf.max_length);
        }
    }

    if let Some(inf) = inference.numeric {
        if inf.has_maximum {
            shape.numeric.maximum = Some(inf.maximum.into());
        }
        if inf.has_minimum {
            shape.numeric.minimum = Some(inf.minimum.into());
        }
    }

    if !inference.title.is_empty() {
        shape.title = Some(inference.title.clone().into());
    }

    if !inference.description.is_empty() {
        shape.description = Some(inference.description.clone().into());
    }

    if !inference.default_json.is_empty() {
        let val: serde_json::Value =
            serde_json::from_slice(&inference.default_json).expect("default must be valid JSON");
        shape.default = Some(Box::new((val, None)));
    }

    if projection.ptr.is_empty() {
        // Root document projection, which is always serialized as a string.
        shape.type_ = types::STRING;
        return (shape, true);
    }

    shape.type_ = inference.types.iter().fold(types::INVALID, |acc, ty| {
        acc | types::Set::for_type_name(&ty.to_lowercase()).unwrap()
    });

    // A single object or array type, nullable or not, is copied from the
    // collection schema at the projection's location.
    if matches!(shape.type_ - types::NULL, types::OBJECT | types::ARRAY) {
        let ptr = &projection.ptr;
        let (shape, exists) = collection_shape.locate(&Pointer::from_str(ptr));
        assert!(!exists.cannot(), "no shape for field {field} at {ptr}");
        return (shape.to_owned(), exists.must());
    }

    (shape, inference.exists() == inference::Exists::Must)
}

#[cfg(test)]
mod tests {
    use super::*;
    use inference::Exists::{May, Must};
    use proto_flow::flow::{materialization_spec, FieldSelection, Inference};

    fn projection(field: &str, ptr: &str, types: &[&str], exists: inference::Exists) -> Projection {
        Projection {
            field: field.to_string(),
            ptr: ptr.to_string(),
            inference: Some(Inference {
                types: types.iter().map(|t| t.to_string()).collect(),
                exists: exists as i32,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn date_time(mut projection: Projection) -> Projection {
        projection.inference.as_mut().unwrap().string = Some(inference::String {
            format: "date-time".to_string(),
            ..Default::default()
        });
        projection
    }

    #[test]
    fn test_projections() {
        let computed = projections_binding_info(true);
        insta::assert_snapshot!(serde_json::to_string_pretty(&computed.schema).unwrap());
    }

    #[test]
    fn test_projections_no_avro_logical_types() {
        let computed = projections_binding_info(false);
        // Without logical types the schema is registered in Parsing Canonical
        // Form, so that is what consumers of the topic see.
        let registered: serde_json::Value =
            serde_json::from_str(&computed.schema.canonical_form()).unwrap();
        insta::assert_snapshot!(serde_json::to_string_pretty(&registered).unwrap());
    }

    fn projections_binding_info(avro_logical_types: bool) -> ComputedBinding {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "id": { "type": "integer" },
                "label": { "type": "string" },
                "stamp": { "type": "string", "format": "date-time" },
                "nestedObj": {
                    "type": "object",
                    "properties": { "inner": { "type": "string" } },
                    "required": ["inner"]
                },
                "tagList": { "type": "array", "items": { "type": "string" } },
                "multi": { "type": ["integer", "string"] },
                "someMap": {
                    "type": "object",
                    "additionalProperties": {
                        "type": "object",
                        "properties": { "inner": { "type": "string" } },
                        "required": ["inner"]
                    }
                },
                "patMap": {
                    "type": "object",
                    "patternProperties": {
                        "^k": { "type": "array", "items": { "type": "string" } }
                    }
                },
                "rows": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": { "n": { "type": "integer" } }
                    }
                },
                "slash/obj": {
                    "type": "object",
                    "properties": { "x": { "type": "boolean" } }
                }
            },
            "additionalProperties": { "type": "string", "format": "date-time" },
            "required": ["id", "nestedObj"]
        });

        let mut projections = vec![
            // Fields named for their locations.
            projection("id", "/id", &["integer"], Must),
            projection("label", "/label", &["string"], May),
            date_time(projection("stamp", "/stamp", &["string"], May)),
            projection("nestedObj", "/nestedObj", &["object"], Must),
            projection("tagList", "/tagList", &["array"], May),
            projection("multi", "/multi", &["integer", "string"], May),
            projection("someMap", "/someMap", &["object"], May),
            projection("patMap", "/patMap", &["object"], May),
            projection("rows", "/rows", &["array"], May),
            // Not a valid Avro name, so it's encoded in _flow_extra.
            projection("slash~1obj", "/slash~1obj", &["object"], May),
            // A user-defined projection named for a location the schema
            // doesn't declare, covered by additionalProperties.
            date_time(projection("extraStamp", "/extraStamp", &["string"], May)),
            // User-defined projections that give a location a different name.
            projection("label_alias", "/label", &["string"], May),
            projection("nested_obj", "/nestedObj", &["object"], Must),
            projection("tag_list", "/tagList", &["array"], May),
            projection("multi_alias", "/multi", &["integer", "string"], May),
            projection("known_key", "/someMap/knownKey", &["object"], May),
            projection("pat_key", "/patMap/k1", &["array"], May),
            projection("first_row", "/rows/0", &["object"], May),
        ];
        projections.sort_by(|a, b| a.field.cmp(&b.field));

        let collection = CollectionSpec {
            name: "acmeCo/collection".to_string(),
            write_schema_json: serde_json::to_vec(&schema).unwrap().into(),
            key: vec!["/id".to_string()],
            projections,
            ..Default::default()
        };

        let binding = materialization_spec::Binding {
            resource_path: vec!["topic".to_string()],
            field_selection: Some(FieldSelection {
                keys: vec!["id".to_string()],
                values: [
                    "extraStamp",
                    "first_row",
                    "known_key",
                    "label_alias",
                    "multi_alias",
                    "nested_obj",
                    "pat_key",
                    "slash~1obj",
                    "stamp",
                    "tag_list",
                ]
                .iter()
                .map(|f| f.to_string())
                .collect(),
                ..Default::default()
            }),
            ..Default::default()
        };

        let computed = binding_info(&binding, &collection, avro_logical_types).unwrap();

        // The transactor builds documents keyed by field name, so the renamed
        // fields must encode against the schema under those names.
        let doc = serde_json::json!({
            "id": 1,
            "extraStamp": "2026-01-02T03:04:05Z",
            "first_row": { "n": 2 },
            "known_key": { "inner": "a value" },
            "label_alias": "a label",
            "multi_alias": 3,
            "nested_obj": { "inner": "a value" },
            "pat_key": ["one"],
            "slash~1obj": { "x": true },
            "stamp": "2026-01-02T03:04:05Z",
            "tag_list": ["one", "two"]
        });
        let mut buf = Vec::new();
        avro::encode(&mut buf, &computed.schema, &doc).unwrap();

        computed
    }
}
