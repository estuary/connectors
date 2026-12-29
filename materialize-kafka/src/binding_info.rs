use crate::configuration::{
    MessageFormat, RecordNaming, Resource, SchemaRegistryConfig, SubjectNameStrategy,
};
use crate::evolve;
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

pub(crate) const CONCURRENT_SCHEMA_REQUESTS: usize = 10;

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

/// Tasks created on or after this date, a UTC date in the same form as a
/// spec's `created_at`, name a binding's Avro records after its collection
/// when the binding doesn't configure a name.
const COLLECTION_RECORD_NAMES_FROM: &str = "2027-01-01";

pub async fn get_binding_info(
    spec: &MaterializationSpec,
    message_format: &MessageFormat,
    schema_registry_config: Option<&SchemaRegistryConfig>,
    avro_logical_types: bool,
) -> Result<Vec<BindingInfo>> {
    let computed = compute_bindings(spec, message_format, avro_logical_types)?;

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

    let http = Client::builder().timeout(crate::KAFKA_TIMEOUT).build()?;
    let cfg =
        schema_registry_config.expect("schema registry config must be provided for Avro encoding");

    // Get the schema ID for each binding, registering it if necessary.
    let registered = stream::iter(
        computed
            .into_iter()
            .zip(spec.bindings.iter())
            .map(|(binding, spec_binding)| {
                let http = http.clone();
                let cfg = cfg.clone();

                async move {
                    let resource: Resource =
                        serde_json::from_slice(&spec_binding.resource_config_json)
                            .context("parsing resource configuration")?;
                    let strategy = resource.subject_name_strategy(cfg.subject_name_strategy);

                    let mut schemas = Vec::with_capacity(2);
                    for (suffix, sch) in [("key", binding.key_schema), ("value", binding.schema)] {
                        let (sch, subject, schema_str) = match strategy {
                            SubjectNameStrategy::Unique => {
                                let schema_str = unique_schema_str(&sch, avro_logical_types)?;
                                let subject = subject_for_schema(&binding.topic, &schema_str);
                                (sch, subject, schema_str)
                            }
                            SubjectNameStrategy::TopicName => {
                                let subject = format!("{}-{suffix}", binding.topic);
                                let sch = next_version(&http, &cfg, &subject, sch).await?;
                                if suffix == "key" {
                                    check_key_schema(&subject, &sch)?;
                                }
                                let schema_str = evolve::registry_json(&sch, avro_logical_types);
                                (sch, subject, schema_str)
                            }
                        };
                        let schema_id = upsert_schema(&http, &cfg, &subject, &schema_str).await?;
                        schemas.push((sch, schema_id));
                    }
                    let (schema, schema_id) = schemas.pop().unwrap();
                    let (key_schema, key_schema_id) = schemas.pop().unwrap();

                    Ok(BindingInfo {
                        topic: binding.topic,
                        schema: Some(BindingSchema {
                            key_schema,
                            key_schema_id,
                            schema,
                            schema_id,
                        }),
                        key_ptr: binding.key_ptr,
                        field_names: binding.field_names,
                    })
                }
            })
            .collect::<Vec<_>>(),
    )
    .buffered(CONCURRENT_SCHEMA_REQUESTS)
    .collect::<Vec<_>>()
    .await;

    registered.into_iter().collect()
}

/// The text of `schema` as a [`SubjectNameStrategy::Unique`] subject holds
/// it, which also names the subject.
fn unique_schema_str(schema: &avro::Schema, avro_logical_types: bool) -> Result<String> {
    // Parsing Canonical Form strips logicalType annotations, so a schema
    // carrying them is registered as serialized.
    Ok(if avro_logical_types {
        serde_json::to_string(schema)?
    } else {
        schema.canonical_form()
    })
}

fn subject_for_schema(topic: &str, schema_str: &str) -> String {
    let schema_hash = xxh3_64(schema_str.as_bytes());
    format!("{}-{:016x}", topic, schema_hash)
}

#[derive(Deserialize, Debug)]
struct SchemaId {
    id: u32,
}

#[derive(Deserialize, Debug)]
struct SubjectVersion {
    schema: String,
    #[serde(default, rename = "schemaType")]
    schema_type: Option<String>,
}

/// Fails unless `schema` has the shape that encoding a message key requires:
/// a record whose first field is the record of key components.
fn check_key_schema(subject: &str, schema: &avro::Schema) -> Result<()> {
    let components = match schema {
        avro::Schema::Record(record) => record
            .fields
            .first()
            .filter(|field| field.name == avro::FLOW_KEY_NAME),
        _ => None,
    };
    if !matches!(components, Some(field) if matches!(field.schema, avro::Schema::Record(_))) {
        anyhow::bail!(
            "schema registry subject {subject} holds key schemas that the connector can't \
             write message keys under. Materialize the collection to a new topic, or delete \
             the subject"
        );
    }
    Ok(())
}

/// The schema to register as the next version of `subject`, which is `next`
/// evolved from the subject's latest version, or `next` alone for a new
/// subject.
pub async fn next_version(
    http: &Client,
    cfg: &SchemaRegistryConfig,
    subject: &str,
    next: avro::Schema,
) -> Result<avro::Schema> {
    Ok(match latest_schema(http, cfg, subject).await? {
        Some(prior) => evolve::evolve(&prior, next),
        None => evolve::finalize(next),
    })
}

/// The latest schema of `subject`, or None if the subject doesn't exist.
async fn latest_schema(
    http: &Client,
    cfg: &SchemaRegistryConfig,
    subject: &str,
) -> Result<Option<avro::Schema>> {
    let url = format!("{}/subjects/{}/versions/latest", cfg.endpoint, subject);
    let res = http
        .get(&url)
        .basic_auth(&cfg.username, Some(&cfg.password))
        .send()
        .await?;

    if res.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    } else if !res.status().is_success() {
        let status = res.status();
        let body = res.text().await?;
        anyhow::bail!("request GET {url} failed with status {status}: {body}");
    }

    let version: SubjectVersion = res.json().await?;
    if let Some(schema_type) = version.schema_type.filter(|t| t != "AVRO") {
        anyhow::bail!("subject {subject} holds {schema_type} schemas, not Avro");
    }
    let schema = avro::Schema::parse_str(&version.schema)
        .with_context(|| format!("parsing the latest schema of subject {subject}"))?;
    Ok(Some(schema))
}

pub async fn upsert_schema(
    http: &Client,
    cfg: &SchemaRegistryConfig,
    subject: &str,
    schema_str: &str,
) -> Result<u32> {
    let url = format!(
        "{}/subjects/{}/versions?normalize=true",
        cfg.endpoint, subject
    );

    let res = http
        .post(&url)
        .basic_auth(&cfg.username, Some(&cfg.password))
        .json(&serde_json::json!({
            "schema": schema_str,
            "schemaType": "AVRO"
        }))
        .send()
        .await?;

    if res.status() == reqwest::StatusCode::CONFLICT {
        let body = res.text().await?;
        anyhow::bail!(
            "the schema registry rejected the new schema of subject {subject} as incompatible \
             with its earlier versions: {body}. Relax the subject's compatibility level, and the \
             task registers the schema when it next restarts"
        );
    } else if !res.status().is_success() {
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

/// Builds each binding's key and value Avro schemas and field layout.
pub fn compute_bindings(
    spec: &MaterializationSpec,
    message_format: &MessageFormat,
    avro_logical_types: bool,
) -> Result<Vec<ComputedBinding>> {
    spec.resolved_bindings()
        .map(|(binding, resolved)| {
            let (collection, _) = resolved.with_context(|| {
                format!(
                    "binding {:?} must have a collection spec",
                    binding.resource_path
                )
            })?;
            let record_name = match message_format {
                MessageFormat::Avro => record_name(binding, collection, &spec.created_at)?,
                MessageFormat::JSON => None,
            };
            binding_info(
                binding,
                collection,
                record_name.as_ref(),
                avro_logical_types,
            )
            .with_context(|| format!("binding for topic {:?}", binding.resource_path[0]))
        })
        .collect()
}

/// The fullname of a binding's top-level Avro record, or None to name it
/// `root`. `created_at` is the task's creation date as its spec carries it.
/// An empty date orders before the cutoff, so a spec without one keeps `root`.
fn record_name(
    binding: &Binding,
    collection: &CollectionSpec,
    created_at: &str,
) -> Result<Option<avro::RecordName>> {
    let resource: Resource = serde_json::from_slice(&binding.resource_config_json)
        .context("parsing resource configuration")?;
    match resource.record_naming()? {
        RecordNaming::Named(name) => Ok(Some(name)),
        RecordNaming::Legacy => Ok(None),
        // Dates in this form are fixed-width, so they order as strings.
        RecordNaming::Default if created_at < COLLECTION_RECORD_NAMES_FROM => Ok(None),
        RecordNaming::Default => Ok(Some(collection_record_name(&collection.name))),
    }
}

/// Namespace prefix of every collection-derived record name. Consumers often
/// map a namespace onto a package, so it starts with a domain Estuary owns.
const COLLECTION_NAMESPACE_PREFIX: &str = "dev.estuary";

/// Maps a collection name to an Avro fullname. The collection's final path
/// segment is the record name, and the segments before it follow
/// [`COLLECTION_NAMESPACE_PREFIX`] as the namespace. Namespace segments are
/// lowercased and keep only ASCII letters and digits, as Java package names
/// conventionally do.
fn collection_record_name(collection: &str) -> avro::RecordName {
    let (name, namespace) = collection
        .rsplit_once('/')
        .map_or((collection, ""), |(namespace, name)| (name, namespace));

    let namespace = namespace.split('/').filter_map(|segment| {
        let part: String = segment
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .map(|c| c.to_ascii_lowercase())
            .collect();
        (!part.is_empty()).then(|| valid_start(part))
    });

    let name = valid_start(
        name.chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect(),
    );

    let fullname = std::iter::once(COLLECTION_NAMESPACE_PREFIX.to_string())
        .chain(namespace)
        .chain(std::iter::once(name))
        .collect::<Vec<_>>()
        .join(".");

    avro::RecordName::new(&fullname)
        .expect("every segment is a valid Avro name, so the fullname is too")
}

/// Prefixes `_` to `part` if it is empty or starts with a digit, either of
/// which Avro forbids in a name.
fn valid_start(mut part: String) -> String {
    if part.is_empty() || part.starts_with(|c: char| c.is_ascii_digit()) {
        part.insert(0, '_');
    }
    part
}

pub struct ComputedBinding {
    topic: String,
    key_schema: avro::Schema,
    schema: avro::Schema,
    key_ptr: Vec<Pointer>,
    field_names: Vec<String>,
}

fn binding_info(
    binding: &Binding,
    collection: &CollectionSpec,
    record_name: Option<&avro::RecordName>,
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

    let (key_schema, schema) = match record_name {
        Some(name) => (
            avro::key_to_avro_named(name, &key_ptr, shape.clone())?,
            avro::shape_to_avro_named(name, shape)?,
        ),
        None => (
            avro::key_to_avro(&key_ptr, shape.clone()),
            avro::shape_to_avro(shape),
        ),
    };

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

    fn binding(resource: serde_json::Value) -> Binding {
        Binding {
            resource_config_json: serde_json::to_vec(&resource).unwrap().into(),
            ..Default::default()
        }
    }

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

        let computed = binding_info(&binding, &collection, None, avro_logical_types).unwrap();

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

    fn collection(name: &str) -> CollectionSpec {
        CollectionSpec {
            name: name.to_string(),
            ..Default::default()
        }
    }

    fn fullname(name: Option<avro::RecordName>) -> Option<String> {
        name.map(|n| n.fullname(None))
    }

    #[test]
    fn test_collection_record_name() {
        for (collection, expected) in [
            ("acmeCo/prod/orders", "dev.estuary.acmeco.prod.orders"),
            (
                "acme-co/prod_eu/orders-v2",
                "dev.estuary.acmeco.prodeu.orders_v2",
            ),
            (
                "acmeCo/v1.2/2024/orders",
                "dev.estuary.acmeco.v12._2024.orders",
            ),
            ("acmeCo/-_-/orders", "dev.estuary.acmeco.orders"),
            ("naïveCo/2024.orders", "dev.estuary.naveco._2024_orders"),
            ("acmeCo/naïve", "dev.estuary.acmeco.na_ve"),
            ("acmeCo/_flow_key", "dev.estuary.acmeco._flow_key"),
            ("orders", "dev.estuary.orders"),
        ] {
            assert_eq!(
                collection_record_name(collection).fullname(None),
                expected,
                "collection {collection}"
            );
        }
    }

    #[test]
    fn test_record_name() {
        let unnamed = binding(serde_json::json!({"topic": "orders"}));
        let empty = binding(serde_json::json!({"topic": "orders", "avro_record_name": ""}));
        let named = binding(
            serde_json::json!({"topic": "orders", "avro_record_name": "com.acme.orders.Order"}),
        );
        let legacy = binding(serde_json::json!({"topic": "orders", "avro_record_name": "root"}));
        let coll = collection("acmeCo/prod/orders");

        for (binding, created_at, expected) in [
            (&unnamed, "", None),
            (&unnamed, "2026-12-31", None),
            (
                &unnamed,
                "2027-01-01",
                Some("dev.estuary.acmeco.prod.orders"),
            ),
            (&empty, "2026-12-31", None),
            (&empty, "2027-01-01", Some("dev.estuary.acmeco.prod.orders")),
            (&named, "", Some("com.acme.orders.Order")),
            (&named, "2026-12-31", Some("com.acme.orders.Order")),
            (&named, "2027-01-01", Some("com.acme.orders.Order")),
            (&legacy, "", None),
            (&legacy, "2027-01-01", None),
        ] {
            assert_eq!(
                fullname(record_name(binding, &coll, created_at).unwrap()).as_deref(),
                expected,
                "created_at {created_at:?}"
            );
        }
    }

    #[test]
    fn test_record_name_invalid() {
        let invalid = binding(
            serde_json::json!({"topic": "orders", "avro_record_name": "com.acme.orders-v2"}),
        );
        let err = record_name(&invalid, &collection("acmeCo/orders"), "2027-01-01").unwrap_err();
        insta::assert_snapshot!(err.to_string());
    }

    /// A spec created on `created_at` whose one binding, configured by
    /// `resource`, selects the objects `/a` and `/a_b`. Under a flat record
    /// name both nested records are named `<name>_a_b`.
    fn spec(created_at: &str, resource: serde_json::Value) -> MaterializationSpec {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "id": { "type": "integer" },
                "a": {
                    "type": "object",
                    "properties": {
                        "b": {
                            "type": "object",
                            "properties": { "x": { "type": "integer" } },
                            "required": ["x"],
                            "additionalProperties": false
                        }
                    },
                    "required": ["b"],
                    "additionalProperties": false
                },
                "a_b": {
                    "type": "object",
                    "properties": { "y": { "type": "string" } },
                    "required": ["y"],
                    "additionalProperties": false
                }
            },
            "required": ["id", "a", "a_b"],
            "additionalProperties": false
        });
        let collection = CollectionSpec {
            name: "acmeCo/orders".to_string(),
            write_schema_json: serde_json::to_vec(&schema).unwrap().into(),
            key: vec!["/id".to_string()],
            projections: vec![
                projection("a", "/a", &["object"], Must),
                projection("a_b", "/a_b", &["object"], Must),
                projection("id", "/id", &["integer"], Must),
            ],
            ..Default::default()
        };
        MaterializationSpec {
            created_at: created_at.to_string(),
            bindings: vec![materialization_spec::Binding {
                resource_config_json: serde_json::to_vec(&resource).unwrap().into(),
                resource_path: vec!["orders".to_string()],
                collection: Some(collection.into()),
                field_selection: Some(FieldSelection {
                    keys: vec!["id".to_string()],
                    values: vec!["a".to_string(), "a_b".to_string()],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn record_fullname(schema: &avro::Schema) -> String {
        match schema {
            avro::Schema::Record(record) => record.name.fullname(None),
            other => panic!("expected a record, got {other:?}"),
        }
    }

    #[test]
    fn test_compute_bindings_names() {
        let unnamed = serde_json::json!({"topic": "orders"});
        let legacy = serde_json::json!({"topic": "orders", "avro_record_name": "root"});
        for (created_at, resource, format) in [
            ("", &unnamed, MessageFormat::Avro),
            ("2027-01-01", &legacy, MessageFormat::Avro),
            ("2027-01-01", &unnamed, MessageFormat::JSON),
        ] {
            let computed = compute_bindings(&spec(created_at, resource.clone()), &format, true)
                .unwrap()
                .remove(0);
            assert_eq!(
                (
                    record_fullname(&computed.schema),
                    record_fullname(&computed.key_schema)
                ),
                ("root".to_string(), "root.Key".to_string()),
                "created_at {created_at:?}, resource {resource}"
            );
        }
    }

    #[test]
    fn test_compute_bindings_duplicate_names() {
        let named = serde_json::json!({"topic": "orders", "avro_record_name": "com.acme.Order"});
        let err = compute_bindings(&spec("", named), &MessageFormat::Avro, true)
            .err()
            .unwrap();
        insta::assert_snapshot!(format!("{err:#}"));
    }

    #[test]
    fn test_record_naming_invalid() {
        for name in ["string", "com.acme.orders-v2"] {
            let resource: Resource = serde_json::from_value(
                serde_json::json!({"topic": "orders", "avro_record_name": name}),
            )
            .unwrap();
            assert!(resource.record_naming().is_err(), "name {name:?}");
        }
        let resource: Resource = serde_json::from_value(
            serde_json::json!({"topic": "orders", "avro_record_name": "com.acme.string"}),
        )
        .unwrap();
        assert!(resource.record_naming().is_ok());
    }

    // A key evolved from the connector's own key subject still encodes, and
    // one evolved from a subject holding other key schemas is refused.
    #[test]
    fn test_check_key_schema() {
        let key = |p1: serde_json::Value| {
            avro::Schema::parse(&serde_json::json!({"type": "record", "name": "root.Key",
                "fields": [{"name": "_flow_key", "type": {"type": "record",
                    "name": "root.Key.Parts", "fields": [{"name": "p1", "type": p1}]}}]}))
            .unwrap()
        };
        let next = key(serde_json::json!("string"));
        let ptr = [Pointer::from_str("/id")];

        for prior in [next.clone(), key(serde_json::json!("long"))] {
            let schema = evolve::evolve(&prior, next.clone());
            check_key_schema("t-key", &schema).unwrap();
            avro::encode_key(
                &mut Vec::new(),
                &schema,
                &serde_json::json!({"id": "a"}),
                &ptr,
            )
            .unwrap();
        }

        for prior in [
            serde_json::json!("string"),
            serde_json::json!({"type": "record", "name": "OrderKey",
                "fields": [{"name": "id", "type": "long"}]}),
        ] {
            let schema = evolve::evolve(&avro::Schema::parse(&prior).unwrap(), next.clone());
            assert!(check_key_schema("t-key", &schema).is_err(), "{prior}");
        }
    }
}
