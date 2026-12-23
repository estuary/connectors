//! Evolves a binding's Avro schema from the latest version of its registry
//! subject, so that each new version is backward compatible with the last,
//! meaning that a reader using the new version can read messages written with
//! the old.

use avro::{RecordField, Schema, UnionSchema};
use serde_json::Value;

/// The version to register after `prior`, given `next`, the schema built from
/// the binding as it is now. The result has `next`'s fields, so a deselected
/// field is dropped. A field that `prior` also has keeps every type it had,
/// and a field new since `prior` may be absent from old messages, so it
/// defaults to null unless it has a default already.
pub fn evolve(prior: &Schema, next: Schema) -> Schema {
    finalize(merge(&inline_refs(prior, &mut Vec::new()), next))
}

/// `schema` with each reference to a named type replaced by the type's
/// definition, which `defined` holds once the walk has passed it.
fn inline_refs(schema: &Schema, defined: &mut Vec<Schema>) -> Schema {
    match schema {
        Schema::Ref { name } => defined
            .iter()
            .find(|d| matches!(d, Schema::Record(r) if r.name == *name))
            .cloned()
            .unwrap_or_else(|| schema.clone()),
        Schema::Record(record) => {
            let mut record = record.clone();
            for field in record.fields.iter_mut() {
                field.schema = inline_refs(&field.schema, defined);
            }
            let record = Schema::Record(record);
            defined.push(record.clone());
            record
        }
        Schema::Array(array) => {
            let mut array = array.clone();
            array.items = Box::new(inline_refs(&array.items, defined));
            Schema::Array(array)
        }
        Schema::Map(map) => {
            let mut map = map.clone();
            map.types = Box::new(inline_refs(&map.types, defined));
            Schema::Map(map)
        }
        Schema::Union(union) => {
            let variants = union
                .variants()
                .iter()
                .map(|v| inline_refs(v, defined))
                .collect();
            Schema::Union(UnionSchema::new(variants).expect("variants are unchanged kinds"))
        }
        schema => schema.clone(),
    }
}

/// `schema` in the form to register. Each union leads with null where it has
/// null, a nullable field defaults to null, and the extra-properties map
/// defaults to an empty map. A RawJSON record's field also carries its `order`
/// as an attribute, because apache-avro serializes a field's attributes but
/// not its `order`.
pub fn finalize(schema: Schema) -> Schema {
    match schema {
        Schema::Record(mut record) if is_raw_json(&record) => {
            record.fields[0]
                .custom_attributes
                .insert("order".to_string(), Value::String("ignore".to_string()));
            Schema::Record(record)
        }
        Schema::Record(mut record) => {
            for field in record.fields.iter_mut() {
                field.schema = finalize(std::mem::replace(&mut field.schema, Schema::Null));
                if matches!(&field.schema, Schema::Union(u) if u.is_nullable()) {
                    field.default = Some(Value::Null);
                } else if field.name == avro::FLOW_EXTRA_NAME
                    && matches!(&field.schema, Schema::Map(_))
                {
                    field.default = Some(Value::Object(Default::default()));
                } else if field.default.as_ref().is_some_and(|d| !fits(&field.schema, d)) {
                    field.default = None;
                }
            }
            Schema::Record(record)
        }
        Schema::Array(mut array) => {
            array.items = Box::new(finalize(*array.items));
            Schema::Array(array)
        }
        Schema::Map(mut map) => {
            map.types = Box::new(finalize(*map.types));
            Schema::Map(map)
        }
        Schema::Union(union) => {
            let mut variants: Vec<Schema> =
                union.variants().iter().cloned().map(finalize).collect();
            variants.sort_by_key(|v| !matches!(v, Schema::Null));
            Schema::Union(UnionSchema::new(variants).expect("variants are unchanged kinds"))
        }
        schema => schema,
    }
}

/// The JSON text of `schema` to register. Without `logical_types`, the text
/// omits every `logicalType` annotation, so each such field registers as its
/// underlying type.
pub fn registry_json(schema: &Schema, logical_types: bool) -> String {
    let mut schema = schema.clone();
    refer_to_repeats(&mut schema, &mut Vec::new());
    let mut value = serde_json::to_value(&schema).expect("a schema serializes");
    if !logical_types {
        strip_logical_types(&mut value);
    }
    value.to_string()
}

/// Replaces each record that repeats one earlier in `schema`'s text with a
/// reference to it, since a schema defines each name once. `seen` holds the
/// records passed so far.
fn refer_to_repeats(schema: &mut Schema, seen: &mut Vec<Value>) {
    match schema {
        Schema::Record(record) => {
            let text =
                serde_json::to_value(Schema::Record(record.clone())).expect("a schema serializes");
            if seen.contains(&text) {
                *schema = Schema::Ref {
                    name: record.name.clone(),
                };
                return;
            }
            seen.push(text);
            for field in record.fields.iter_mut() {
                refer_to_repeats(&mut field.schema, seen);
            }
        }
        Schema::Array(array) => refer_to_repeats(&mut array.items, seen),
        Schema::Map(map) => refer_to_repeats(&mut map.types, seen),
        Schema::Union(union) => {
            let mut variants = union.variants().to_vec();
            variants.iter_mut().for_each(|v| refer_to_repeats(v, seen));
            *union = UnionSchema::new(variants).expect("variants are unchanged kinds");
        }
        _ => (),
    }
}

fn strip_logical_types(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.remove("logicalType");
            map.values_mut().for_each(strip_logical_types);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_logical_types),
        _ => (),
    }
}

/// Merges `next` into `prior`, keeping the types of each.
fn merge(prior: &Schema, next: Schema) -> Schema {
    match (prior, next) {
        (Schema::Record(p), Schema::Record(mut n)) if !is_raw_json(p) && !is_raw_json(&n) => {
            alias_prior_names(p, &mut n);
            for field in n.fields.iter_mut() {
                let schema = std::mem::replace(&mut field.schema, Schema::Null);
                let known = p.lookup.get(&field.name);
                if known.is_none() && field.default.as_ref().is_some_and(|d| !fits(&schema, d)) {
                    field.default = None;
                }
                field.schema = match known {
                    Some(&idx) => merge(&p.fields[idx].schema, schema),
                    // The extra-properties field must remain a map.
                    None if field.name == avro::FLOW_EXTRA_NAME => schema,
                    // Messages written with the prior version lack the field.
                    None if field.default.is_none() => {
                        union_of([variants(&schema), vec![Schema::Null]].concat(), Vec::new())
                    }
                    None => schema,
                };
            }
            Schema::Record(n)
        }
        (Schema::Array(p), Schema::Array(mut n)) => {
            n.items = Box::new(merge(&p.items, *n.items));
            Schema::Array(n)
        }
        (Schema::Map(p), Schema::Map(mut n)) => {
            n.types = Box::new(merge(&p.types, *n.types));
            Schema::Map(n)
        }
        (prior, next) => {
            let prior = variants(prior);
            let mut merged = Vec::new();
            for n in variants(&next) {
                match (prior.iter().find(|p| kind(p) == kind(&n)), n) {
                    (Some(p), n) if is_composite(&n) => merged.push(merge(p, n)),
                    (Some(Schema::Record(p)), Schema::Record(mut n)) => {
                        alias_prior_names(p, &mut n);
                        merged.push(Schema::Record(n));
                    }
                    (_, n) => merged.push(n),
                }
            }
            // A variant that only the prior version has can't keep a record
            // whose name a current variant defines differently. A composite
            // one describes no current value, so it follows every variant that
            // does.
            let mut current = Vec::new();
            merged.iter().for_each(|m| records(m, &mut current));
            let mut fallbacks = Vec::new();
            for p in prior {
                if merged.iter().any(|m| kind(m) == kind(&p)) {
                    continue;
                }
                // A reader promotes the prior version's long to a double, so a
                // double alone writes every number, including whole numbers
                // beyond a long's range.
                if matches!(p, Schema::Long) && merged.contains(&Schema::Double) {
                    continue;
                }
                let mut own = Vec::new();
                records(&p, &mut own);
                if own
                    .iter()
                    .any(|(name, def)| current.iter().any(|(n, d)| n == name && d != def))
                {
                    continue;
                } else if is_composite(&p) {
                    fallbacks.push(p);
                } else {
                    merged.push(p);
                }
            }
            union_of(merged, fallbacks)
        }
    }
}

/// Adds to `next`'s aliases each name that `prior` goes by and `next` doesn't,
/// so that a reader using `next` resolves records written under `prior`. An
/// alias without a namespace takes the record's own, so a name without one
/// can't be an alias of a record with one.
fn alias_prior_names(prior: &avro::RecordSchema, next: &mut avro::RecordSchema) {
    let names = std::iter::once(prior.name.fullname(None)).chain(
        prior
            .aliases
            .iter()
            .flatten()
            .map(|alias| alias.fullname(prior.name.namespace.clone())),
    );
    for name in names {
        let aliases = next.aliases.get_or_insert_with(Vec::new);
        let expressible = name.contains('.') || next.name.namespace.is_none();
        if expressible
            && name != next.name.fullname(None)
            && !aliases
                .iter()
                .any(|a| a.fullname(next.name.namespace.clone()) == name)
        {
            aliases.push(apache_avro::schema::Alias::new(&name).expect("a record's name is valid"));
        }
    }
    if next.aliases.as_ref().is_some_and(Vec::is_empty) {
        next.aliases = None;
    }
}

/// Appends the fullname and registered form of each record that `schema`
/// defines.
fn records(schema: &Schema, out: &mut Vec<(String, Value)>) {
    match schema {
        Schema::Record(record) => {
            let def = finalize(schema.clone());
            out.push((
                record.name.fullname(None),
                serde_json::to_value(&def).expect("a schema serializes"),
            ));
            record.fields.iter().for_each(|f| records(&f.schema, out));
        }
        Schema::Array(array) => records(&array.items, out),
        Schema::Map(map) => records(&map.types, out),
        Schema::Union(union) => union.variants().iter().for_each(|v| records(v, out)),
        _ => (),
    }
}

fn variants(schema: &Schema) -> Vec<Schema> {
    match schema {
        Schema::Union(union) => union.variants().to_vec(),
        schema => vec![schema.clone()],
    }
}

fn is_composite(schema: &Schema) -> bool {
    matches!(schema, Schema::Record(r) if !is_raw_json(r))
        || matches!(schema, Schema::Array(_) | Schema::Map(_))
}

/// The variants as one schema, ordered by [`rank`] and followed by
/// `fallbacks`, keeping the first variant of each [`kind`], or the sole
/// variant itself.
fn union_of(variants: Vec<Schema>, fallbacks: Vec<Schema>) -> Schema {
    let mut out: Vec<Schema> = Vec::with_capacity(variants.len() + fallbacks.len());
    let mut sorted = variants;
    sorted.sort_by_key(rank);
    for v in sorted.into_iter().chain(fallbacks) {
        if !out.iter().any(|o| kind(o) == kind(&v)) {
            out.push(v);
        }
    }
    if out.len() == 1 {
        return out.pop().unwrap();
    }
    Schema::Union(UnionSchema::new(out).expect("variants are distinct kinds of schema"))
}

/// The type a schema has on the wire. Avro forbids a union of two schemas of
/// one type, and a logical type shares its underlying type.
#[derive(PartialEq)]
enum Kind {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Array,
    Map,
    Record,
    RawJson,
    Named(String),
}

fn kind(schema: &Schema) -> Kind {
    match schema {
        Schema::Null => Kind::Null,
        Schema::Boolean => Kind::Boolean,
        Schema::Int | Schema::Date | Schema::TimeMillis => Kind::Int,
        Schema::Long
        | Schema::TimeMicros
        | Schema::TimestampMillis
        | Schema::TimestampMicros
        | Schema::TimestampNanos
        | Schema::LocalTimestampMillis
        | Schema::LocalTimestampMicros
        | Schema::LocalTimestampNanos => Kind::Long,
        Schema::Float => Kind::Float,
        Schema::Double => Kind::Double,
        Schema::Bytes | Schema::BigDecimal => Kind::Bytes,
        Schema::String | Schema::Uuid => Kind::String,
        Schema::Array(_) => Kind::Array,
        Schema::Map(_) => Kind::Map,
        Schema::Record(r) if is_raw_json(r) => Kind::RawJson,
        Schema::Record(_) => Kind::Record,
        other => Kind::Named(serde_json::to_string(other).unwrap_or_default()),
    }
}

/// Position of a variant within a union. The encoder writes a value with the
/// first variant that accepts it, so a variant precedes those that would also
/// accept its values. For example, `string` accepts numbers, and a RawJSON
/// record accepts anything.
fn rank(schema: &Schema) -> u8 {
    match schema {
        Schema::Null => 0,
        Schema::Boolean => 1,
        Schema::Long => 2,
        Schema::Double => 3,
        Schema::Date => 4,
        Schema::TimestampMicros => 5,
        Schema::Duration => 6,
        Schema::Array(_) => 7,
        Schema::Record(r) if !is_raw_json(r) => 8,
        Schema::Map(_) => 9,
        Schema::String | Schema::Uuid => 10,
        Schema::Record(_) => 11,
        _ => 2,
    }
}

/// Whether `default` is a value of `schema`, or of its first variant, as a
/// field's default must be.
fn fits(schema: &Schema, default: &Value) -> bool {
    let schema = match schema {
        Schema::Union(union) => &union.variants()[0],
        schema => schema,
    };
    match (kind(schema), default) {
        (Kind::Null, Value::Null) | (Kind::Boolean, Value::Bool(_)) => true,
        (Kind::Int | Kind::Long, Value::Number(n)) => n.is_i64() || n.is_u64(),
        (Kind::Float | Kind::Double, Value::Number(_)) => true,
        (Kind::Bytes | Kind::String, Value::String(_)) => true,
        (Kind::Array, Value::Array(_)) => true,
        (Kind::Map | Kind::Record | Kind::RawJson, Value::Object(_)) => true,
        (Kind::Named(_), _) => true,
        _ => false,
    }
}

/// Whether `record` holds a string-encoded JSON value. Mirrors the avro
/// crate's `is_raw_json`.
fn is_raw_json(record: &avro::RecordSchema) -> bool {
    matches!(record.fields.as_slice(),
        [RecordField { name, schema: Schema::String,
            order: apache_avro::schema::RecordFieldOrder::Ignore, .. }] if name == "json")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(schema: Value) -> Schema {
        Schema::parse(&schema).unwrap()
    }

    fn raw_json(name: &str) -> Value {
        json!({"type": "record", "name": name,
            "fields": [{"name": "json", "type": "string", "order": "ignore"}]})
    }

    fn record(fields: Value) -> Value {
        json!({"type": "record", "name": "com.acme.Order", "fields": fields})
    }

    #[test]
    fn test_finalize() {
        let schema = parse(record(json!([
            {"name": "a", "type": ["long", "null"]},
            {"name": "b", "type": "string"},
            {"name": "c", "type": {"type": "array", "items": ["string", "null"]}},
            {"name": "d", "type": raw_json("com.acme.Order_d_RawJSON")},
        ])));
        insta::assert_json_snapshot!(finalize(schema));
    }

    #[test]
    fn test_evolve() {
        let ts = json!({"type": "long", "logicalType": "timestamp-micros"});
        let prior = parse(record(json!([
            {"name": "deselected", "type": "string"},
            {"name": "nested", "type": {"type": "record", "name": "com.acme.Order_nested",
                "fields": [{"name": "x", "type": "long"}]}},
            {"name": "num", "type": "double"},
            {"name": "ts", "type": ts},
            {"name": "widened", "type": ["long", "null"]},
        ])));
        let next = parse(record(json!([
            {"name": "added", "type": "string"},
            {"name": "added_default", "type": "long", "default": 7},
            {"name": "nested", "type": {"type": "record", "name": "com.acme.Order_nested",
                "fields": [{"name": "x", "type": raw_json("com.acme.Order_nested_x_RawJSON")},
                    {"name": "y", "type": "boolean"}]}},
            {"name": "num", "type": "string"},
            {"name": "ts", "type": "string"},
            {"name": "widened", "type": [raw_json("com.acme.Order_widened_RawJSON"), "null"]},
        ])));
        insta::assert_json_snapshot!(evolve(&prior, next));
    }

    // A version read back from the registry evolves into itself.
    #[test]
    fn test_evolve_unchanged() {
        let schema = finalize(parse(record(json!([
            {"name": "a", "type": ["long", "null"]},
            {"name": "b", "type": raw_json("com.acme.Order_b_RawJSON")},
        ]))));
        let registered = Schema::parse_str(&serde_json::to_string(&schema).unwrap()).unwrap();
        let evolved = evolve(&registered, schema.clone());
        assert_eq!(
            serde_json::to_value(&evolved).unwrap(),
            serde_json::to_value(&schema).unwrap()
        );
    }

    // Registering an evolved version and evolving the same binding from it
    // again gives that version back, so a restart registers nothing new.
    #[test]
    fn test_evolve_idempotent() {
        let extra = json!({"type": "map", "values": "string"});
        let obj = |fields: Value| json!({"type": "record", "name": "com.acme.Order_obj", "fields": fields});
        let cases = [
            (
                record(json!([{"name": "a", "type": "long"}])),
                record(json!([
                    {"name": "a", "type": "long"},
                    {"name": "_flow_extra", "type": extra},
                ])),
            ),
            (
                record(json!([{"name": "obj", "type": obj(json!([
                    {"name": "a", "type": ["long", "null"]},
                ]))}])),
                record(json!([{"name": "obj", "type": obj(json!([
                    {"name": "a", "type": ["long", "null"]},
                    {"name": "_flow_extra", "type": extra},
                ]))}])),
            ),
            (
                record(json!([
                    {"name": "num", "type": "double"},
                    {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-micros"}},
                ])),
                record(json!([
                    {"name": "added", "type": "string"},
                    {"name": "num", "type": raw_json("com.acme.Order_num_RawJSON")},
                    {"name": "ts", "type": "string"},
                ])),
            ),
        ];
        for (prior, next) in cases {
            let next = parse(next);
            let once = evolve(&parse(prior), next.clone());
            let registered = Schema::parse_str(&registry_json(&once, true)).unwrap();
            let twice = evolve(&registered, next);
            assert_eq!(
                serde_json::to_value(&twice).unwrap(),
                serde_json::to_value(&once).unwrap()
            );
        }
    }

    // The extra-properties field defaults to an empty map from a subject's
    // first version.
    #[test]
    fn test_finalize_flow_extra_default() {
        let schema = finalize(parse(record(json!([
            {"name": "a", "type": "long"},
            {"name": "_flow_extra", "type": {"type": "map", "values": "string"}},
        ]))));
        let Schema::Record(record) = &schema else {
            unreachable!()
        };
        assert_eq!(record.fields[1].default, Some(json!({})));
    }

    // A renamed record, and the RawJSON record nested in it, keep their prior
    // names as aliases.
    #[test]
    fn test_evolve_renamed() {
        let prior = parse(json!({"type": "record", "name": "root", "fields": [
            {"name": "x", "type": raw_json("root.x.RawJSON")},
        ]}));
        let next = finalize(parse(record(json!([
            {"name": "x", "type": raw_json("com.acme.Order_x_RawJSON")},
        ]))));
        let renamed = evolve(&prior, next.clone());
        insta::assert_json_snapshot!(renamed);

        // A second rename keeps the first name too.
        let mut again = next;
        let Schema::Record(record) = &mut again else {
            unreachable!()
        };
        record.name = avro::RecordName::new("com.acme.Invoice").unwrap();
        let Schema::Record(record) = evolve(&renamed, again) else {
            unreachable!()
        };
        let aliases: Vec<_> = record
            .aliases
            .iter()
            .flatten()
            .map(|a| a.fullname(None))
            .collect();
        assert_eq!(aliases, ["com.acme.Order"]);
    }

    fn value_schema(schema: Value) -> Schema {
        avro::json_schema_to_avro(&schema.to_string(), &[])
            .unwrap()
            .1
    }

    /// Parses schema `text`, failing if it defines a name twice, as the
    /// schema registry does.
    fn parse_registered(text: &str) -> Schema {
        fn walk(value: &Value, namespace: &str, seen: &mut Vec<String>) {
            match value {
                Value::Object(map) => {
                    let mut namespace = namespace.to_string();
                    if let (Some("record"), Some(Value::String(name))) =
                        (map.get("type").and_then(Value::as_str), map.get("name"))
                    {
                        let fullname = match (name.rsplit_once('.'), map.get("namespace")) {
                            (Some((ns, _)), _) => {
                                namespace = ns.to_string();
                                name.clone()
                            }
                            (None, Some(Value::String(ns))) => {
                                namespace = ns.clone();
                                format!("{ns}.{name}")
                            }
                            (None, _) if namespace.is_empty() => name.clone(),
                            (None, _) => format!("{namespace}.{name}"),
                        };
                        assert!(!seen.contains(&fullname), "{fullname} is defined twice");
                        seen.push(fullname);
                    }
                    map.values().for_each(|v| walk(v, &namespace, seen));
                }
                Value::Array(items) => items.iter().for_each(|v| walk(v, namespace, seen)),
                _ => (),
            }
        }
        walk(&serde_json::from_str(text).unwrap(), "", &mut Vec::new());
        Schema::parse_str(text).unwrap()
    }

    // A field that turns between a free-form object, which is a map of RawJSON
    // named for the field's location, and a RawJSON of that same name registers
    // as text that defines the name once, and a restart that reads it back
    // registers the same text.
    #[test]
    fn test_evolve_repeated_name() {
        let doc = |meta: Value| {
            json!({"type": "object", "required": ["id", "meta"],
                "properties": {"id": {"type": "integer"}, "meta": meta}})
        };
        let map = doc(json!({"type": "object"}));
        let raw = doc(json!({"type": ["object", "array"]}));

        for (first, second) in [(map.clone(), raw.clone()), (raw, map)] {
            let prior =
                Schema::parse_str(&registry_json(&finalize(value_schema(first)), true)).unwrap();
            let next = value_schema(second);
            let once = evolve(&prior, next.clone());
            let text = registry_json(&once, true);
            let registered = parse_registered(&text);
            assert_eq!(registry_json(&evolve(&registered, next), true), text);

            for meta in [json!({"k": "v"}), json!([1, 2])] {
                avro::encode(&mut Vec::new(), &once, &json!({"id": 1, "meta": meta})).unwrap();
            }
        }
    }

    // A field that turns from a map of objects into an object with declared
    // properties holds a record under the map's value name that differs from
    // the map's, so the map is dropped.
    #[test]
    fn test_evolve_conflicting_name() {
        let doc = |m: Value| {
            json!({"type": "object", "required": ["id", "m"],
                "properties": {"id": {"type": "integer"}, "m": m}})
        };
        let item = json!({"type": "object", "additionalProperties": false,
            "properties": {"x": {"type": "integer"}}});
        let prior = finalize(value_schema(doc(
            json!({"type": "object", "additionalProperties": item}),
        )));
        let prior = Schema::parse_str(&registry_json(&prior, true)).unwrap();
        let next = value_schema(doc(json!({"type": "object", "additionalProperties": item,
            "properties": {"known": {"type": "string"}}})));
        let Schema::Record(record) = &next else {
            unreachable!()
        };
        let current = record.fields[1].schema.clone();

        let once = evolve(&prior, next.clone());
        let Schema::Record(record) = &once else {
            unreachable!()
        };
        assert_eq!(record.fields[1].schema, finalize(current));
        let text = registry_json(&once, true);
        let registered = parse_registered(&text);
        assert_eq!(registry_json(&evolve(&registered, next), true), text);
    }

    // A field that widens from integer to number holds a double alone, since a
    // reader promotes the prior version's long, and a long variant would take
    // whole numbers beyond its range. One that narrows keeps both.
    #[test]
    fn test_evolve_long_to_double() {
        let ts = json!({"type": "long", "logicalType": "timestamp-micros"});
        let field = |schema: &Schema| {
            let Schema::Record(record) = schema else {
                unreachable!()
            };
            record.fields[0].schema.clone()
        };
        for (prior, next, want) in [
            (json!("long"), json!("double"), json!("double")),
            (json!(["long", "double"]), json!("double"), json!("double")),
            (json!("double"), json!("long"), json!(["long", "double"])),
            (ts.clone(), json!("double"), json!(["double", ts])),
        ] {
            let prior = parse(record(json!([{"name": "v", "type": prior}])));
            let next = parse(record(json!([{"name": "v", "type": next}])));
            let schema = evolve(&prior, next);
            assert_eq!(serde_json::to_value(field(&schema)).unwrap(), want);
        }

        let prior = parse(record(json!([{"name": "v", "type": "long"}])));
        let next = parse(record(json!([{"name": "v", "type": "double"}])));
        let mut buf = Vec::new();
        avro::encode(&mut buf, &evolve(&prior, next), &json!({"v": 1e20})).unwrap();
        assert_eq!(buf, 1e20f64.to_le_bytes());
    }

    // A default that a field's evolved type can't hold is dropped. A new field
    // with such a default defaults to null instead.
    #[test]
    fn test_evolve_unfit_default() {
        let fields = |schema: &Schema| {
            let Schema::Record(record) = schema else {
                unreachable!()
            };
            record
                .fields
                .iter()
                .map(|f| (serde_json::to_value(&f.schema).unwrap(), f.default.clone()))
                .collect::<Vec<_>>()
        };
        let mut next = parse(record(json!([
            {"name": "x", "type": "string", "default": "n/a"},
            {"name": "y", "type": ["long", "string"]},
        ])));
        let Schema::Record(r) = &mut next else {
            unreachable!()
        };
        r.fields[1].default = Some(json!("n/a"));
        let prior = parse(record(json!([{"name": "x", "type": "long", "default": 0}])));

        assert_eq!(
            fields(&evolve(&prior, next.clone())),
            [
                (json!(["long", "string"]), None),
                (json!(["null", "long", "string"]), Some(Value::Null)),
            ]
        );
        assert_eq!(
            fields(&finalize(next)),
            [
                (json!("string"), Some(json!("n/a"))),
                (json!(["long", "string"]), None),
            ]
        );
    }

    #[test]
    fn test_registry_json() {
        let schema = finalize(parse(record(json!([
            {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-micros"}},
            {"name": "raw", "type": raw_json("com.acme.Order_raw_RawJSON")},
        ]))));
        let fields = |logical_types| {
            let text: Value = serde_json::from_str(&registry_json(&schema, logical_types)).unwrap();
            text["fields"].clone()
        };
        assert_eq!(
            fields(true)[0]["type"],
            json!({"type": "long", "logicalType": "timestamp-micros"})
        );
        assert_eq!(fields(false)[0]["type"], json!({"type": "long"}));
        // The RawJSON marker survives either way.
        assert_eq!(
            fields(false)[1]["type"]["fields"][0]["order"],
            json!("ignore")
        );
    }

    // A document's extra properties still encode once the schema gains a
    // field for them.
    #[test]
    fn test_evolve_adds_flow_extra() {
        let prior = parse(record(json!([{"name": "a", "type": "long"}])));
        let next = parse(record(json!([
            {"name": "a", "type": "long"},
            {"name": "_flow_extra", "type": {"type": "map", "values": "string"}},
        ])));
        let schema = evolve(&prior, next);

        let mut buf = Vec::new();
        avro::encode(&mut buf, &schema, &json!({"a": 1, "b-c": "x"})).unwrap();
        // `a` (zig-zag 2), then a map of one entry: "b-c" => "x", then its end.
        assert_eq!(buf, [&[2u8, 2, 6][..], b"b-c", &[2], b"x", &[0]].concat());

        let Schema::Record(record) = &schema else {
            unreachable!()
        };
        assert_eq!(record.fields[1].default, Some(json!({})));
    }

    // An object goes to the variant of the current schema, whatever the
    // prior version held at that location.
    #[test]
    fn test_evolve_composite_kind_change() {
        let x_record = json!({"type": "record", "name": "com.acme.Order_x",
            "fields": [{"name": "a", "type": "long"}]});
        let x_raw = raw_json("com.acme.Order_x_RawJSON");
        let x_map = json!({"type": "map", "values": "long"});
        let cases = [
            // An object field that widens to RawJSON.
            (x_record.clone(), x_raw, json!({"b": 1})),
            // An object field that becomes a map.
            (x_record.clone(), x_map.clone(), json!({"b": 1})),
            // A map that becomes an object field.
            (x_map, x_record, json!({"a": 1})),
        ];
        for (prior, next, value) in cases {
            let prior = parse(record(json!([{"name": "x", "type": prior}])));
            let next = parse(record(json!([{"name": "x", "type": next}])));
            let Schema::Record(next_record) = &next else {
                unreachable!()
            };
            let current = next_record.fields[0].schema.clone();
            let schema = evolve(&prior, next);

            let Schema::Record(record) = &schema else {
                unreachable!()
            };
            let Schema::Union(union) = &record.fields[0].schema else {
                unreachable!()
            };
            assert_eq!(union.variants()[0], current);

            let mut buf = Vec::new();
            avro::encode(&mut buf, &schema, &json!({"x": value})).unwrap();
            // Variant 0 (zig-zag 0).
            assert_eq!(buf[0], 0);
        }
    }

    // Each variant takes the values it should under the encoder's
    // first-match rule.
    #[test]
    fn test_evolved_union_encoding() {
        let prior = parse(record(json!([{"name": "v", "type": "double"}])));
        let next = parse(record(json!([
            {"name": "v", "type": raw_json("com.acme.Order_v_RawJSON")},
        ])));
        let schema = evolve(&prior, next);

        let encode = |v: Value| {
            let mut buf = Vec::new();
            avro::encode(&mut buf, &schema, &json!({"v": v})).unwrap();
            buf
        };
        // Variant 0 (zig-zag 0) is the double, then its eight bytes.
        assert_eq!(
            encode(json!(1.5)),
            [&[0u8][..], &1.5f64.to_le_bytes()].concat()
        );
        // Variant 1 (zig-zag 2) is the RawJSON, holding `"abc"` as JSON text.
        assert_eq!(encode(json!("abc")), [&[2u8, 10][..], b"\"abc\""].concat());
    }
}
