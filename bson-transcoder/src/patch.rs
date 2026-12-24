//! Patch documents, built from the `updateDescription` of an update event.
//!
//! An update becomes up to two documents, which the collection's schema reduces:
//! - `reset` clears locations: a removed field is null, and a location about to be
//!   set to an object or array is first an empty one of the same type.
//! - `set` has the new values.
//!
//! Array items which are only skipped over are null in both.

use bson::raw::{cstr, RawArray, RawBsonRef, RawDocument, RawDocumentBuf};
use std::collections::BTreeMap;

use crate::event::{bson_to_sanitized_json_bytes, ChangeEvent};
use crate::serializer::PATCH_MARKER;
use crate::{Error, Result};

/// Updates of an array item at or beyond this index are captured as full documents.
const MAX_ITEM_INDEX: usize = 100;

#[derive(Debug)]
enum Node {
    Null,
    /// Serialized JSON
    Value(Vec<u8>),
    Object(BTreeMap<String, Node>),
    /// Sparse items by index. Those missing are null.
    Array(BTreeMap<usize, Node>),
}

#[derive(Debug, Clone)]
enum Component {
    Field(String),
    Item(usize),
}

pub enum Patch {
    /// The update can't be expressed as patches, and needs the full document. Has the
    /// reason, which the connector logs.
    NeedsLookup(&'static str),
    /// Bodies of the `reset` and `set` documents: members of a JSON object, without its braces.
    Documents {
        reset: Option<Vec<u8>>,
        set: Option<Vec<u8>>,
    },
}

/// Split the path of an update. `disambiguatedPaths` lists paths having a field name
/// that contains a dot or could be an array index. In others, a number is an index,
/// unless it can't be one: MongoDB doesn't list a path just because its first part is a
/// number, or because a number has a leading zero.
fn components(path: &str, disambiguated: Option<&RawDocument>) -> Result<Vec<Component>> {
    if let Some(parts) = disambiguated.and_then(|d| d.get_array(path).ok()) {
        return parts
            .into_iter()
            .map(|part| match part? {
                RawBsonRef::String(s) => Ok(Component::Field(s.to_string())),
                RawBsonRef::Int32(i) => Ok(Component::Item(i as usize)),
                RawBsonRef::Int64(i) => Ok(Component::Item(i as usize)),
                _ => Err(Error::MissingField("disambiguatedPaths component")),
            })
            .collect();
    }
    Ok(path
        .split('.')
        .enumerate()
        .map(|(depth, part)| match part.parse::<usize>() {
            // Compare the text, because "01" and "+1" are field names.
            Ok(i) if depth != 0 && i.to_string() == part => Component::Item(i),
            _ => Component::Field(part.to_string()),
        })
        .collect())
}

fn place(mut node: &mut Node, path: &[Component], value: Node) {
    for part in path {
        node = match part {
            Component::Field(name) => {
                if !matches!(node, Node::Object(_)) {
                    *node = Node::Object(BTreeMap::new());
                }
                let Node::Object(fields) = node else { unreachable!() };
                fields.entry(name.clone()).or_insert(Node::Null)
            }
            Component::Item(index) => {
                if !matches!(node, Node::Array(_)) {
                    *node = Node::Array(BTreeMap::new());
                }
                let Node::Array(items) = node else { unreachable!() };
                items.entry(*index).or_insert(Node::Null)
            }
        };
    }
    *node = value;
}

fn write_node(node: &Node, buf: &mut Vec<u8>) -> Result<()> {
    match node {
        Node::Null => buf.extend_from_slice(b"null"),
        Node::Value(json) => buf.extend_from_slice(json),
        Node::Object(fields) => {
            buf.push(b'{');
            write_members(fields, buf)?;
            buf.push(b'}');
        }
        Node::Array(items) => {
            buf.push(b'[');
            let mut next = 0;
            for (index, item) in items {
                while next <= *index {
                    if next != 0 {
                        buf.push(b',');
                    }
                    if next < *index {
                        buf.extend_from_slice(b"null");
                    }
                    next += 1;
                }
                write_node(item, buf)?;
            }
            buf.push(b']');
        }
    }
    Ok(())
}

fn write_members(fields: &BTreeMap<String, Node>, buf: &mut Vec<u8>) -> Result<()> {
    for (i, (name, value)) in fields.iter().enumerate() {
        if i != 0 {
            buf.push(b',');
        }
        serde_json::to_writer(&mut *buf, name)?;
        buf.push(b':');
        write_node(value, buf)?;
    }
    Ok(())
}

/// Serialize a value exactly as it would be within a full document.
fn value_json(value: RawBsonRef) -> Result<Vec<u8>> {
    let mut doc = RawDocumentBuf::new();
    doc.append(cstr!("v"), value);
    let mut buf = Vec::new();
    bson_to_sanitized_json_bytes(&doc, false, &mut buf)?;
    buf.pop();
    buf.drain(..b"{\"v\":".len());
    Ok(buf)
}

/// Whether a path is of a root property which the connector has for its own use.
fn is_reserved(path: &[Component]) -> bool {
    matches!(path.first(), Some(Component::Field(name)) if name == "_meta" || name == PATCH_MARKER)
}

/// Whether a path has an item that is too far into an array. Every skipped item is a
/// null of the patch, so a full document is cheaper.
fn has_high_index(path: &[Component]) -> bool {
    path.iter().any(|c| matches!(c, Component::Item(i) if *i >= MAX_ITEM_INDEX))
}

pub fn build(event: &ChangeEvent) -> Result<Patch> {
    match try_build(event) {
        // Strings may have invalid UTF-8, which is only replaced in full documents.
        Err(Error::Bson(_)) => Ok(Patch::NeedsLookup("invalidString")),
        result => result,
    }
}

fn try_build(event: &ChangeEvent) -> Result<Patch> {
    let update = event
        .update_description
        .ok_or(Error::MissingField("updateDescription"))?;
    let disambiguated = update.get_document("disambiguatedPaths").ok();
    let array = |name| -> Option<&RawArray> { update.get_array(name).ok() };

    if array("truncatedArrays").is_some_and(|a| !a.is_empty()) {
        return Ok(Patch::NeedsLookup("truncatedArray"));
    }

    let (mut reset, mut set) = (Node::Object(BTreeMap::new()), Node::Object(BTreeMap::new()));

    if let Ok(fields) = update.get_document("updatedFields") {
        for field in fields {
            let (path, value) = field?;
            let path = components(path.as_str(), disambiguated)?;
            if is_reserved(&path) {
                continue; // The connector has its own.
            }
            if has_high_index(&path) {
                return Ok(Patch::NeedsLookup("highArrayIndex"));
            }
            // Use the type of the JSON, because some BSON scalars serialize as objects.
            let json = value_json(value)?;
            match json.first() {
                Some(b'{') => place(&mut reset, &path, Node::Object(BTreeMap::new())),
                Some(b'[') => place(&mut reset, &path, Node::Array(BTreeMap::new())),
                Some(b'n') if matches!(path.last(), Some(Component::Item(_))) => {
                    return Ok(Patch::NeedsLookup("nullArrayItem")); // A null item means that it's unchanged.
                }
                _ => (),
            }
            place(&mut set, &path, Node::Value(json));
        }
    }
    if let Some(removed) = array("removedFields") {
        for path in removed {
            let RawBsonRef::String(path) = path? else {
                return Err(Error::MissingField("removedFields path"));
            };
            let path = components(path, disambiguated)?;
            if is_reserved(&path) {
                continue;
            }
            if has_high_index(&path) {
                return Ok(Patch::NeedsLookup("highArrayIndex"));
            }
            if matches!(path.last(), Some(Component::Item(_))) {
                return Ok(Patch::NeedsLookup("removedArrayItem"));
            }
            place(&mut reset, &path, Node::Null);
        }
    }

    let body = |node: Node| -> Result<Option<Vec<u8>>> {
        let Node::Object(fields) = node else { unreachable!() };
        let mut buf = Vec::new();
        write_members(&fields, &mut buf)?;
        Ok((!buf.is_empty()).then_some(buf))
    };
    let (reset, mut set) = (body(reset)?, body(set)?);
    if reset.is_none() && set.is_none() {
        set = Some(Vec::new()); // Still capture that there was an update.
    }
    Ok(Patch::Documents { reset, set })
}

/// Build the event to send again, once its `fullDocument` was looked up.
pub fn lookup_event(event: &ChangeEvent) -> Result<RawDocumentBuf> {
    let mut ns = RawDocumentBuf::new();
    ns.append(cstr!("db"), event.database);
    ns.append(cstr!("coll"), event.collection);
    let mut key = RawDocumentBuf::new();
    key.append(cstr!("_id"), event.document_key_id);

    let mut out = RawDocumentBuf::new();
    out.append(cstr!("operationType"), event.operation_type);
    out.append(cstr!("ns"), ns);
    out.append(cstr!("documentKey"), key);
    if let Some(before) = event.full_document_before_change {
        out.append(cstr!("fullDocumentBeforeChange"), before.to_owned());
    }
    Ok(out)
}
