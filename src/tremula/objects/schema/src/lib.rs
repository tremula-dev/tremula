//! A gate that checks objects against a JSON Schema, which it gets as its settings.
//!
//! It only looks at what a change has touched, so that a write to a large object costs no more than one
//! to a small one.

wit_bindgen::generate!({
    path: "../wit",
    world: "configured-gate",
});

mod cbor;
mod schema;

use exports::tremula::object::{change_gate, setup};
use schema::{Child, Path, Problem, Schema};
use std::sync::OnceLock;
use tremula::object::types::{Error, Value};
use tremula::object::{before, tree};

struct Gate;
export!(Gate);

static SCHEMA: OnceLock<Schema> = OnceLock::new();

impl setup::Guest for Gate {
    fn configure(settings: Vec<u8>) -> Result<(), String> {
        let schema = Schema::parse(&settings)?;
        SCHEMA.set(schema).map_err(|_| "there are settings already".to_string())
    }
}

impl change_gate::Guest for Gate {
    fn check_change(change: change_gate::Change) -> Result<(), Error> {
        let schema = SCHEMA.get().ok_or_else(|| Error { code: "no-schema".into(), message: "there is no schema".into() })?;
        for path in &change.paths {
            check_path(schema, path)?;
        }
        Ok(())
    }
}

impl From<Problem> for Error {
    fn from(problem: Problem) -> Error {
        Error { code: problem.code.into(), message: problem.message }
    }
}

/// The object that is checked.
struct Object;

impl schema::Tree for Object {
    fn kind(&self, path: &Path) -> schema::Kinds {
        tree::kind(&path.to_string()).map_or(0, |kind| schema::kind_named(&kind))
    }

    fn size(&self, path: &Path) -> u64 {
        tree::size(&path.to_string()).unwrap_or(0)
    }
}

/// Checks what has been written to `path`, and what that means for what it is part of.
fn check_path(schema: &Schema, path: &str) -> Result<(), Error> {
    if path.is_empty() {
        return check_whole(schema, Schema::ROOT, path);
    }
    if tree::exists(path)? && before::exists(path)? {
        // All that leads there was there before.
        return check_at(schema, path);
    }
    // The first thing on the way that has come or gone. That needn't be what was written: the maps that
    // lead to it can be new, and stay when it is removed again by the same batch.
    let ends = std::iter::once(0).chain(path.match_indices('.').map(|(at, _)| at)).chain(std::iter::once(path.len()));
    for end in ends {
        let part = &path[..end];
        match (before::exists(part)?, tree::exists(part)?) {
            (true, true) => {}
            (false, false) => return Ok(()),
            (true, false) => return check_removed(schema, part),
            (false, true) => {
                check_at(schema, part)?;
                return if part.is_empty() { Ok(()) } else { check_count(schema, parent_of(part).0) };
            }
        }
    }
    Ok(())
}

fn parent_of(path: &str) -> (&str, &str) {
    path.rsplit_once('.').unwrap_or(("", path))
}

/// Checks all that there is at `path`, if the schema says anything about that.
fn check_at(schema: &Schema, path: &str) -> Result<(), Error> {
    match schema.find(path)? {
        Some(Child::At(node)) => check_whole(schema, node, path),
        Some(Child::Unknown) => Err(schema::unknown(&Path::At(path)).into()),
        None => Ok(()),
    }
}

/// Something is gone that was in a map that is still there.
fn check_removed(schema: &Schema, path: &str) -> Result<(), Error> {
    if path.is_empty() {
        return Ok(());
    }
    let (parent, name) = parent_of(path);
    if let Some(node) = schema.find_node(parent)? {
        schema.check_removable(node, name, &Path::At(path))?;
    }
    check_count(schema, parent)
}

/// Something was added to a map, or removed.
fn check_count(schema: &Schema, path: &str) -> Result<(), Error> {
    if let Some(node) = schema.find_node(path)? {
        if schema.counts(node) {
            schema.check_count(node, tree::size(path)?, &Path::At(path))?;
        }
    }
    Ok(())
}

fn check_whole(schema: &Schema, node: usize, path: &str) -> Result<(), Error> {
    if schema.takes_anything(node) {
        return Ok(());
    }
    if schema.is_shallow(node) {
        // It could be large, and its content doesn't matter.
        let kind = tree::kind(path)?;
        if kind == "none" {
            return Ok(());
        }
        schema.check_kind(node, schema::kind_named(&kind), &Path::At(path))?;
        if schema.counts(node) {
            schema.check_count(node, tree::size(path)?, &Path::At(path))?;
        }
        return Ok(());
    }
    match tree::get(path)? {
        // Nothing is left that could be wrong.
        Value::Null => Ok(()),
        Value::Boolean(value) => Ok(schema.check_scalar(node, &schema::Scalar::Boolean(value), &Path::At(path))?),
        // That is how a HyperLogLog reads, too.
        Value::Integer(_) if schema.minds_estimates(node) && tree::kind(path)? != "integer" => Ok(schema.check_kind(node, schema::HLL, &Path::At(path))?),
        Value::Integer(value) => Ok(schema.check_scalar(node, &schema::Scalar::Integer(value), &Path::At(path))?),
        Value::Float(value) => Ok(schema.check_scalar(node, &schema::Scalar::Float(value), &Path::At(path))?),
        Value::Text(value) => Ok(schema.check_scalar(node, &schema::Scalar::Text(&value), &Path::At(path))?),
        Value::Bytes(value) => Ok(schema.check_scalar(node, &schema::Scalar::Bytes(&value), &Path::At(path))?),
        Value::Timestamp(_) => Ok(schema.check_scalar(node, &schema::Scalar::Timestamp, &Path::At(path))?),
        Value::Cbor(bytes) => {
            let mut reader = cbor::Reader::new(&bytes);
            Ok(schema.check_cbor(node, &mut reader, &Path::At(path), Some(&Object))?)
        }
    }
}
