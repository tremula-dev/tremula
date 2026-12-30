//! The part of JSON Schema that is understood. Anything else is an error when the schema is read, so that
//! nobody relies on a rule that isn't checked.

use crate::cbor::{Item, Reader};
use regex_lite::Regex;
use serde_json::{Map, Value as Json};
use std::collections::{HashMap, HashSet};

pub struct Problem {
    pub code: &'static str,
    pub message: String,
}

impl Problem {
    pub fn new(code: &'static str, message: String) -> Self {
        Problem { code, message }
    }
}

/// A set of the types that Tremula has, one bit each.
pub type Kinds = u16;

const KINDS: [(&str, &str); 14] = [
    ("map", "an object"),
    ("list", "an array"),
    ("string", "text"),
    ("integer", "an integer"),
    ("float", "a number with a fraction"),
    ("boolean", "a truth value"),
    ("set", "a set"),
    ("bytes", "bytes"),
    ("timestamp", "a timestamp"),
    ("stream", "a stream"),
    ("zset", "a sorted set"),
    ("ts", "a time series"),
    ("bloom", "a Bloom filter"),
    ("hll", "a HyperLogLog"),
];
const MAP: Kinds = 1;
const LIST: Kinds = 1 << 1;
const TEXT: Kinds = 1 << 2;
const INTEGER: Kinds = 1 << 3;
const FLOAT: Kinds = 1 << 4;
const BOOLEAN: Kinds = 1 << 5;
const SET: Kinds = 1 << 6;
const BYTES: Kinds = 1 << 7;
const TIMESTAMP: Kinds = 1 << 8;
const STREAM: Kinds = 1 << 9;
const ZSET: Kinds = 1 << 10;
const SERIES: Kinds = 1 << 11;
pub const HLL: Kinds = 1 << 13;
const SCALARS: Kinds = TEXT | INTEGER | FLOAT | BOOLEAN | BYTES | TIMESTAMP;

/// 0 if there is no such type.
pub fn kind_named(name: &str) -> Kinds {
    KINDS.iter().position(|(known, _)| *known == name).map_or(0, |index| 1 << index)
}

fn describe(kinds: Kinds) -> String {
    if kinds == INTEGER | FLOAT {
        return "a number".into();
    }
    let names: Vec<&str> = KINDS.iter().enumerate().filter(|(i, _)| kinds >> i & 1 == 1).map(|(_, (_, name))| *name).collect();
    if names.is_empty() { "something else".into() } else { names.join(" or ") }
}

pub enum Scalar<'a> {
    Boolean(bool),
    Integer(i64),
    Float(f64),
    Text(&'a str),
    Bytes(&'a [u8]),
    Timestamp,
}

#[derive(Clone, Copy)]
enum Number {
    Integer(i64),
    Float(f64),
}

impl Number {
    fn float(self) -> f64 {
        match self {
            Number::Integer(value) => value as f64,
            Number::Float(value) => value,
        }
    }

    fn compare(self, other: Number) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Number::Integer(a), Number::Integer(b)) => Some(a.cmp(&b)),
            _ => self.float().partial_cmp(&other.float()),
        }
    }
}

impl std::fmt::Display for Number {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Number::Integer(value) => value.fmt(f),
            Number::Float(value) => value.fmt(f),
        }
    }
}

struct Property {
    node: usize,
    required: bool,
}

enum Rest {
    Anything,
    Nothing,
    Like(usize),
}

pub enum Child {
    At(usize),
    Unknown,
}

struct Node {
    kinds: Kinds,
    properties: HashMap<String, Property>,
    required: Vec<String>,
    patterns: Vec<(Regex, usize)>,
    rest: Rest,
    items: Option<usize>,
    unique: bool,
    /// Of properties and items.
    count: (u64, u64),
    length: (u64, u64),
    pattern: Option<Regex>,
    /// With whether the limit itself is excluded.
    minimum: Option<(Number, bool)>,
    maximum: Option<(Number, bool)>,
    step: Option<Number>,
    choices: Option<Vec<Json>>,
}

impl Node {
    fn anything() -> Self {
        Node {
            kinds: Kinds::MAX,
            properties: HashMap::new(),
            required: Vec::new(),
            patterns: Vec::new(),
            rest: Rest::Anything,
            items: None,
            unique: false,
            count: (0, u64::MAX),
            length: (0, u64::MAX),
            pattern: None,
            minimum: None,
            maximum: None,
            step: None,
            choices: None,
        }
    }
}

pub struct Schema {
    nodes: Vec<Node>,
}

/// While the schema is read. `$ref`s can point to what comes later, or to themselves.
struct Parser<'a> {
    root: &'a Json,
    nodes: Vec<Option<Node>>,
    known: HashMap<String, usize>,
}

const IGNORED: [&str; 9] = ["$schema", "$id", "$comment", "$defs", "definitions", "title", "description", "examples", "default"];

impl Schema {
    pub const ROOT: usize = 0;

    pub fn parse(text: &[u8]) -> Result<Self, String> {
        let root: Json = serde_json::from_slice(text).map_err(|error| format!("this isn't JSON: {error}"))?;
        let mut parser = Parser { root: &root, nodes: Vec::new(), known: HashMap::new() };
        parser.at("#")?;
        let nodes: Vec<Node> = parser.nodes.into_iter().map(Option::unwrap).collect();
        if nodes[Self::ROOT].kinds & MAP == 0 {
            return Err("the schema must be one of an object".into());
        }
        Ok(Schema { nodes })
    }

    /// What the schema says about a path. None if it doesn't care.
    pub fn find(&self, path: &str) -> Result<Option<Child>, Problem> {
        let mut node = Self::ROOT;
        for name in path.split('.').filter(|name| !name.is_empty()) {
            match self.nodes[node].child(name)? {
                Some(Child::At(next)) => node = next,
                Some(Child::Unknown) => return Ok(Some(Child::Unknown)),
                None => return Ok(None),
            }
        }
        Ok(Some(Child::At(node)))
    }

    pub fn find_node(&self, path: &str) -> Result<Option<usize>, Problem> {
        Ok(match self.find(path)? {
            Some(Child::At(node)) => Some(node),
            _ => None,
        })
    }

    pub fn takes_anything(&self, node: usize) -> bool {
        let node = &self.nodes[node];
        node.kinds == Kinds::MAX && node.choices.is_none() && !Self::is_deep(node)
            && node.count == (0, u64::MAX) && node.length == (0, u64::MAX)
            && node.pattern.is_none() && node.minimum.is_none() && node.maximum.is_none() && node.step.is_none()
    }

    fn is_deep(node: &Node) -> bool {
        !node.properties.is_empty() || !node.required.is_empty() || !node.patterns.is_empty() || !matches!(node.rest, Rest::Anything)
            || node.items.is_some() || node.unique
    }

    /// Whether the type and the number of items are all that matters, of something that has items.
    pub fn is_shallow(&self, node: usize) -> bool {
        let node = &self.nodes[node];
        node.kinds & SCALARS == 0 && node.choices.is_none() && !Self::is_deep(node)
    }

    /// Whether an integer has to be a real one.
    pub fn minds_estimates(&self, node: usize) -> bool {
        self.nodes[node].kinds & HLL == 0
    }

    pub fn counts(&self, node: usize) -> bool {
        self.nodes[node].count != (0, u64::MAX)
    }

    pub fn check_kind(&self, node: usize, kind: Kinds, path: &Path) -> Result<(), Problem> {
        let expected = self.nodes[node].kinds;
        if expected == Kinds::MAX || expected & kind != 0 {
            return Ok(());
        }
        Err(Problem::new("type", format!("{} must be {}, not {}", name(path), describe(expected), describe(kind))))
    }

    pub fn check_count(&self, node: usize, count: u64, path: &Path) -> Result<(), Problem> {
        let (least, most) = self.nodes[node].count;
        if count < least {
            return Err(Problem::new("count", format!("{} must have at least {least} entries, not {count}", name(path))));
        }
        if count > most {
            return Err(Problem::new("count", format!("{} can't have more than {most} entries", name(path))));
        }
        Ok(())
    }

    pub fn check_removable(&self, node: usize, name: &str, path: &Path) -> Result<(), Problem> {
        if self.nodes[node].required.iter().any(|required| required == name) {
            return Err(Problem::new("required", format!("{path} can't be missing")));
        }
        Ok(())
    }

    pub fn check_scalar(&self, node: usize, value: &Scalar, path: &Path) -> Result<(), Problem> {
        let kind = match value {
            Scalar::Boolean(_) => BOOLEAN,
            Scalar::Integer(_) => INTEGER,
            Scalar::Float(_) => FLOAT,
            Scalar::Text(_) => TEXT,
            Scalar::Bytes(_) => BYTES,
            Scalar::Timestamp => TIMESTAMP,
        };
        self.check_kind(node, kind, path)?;
        let node = &self.nodes[node];
        match value {
            Scalar::Integer(number) => node.check_number(Number::Integer(*number), path)?,
            Scalar::Float(number) => node.check_number(Number::Float(*number), path)?,
            Scalar::Text(text) => node.check_text(text, path)?,
            Scalar::Bytes(bytes) => node.check_length(bytes.len() as u64, path)?,
            _ => {}
        }
        node.check_choice(|choice| match (value, choice) {
            (Scalar::Boolean(a), Json::Bool(b)) => a == b,
            (Scalar::Text(a), Json::String(b)) => a == b,
            (Scalar::Integer(a), Json::Number(b)) => number(b).compare(Number::Integer(*a)) == Some(std::cmp::Ordering::Equal),
            (Scalar::Float(a), Json::Number(b)) => number(b).compare(Number::Float(*a)) == Some(std::cmp::Ordering::Equal),
            _ => false,
        }, path)
    }

    /// Checks the next value of `reader`. `look` finds out what something at a path really is.
    pub fn check_cbor(&self, id: usize, reader: &mut Reader, path: &Path, look: Look) -> Result<(), Problem> {
        let node = &self.nodes[id];
        match reader.next()? {
            // What has expired in a list.
            Item::Null => Ok(()),
            Item::Boolean(value) => self.check_scalar(id, &Scalar::Boolean(value), path),
            // That is how a HyperLogLog reads, too.
            Item::Integer(_) if self.minds_estimates(id) && real_kind(INTEGER, path, look) == HLL => self.check_kind(id, HLL, path),
            Item::Integer(value) => self.check_scalar(id, &Scalar::Integer(value), path),
            Item::Float(value) => self.check_scalar(id, &Scalar::Float(value), path),
            Item::Text(value) => self.check_scalar(id, &Scalar::Text(value), path),
            Item::Bytes(value) => self.check_scalar(id, &Scalar::Bytes(value), path),
            Item::Timestamp => self.check_scalar(id, &Scalar::Timestamp, path),
            Item::List(count) | Item::Set(count) if self.takes_anything(id) => (0..count).try_for_each(|_| reader.skip()),
            Item::List(count) => match real_kind(LIST, path, look) {
                LIST => {
                    self.check_kind(id, LIST, path)?;
                    self.check_items(node, id, count, reader, path)
                }
                other => self.check_opaque(id, other, reader, count, path, look),
            },
            Item::Set(count) => {
                self.check_kind(id, SET, path)?;
                self.check_items(node, id, count, reader, path)
            }
            Item::Map(count) => match if node.kinds == Kinds::MAX { MAP } else { real_kind(MAP, path, look) } {
                MAP => {
                    self.check_kind(id, MAP, path)?;
                    node.check_choice(|_| false, path)?;
                    self.check_count(id, count, path)?;
                    self.check_fields(node, count, reader, path, look)
                }
                other => self.check_opaque(id, other, reader, count * 2, path, look),
            },
        }
    }

    /// Checks something like a stream, of which `parts` values are left to read. What they are is up to
    /// Tremula.
    fn check_opaque(&self, id: usize, kind: Kinds, reader: &mut Reader, parts: u64, path: &Path, look: Look) -> Result<(), Problem> {
        self.check_kind(id, kind, path)?;
        self.nodes[id].check_choice(|_| false, path)?;
        if self.counts(id) {
            self.check_count(id, look.map_or(0, |tree| tree.size(path)), path)?;
        }
        (0..parts).try_for_each(|_| reader.skip())
    }

    fn check_fields(&self, node: &Node, count: u64, reader: &mut Reader, path: &Path, look: Look) -> Result<(), Problem> {
        let mut found = 0;
        // Only needed to tell what is missing.
        let mut names = Vec::new();
        for _ in 0..count {
            let key = reader.key()?;
            let path = &Path::Key(path, key);
            let child = match node.properties.get(key) {
                Some(property) => {
                    if property.required {
                        found += 1;
                        names.push(key);
                    }
                    Some(property.node)
                }
                None => match node.child(key)? {
                    Some(Child::Unknown) => return Err(unknown(path)),
                    Some(Child::At(child)) => Some(child),
                    None => None,
                },
            };
            match child {
                // A key that isn't plain can't be asked for, or that would be about something else.
                Some(child) if !is_plain(key) => self.check_cbor(child, reader, path, None)?,
                Some(child) => self.check_cbor(child, reader, path, look)?,
                None => reader.skip()?,
            }
        }
        if found < node.required.len() {
            let missing = node.required.iter().find(|required| !names.contains(&required.as_str())).map_or("", |name| name);
            return Err(Problem::new("required", format!("{} is missing", Path::Key(path, missing))));
        }
        Ok(())
    }

    fn check_items(&self, node: &Node, id: usize, count: u64, reader: &mut Reader, path: &Path) -> Result<(), Problem> {
        node.check_choice(|_| false, path)?;
        self.check_count(id, count, path)?;
        let mut seen = HashSet::new();
        for i in 0..count {
            if node.unique {
                let mut copy = Reader::new(reader.rest());
                if !seen.insert(copy.slice()?) {
                    return Err(Problem::new("unique", format!("{} has the same item more than once", name(path))));
                }
            }
            match node.items {
                Some(child) => {
                    // Streams and the like can only be reached through maps.
                    self.check_cbor(child, reader, &Path::Item(path, i), None)?;
                }
                None => reader.skip()?,
            }
        }
        Ok(())
    }
}

/// What can be asked about something at a path. Nobody can ask about what is in a list.
pub trait Tree {
    /// 0 if that isn't known.
    fn kind(&self, path: &Path) -> Kinds;
    fn size(&self, path: &Path) -> u64;
}

type Look<'a> = Option<&'a dyn Tree>;

/// What looks like `kind` can be something else, unless that can't be asked for.
fn real_kind(kind: Kinds, path: &Path, look: Look) -> Kinds {
    look.map(|tree| tree.kind(path)).filter(|real| *real != 0).unwrap_or(kind)
}

pub fn unknown(path: &Path) -> Problem {
    Problem::new("unknown-field", format!("{path} is not in the schema"))
}

fn name(path: &Path) -> String {
    if path.is_empty() { "the object".into() } else { path.to_string() }
}

/// Where a value is. Only becomes text if something is wrong there.
pub enum Path<'a> {
    At(&'a str),
    Key(&'a Path<'a>, &'a str),
    Item(&'a Path<'a>, u64),
}

impl Path<'_> {
    fn is_empty(&self) -> bool {
        matches!(self, Path::At(""))
    }
}

impl std::fmt::Display for Path<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Path::At(path) => f.write_str(path),
            Path::Key(parent, key) if parent.is_empty() => f.write_str(key),
            Path::Key(parent, key) => write!(f, "{parent}.{key}"),
            Path::Item(parent, index) => write!(f, "{parent}[{index}]"),
        }
    }
}

/// Whether a path can have it as it is.
fn is_plain(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

impl Node {
    fn child(&self, name: &str) -> Result<Option<Child>, Problem> {
        if let Some(property) = self.properties.get(name) {
            return Ok(Some(Child::At(property.node)));
        }
        let mut matching = self.patterns.iter().filter(|(pattern, _)| pattern.is_match(name));
        if let Some((_, child)) = matching.next() {
            if matching.next().is_some() {
                return Err(Problem::new("ambiguous", format!("{name:?} matches more than one of patternProperties")));
            }
            return Ok(Some(Child::At(*child)));
        }
        Ok(match self.rest {
            Rest::Anything => None,
            Rest::Nothing => Some(Child::Unknown),
            Rest::Like(child) => Some(Child::At(child)),
        })
    }

    fn check_number(&self, value: Number, path: &Path) -> Result<(), Problem> {
        use std::cmp::Ordering::{Greater, Less};
        if value.float().is_nan() {
            return Err(Problem::new("range", format!("{} isn't a number", name(path))));
        }
        if let Some((limit, excluded)) = self.minimum {
            let order = value.compare(limit);
            if order != Some(Greater) && (excluded || order == Some(Less)) {
                return Err(Problem::new("range", format!("{} must be {} {limit}", name(path), if excluded { "more than" } else { "at least" })));
            }
        }
        if let Some((limit, excluded)) = self.maximum {
            let order = value.compare(limit);
            if order != Some(Less) && (excluded || order == Some(Greater)) {
                return Err(Problem::new("range", format!("{} must be {} {limit}", name(path), if excluded { "less than" } else { "at most" })));
            }
        }
        if let Some(step) = self.step {
            let fits = match (value, step) {
                (Number::Integer(value), Number::Integer(step)) => value % step == 0,
                _ => {
                    let times = value.float() / step.float();
                    (times - times.round()).abs() < 1e-9 * times.abs().max(1.0)
                }
            };
            if !fits {
                return Err(Problem::new("range", format!("{} must be a multiple of {step}", name(path))));
            }
        }
        Ok(())
    }

    fn check_text(&self, text: &str, path: &Path) -> Result<(), Problem> {
        if self.length != (0, u64::MAX) {
            self.check_length(text.chars().count() as u64, path)?;
        }
        if let Some(pattern) = &self.pattern {
            if !pattern.is_match(text) {
                return Err(Problem::new("pattern", format!("{} must match {}", name(path), pattern.as_str())));
            }
        }
        Ok(())
    }

    fn check_length(&self, length: u64, path: &Path) -> Result<(), Problem> {
        let (least, most) = self.length;
        if length < least {
            return Err(Problem::new("length", format!("{} must be at least {least} long", name(path))));
        }
        if length > most {
            return Err(Problem::new("length", format!("{} can't be longer than {most}", name(path))));
        }
        Ok(())
    }

    fn check_choice(&self, matches: impl Fn(&Json) -> bool, path: &Path) -> Result<(), Problem> {
        let Some(choices) = &self.choices else { return Ok(()) };
        if choices.iter().any(matches) {
            return Ok(());
        }
        let all: Vec<String> = choices.iter().map(Json::to_string).collect();
        Err(Problem::new("enum", format!("{} must be {}", name(path), all.join(" or "))))
    }
}

fn number(number: &serde_json::Number) -> Number {
    number.as_i64().map_or_else(|| Number::Float(number.as_f64().unwrap_or(f64::NAN)), Number::Integer)
}

impl Parser<'_> {
    /// The node for the schema at `pointer`, such as `#/properties/total`.
    fn at(&mut self, pointer: &str) -> Result<usize, String> {
        if let Some(id) = self.known.get(pointer) {
            return Ok(*id);
        }
        let json = self.root.pointer(&pointer[1..]).ok_or_else(|| format!("there is nothing at {pointer}"))?;
        let id = self.nodes.len();
        self.nodes.push(None);
        self.known.insert(pointer.to_string(), id);
        let node = self.node(json, pointer).map_err(|problem| if problem.starts_with('#') { problem } else { format!("{pointer}: {problem}") })?;
        self.nodes[id] = Some(node);
        Ok(id)
    }

    fn below(&mut self, pointer: &str, key: &str) -> Result<usize, String> {
        self.at(&format!("{pointer}/{}", key.replace('~', "~0").replace('/', "~1")))
    }

    /// Follows a chain of references.
    fn resolve<'b>(&'b self, json: &'b Json) -> Result<(&'b Map<String, Json>, Option<String>), String> {
        let mut target = None;
        let mut current = json;
        for _ in 0..32 {
            let map = current.as_object().ok_or("a schema must be an object or a truth value")?;
            let Some(reference) = map.get("$ref") else { return Ok((map, target)) };
            if map.keys().any(|key| key != "$ref" && !IGNORED.contains(&key.as_str())) {
                return Err("nothing can be added to a $ref".into());
            }
            let pointer = reference.as_str().filter(|text| text.starts_with('#')).ok_or("a $ref must lead to something in the same file, such as #/$defs/address")?;
            current = self.root.pointer(&pointer[1..]).ok_or_else(|| format!("there is nothing at {pointer}"))?;
            target = Some(pointer.to_string());
        }
        Err("the $ref leads nowhere".into())
    }

    fn node(&mut self, json: &Json, pointer: &str) -> Result<Node, String> {
        let mut node = Node::anything();
        match json {
            Json::Bool(true) => return Ok(node),
            Json::Bool(false) => return Err("use additionalProperties to forbid fields".into()),
            _ => {}
        }
        let (map, target) = self.resolve(json)?;
        let map = map.clone();
        // Where the parts of it are.
        let pointer = target.unwrap_or_else(|| pointer.to_string());
        let mut required = Vec::new();
        for (key, value) in &map {
            match key.as_str() {
                "type" | "x-type" => {
                    if map.contains_key("type") && map.contains_key("x-type") {
                        return Err("there can't be both type and x-type".into());
                    }
                    node.kinds = kinds(key, value)?;
                }
                "properties" => {
                    for name in object(key, value)?.keys() {
                        let child = self.below(&format!("{pointer}/properties"), name)?;
                        node.properties.insert(name.clone(), Property { node: child, required: false });
                    }
                }
                "required" => required = value.as_array().and_then(|names| names.iter().map(|name| name.as_str().map(String::from)).collect()).ok_or("required must be an array of names")?,
                "patternProperties" => {
                    for name in object(key, value)?.keys() {
                        let child = self.below(&format!("{pointer}/patternProperties"), name)?;
                        node.patterns.push((regex(name)?, child));
                    }
                }
                "additionalProperties" => {
                    node.rest = match value {
                        Json::Bool(true) => Rest::Anything,
                        Json::Bool(false) => Rest::Nothing,
                        _ => Rest::Like(self.below(&pointer, key)?),
                    }
                }
                "items" => node.items = Some(self.below(&pointer, key)?),
                "uniqueItems" => node.unique = value.as_bool().ok_or("uniqueItems must be true or false")?,
                "minItems" | "minProperties" => node.count.0 = node.count.0.max(count(key, value)?),
                "maxItems" | "maxProperties" => node.count.1 = node.count.1.min(count(key, value)?),
                "minLength" => node.length.0 = count(key, value)?,
                "maxLength" => node.length.1 = count(key, value)?,
                "pattern" => node.pattern = Some(regex(value.as_str().ok_or("pattern must be text")?)?),
                "minimum" => node.minimum = stricter(node.minimum, (limit(key, value)?, false), std::cmp::Ordering::Greater),
                "exclusiveMinimum" => node.minimum = stricter(node.minimum, (limit(key, value)?, true), std::cmp::Ordering::Greater),
                "maximum" => node.maximum = stricter(node.maximum, (limit(key, value)?, false), std::cmp::Ordering::Less),
                "exclusiveMaximum" => node.maximum = stricter(node.maximum, (limit(key, value)?, true), std::cmp::Ordering::Less),
                "multipleOf" => {
                    let step = limit(key, value)?;
                    if step.float() <= 0.0 {
                        return Err("multipleOf must be more than 0".into());
                    }
                    node.step = Some(step);
                }
                "enum" => node.choices = Some(choices(value.as_array().ok_or("enum must be an array")?)?),
                "const" => node.choices = Some(choices(std::slice::from_ref(value))?),
                _ if IGNORED.contains(&key.as_str()) => {}
                _ => return Err(format!("{key} isn't supported")),
            }
        }
        if let Some(name) = node.properties.keys().find(|name| node.patterns.iter().any(|(pattern, _)| pattern.is_match(name))) {
            return Err(format!("{name} is in properties, and matches patternProperties, too"));
        }
        // Both are about the same number, so it has to be clear what is counted.
        if ["minProperties", "maxProperties"].iter().any(|key| map.contains_key(*key)) && node.kinds != MAP {
            return Err("minProperties and maxProperties need the type object".into());
        }
        if ["items", "uniqueItems"].iter().any(|key| map.contains_key(*key)) && node.kinds & !(LIST | SET) != 0 {
            return Err("items and uniqueItems need the type array, or the x-type set".into());
        }
        if ["minItems", "maxItems"].iter().any(|key| map.contains_key(*key)) && node.kinds & !(LIST | SET | STREAM | ZSET | SERIES) != 0 {
            return Err("minItems and maxItems need the type array, or an x-type that has items".into());
        }
        for name in required {
            if !node.properties.contains_key(&name) {
                // What it has to be is up to the other rules.
                let child = match node.patterns.iter().find(|(pattern, _)| pattern.is_match(&name)) {
                    Some((_, child)) => *child,
                    None => match node.rest {
                        Rest::Like(child) => child,
                        Rest::Nothing => return Err(format!("{name} is required, but not in properties")),
                        Rest::Anything => {
                            self.nodes.push(Some(Node::anything()));
                            self.nodes.len() - 1
                        }
                    },
                };
                node.properties.insert(name.clone(), Property { node: child, required: false });
            }
            let property = node.properties.get_mut(&name).unwrap();
            if !property.required {
                property.required = true;
                node.required.push(name);
            }
        }
        Ok(node)
    }
}

fn stricter(known: Option<(Number, bool)>, new: (Number, bool), wins: std::cmp::Ordering) -> Option<(Number, bool)> {
    match known {
        Some(old) => match new.0.compare(old.0) {
            Some(std::cmp::Ordering::Equal) => Some((old.0, old.1 || new.1)),
            Some(order) if order == wins => Some(new),
            _ => Some(old),
        },
        None => Some(new),
    }
}

fn kinds(key: &str, value: &Json) -> Result<Kinds, String> {
    let names = match value {
        Json::String(_) => std::slice::from_ref(value),
        Json::Array(names) => names,
        _ => return Err(format!("{key} must be a name or an array of names")),
    };
    let mut result = 0;
    for name in names {
        let name = name.as_str().unwrap_or("");
        result |= match (key, name) {
            ("type", "object") => MAP,
            ("type", "array") => LIST,
            ("type", "string") => TEXT,
            ("type", "integer") => INTEGER,
            ("type", "number") => INTEGER | FLOAT,
            ("type", "boolean") => BOOLEAN,
            // Tremula has no null, but fields can be missing.
            ("type", "null") => 0,
            ("x-type", name) if kind_named(name) != 0 => kind_named(name),
            _ => return Err(format!("there is no {key} {name:?}")),
        };
    }
    if result == 0 { Err(format!("{key} allows nothing")) } else { Ok(result) }
}

fn object<'a>(key: &str, value: &'a Json) -> Result<&'a Map<String, Json>, String> {
    value.as_object().ok_or_else(|| format!("{key} must be an object"))
}

fn count(key: &str, value: &Json) -> Result<u64, String> {
    value.as_u64().ok_or_else(|| format!("{key} must be an integer from 0"))
}

fn limit(key: &str, value: &Json) -> Result<Number, String> {
    match value {
        Json::Number(value) => Ok(number(value)),
        _ => Err(format!("{key} must be a number")),
    }
}

fn regex(pattern: &str) -> Result<Regex, String> {
    Regex::new(pattern).map_err(|error| format!("{pattern:?} is not a regular expression that is supported: {error}"))
}

fn choices(values: &[Json]) -> Result<Vec<Json>, String> {
    if values.iter().any(|value| value.is_array() || value.is_object()) {
        return Err("enum and const can only have texts, numbers, and truth values".into());
    }
    Ok(values.to_vec())
}
