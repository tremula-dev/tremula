//! A gate for orders: `orders.*`. It refuses every change that would leave an order wrong.
//!
//! - It has the fields of `Order`, and no others.
//! - `total` is the sum of its lines, of which there are at most `MAX_LINES`.
//! - It starts as `new`, and goes on to `paid` and then `sent`.
//! - Once it is paid, only its `note` and `state` can change, and it can't be deleted or expire.
//! - Before that, it can expire as a whole, but none of its fields alone. Nobody asks gates when that happens.

wit_bindgen::generate!({
    path: "../../../src/tremula/objects/wit",
    world: "gate",
});

use exports::tremula::object::change_gate::{Change, Guest};
use cbor4ii::serde::DecodeError;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use tremula::object::types::{Detail, Error, Value};
use tremula::object::{before, tree};

struct Gate;
export!(Gate);

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Order<'a> {
    customer: &'a str,
    /// Text, so that only `state_of` decides what is a state. Libraries for CBOR can be more generous.
    state: &'a str,
    /// In cents, like the prices.
    total: u64,
    #[serde(borrow)]
    lines: BTreeMap<&'a str, Line<'a>>,
    note: Option<&'a str>,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Line<'a> {
    sku: &'a str,
    count: u32,
    price: u64,
}

#[derive(PartialEq, Clone, Copy)]
enum State {
    New,
    Paid,
    Sent,
}

const MAX_NOTE: usize = 200;
/// Half of what can be read within the default limits, even if it is read twice and the names are long. Without
/// this, an order could grow line by line until nobody can check all of it any more.
const MAX_LINES: u64 = 500;

impl Guest for Gate {
    fn check_change(change: Change) -> Result<(), Error> {
        if !tree::exists("")? {
            // What isn't an order can go, too.
            return match state_of(before::get("state")?) {
                Some(State::Paid | State::Sent) => refuse("kept", "only a new order can be deleted"),
                _ => Ok(()),
            };
        }
        // Reading a long order takes a while.
        if is_surely_fine(&change.paths)? {
            return Ok(());
        }
        check_whole()
    }
}

/// Looks only at what has changed. The rest is as good as it was when this gate accepted it.
///
/// This never refuses anything. If it is in doubt, `check_whole` decides, so there is one place for each rule
/// that explains what is wrong.
fn is_surely_fine(paths: &[String]) -> Result<bool, Error> {
    // The order may be new, or older than this gate.
    if !before::accepted() {
        return Ok(false);
    }
    let mut lines = BTreeSet::new();
    let mut money = false;
    for path in paths {
        let keys: Vec<&str> = path.split('.').collect();
        match keys[..] {
            ["state" | "note"] => {}
            ["total"] => money = true,
            ["lines", line, ..] => {
                lines.insert(format!("lines.{line}"));
            }
            // All of it, for example, or all lines.
            _ => return Ok(false),
        }
        if !tree::details(path)?.is_empty() {
            return Ok(false);
        }
    }
    let note_is_fine = match tree::get("note")? {
        Value::Null => true,
        Value::Text(note) => check_note(&note).is_ok(),
        _ => false,
    };
    if !note_is_fine || check_state().is_err() || tree::size("lines")? > MAX_LINES {
        return Ok(false);
    }
    if lines.is_empty() && !money {
        return Ok(true);
    }

    let (Value::Integer(old), Value::Integer(new)) = (before::get("total")?, tree::get("total")?) else { return Ok(false) };
    let mut expected = i128::from(old);
    for line in &lines {
        let (Some(old), Some(new)) = (amount_of(&before::get(line)?), amount_of(&tree::get(line)?)) else { return Ok(false) };
        expected += new - old;
    }
    Ok(state_of(before::get("state")?) == Some(State::New) && i128::from(new) == expected)
}

/// What a line adds to the total, unless there is something wrong with it. A line that isn't there adds nothing.
fn amount_of(line: &Value) -> Option<i128> {
    match line {
        Value::Null => Some(0),
        Value::Cbor(bytes) => {
            let line: Line = cbor4ii::serde::from_slice(bytes).ok()?;
            (line.count > 0).then(|| i128::from(line.count) * i128::from(line.price))
        }
        _ => None,
    }
}

fn check_whole() -> Result<(), Error> {
    if tree::size("lines")? > MAX_LINES {
        return refuse("lines", format!("an order can't have more than {MAX_LINES} lines"));
    }
    check_details(tree::details("")?, "")?;
    let value = tree::get("")?;
    let order = match read(&value) {
        Ok(order) => order,
        Err(problem) => return refuse("invalid", problem),
    };
    order.note.map_or(Ok(()), check_note)?;
    if order.lines.values().any(|line| line.count == 0) {
        return refuse("count", "a line must have a count of at least 1");
    }
    let sum = order.lines.values().try_fold(0u64, |sum, line| sum.checked_add(line.price.checked_mul(line.count.into())?));
    if sum != Some(order.total) {
        return refuse("total", format!("total is {}, but the lines add up to {}", order.total, sum.map_or("too much".into(), |sum| sum.to_string())));
    }
    check_state()?;
    if matches!(state_of(before::get("state")?), Some(State::Paid | State::Sent)) {
        if let Ok(old) = read(&before::get("")?) {
            if old.customer != order.customer || old.total != order.total || old.lines != order.lines {
                return refuse("paid", "this can't change once the order is paid");
            }
        }
    }
    Ok(())
}

fn check_state() -> Result<(), Error> {
    let Some(new) = state_of(tree::get("state")?) else {
        return refuse("state", "state must be new, paid, or sent");
    };
    if new != State::New && tree::ttl("")? != -1 {
        return refuse("kept", "only a new order can expire");
    }
    match (state_of(before::get("state")?), new) {
        (Some(State::New), State::Paid) | (Some(State::Paid), State::Sent) => Ok(()),
        (Some(old), new) if old == new => Ok(()),
        (Some(_), _) => refuse("step", "an order goes from new to paid to sent"),
        (None, State::New) => Ok(()),
        // It was wrong before there was this gate, and is repaired.
        (None, _) if before::exists("")? => Ok(()),
        (None, _) => refuse("step", "an order starts as new"),
    }
}

fn check_note(note: &str) -> Result<(), Error> {
    if note.chars().count() > MAX_NOTE {
        return refuse("note", format!("note can't be longer than {MAX_NOTE}"));
    }
    Ok(())
}

/// Nothing in an order has a type of its own, such as a stream, or expires alone.
fn check_details(details: Vec<Detail>, path: &str) -> Result<(), Error> {
    for detail in details {
        let field = path.split('.').map(String::from).filter(|key| !key.is_empty()).chain(detail.keys).collect::<Vec<_>>().join(".");
        if field.is_empty() && detail.kind == "map" {
            continue;
        }
        if detail.ttl != -1 {
            return refuse("expires", format!("{field} can't expire alone"));
        }
        return refuse("invalid", format!("{field} can't be a {}", detail.kind));
    }
    Ok(())
}

fn state_of(value: Value) -> Option<State> {
    match value {
        Value::Text(text) if text == "new" => Some(State::New),
        Value::Text(text) if text == "paid" => Some(State::Paid),
        Value::Text(text) if text == "sent" => Some(State::Sent),
        _ => None,
    }
}

/// Maps and lists come as CBOR.
fn read(value: &Value) -> Result<Order<'_>, String> {
    let Value::Cbor(bytes) = value else { return Err("this must be a map".into()) };
    cbor4ii::serde::from_slice(bytes).map_err(|error| match error {
        DecodeError::Custom(problem) => problem.to_string(),
        DecodeError::Core(cbor4ii::core::error::DecodeError::Mismatch { name, .. }) => format!("something isn't a {name}"),
        DecodeError::Core(problem) => problem.to_string(),
    })
}

fn refuse(code: &str, message: impl Into<String>) -> Result<(), Error> {
    Err(Error { code: code.into(), message: message.into() })
}
