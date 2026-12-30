//! Items with limited stock: `sales.*`.
//!
//! | field | |
//! |---|---|
//! | `stock` | what can still be reserved |
//! | `holds.ID.quantity` | what is reserved, until it expires |
//! | `confirmed.ID` | what was sold |
//! | `sold` | the sum of `confirmed` |
//!
//! `stock` + all holds + `sold` is always what the item was opened with.

wit_bindgen::generate!({
    path: "../../../src/tremula/objects/wit",
    world: "class-with-expiry",
});

use exports::tremula::object::{expiry, object};
use tremula::object::types::{Error, Field, Value};
use tremula::object::{context, tree};

struct FlashSale;
export!(FlashSale);

const HOLD_MS: i64 = 60_000;

fn error<T>(code: &str, message: impl Into<String>) -> Result<T, Error> {
    Err(Error { code: code.into(), message: message.into() })
}

fn find<'a>(arguments: &'a [Field], name: &str) -> Option<&'a Value> {
    arguments.iter().find(|field| field.name == name).map(|field| &field.value)
}

fn integer(arguments: &[Field], name: &str) -> Result<Option<i64>, Error> {
    match find(arguments, name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Integer(number)) => Ok(Some(*number)),
        _ => error("bad-argument", format!("{name} must be an integer")),
    }
}

/// The id of a hold, which becomes part of a path.
fn hold_id(arguments: &[Field]) -> Result<Option<&str>, Error> {
    match find(arguments, "hold") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Text(id)) if !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') => Ok(Some(id)),
        _ => error("bad-argument", "hold must consist of letters, digits, and _"),
    }
}

fn required_hold(arguments: &[Field]) -> Result<&str, Error> {
    match hold_id(arguments)? {
        Some(id) => Ok(id),
        None => error("bad-argument", "hold is missing"),
    }
}

fn read_integer(path: &str) -> Result<Option<i64>, Error> {
    match tree::get(path)? {
        Value::Null => Ok(None),
        Value::Integer(number) => Ok(Some(number)),
        _ => error("corrupt", format!("{path} is not an integer")),
    }
}

fn field(name: &str, value: Value) -> Field {
    Field { name: name.into(), value }
}

fn open(arguments: &[Field]) -> Result<object::Answer, Error> {
    let stock = match integer(arguments, "stock")? {
        Some(stock) if stock >= 0 => stock,
        _ => return error("bad-argument", "stock must be 0 or more"),
    };
    if tree::exists("stock")? {
        return error("exists", "this item is on sale already");
    }
    tree::set("stock", &Value::Integer(stock), None)?;
    tree::set("sold", &Value::Integer(0), None)?;
    Ok(object::Answer::One(Value::Boolean(true)))
}

fn reserve(arguments: &[Field]) -> Result<object::Answer, Error> {
    let quantity = integer(arguments, "quantity")?.unwrap_or(1);
    let ttl = integer(arguments, "ttl_ms")?.unwrap_or(HOLD_MS);
    if quantity < 1 || ttl < 1 {
        return error("bad-argument", "quantity and ttl_ms must be at least 1");
    }
    let stock = match read_integer("stock")? {
        Some(stock) => stock,
        None => return error("unknown", "this item is not on sale"),
    };
    if stock < quantity {
        return error("sold-out", format!("only {stock} left"));
    }
    let id = match hold_id(arguments)? {
        Some(id) => id.to_string(),
        None => context::random_id(),
    };
    let hold = format!("holds.{id}");
    if tree::exists(&hold)? || tree::exists(&format!("confirmed.{id}"))? {
        return error("exists", format!("there is a hold {id} already"));
    }
    tree::add("stock", -quantity)?;
    // The expiry belongs to the hold as a whole.
    tree::set(&format!("{hold}.quantity"), &Value::Integer(quantity), None)?;
    tree::expire(&hold, Some(ttl))?;
    Ok(object::Answer::Fields(vec![
        field("hold", Value::Text(id)),
        field("quantity", Value::Integer(quantity)),
        field("expires_at", Value::Timestamp(context::now() + ttl)),
    ]))
}

fn held(id: &str) -> Result<i64, Error> {
    match read_integer(&format!("holds.{id}.quantity"))? {
        Some(quantity) => Ok(quantity),
        None => error("no-hold", format!("there is no hold {id}, or it has expired")),
    }
}

fn confirm(arguments: &[Field]) -> Result<object::Answer, Error> {
    let id = required_hold(arguments)?;
    let quantity = held(id)?;
    tree::delete(&format!("holds.{id}"))?;
    tree::set(&format!("confirmed.{id}"), &Value::Integer(quantity), None)?;
    tree::add("sold", quantity)?;
    Ok(object::Answer::One(Value::Integer(quantity)))
}

fn cancel(arguments: &[Field]) -> Result<object::Answer, Error> {
    let id = required_hold(arguments)?;
    let quantity = held(id)?;
    tree::delete(&format!("holds.{id}"))?;
    Ok(object::Answer::One(Value::Integer(tree::add("stock", quantity)?)))
}

impl object::Guest for FlashSale {
    fn call(method: String, arguments: Vec<Field>) -> Result<object::Answer, Error> {
        match method.as_str() {
            "open" => open(&arguments),
            "reserve" => reserve(&arguments),
            "confirm" => confirm(&arguments),
            "cancel" => cancel(&arguments),
            _ => error("no-method", format!("there is no method {method}")),
        }
    }
}

impl expiry::Guest for FlashSale {
    fn expired(path: String) -> Result<(), Error> {
        if let Some(id) = path.strip_prefix("holds.") {
            tree::add("stock", held(id)?)?;
        }
        Ok(())
    }
}
