//! Does what a class shouldn't, and simple things, for specs and benchmarks.

wit_bindgen::generate!({
    path: "../../../src/tremula/objects/wit",
    world: "class-with-expiry",
});

use exports::tremula::object::{expiry, object};
use std::sync::atomic::{AtomicI64, Ordering};
use tremula::object::types::{Error, Field, Value};
use tremula::object::{context, tree};

struct Probe;
export!(Probe);

static CALLS: AtomicI64 = AtomicI64::new(0);

fn one(value: Value) -> Result<object::Answer, Error> {
    Ok(object::Answer::One(value))
}

fn refuse<T>(code: &str) -> Result<T, Error> {
    Err(Error { code: code.into(), message: "on purpose".into() })
}

fn text(arguments: &[Field], name: &str) -> String {
    match arguments.iter().find(|field| field.name == name).map(|field| &field.value) {
        Some(Value::Text(text)) => text.clone(),
        _ => String::new(),
    }
}

/// Changes a little of everything.
fn change_all() -> Result<(), Error> {
    tree::set("a", &Value::Text("changed".into()), None)?;
    tree::set("new.deep.er", &Value::Integer(1), Some(60_000))?;
    tree::add("number", 5)?;
    tree::delete("gone")?;
    tree::expire("a", Some(1_000))?;
    tree::set("map", &Value::Integer(1), None)?;
    tree::set("new.deep", &Value::Boolean(true), None)?;
    tree::expire("lasting", None)?;
    Ok(())
}

impl object::Guest for Probe {
    fn call(method: String, arguments: Vec<Field>) -> Result<object::Answer, Error> {
        match method.as_str() {
            "noop" => one(Value::Null),
            "incr" => one(Value::Integer(tree::add("number", 1)?)),
            "echo" => Ok(object::Answer::Fields(arguments)),
            "change" => change_all().and_then(|_| one(Value::Boolean(true))),
            "change_and_refuse" => change_all().and_then(|_| refuse("no")),
            "change_and_trap" => {
                change_all()?;
                std::process::abort()
            }
            "change_and_spin" => {
                change_all()?;
                loop {
                    std::hint::black_box(());
                }
            }
            "change_and_linger" => {
                change_all()?;
                loop {
                    tree::exists("a")?;
                }
            }
            "change_and_sleep" => {
                change_all()?;
                std::thread::sleep(std::time::Duration::from_secs(5));
                one(Value::Null)
            }
            "flood" => {
                for i in 0.. {
                    tree::set(&format!("flood.{i}"), &Value::Bytes(vec![0; 10_000]), None)?;
                }
                one(Value::Null)
            }
            // Does something again and again.
            "hog" => {
                let (what, path) = (text(&arguments, "what"), text(&arguments, "path"));
                let value = arguments.iter().find(|field| field.name == "value").map_or(Value::Null, |field| field.value.clone());
                loop {
                    match &what[..] {
                        "set" => drop(tree::set(&path, &value, None)),
                        "add" => drop(tree::add(&path, 1)),
                        "expire" => drop(tree::expire(&path, Some(1000))),
                        "delete" => drop(tree::delete(&path)),
                        _ => return refuse("hog"),
                    }
                }
            }
            "hoard" => {
                let mut all: Vec<Vec<u8>> = Vec::new();
                loop {
                    all.push(vec![1; 1 << 20]);
                    std::hint::black_box(&all);
                }
            }
            "get" => one(tree::get(&text(&arguments, "path"))?),
            "children" => Ok(object::Answer::Fields(
                tree::children(&text(&arguments, "path"))?.into_iter().map(|name| Field { name, value: Value::Null }).collect(),
            )),
            "ttl" => one(Value::Integer(tree::ttl(&text(&arguments, "path"))?)),
            "put" => {
                let value = arguments.iter().find(|field| field.name == "value").map_or(Value::Null, |field| field.value.clone());
                let ttl = arguments.iter().find_map(|field| match (&field.name[..], &field.value) {
                    ("ttl_ms", Value::Integer(ms)) => Some(*ms),
                    _ => None,
                });
                tree::set(&text(&arguments, "path"), &value, ttl)?;
                one(Value::Boolean(true))
            }
            "who" => one(context::identity().unwrap_or(Value::Null)),
            "token" => one(context::token_name().map_or(Value::Null, Value::Text)),
            "ids" => one(Value::Text(format!("{} {}", context::random_id(), context::now()))),
            "remember" => one(Value::Integer(CALLS.fetch_add(1, Ordering::Relaxed))),
            _ => refuse("no-method"),
        }
    }
}

impl expiry::Guest for Probe {
    fn expired(path: String) -> Result<(), Error> {
        tree::add("tries", 1)?;
        if tree::exists("stuck")? {
            return refuse("stuck");
        }
        if tree::exists("broken")? {
            std::process::abort();
        }
        let last = tree::get(&path)?;
        tree::set(&format!("log.{}", path.replace('.', "_")), &last, None)
    }
}
