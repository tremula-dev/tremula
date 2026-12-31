//! Gates for specs and benchmarks. The settings are the name of what it does.

wit_bindgen::generate!({
    path: "../../../src/tremula/objects/wit",
    world: "both-gates",
});

use exports::tremula::object::{access_gate, change_gate, setup};
use std::sync::OnceLock;
use tremula::object::types::{Error, Value};
use tremula::object::{before, context, tree};

struct Gatekeeper;
export!(Gatekeeper);

static MODE: OnceLock<String> = OnceLock::new();

const MODES: [&str; 16] = ["accept", "describe", "sale", "name", "rules", "echo", "trap", "spin", "linger", "hoard", "sleep", "network", "meddle", "lasting", "public", "accepted"];

fn mode() -> &'static str {
    MODE.get().map_or("", |mode| mode.as_str())
}

fn refuse(code: &str, message: String) -> Result<(), Error> {
    Err(Error { code: code.into(), message })
}

fn text(value: Value) -> Option<String> {
    match value {
        Value::Text(text) => Some(text),
        _ => None,
    }
}

fn show(value: Value) -> String {
    match value {
        Value::Null => "nothing".into(),
        Value::Integer(number) => number.to_string(),
        Value::Text(text) => text,
        _ => "something".into(),
    }
}

/// What a gate shouldn't do, once there is a field `trigger`.
fn misbehave() -> Result<(), Error> {
    if !tree::exists("trigger")? {
        return Ok(());
    }
    match mode() {
        "trap" => std::process::abort(),
        "spin" => loop {
            std::hint::black_box(());
        },
        "linger" => loop {
            tree::exists("trigger")?;
        },
        "hoard" => {
            let mut all: Vec<Vec<u8>> = Vec::new();
            loop {
                all.push(vec![1; 1 << 20]);
                std::hint::black_box(&all);
            }
        }
        "sleep" => {
            std::thread::sleep(std::time::Duration::from_secs(5));
            Ok(())
        }
        "network" => match std::net::TcpStream::connect("127.0.0.1:7420") {
            Ok(_) => Ok(()),
            Err(error) => refuse("no-network", error.to_string()),
        },
        "meddle" => {
            tree::set("trigger", &Value::Integer(2), None)?;
            Ok(())
        }
        _ => Ok(()),
    }
}

/// An order goes from new to paid to sent, and only its owner may change it or see its `secret`.
fn check_rules() -> Result<(), Error> {
    const STATES: [&str; 3] = ["new", "paid", "sent"];
    if !tree::exists("")? {
        return match text(before::get("state")?) {
            Some(state) if state == "sent" => refuse("sent", "what was sent can't be deleted".into()),
            _ => Ok(()),
        };
    }
    let old = text(before::get("state")?).and_then(|state| STATES.iter().position(|known| *known == state));
    let new = text(tree::get("state")?).and_then(|state| STATES.iter().position(|known| *known == state));
    match (old, new) {
        (_, None) => refuse("state", "there is no such state".into()),
        (None, Some(0)) => Ok(()),
        (Some(old), Some(new)) if old == new || old + 1 == new => Ok(()),
        _ => refuse("transition", "that can't be the next state".into()),
    }
}

/// All that can be found out about an object without reading a value.
macro_rules! describe {
    ($side:ident) => {{
        let mut names = $side::children("")?;
        names.sort();
        let mut fields = Vec::new();
        for name in names.iter().filter(|name| name.bytes().all(|byte| byte.is_ascii_alphanumeric())) {
            fields.push(format!("{name}:{}:{}:{}", $side::kind(name)?, $side::size(name)?, $side::ttl(name)?));
        }
        let mut details: Vec<_> = $side::details("")?.iter().map(|detail| format!("{}:{}:{}", detail.keys.join("/"), detail.kind, detail.ttl)).collect();
        details.sort();
        format!("{} | {}", fields.join(" "), details.join(" "))
    }};
}

/// What is left of a flash sale has to add up, whatever its methods do.
fn check_sale() -> Result<(), Error> {
    let number = |path: &str| match tree::get(path) {
        Ok(Value::Integer(number)) if number >= 0 => Ok(number),
        _ => Err(Error { code: "number".into(), message: format!("{path} must be a number of at least 0") }),
    };
    if !tree::exists("")? {
        return Ok(());
    }
    number("stock")?;
    let mut sold = 0;
    for hold in tree::children("confirmed")? {
        sold += number(&format!("confirmed.{hold}"))?;
    }
    if sold != number("sold")? {
        return refuse("sold", format!("{sold} are confirmed, but {} sold", number("sold")?));
    }
    Ok(())
}

impl setup::Guest for Gatekeeper {
    fn configure(settings: Vec<u8>) -> Result<(), String> {
        let mode = String::from_utf8_lossy(&settings).trim().to_string();
        if !MODES.contains(&mode.as_str()) {
            return Err(format!("there is no mode {mode:?}"));
        }
        let _ = MODE.set(mode);
        Ok(())
    }
}

impl change_gate::Guest for Gatekeeper {
    fn check_change(change: change_gate::Change) -> Result<(), Error> {
        match mode() {
            "accept" | "public" => Ok(()),
            "rules" if change.operation == "inspect" => Ok(()),
            "rules" => check_rules(),
            "echo" => refuse("echo", format!(
                "{} {} [{}] by {}: x was {}, is {}, now {}, id {}",
                change.name, change.operation, change.paths.join(","), context::caller().unwrap_or("nobody".into()),
                show(before::get("x")?), show(tree::get("x")?), context::now() > 0, context::random_id().len(),
            )),
            "describe" => refuse("describe", format!("{} -> {}", describe!(before), describe!(tree))),
            "sale" => check_sale(),
            "name" => match tree::get("name")? {
                Value::Text(_) => Ok(()),
                _ => refuse("name", "name must be text".into()),
            },
            "lasting" if tree::exists("")? && tree::ttl("")? != -1 => refuse("expires", format!("this must not expire, not even in {} ms", tree::ttl("")?)),
            // Tells what it knows, once there is a field `ask`.
            "accepted" => match (before::accepted(), tree::exists("ask")?) {
                (accepted, true) => refuse("accepted", accepted.to_string()),
                _ => Ok(()),
            },
            _ => misbehave(),
        }
    }
}

impl access_gate::Guest for Gatekeeper {
    fn authorize(access: access_gate::Access) -> Result<(), Error> {
        match mode() {
            "rules" => {
                let owner = text(tree::get("owner")?);
                let is_owner = owner.is_none() || owner == context::caller();
                // Whoever reads all of it reads the secret, too.
                let secret = access.path.is_empty() || access.path == "secret" || access.path.starts_with("secret.");
                if is_owner || !(access.writes || (secret && tree::exists("secret")?)) {
                    return Ok(());
                }
                refuse("not-yours", format!("{} is not for {}", access.name, context::caller().unwrap_or("nobody".into())))
            }
            // Everybody may see what is public.
            "public" => match tree::get("public")? {
                Value::Boolean(true) => Ok(()),
                _ if access.writes => Ok(()),
                _ => refuse("private", format!("{} {} {:?} by {}", access.name, access.operation, access.path, context::caller().unwrap_or("nobody".into()))),
            },
            "trap" | "spin" | "linger" | "hoard" | "sleep" | "network" | "meddle" if !access.writes => misbehave(),
            _ => Ok(()),
        }
    }
}
