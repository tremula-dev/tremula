# Gates

This is a prototype, like [objects](OBJECTS.md). A *gate* is attached to a path pattern and decides about everything that matches:

- **`check-change`** sees what a write has made of an object, and refuses it if that isn't valid.
- **`authorize`** decides whether a caller may read or write an object, given what is in it.

Gates only restrict. [ACLs](CLI_AND_CLIENTS.md) come first, and a gate can't allow anything that they don't.

A gate is a WebAssembly component, like a class with methods, and one component can be both. Two kinds are built in, so
most rules need no code: schemas, and paths that only methods may change.

## Schemas

```json
{
  "type": "object",
  "required": ["state", "total"],
  "additionalProperties": false,
  "properties": {
    "state": {"enum": ["new", "paid", "sent"]},
    "total": {"type": "integer", "minimum": 0},
    "email": {"type": "string", "maxLength": 200, "pattern": "^[^@ ]+@[^@ ]+$"},
    "lines": {"type": "object", "additionalProperties": {"$ref": "#/$defs/line"}}
  },
  "$defs": {
    "line": {"type": "object", "required": ["sku"], "properties": {"sku": {"type": "string"}, "count": {"type": "integer", "minimum": 1}}}
  }
}
```

```text
tremula --store=... --schema='orders.*=order.json'
```

```text
> set orders.7 {"state": "new", "total": 100}
true
> incr orders.7.total -200
REFUSED range: total must be at least 0 (gate order of orders.7)
> del orders.7.state
REFUSED required: state can't be missing (gate order of orders.7)
```

It is a part of JSON Schema. A keyword that isn't supported keeps the server from starting, so that nobody relies on it:

| For | Keywords |
|---|---|
| anything | `type`, `enum` and `const` with texts, numbers, and truth values, `$ref` within the file |
| objects | `properties`, `required`, `additionalProperties`, `patternProperties`, `minProperties`, `maxProperties` |
| arrays | `items`, `minItems`, `maxItems`, `uniqueItems` |
| numbers | `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf` |
| text | `minLength`, `maxLength`, `pattern` |
| only notes | `$schema`, `$id`, `$comment`, `$defs`, `definitions`, `title`, `description`, `examples`, `default` |

Differences:

- `x-type` instead of `type` names a type of Tremula: `set`, `stream`, `zset`, `ts`, `bloom`, `hll`, `bytes`, `timestamp`, or
  `map`, `list`, `string`, `integer`, `float`, `boolean`. `minItems` and `maxItems` also work for `set`, `stream`,
  `zset`, and `ts`, and `items` and `uniqueItems` for `set`. `type: array` is a list and nothing else.
- `integer` means that it is stored as an integer. `5.0` isn't one.
- A key that is in `properties` must not match one of `patternProperties`, and no key may match two of those.
- `pattern` has no look-around and no back references, so it takes no longer for texts that are made to slow it down.
- `null` in `type` is ignored. There is no null in Tremula, but a field can be missing.
- If a key isn't plain, such as `"my log"`, some types can't be told apart: a stream or a Bloom filter from an object, a sorted
  set or a time series from an array, and a HyperLogLog from an integer.

Only what has been written to is checked, along with whether a required field is gone. So a write to a large object
costs as much as one to a small one. Lists are always checked as a whole, which takes about 0.1 µs for each item, so long
lists are better kept as maps or streams, or without `items`. With the default limits, about 20,000 items are possible.

## Only methods

```text
tremula --store=... --methods-only='sales.*' --object-class='sales.*=flash_sale.wasm'
```

Then everything except `call` is refused for these objects, including writes above them that would change them.

## Writing a gate

```rust
wit_bindgen::generate!({ path: "wit", world: "both-gates" });

use exports::tremula::object::{access_gate, change_gate, setup};
use tremula::object::{before, context, tree, types::{Error, Value}};

struct Gate;
export!(Gate);

impl setup::Guest for Gate {
    fn configure(_settings: Vec<u8>) -> Result<(), String> { Ok(()) }
}

impl change_gate::Guest for Gate {
    /// An order goes from new to paid to sent, and is never deleted.
    fn check_change(_change: change_gate::Change) -> Result<(), Error> {
        let (old, new) = (text(before::get("state")?), text(tree::get("state")?));
        match (old.as_deref(), new.as_deref()) {
            (None, Some("new")) | (Some("new"), Some("paid")) | (Some("paid"), Some("sent")) => Ok(()),
            (old, new) if old == new => Ok(()),
            _ => Err(Error { code: "transition".into(), message: "that can't be the next state".into() }),
        }
    }
}

fn text(value: Value) -> Option<String> {
    if let Value::Text(text) = value { Some(text) } else { None }
}

impl access_gate::Guest for Gate {
    /// Only its owner may change it.
    fn authorize(access: access_gate::Access) -> Result<(), Error> {
        let owner = text(tree::get("owner")?);
        if !access.writes || owner.is_none() || owner == context::caller() { return Ok(()) }
        Err(Error { code: "not-yours".into(), message: format!("{} isn't yours", access.name) })
    }
}
```

The interface is [object.wit](../src/tremula/objects/wit/object.wit). [gatekeeper](../spec/objects/gatekeeper/src/lib.rs), which the specs use, is a
complete example. A component exports what it needs of `object`, `expiry`, `change-gate`, `access-gate`, and `setup`.

```text
tremula --store=... --object-class='orders.*=gate.wasm,settings=rules.json,mode=report,name=order-rules'
```

- `settings` is a file that `setup.configure` gets.
- `name` appears in errors and metrics. By default, it is the name of the file.
- In `check-change`, `tree` is the object with the change, and `before` without it. `paths` tells what was written to. If the object
  is gone, `exists("")` is false.
- `context.caller` is the name of the caller's token on whatever node they are connected to, never the token. Methods get
  it, too. It is empty without tokens.
- Gates can't change anything, and have no files, no network, and no state of their own. The limits are those of
  [methods](OBJECTS.md#what-is-guaranteed). All gates for one request together get one second and 10,000 objects. Otherwise, it
  fails with `GATELIMIT`, and has to be split up.

Several gates can match the same object. All have to accept: first those that authorize, then those that check, each in this
order: `--methods-only`, `--schema`, `--object-class`, and within these as they are listed. The first one that refuses ends it.

## Which writes are checked

All of them, because gates look at the result of a write before it is logged, not at the operation. If one refuses, all of
the write is undone, including versions, expiries, and indexes, and nobody gets an event.

| Write | |
|---|---|
| `set`, `merge`, `del`, `incr`, `decr`, `incr_float`, `toggle` | checked |
| `list.push`, `list.pop`, `set.add`, `set.rem` | checked |
| `zset.add`, `zset.incr`, `zset.rem`, `zset.pop_min`, `zset.pop_max` | checked |
| `stream.add`, `stream.trim`, `stream.group.create`, `stream.group.read`, `stream.group.ack` | checked |
| `bloom.add`, `hll.add`, `hll.merge`, `ts.add`, `bit.set`, `bit.op` | checked |
| `lease.acquire`, `lease.renew`, `lease.release` | checked |
| `expire`, `persist` | checked. A gate can look at `ttl` |
| `batch` | checked once, for what it leaves. In between, objects can be invalid |
| `call` | checked for what the method leaves, including objects within its own |
| Any of these above objects, `flush` | checked for each object that changes |
| Something expires, or is evicted | not checked |
| What an expiry handler of a class does | only counted and logged |
| `touch`, and reads that restart an idle expiry | not checked |
| `tremula restore` | not checked. Use `gate.check` afterwards |

- **Required fields can expire.** Nobody can refuse that, so don't give them an expiry. A gate of your own can refuse to let anybody do
  so with `ttl`.
- `del` of a path above many ownership roots, and `flush`, aren't one write but one for each slot. If gates refuse some of
  them, the others have happened.
- Objects have to be ownership roots or below them. If they are above, writes to them fail with `GATEFAILED`.
- If an object was invalid before the gate was there, single fields can be repaired one after another.

## How reads are decided

A read is allowed or refused as a whole. Nothing is ever left out of a value, because then nobody could tell.

| Read | |
|---|---|
| Of an object, or something in it | the gate is asked with the path |
| Of something above objects, with wildcards, filters, or `..` | all objects that it could be about have to allow it. Otherwise, it is refused, without saying which one it was. The rest can still be read one by one |
| `exists`, `type`, `pttl`, `children`, `get_meta`, `memory.usage`, and all other reads of a path | like `get` |
| Conditions of a batch, `sources` of `hll.merge` and `bit.op` | like `get` |
| `memory.top` | refused if any object is |
| `index.query` | leaves out what the caller may not read, because its result is a list of single objects |
| `watch` of an object | asked at the start, and again for each change. Changes that the caller may not see are left out |
| `watch` of something above | each change is decided about. If the caller may see what they watch, but not all that a write has replaced, they get the event without its value |
| `live_query` | asked each time. Once it is refused, it ends with the reason `refused` |
| `stream.follow` | asked at the start and for each entry. Once it is refused, it ends with the reason `refused`, so that there are no gaps |
| `dbsize` | allowed. It only tells the number of keys at the top |
| Backups, the object store, and other nodes | not asked. Whoever has access to these has all data |

- Replicas ask as well, with their own copy. If what a decision depends on has changed a moment ago, they may still
  decide by what was there before. `consistency: primary` avoids that.
- The same goes for events: they are decided by what is there when they are sent.
- That something was refused tells that there could be something. If even that is a secret, `authorize` has to refuse for objects that
  don't exist, too.
- An index on a field tells whoever may query it only about objects that they may read. An error of a write
  can still show what a gate knows, if the gate says so in its message.
- Admins are asked like everybody else.

## If something goes wrong

Gates fail closed:

| Code | |
|---|---|
| `REFUSED` | `check-change` has refused it. The message starts with the code of the gate |
| `DENIED` | `authorize` has refused it |
| `GATEFAILED` | The gate has crashed, or exceeded its limits |
| `GATELIMIT` | The request is about too many objects |
| `NOGATE` | This node doesn't have a gate that the data needs |

- **Replicas and recovery don't ask gates** about writes that were accepted once, so a broken gate can't stop them. Failover works
  as usual.
- **Nodes know which gates the data needs**, because it is part of each slot. If a node without one becomes the primary, reads and
  writes that it is about fail with `NOGATE`, instead of being let through. Everything else works. To get rid of a gate for good, remove it from
  all nodes and start them with `--drop-gate=PATTERN=NAME` once.
- **After a network split**, writes that only the old primary had are checked again before they are added. What is no
  longer valid counts as `conflicting_writes`. Whether their callers were allowed to do that isn't asked again, because it was
  decided when they were made.
- Changing a schema doesn't change its name, so there is no way to tell that nodes have different versions other than the `digest` in the metrics.
  During a restart of one node after the other, each write is checked by the version of the primary.

## Starting to use one

1. Add the gate with `mode=report`. It refuses nothing, but counts what it would refuse in `tremula_gate_refused_total`, and logs
   examples, at most one per second for each gate.
2. Check what is there already. This changes nothing, and holds up each slot only for one object at a time. It needs
   admin permission:

   ```text
   > gates orders
   {"checked": 12034, "refused": 2, "failed": 0, "problems": [{"path": "orders.17", "gate": "order", "code": "REFUSED", "problem": "required: total is missing"}, ...]}
   ```

3. Remove `mode=report`.

The metrics are `tremula_gate_asked_total`, `tremula_gate_refused_total`, and `tremula_gate_failed_total`, with the labels `pattern`, `gate`, `mode`, and `digest`.

## What it costs

Inside one slot, without network, log files, or replicas (release build, Apple silicon, median, in µs):

| Operation | No gates | Gates for other paths | A gate that accepts everything | Schema gate |
| --- | --- | --- | --- | --- |
| `set` of a field | 0.14 | 0.15 | 1.5 | 2.3 |
| `incr` of a field | 0.15 | 0.15 | 1.6 | 1.7 |
| `set` of an object with 3 fields | 0.70 | 0.68 | 2.0 | 5.7 |
| `incr` in an object with 100 lines | 0.14 | 0.16 | 1.6 | 1.7 |
| `set` of an object with 100 lines | 12.6 | 13.7 | 14.3 | 113 |
| `get` of a field | 0.056 | 0.066 | 0.59 (`authorize`) | 0.059 |

Three nodes with 2 workers each and 64 clients on the same machine, seven interleaved rounds. The changes are relative to the same server without gates:

| Operation | No gates | p50 / p99 | A gate that accepts everything | Schema gate |
| --- | --- | --- | --- | --- |
| `get` of a field | 345k/s | 0.18 / 0.25 ms | −19% (`authorize`), p99 0.44 ms | −2% |
| `set` of a field | 229k/s | 0.22 / 2.27 ms | −17%, p99 3.12 ms | −7%, p99 2.98 ms |
| `incr` of a field | 224k/s | p99 3.25 ms | −24%, p99 4.25 ms | −12%, p99 4.20 ms |
| `set` of a small object | 154k/s | | −25% | −30% |
| `set` of an object with 100 lines | 20k/s | 1.58 / 16.5 ms | −7% | −44%, p99 27.5 ms |

The machine was shared, and differences below about 15% are within the noise. A server request costs 6 to 14 µs more CPU with a trivial gate, which is more than inside a slot. A gated write allocates about 2.8 KB instead of 0.3 KB, so much of the rest is probably garbage collection.

- A change of a field costs the same in small and large objects, because the schema gate only checks what was touched.
- Writing a whole object costs about 1 µs for each line of 100.
- A list is checked as a whole on every push, at about 0.1 µs per item. With the default limits, a list in a gated object can have about 20,000 items.

## Missing

- A new storage format. Older versions don't know the entry `object.gates`.
- Changing gates without a restart, and distributing them.
- Rules about several objects at once. A gate only sees its own object.
