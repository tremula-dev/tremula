# Objects with Behaviour

This is a prototype. A *class* is a WebAssembly component that is attached to a path pattern. Everything that
matches is an *object* with the methods of that class:

```text
> plugin attach sales.* flash_sale examples/objects/flash-sale/flash_sale.wasm
```

```crystal
client.call_method("sales.shoes.open", {"stock" => 100_i64})
client.call_method("sales.shoes.reserve", {"hold" => "h1", "ttl_ms" => 60_000_i64})
client.call_method("sales.shoes.confirm", {"hold" => "h1"})
```

A method reads and writes its object next to the data, while nobody else can change it. That replaces reading,
deciding on the client, and trying again if someone else was faster.

A batch with a guard on a *value*, such as `stock >= 1`, needs no second try either and costs about the same.
Methods are for what guards can't express: decisions that depend on several values, things that have to happen
when something expires, and rules that no client may get around. [Gates](GATES.md) are the other half of the last one: plugins that
validate whatever changes an object, in any way they like, and decide who may read and write it. One component can be both.

That is a command of `tremula shell`. [Attaching one](GATES.md#attaching-one) has all about it, because it is the same for gates. All nodes get the class at once, and its next version in the same way, while the cluster is in use.
For a new cluster, or a single node to develop with, there is an option: `tremula --store=... --object-class='sales.*=flash_sale.wasm'`.

They need [storage format 2](PROTOCOL.md#versions). A new cluster that is started with the option has it. In others, run
[`upgrade`](OPERATIONS.md#upgrades) once all nodes have this version.

## Writing a class

The interface is [object.wit](../src/tremula/objects/wit/object.wit). [flash-sale](../examples/objects/flash-sale/src/lib.rs)
is an example in Rust, built with `cargo build --release --target wasm32-wasip2`. [order](../examples/objects/order/src/lib.rs) is one that only validates.

- The pattern consists of keys and `*`. Its matches have to be ownership roots or below them. Two patterns
  must not match the same object.
- Paths are relative to the object. There is no way to reach anything outside of it.
- State belongs in the tree. An instance is reused for other objects and calls, so what a class keeps in its own
  memory can turn up anywhere. `isolated=true` prevents that, but is slow.
- `context.now` is the time of the call, `context.random-id` a random id, `context.identity` [the user](GATES.md#who-somebody-is) that
  the application calls the method for, if it says so, and `context.token-name` the name of its token, on whatever node. There are no files, no network, and
  no environment.

## What is guaranteed

- **Methods decide themselves what they return.** They are trusted code of the application, and can read all of their object. If
  [gates](GATES.md#how-reads-are-decided) are attached to something within the object, these aren't asked about that, so a method can return what `authorize` would deny. Use the identity if
  that matters. Gates of the object itself authorize the call, and all gates judge what it changes.
- **All or nothing.** The changes and the answer are one entry of the log. If the method returns an error, crashes,
  or exceeds a limit, everything is as before, including versions, expiries, and indexes, and no event is sent.
- **Runs once.** Replicas and recovery apply the recorded changes and never run the class. A repeated `write_id`
  gets the recorded answer. Calls that were refused aren't recorded, and run again if they are repeated.
- **Limits.** 10 million instructions, which can be changed, 16 MiB of memory, 10,000 changes, and
  4 MiB for these. Nothing else happens in the slot while a method runs.
- **Work counts, not time.** A machine that is busy refuses nothing that another one would accept. What a component has done for it
  counts as instructions, too (see [work.cr](../src/tremula/objects/work.cr)):

  | | |
  |---|---|
  | Any function of `tree` and `before` | 50, and 2 for each byte of the path |
  | `get`, `children`, `details` | 25 for each thing in the maps and lists that they go through, and 1 for each 2 bytes of text |
  | `details` | 400 for each entry of the result |
  | `size` of a map | 2 for each thing in it |
  | `set`, `add`, `delete`, `expire` | 600, and 100 for each thing in the value |
  | `before.*` | 20 for each node that the change has touched |
  | An error | 5,000 |
  | `random-id`, and each function of WASI | 500, and 4 for each random byte |

  With these, 10 million took less than 20 ms on an Apple M5 Max, whatever a component spent them on ([work.cr](../benchmarks/work.cr)).
- **Consistency.** `durable` unless the call says otherwise.

A call is one change for `version`, whatever it does to how many nodes.

## Expiry

If a class exports `expiry`, it is called for every node in its objects that expires, such as a hold. What it
changes and the removal are one entry. The node is still there during the call.

- Reads don't see the node from the moment it expires. Until the sweep, which runs every 100 ms, a
  reader can find a hold gone but its stock not back yet.
- Writes and calls don't: before a write to an object, everything in it that has expired is dealt with.
- If the class fails or a node doesn't have it, the node stays in memory and is tried again after 100 ms, then 200 ms, and
  so on up to 30 s. Until then, writes and calls for that object fail with `OVERDUE`. Deleting the whole object
  is always possible.
- If the object itself expires, or something above it, everything goes without a call.
- Which patterns need this is part of the data of a slot. A primary without the class doesn't remove such nodes.
- **If the class is detached**, or its next version has no `expiry`, whatever expires in its objects is removed like all other data, and nobody is called. That includes
  what the class has failed for until then. A hold would be gone without its stock coming back, so let holds run out before you detach it.

### A new version

- Calls that were made before are done. Each further one runs the new version, on whatever node, once `plugin attach` has returned.
- State stays as it is. A new version has to understand what the old one has written, also because `plugin rollback` can lead back to it.
- Something that is waiting for its expiry is handled by the version of that moment.

## Memory limits and network splits

- `allkeys-lru` removes whole ownership roots, and objects in them, without asking the class. An object that
  must not get lost needs `noeviction`. `volatile-ttl` never removes parts of an object whose class handles expiry.
- If a primary was cut off and another took over, calls that only the old one had are added later if nothing else
  has changed the object since. Otherwise, they are left out as a whole, together with all later ones of that
  object, and count as `conflicting_writes`. Somebody may have got an answer for such a call. This can only
  happen to calls with less than `durable`.

## Missing

- Handlers for conflicts, and converting objects for a new version of their class.
- `call` in a batch.
