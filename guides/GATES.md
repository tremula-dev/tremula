# Gates

This is a prototype, like [objects](OBJECTS.md). A *gate* is a plugin of yours that is attached to a path pattern and decides about everything
that matches:

- **`check-change`** sees what a write has made of an object, and refuses it if that isn't valid.
- **`authorize`** decides whether a user of the application may read or write an object, given what is in it.

A gate is a WebAssembly component, like a class with methods, and one component can be both. Tremula tells it what has
changed and lets it look at the object before and after. What is valid, and how that is found out, is up to the plugin alone. Tremula knows no
schema language.

Gates only restrict. [ACLs](CLI_AND_CLIENTS.md) come first, and a gate can't allow anything that they don't.

## A gate for orders

An order has a customer, lines, and a total. The rules:

- It has these fields with the right types, and no others.
- The total is the sum of its lines, of which there are at most 500.
- It goes from `new` to `paid` to `sent`. Once it is paid, only its note and state can change.
- No field may expire alone, and a paid order can neither be deleted nor expire.

Only the first of these is about the form of the data. The others depend on several fields, or on what was there before.
[order](../examples/objects/order/src/lib.rs) has all of it in one file. In Rust, types take care of the form:

```rust
wit_bindgen::generate!({ path: "wit", world: "gate" });

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Order<'a> {
    customer: &'a str,
    state: &'a str,
    total: u64,
    #[serde(borrow)]
    lines: BTreeMap<&'a str, Line<'a>>,
    note: Option<&'a str>,
}
```

And the rest is code. This is the part for the total, slightly shortened:

```rust
impl Guest for Gate {
    fn check_change(change: Change) -> Result<(), Error> {
        let value = tree::get("")?;             // the order with the change
        let order = read(&value)?;              // CBOR, by any library
        let sum: u64 = order.lines.values().map(|line| line.price * line.count).sum();
        if sum != order.total {
            return refuse("total", format!("total is {}, but the lines add up to {sum}", order.total));
        }
        check_step(state_of(before::get("state")?), state_of(tree::get("state")?))
    }
}
```

```text
cargo build --release --target wasm32-wasip2
tremula --store=... --shard-depth=orders=2 --object-class='orders.*=order.wasm'
```

```text
> set orders.7 {"customer": "ann", "state": "new", "total": 20, "lines": {"a": {"sku": "tea", "count": 2, "price": 10}}}
true
> incr orders.7.lines.a.count
REFUSED total: total is 20, but the lines add up to 30 (gate order of orders.7)
> set orders.7.state sent
REFUSED step: an order goes from new to paid to sent (gate order of orders.7)
```

What belongs together has to change together, so another item takes a batch. Gates only see what it leaves:

```crystal
client.batch([
  Tremula::Wire::Request.new("incr", "orders.7.lines.a.count"),
  Tremula::Wire::Request.new("incr", "orders.7.total", 10_i64),
])
```

## What a gate can see

The interface is [object.wit](../src/tremula/objects/wit/object.wit). A component exports what it needs of `change-gate`, `access-gate`, and `setup`, along with
`object` and `expiry` for a class. [gatekeeper](../spec/objects/gatekeeper/src/lib.rs), which the specs use, has all kinds of gates.

| | |
|---|---|
| The object with the change | `tree.get`, `exists`, `children`. If the object is gone, `exists("")` is false |
| The object without it | the same functions of `before`. Only in `check-change` |
| What was written to | `change.paths`, relative to the object. `""` is all of it |
| The operation | `change.operation`, such as `incr`, `call`, or `batch`. `inspect` is a question of `gate.check`, for which nothing changes |
| The type of something | `kind`: `map`, `list`, `set`, `string`, `bytes`, `integer`, `float`, `boolean`, `timestamp`, `stream`, `zset`, `ts`, `bloom`, or `hll` |
| How much is in it | `size`, without reading it |
| When it expires | `ttl`, by itself or with what it is in |
| Types and expiries of all that is in it | `details` |
| Who has asked | `context.identity`: [whatever the application says](#who-somebody-is), or nothing if it is the application itself. `context.token-name`: the name of its token, never the token. Methods get both, too |
| The time | `context.now` |

Some things are easy to get wrong:

- **An object can begin with any field.** `set orders.8.note "hi"` makes an order that has nothing but a note, and `change.paths` is `["note"]`. So only look
  at single fields if `before.exists("")`.
- **An order can become invalid by what is removed**, such as a line, and by an empty map that a batch leaves behind.
- **Look at `details` when you read an object as a whole.** In CBOR, a stream looks like a list, a HyperLogLog like an integer, and a timestamp like text with a tag
  that most libraries skip. `details` lists everything of such a type, and everything with an expiry of its own.
- **Required fields must not expire.** Nobody asks gates when that happens. `details` or `ttl` let a gate refuse the expiry when somebody sets it.
- **Read each value in one way only.** Libraries can be more generous than you think. One for CBOR takes `{"new": []}` for the enum value `new`. A gate that
  compares texts elsewhere then finds no known state, and a rule about the next state can be avoided. The example reads the state as text everywhere.
- **What can't be deleted must not expire either.** Otherwise, `expire` with 1 ms does the same.
- **Don't read more than you need.** A gate that reads all of an object makes a change to one field cost as much as the object is large. If
  `before.accepted()`, the object was fine before the change, so it is enough to look at `change.paths`. See
  [below](#long-objects).

What a gate can't see:

- the operations within a batch, and the arguments of any operation. It gets to know what they have done
- the name of what was written to if it isn't a plain key, such as `my log`, or is in a list. Then `paths` has what that is in. `get` and `details` of that show all keys
- other objects

Gates can't change anything, and have no files, no network, and no state of their own. The limits are those of
[methods](OBJECTS.md#what-is-guaranteed): what a gate does counts, not how long it takes, so its answer doesn't depend on how busy a machine is. All gates for one
request together get 500 million instructions, about half a second, and 10,000 objects. Otherwise, it fails with `GATELIMIT`, and has to be split up. The gate of the example
uses about 14,000 for an order with 2 lines, 360,000 for one with 100, and 5,000 for its note, however long it is.

### Long objects

When a line changes, the new total has to be the old one, less what the line was, plus what it is now. That is quick, however long the order is, but only true
if the old total was right. `before.accepted()` tells that: whether this gate has accepted the object exactly as it was. The
example has a function that uses this:

```rust
fn is_surely_fine(paths: &[String]) -> Result<bool, Error> {
    if !before::accepted() { return Ok(false) }
    // ... looks at the changed lines only
}
```

It never refuses anything. Whatever it isn't sure about, such as a change of `""` or of all `lines`, is up to the full check. So
every rule and its message is in one place, and it is easy to test that both agree: with random changes to two copies, one of which always
reads everything.

- The answer is false if the server doesn't know: after a restart, with a new primary, if something in the object has expired, or if more than 1,000 other
  objects of the slot have changed since. The next change is checked in full, and then it knows again.
- So **it must always be possible to read all of it.** An object that has only grown in small steps could otherwise exceed the limits after a restart, and nobody could
  change it any more. This is why the example has a limit for the lines.

## Access

```rust
impl access_gate::Guest for Gate {
    /// Only its owner may change it.
    fn authorize(access: access_gate::Access) -> Result<(), Error> {
        let owner = text(tree::get("owner")?);
        // This application names its users with a text.
        let user = context::identity().and_then(text);
        if !access.writes || owner.is_none() || owner == user { return Ok(()) }
        Err(Error { code: "not-yours".into(), message: format!("{} isn't yours", access.name) })
    }
}
```

`access` also has the operation of the client and the path within the object. `tree` is the object as it is before the operation.

### Who somebody is

A gate is only asked about requests that have an *identity*. That is an option of the request, and can be anything: a user id, a list of
roles, the claims of a session. Tremula doesn't look at it, and hands it to the gate as `context.identity`.

```crystal
ann = client.with_identity({"id" => 17_i64, "team" => "north"})
ann.get("orders.7")
client.get("orders.7")    # the application itself
```

- **Without an identity, a request is from the application itself**, and `authorize` isn't asked, whatever its token is. So an application that
  serves users has to say for which of them it does something, each time. `client.with_identity` returns a view of the
  client that never forgets it, and that raises if the identity is `nil`.
- `tremula_gate_unasked_total` counts for each gate that authorizes how many requests had no identity. If all of them should have one, it stays 0.
- **With an identity, the answer of the gate is binding**, whatever the token is.
- An identity never adds permissions. ACLs come first, and are about the token as ever. Commands that administer the server or the cluster are `NOPERM` with an
  identity.
- An identity that is null is an error (`BADREQUEST`), because an application that doesn't know who somebody is would otherwise let them do everything. So is one with more than
  8 KiB, and one on an operation inside a batch: it belongs to the batch as a whole.
- Subscriptions keep the identity that they were opened with.
- Tremula believes the application. Whoever has its token can leave out the identity or make one up, so clients that aren't trusted must not connect
  to Tremula directly.
- **`check-change` applies to everybody**, because the data has to be valid for everybody. So does `methods-only`.
- Nodes tell each other on whose behalf a request is. If one doesn't, nothing is done (`TRYAGAIN`): it is never taken for the application.

An identity is a `value` like any other: a text is `text`, and maps and lists are CBOR. `context.token-name` is the name of the token, for those who want to tell
applications apart.

## Attaching one

What is attached to which objects belongs to the cluster, not to the options of its nodes. Commands change it, without a restart:

```text
> plugin attach orders.* order target/order.wasm settings=rules.txt mode=report
{"digest": "91c1…", "changed": true, "unconfirmed": []}
> plugin attach orders.* order mode=enforce
{"digest": "0f3a…", "changed": true, "unconfirmed": [], "before": {"checked": 12034, "refused": 0, "failed": 0, "problems": []}, "late": {"checked": 3, …}}
> plugin list
> plugin rollback orders.* order
> plugin detach orders.* order
> plugin prune
```

`plugin attach PATTERN NAME [COMPONENT]` adds a plugin, or replaces the one with this pattern and name. Whatever isn't given stays as it is, so the second line only
changes the mode. That goes for a new component, too: a gate that only reports keeps doing so, with its settings and limits. The component and the settings are files, which the shell uploads, or hashes of what is stored already.

- `settings` is any file. The component gets its content in `setup.configure`, once for each instance, and Tremula doesn't look at it. So one component can serve several
  patterns with different rules, in whatever format it likes. If it returns an error, the plugin isn't attached.
  `settings=` without a file removes them.
- `NAME` appears in errors and metrics.
- `mode=report` refuses nothing. See [below](#starting-to-use-one).
- `instructions=N` and `isolated=true` are the limits of a call, like `--object-instructions` and `--object-isolation`.

Only the application itself may do any of this: with a token that has `a` on `*`, or without tokens, and [without an identity](#who-somebody-is). Components aren't
signed. Whoever has such a token decides what is run in the slots, within the limits of a component.

The program has the same as `client.plugin_put`, `plugin_attach`, `plugin_roll_back`, `plugin_detach`, `plugin_list`, and `plugin_prune`.

Several gates can match the same object. All have to accept: first those that authorize, then those that check, each in this
order: [`methods-only`](#only-methods), then the others in the order in which they were attached. Replacing one keeps its place. The first one that refuses ends it.

### What happens then

1. The node that gets the command looks whether the component can be used at all, and announces the change in the manifest.
2. All nodes load and compile it. The old version stays in use. If one of them can't use it, the change is cancelled (`BADPLUGIN`, with the name of the node), and also if
   one isn't ready within 30 seconds (`NOTREADY`).
3. If it is a gate that checks changes, and is enforced, it is asked about all objects that are there already. If it refuses any of them, the change is cancelled with a summary
   (`INVALIDDATA`). With `force`, it goes on.
4. A second manifest makes it effective, for all plugins of the cluster at once. The command waits until every node has confirmed that it goes by it.
5. What has changed between 3 and 4 is checked again.

There is one change at a time. Others get `SWITCHING` meanwhile, and nothing of them has happened. That is also the answer if somebody else has changed the same plugin since the node looked what it is like.

Only the requests of one connection wait for each other: everything about plugins is carried out in the order in which it was sent, so a pipeline can attach something, go back, and list the result. Other requests of that connection go on meanwhile.
To watch a change with `plugin list`, use another connection than the one that makes it.

**If anything goes wrong before the fourth step, nothing has changed.** If the node with the command crashes, others cancel the change: when it has been given up by the cluster, or hasn't been heard
for 30 seconds. From the fourth step on, the change is made. If the connection is lost, `plugin list` tells which it was, and the same command can be repeated: it does nothing if everything is that way already. Only `plugin rollback` must not be, because doing it twice leads back.

**What is guaranteed** once `plugin attach` of an enforced gate has returned:

- Each further write is judged by the new version, on whatever node, also after failures, restarts, and a restart of the whole cluster.
- Every object that was there is valid, except what the result lists: `before` has what was refused in step 3, which can only be something with `force`, and `late` what was written by step 5
  without having been judged by the new version. Those writes were confirmed, so they stay, and it is up to you to repair them. `late` is nearly always without problems,
  because there are only milliseconds between the steps. If the old version was as strict, it always is.
  If it has `incomplete`, a part of a slot couldn't be asked, for example because its node has just failed: the new version is in use all the same.
  Its `checked` counts what it had to look at again. Both list up to 20 problems. `gates` in the shell finds all of them.
- If `unconfirmed` isn't empty, these nodes haven't confirmed the change within another 30 seconds, although the others can still hear them. Until they do, they may judge by the old version. Repeating the command doesn't
  check again. Use `gates` once they respond.

While a change is going on, each write is judged by one version, never by none: that of the primary at this moment. So for a moment, two slots can use different ones.

### Nodes that don't respond, and new ones

- A node that is dead or cut off loses its slots after its lease, as ever, and is removed from the cluster, by default after about 15 seconds. Then the change goes on without it. When it comes back, it starts over with
  what is attached by then. The 30 seconds are for nodes that are alive, but can't get ready, for example because they can't read the object store.
- A node only gets slots once it has everything that is attached. `missing_on` in `plugin list` has the names of those that lack something. If no node has it, such as when the
  object store has lost a component, slots are still assigned, and what needs the plugin fails with `NOGATE`. Everything else works.
- A primary only judges with exactly the version in the manifest, never with another one that it has.

### Going back, and cleaning up

The version before the last change is kept for each plugin, with its settings and limits, so `plugin rollback` needs no file. It is a change like any other, with the same checks, and doing it twice leads back. Detaching a plugin ends that: there is
no former version afterwards.

Components and settings are stored in `plugins/` of the object store, up to 16 MiB each, by their hash and something random. So what was deleted and is uploaded again is another object, which nothing that was meant for the first one can hit. `plugin prune` deletes those that are neither attached, nor a former version, nor part of a change that is going on. That includes
what was only uploaded with `plugin put`. Nothing is ever deleted without this command.

### Options of the server

```text
tremula --store=... --object-class='orders.*=gate.wasm,settings=rules.txt,mode=report,name=order-rules'
```

This is for a new cluster, and for a single node on which you develop. `--object-class` and `--methods-only` attach to a new cluster what they say, before anybody can write to it. As long as
the cluster has never had a node with another name, and nobody has used a `plugin` command that changes something, they replace the list with each start. There is no check of what is there then.

After that, the cluster decides. A node with other options logs a warning, and goes by what the cluster says. So a node that restarts with an old file changes nothing.
Leaving out all options doesn't detach anything. Use `plugin detach`.

## Only methods

```text
> plugin attach sales.* flash_sale flash_sale.wasm
> plugin attach sales.* methods-only
```

Then everything except `call` is refused for these objects, including writes above them that would change them. This needs no component. For a new cluster, `--methods-only='sales.*'` does the same.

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
| `tremula restore` | restored in any case, and [checked afterwards](#restoring) |

- **Required fields can expire** if a gate has let somebody give them an expiry, or if that was before the gate.
- `del` of a path above many ownership roots, and `flush`, aren't one write but one for each slot. If gates refuse some of
  them, the others have happened.
- Objects have to be ownership roots or below them. If they are above, writes to them fail with `GATEFAILED`.
- If an object was invalid before the gate was there, it is up to the gate what can be done with it. One that always judges all of it only accepts
  a write that repairs everything.

## How reads are decided

This is about requests with an identity. A read is allowed or refused as a whole. Nothing is ever left out of a value, because then nobody could tell.

| Read | |
|---|---|
| Of an object, or something in it | the gate is asked with the path |
| Of something above objects, with wildcards, filters, or `..` | all objects that it could be about have to allow it. Otherwise, it is refused, without saying which one it was. The rest can still be read one by one |
| `exists`, `type`, `pttl`, `children`, `get_meta`, `memory.usage`, and all other reads of a path | like `get` |
| Conditions of a batch, `sources` of `hll.merge` and `bit.op` | like `get` |
| `memory.top` | refused if any object is |
| `index.query` | leaves out what the user may not read, because its result is a list of single objects. If a gate can't say that, the query fails like `get` |
| `watch` of an object | asked at the start, and again for each change. Changes that the user may not see are left out. If a gate can't say that, because it fails or is missing, the `watch` ends with the reason `failed` |
| `watch` of something above | each change is decided about. If the user may see what they watch, but not all that a write has replaced, they get the event without its value |
| `live_query` | asked each time. Once it is refused, it ends with the reason `refused` |
| `stream.follow` | asked at the start and for each entry. Once it is refused, it ends with the reason `refused`, so that there are no gaps |
| `dbsize` | allowed. It only tells the number of keys at the top |
| Backups, the object store, and other nodes | not asked. Whoever has access to these has all data |

- Replicas ask as well, with their own copy. If what a decision depends on has changed a moment ago, they may still
  decide by what was there before. `consistency: primary` avoids that.
- The same goes for events: they are decided by what is there when they are sent. A user never gets a value that they couldn't read at that
  moment. If something else is there by then, the event of a `watch` has no value.
- **A method can return what `authorize` would deny.** Methods are trusted code of the application. A `call` is authorized by the gates of the
  object that has the method, and of those that this object is in, with the name of the method in `path`. Gates of objects within it aren't asked about what the
  method reads. It gets [the identity](#who-somebody-is), so it has to decide itself what it returns to whom. What it changes is judged by all gates.
- That something was refused tells that there could be something. If even that is a secret, `authorize` has to refuse for objects that
  don't exist, too.
- An index on a field tells whoever may query it only about objects that they may read. An error of a write
  can still show what a gate knows, if the gate says so in its message.

## If something goes wrong

Gates fail closed:

| Code | |
|---|---|
| `REFUSED` | `check-change` has refused it. The message starts with the code of the gate |
| `DENIED` | `authorize` has refused it |
| `GATEFAILED` | The gate has crashed, or exceeded its limits |
| `GATELIMIT` | The request is about too many objects, or gates have too much to do for it |
| `NOGATE` | This node doesn't have a gate or a class that the data needs |

- **Replicas and recovery don't ask gates** about writes that were accepted once, so a broken gate can't stop them. Failover works
  as usual.
- **All nodes know which gates there are**, because the [manifest](PROTOCOL.md#what-the-manifest-knows-about-plugins) of the cluster says so. If a node lacks one, reads and writes that it is
  about fail with `NOGATE`, instead of being let through. `plugin detach` gets rid of one that can't be repaired, and needs nothing but the manifest.
- **After a network split**, writes that only the old primary had are checked again before they are added. What is no
  longer valid counts as `conflicting_writes`. Whether those who made them were allowed to do that isn't asked again, because it was
  decided when they were made.

## Starting to use one

The cluster needs storage format 2. If it was created by an older version or without gates, replace all nodes with the new version first, and then run
[`upgrade`](OPERATIONS.md#upgrades). Before that, `plugin` commands fail, and nodes with options for plugins refuse to start.

1. Attach the gate with `mode=report`. Then it refuses nothing, but counts what it would refuse in `tremula_gate_refused_total`, and logs
   examples, at most one per second for each gate.
2. Check what is there already. This changes nothing, and holds up each slot only for one object at a time. It needs
   admin permission:

   ```text
   > gates orders
   {"checked": 12034, "refused": 2, "failed": 0, "problems": [{"path": "orders.17", "gate": "order", "code": "REFUSED", "problem": "invalid: missing field `total`"}, ...]}
   ```

3. Repair that, and attach it with `mode=enforce`. This checks everything once more.

A gate that authorizes is effective at once. Nothing can be checked in advance, so use `mode=report` first here, too.

The metrics are `tremula_gate_asked_total`, `tremula_gate_refused_total`, `tremula_gate_failed_total`, and `tremula_gate_unasked_total` (requests of the application itself, which `authorize` wasn't asked about), with the labels `pattern`, `gate`, `mode`, and `digest`.

## Restoring

A backup has the components and settings, and the restored cluster has the same plugins as the one before, including the former versions. `tremula restore` restores everything, whatever gates say. Then it asks them about each object, like `gates` does:

```text
$ tremula restore --from=s3://backups/shop --store=s3://bucket/shop-2
Restored 20260131T235959Z ... into 256 slots. Start nodes with --store=s3://bucket/shop-2 to use it
  orders.17: REFUSED invalid: missing field `total` (gate order)
gates checked=12034 refused=1 failed=0 complete=true
```

- Problems don't undo anything, and the exit status is still 0. With `--strict`, it is 3 if there was any problem. 1 means that there is no new cluster.
- The last line always looks like this, so scripts can use it. `complete=false` means that the check was
  interrupted, or that a gate with `mode=report` couldn't be loaded. For an enforced one, all of its objects count as `failed` (`NOGATE`). If there are no gates, the line is missing.
- A change that was going on during the backup isn't part of it. `tremula backup --verify` reads the components, too.

## What it costs

Inside one slot, without network, log files, or replicas (release build, Apple silicon, medians in µs):

| Operation | No gates | Gates for other paths | A gate that accepts everything | The gate for orders |
| --- | --- | --- | --- | --- |
| `get` of a field with an identity | 0.09 | 0.11 | 0.73 (`authorize`) | 0.11 |
| `get` of a field without one | 0.09 | 0.11 | 0.16 | 0.11 |
| `set` of the note | 0.15 | 0.15 | 1.0 | 1.5 |
| One more of a line and its total, as a batch, in an order with 2 lines | 0.69 | | 2.3 | 3.6 |
| `set` of an order with 2 lines | 0.85 | | 1.8 | 3.1 |
| `set` of the note of an order with 100 lines | 0.15 | | 1.0 | 1.7 |
| One more of a line and its total, in an order with 100 lines | 0.65 | | 2.3 | 3.7 |
| `set` of an order with 100 lines | 22 | | 24 | 48 |

Without an identity, a `get` of a plain path takes a shorter way, on which finding out that a gate is only to be counted takes about 15 ns, 4 of them for the counter.
With an identity, a request takes the longer way, and has a few more bytes.

Components are compiled before they are used, not with the first call, and there is an instance for each worker by then. Instances are used again (except with `isolated`).

How long the commands take, with three nodes on one machine, a local directory as the object store, and no other load (single measurements):

| | 100 orders | 20,000 orders |
| --- | --- | --- |
| `attach` of the gate for orders with `mode=report` | 80 ms | 110 ms |
| The same with `mode=enforce`, which checks all orders | 105 ms | 320 ms |
| `detach` | 15 ms | 20 ms |

About 10 ms of each is the start of the shell. With S3, each manifest takes longer.

One node with `--write-consistency=eventual`, so that nothing waits for the object store, and `set` of the note, six interleaved rounds:

| No gates | A gate that accepts everything | The gate for orders |
| --- | --- | --- |
| 151k/s | 140k/s (−7%), +2.2 µs CPU | 129k/s (−15%), +3.3 µs CPU |

Three nodes with 2 workers each and 64 clients on the same machine, seven interleaved rounds, before gates became faster. The gates are compared with none in the same round:

| Operation | No gates | A gate that accepts everything | The gate for orders |
| --- | --- | --- | --- |
| `get` of a field | 124k/s | −3%, +3 µs CPU | +10%, −1 µs CPU |
| `set` of the note | 92k/s | +1%, −2 µs | +4%, +3 µs |
| A line and its total, 2 lines | 72k/s | −8%, +9 µs | −9%, +18 µs |
| `set` of an order with 2 lines | 67k/s | +3%, +10 µs | −25%, +25 µs |
| `set` of the note, 100 lines | 86k/s | −3%, +3 µs | −7%, +7 µs |
| A line and its total, 100 lines (*) | 54k/s | −38%, +16 µs | −38%, +37 µs |
| `set` of an order with 100 lines | 7.7k/s | +1%, +52 µs | −33%, +396 µs |

(*) Measured later than the rest, in eleven rounds on a busier machine, so only its CPU time is comparable. When the gate still read all lines, it was +309 µs.

Other programs were using the machine, so differences of about 10% mean nothing, and an idle machine is two to three times as fast.

- A gate costs a few µs for each write, whatever the size of the object, if it only reads what it needs.
- Reading an object as a whole costs about 0.3 µs for each line in the slot, and more in CPU for the garbage collector. That is why the example
  only looks at the lines that have changed. Without that, one more of a line would take as long as setting all 100.
- With the default limits, a gate like this can read about 2,000 lines with short names, but only half of that if it has to compare them with what was before, and less
  with long names. So the limit of the example is 500.

## Missing

- Rules about several objects at once. A gate only sees its own object.
