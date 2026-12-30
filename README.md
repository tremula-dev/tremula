# Tremula

An in-memory, tree-structured distributed cache and key/value store written in Crystal.

Instead of a flat keyspace, the whole store is one tree, and every command works on a path in it. A session can be one structured object: change a field deep inside it, expire it as a whole, or let its parts expire with it.

> **Status: beta.** The cluster is new. It is tested against killed nodes, network splits, crashes of all nodes, stalled replicas, and object store outages, and in a local Kubernetes cluster with a server that speaks the S3 protocol. It has not been in production yet, nor used with real S3, Google Cloud Storage, or Azure. See [Limits](#limits).

## What it does

- **Ownership**: expiring or deleting a node of the tree takes everything below it along. TTLs are fixed, or restart whenever anything below is accessed (`idle_ttl_ms`), which is what sessions need.
- **Changes inside structured data**: `incr`, `toggle`, `merge`, `list.push`, `set.add`, and so on work at any depth. Batches with guards are atomic, `if_version` gives optimistic concurrency, and `lease.*` gives locks with fencing tokens.
- **Data types at any path**: maps, lists, sets, sorted sets, streams with consumer groups, Bloom filters, HyperLogLogs, time series, and bitmaps.
- **Subscriptions**: follow a stream, watch a subtree, or get a query's new result when it changes, on the same connection as everything else. A client that misses something is told so.
- **Cluster**: all data is in memory on a primary and at least one replica. Any node takes any request. Every write is in an object store before the client gets its answer, unless it asks for less. That store also decides who is in charge, and is the only other thing a cluster needs.
- **Protocol**: CBOR in 8-byte frames, specified in [guides/PROTOCOL.md](guides/PROTOCOL.md) with test vectors.
- **Operations**: backups, upgrades without interruption, checksums for everything that is stored, memory limits with eviction, limits for each client, ACLs by path prefix, TLS for clients and between nodes, new tokens and certificates without a restart, Prometheus metrics with alerts, an interactive shell, a container image, and a [Helm chart](deploy/helm/tremula). See [guides/OPERATIONS.md](guides/OPERATIONS.md).

## Guides

Full product documentation lives in [guides/](guides/README.md):

- [Data Model, Types & Queries](guides/DATA_MODEL_AND_TYPES.md) — tree hierarchy, ownership roots, all 15 node types, bitmaps, path/query syntax, cascading expiry, versioning, and eviction.
- [Command Reference](guides/COMMANDS.md) — every operation, parameter, option, return shape, ACL requirement, batchability, and error code.
- [Objects with Behaviour](guides/OBJECTS.md) and [Gates](guides/GATES.md) — prototypes: methods next to the data, and plugins that validate changes and decide about access.
- [CLI, Configuration & Clients](guides/CLI_AND_CLIENTS.md) — server flags & YAML config, interactive `shell`, `backup`/`restore`, Crystal `Client` & `ClusterClient` APIs, admin HTTP endpoints, ACLs, and TLS.
- [Architecture & Clustering](guides/ARCHITECTURE.md) — engine internals, sharding, Paxos elections, failover, replication, object-store durability, local journals, and partition salvage.
- [Wire Protocol Specification](guides/PROTOCOL.md) — normative binary frame format, CBOR subset, schema tables, slot routing, and hex test vectors.
- [Operations Runbook](guides/OPERATIONS.md) — Kubernetes deployment, sizing, client limits, backups & restores, rolling upgrades, secret rotation, metrics, and alert response.

## Quick start

```shell
shards install
crystal build src/cli.cr -o bin/tremula -Dexecution_context --release --no-debug
```

On macOS with Homebrew's Crystal, add `--link-flags="-fuse-ld=ld"` if `lld` can't link.

A cache on its own, without any persistence:

```shell
./bin/tremula --port 7420 --shard-depth sessions=2 --max-memory 1000000000 --eviction allkeys-lru
./bin/tremula shell --port 7420
```

From Crystal:

```crystal
client = Tremula::Client.new("127.0.0.1", 7420)
client.set("sessions.s1", {"user" => "ada".as(Tremula::Value), "views" => 0_i64.as(Tremula::Value)}, idle_ttl_ms: 1_800_000_i64)
client.incr("sessions.s1.views")
client.get("sessions.s1.user") # => "ada"
```

### A cluster

Nodes that use the same object store form a cluster. There is nothing else to configure, and no list of members:

```shell
./bin/tremula --port 7420 --store file:///tmp/hive --shard-depth sessions=2
./bin/tremula --port 7421 --store file:///tmp/hive
./bin/tremula --port 7422 --store file:///tmp/hive
```

`file://` is for nodes on one machine. Otherwise use `s3://bucket/prefix`, `gs://bucket/prefix`, or `az://container/prefix`, with credentials in the usual environment variables of each provider, `--host 0.0.0.0`, and `--advertise-host` with an address that the other nodes can reach. If other machines can connect, Tremula only starts with tokens (`--acl-file`), or with `--allow-unauthenticated` for a network where everybody may read and write everything. The node that starts first decides the number of slots, the lease time, and the initial shard depths.

One node with a store works too. Its data survives restarts.

### In a container

```shell
docker build -t tremula .
docker run -p 7420:7420 tremula --allow-unauthenticated --max-memory 500000000 --eviction allkeys-lru
```

The image runs as a user without privileges, and listens on all interfaces. For Kubernetes, there is a [Helm chart](deploy/helm/tremula), and [guides/OPERATIONS.md](guides/OPERATIONS.md#installing-it-in-kubernetes) explains how to install it. There is no published image yet.

All options can be in a YAML file (`--config`), with underscores and, for times, the unit in the name: `flush_interval_ms`. See `--help`.

## How the cluster works

- **Slots.** Data is divided into 256 slots by ownership root: the first key of a path, or the first two below `sessions` with `--shard-depth sessions=2`. Everything below an ownership root stays together.
- **Primaries and replicas.** Each slot has a primary, which applies its writes, and `--replication-factor` minus one replicas, two copies in total by default. Slots are spread evenly, and move when nodes come and go. A node takes over a slot only after it has all of its data.
- **Replication.** The primary sends each write to the replicas at once. Whatever comes up while a message is on its way goes with the next one, so that this keeps up with any load.
- **Object store.** It is the source of truth. A primary uploads a write as soon as its replicas have it, and by default the client gets its answer after that. Whatever comes up during an upload, or within `--flush-interval` (20 ms) after it, shares the next one, in one object for all slots of the node. Each node packs its small objects into larger ones, and every 5 minutes it stores complete copies of the slots that changed. If all copies in memory are lost, slots are loaded from there.
- **Who is in charge.** Slot assignments are in a numbered *manifest*. Each new one is a new object in the object store, and only the first node to create it succeeds. Nothing is in effect before that. With three or more nodes, a majority agrees on it first (Paxos), so that a primary has stopped before another one starts.
- **Failover.** A write that can't reach its primary makes the nodes check that primary at once, and they ping each other every 10 ms in any case. If a majority finds that a node refuses connections or is silent for `--failover-timeout` (60 ms), it elects new primaries for its slots. These have all confirmed writes in memory already, so they start as soon as the object store has the decision, which takes one request. If there is no majority left, the object store decides alone, after about a second. Nobody waits for a lease.
- **Never two primaries.** A primary needs a permit from a majority, renewed with every ping and valid for half the failover timeout. Nodes that vote to replace it first let the permits they gave it run out. So a primary that was only cut off or frozen has stopped before the next one starts. If most nodes are lost at once, nobody can be asked. Then the object store keeps the former primary from storing anything more, so it can't confirm any `durable` write.
- **Two copies again.** A slot that has lost its replica gets a *backup* in the same election: another node that keeps all writes that aren't in the object store yet. Together with the object store it has everything, so writes are confirmed from memory again at once, not only after the backup has loaded the whole slot.

### Surviving crashes of all nodes

`durable` writes, the default, are in the object store, so they survive this anyway. For all others, copies in memory protect against the failure of single nodes. So that they also survive if all nodes crash at the same moment, each node keeps a *journal* in a local directory. A write is in there before its client gets the answer, and before a replica confirms it.

When a node starts again, it first makes sure that everything in its journal is in the object store, and gives the primaries what they lack. The journal is a buffer, not a copy of the data: what the object store has is deleted from it, so it normally takes a few dozen megabytes.

The directory is `tremula-journal/PORT` below the working directory, unless `--journal` names another one. It has to be the same after a restart, and each node needs its own. The Docker image uses `/var/lib/tremula`, so mount a volume there. `--no-journal` turns the journal off, for machines without a disk that survives a restart. Without `--store` there is none.

**If only some nodes come back.** The others go on with what the object store has. That includes all `durable` writes, but it can lack `replicated` ones whose upload hadn't finished. These are added as soon as a node that has them in its journal is started again. With `--recovery-wait SECONDS`, slots wait for such a node first, which makes it less likely that anybody sees old data, but the outage longer.

**Power failures.** By default, the journal covers crashes of the program, but not of the whole machine, which may lose what the operating system hasn't written to the disk yet. With `--journal-sync`, a write also waits for the disk of its primary. That is much slower. These are `replicated` writes to three nodes on one busy laptop, which share its SSD:

| | 1 client | 32 clients |
|---|---:|---:|
| `--no-journal` | 0.2 ms per write | about 80,000 writes/s |
| with a journal (default) | 0.2 ms per write | about 53,000 to 68,000 writes/s |
| `--journal-sync` | 8 ms per write | about 900 to 1,000 writes/s |

`durable` writes, the default, took 2 ms there, and 32 clients got about 12,000 to 13,000 writes/s, with a `file://` store on the same SSD.

If the disk fails, the node goes on without the journal, reports `journal_healthy` as 0, and catches up when the disk works again.

A journal also makes restarts faster after a crash: nobody has to wait for the leases of the former runs to end.

### Consistency

Each write can say what to wait for, or leave it to `--write-consistency`:

| `consistency` | Replies when | Lost if |
|---|---|---|
| `durable` (default) | the object store has it | the object store loses it |
| `eventual` | the primary has applied it, and has it in its journal | the primary crashes in that moment and doesn't come back |
| `replicated` | every replica in sync has it, too, or the object store if there is no such replica | all copies crash before the upload is done, normally some tens of milliseconds, and none of them comes back with its journal |

Reads are answered by primaries and replicas. A replica is normally behind by a network round trip, and doesn't answer once it is more than a second behind. A client always sees its own writes if it stays with one node or uses `ClusterClient`. `consistency: "primary"` gives the latest state in any case.

```crystal
client.set("orders.o1", order)
client.incr("pages.home.views", consistency: "replicated") # faster, for what matters less
client.get("orders.o1", consistency: "primary")
```

A failed node doesn't make writes fail. A write to a slot without a primary waits until there is one, normally for little more than 100 ms. It only fails if it can't be made as safe as it should be:

- `NOSTORE`: it needs the object store, and that couldn't be reached for `--store-timeout` (2 seconds). After that, such writes fail at once until the object store is back. `replicated` and `eventual` writes go on as long as the slot has a primary with a replica, but no longer than the leases last.
- `TIMEOUT`: it couldn't be confirmed within `--write-timeout` (15 seconds), for example on the wrong side of a network split.

A write that has failed may still take effect later, unless the message says that it had none. If a node fails while it handles a write, the node that the client is connected to sends the write to the next primary. Each write has an id that is stored with the data, so a primary recognises what it already has, and nothing is applied twice.

`ClusterClient` does the same if the node it is connected to fails. A plain `Client` loses its connection in that case, and can't know what became of the writes that had no reply; to repeat them safely, give them a [`write_id`](guides/PROTOCOL.md#write-ids). Writes that make no sense or aren't allowed, such as `incr` on a text, still get an error, and so does `noeviction` when the memory is full.

### When something fails

| What | What happens |
|---|---|
| A node crashes | Its replicas take over. Writes to its slots, and `primary` reads, wait for about 40 to 70 ms and one request to the object store, or longer on machines with far more work than cores. `eventual` reads are answered by replicas, through any node |
| A node hangs, or nobody can reach it | The same after `--failover-timeout`, so for about 60 to 100 ms and one request to the object store. When it responds again, it gets its data from the others and takes its share of the slots back |
| One of two nodes fails | The other one takes over as soon as the object store has recorded it. That adds a few round trips to the object store: hardly any time with `file://`, but possibly more than 100 ms with S3 |
| Most nodes fail at once | The others take over after about a second, and load what they don't have from the object store. That takes about two seconds if all that are left had just been replaced themselves |
| A node is stopped with SIGTERM | It stores its writes and gives up its lease, so others take over at once. With `--drain-on-shutdown`, it moves its slots away first |
| A node can't reach the object store, but others can | The others take over its slots after about a second |
| The object store is unreachable for all | `durable` writes fail with `NOSTORE`. Others go on until the leases end, and then fail, too. `eventual` reads continue. Nothing in memory is lost, and no node can be replaced until the object store is back |
| The network splits | One side goes on, and nothing is lost: see [below](#when-the-network-splits) |
| All nodes crash | The next ones to start load everything from the object store and the journals. If none of them has a journal, they wait for the leases to end first |

### When the network splits

At most one side can confirm `durable` writes to a slot at any time, because the object store only accepts them from one. Writes on the other side fail after `--write-timeout`, unless the connection is back before that. `eventual` reads continue there, from copies that get older.

| What | What happens |
|---|---|
| A part with most nodes is left | It goes on after about 100 ms and one request to the object store. The others stop before that, and after a quarter of a second store everything they have. Slots whose copies were all on the smaller side go on as soon as that is done |
| No part has a majority, such as two halves, or three parts | All stop and store what they have. Then the object store decides which one goes on, normally within a second, and with a preference for the largest |
| Two nodes can't reach each other, but others can reach both | Both stay. They talk through a third node, and their slots get replicas that they can reach |
| Messages arrive in one direction only | A node that can't answer is replaced after about four times the failover timeout |
| The smaller side can't reach the object store either | The larger side goes on. Slots with all copies on the smaller side follow after about a second, with what was stored. `replicated` writes that weren't are added when the nodes are back |
| The larger side can't reach the object store, but the smaller one can | The smaller side goes on after about a second. The larger one can't confirm any `durable` write. `replicated` ones and `primary` reads continue there until the leases end, so these reads can miss what the other side writes. What was written is put together when the connection is back |
| Nobody can reach the object store | `durable` writes fail with `NOSTORE`, as in any outage of it |

A node that was cut off can have writes that the others went on without: `eventual` ones that it accepted in the last moment, or, if it had all copies of a slot and couldn't reach the object store, `replicated` ones since it last could. It keeps them, and gives them to the new primary when it is back. Increments, list and stream entries, and everything else that adds something are always added. A `set` or `del` is only made up for if nobody has changed the same place since. If somebody has, the later change stays, as if the two had come in that order. The metrics `salvaged_writes` and `conflicting_writes` tell how often that happens.

## Paths

A path is a dot-separated list of keys, each made of letters, digits, `_`, and `-`, so UUIDs and numeric ids work: `sessions.550e8400-e29b-41d4-a716-446655440000.cart`. Reads can go on with a `pathological` expression, such as `cart[?(@.qty > 1)].sku`. Keys with other characters, such as email addresses, can be stored inside a map but not addressed.

## Limits

- By default, a write takes as long as an upload to the object store: one to a few milliseconds with `file://`, but tens of milliseconds with S3. Writes at the same time share uploads, so there can be many: in a simulation with 50 ms for each request to the store, 256 at once took about 110 to 140 ms each, which is 1,900 per second. Use `consistency: "replicated"` for what has to be faster and matters less, or `--write-consistency replicated` for everything.
- `replicated` writes whose upload hasn't finished are lost if all nodes with a copy crash at once and their disks are lost, too, or if they have no journal. With `eventual`, one such node is enough. After a power failure, `--journal-sync` is needed as well. Reads can see a write shortly before it is confirmed.
- A node that pauses for longer than `--failover-timeout`, for example on an overloaded machine, is replaced although it is alive. No write is lost by that, but slots move back and forth. Raise the timeout if the log often says that nodes "don't respond" and they were fine; writes then wait longer after a real failure.
- Until a node that was cut off is back, writes that only it has are missing. For confirmed ones, that takes a split that isolates all copies of a slot, from the object store as well, for longer than about a second. If these nodes crash before they are back, such writes are missing until they are started again, and lost if their journals are. `durable` writes aren't affected, and nor are `replicated` ones with a copy on the side that goes on.
- If a node returns after more than an hour with increments or list and stream entries of which it doesn't know that they were confirmed, their clients may have repeated them somewhere else. They are left out, and `abandoned_writes` counts them.
- Writes wait when there are 256 MB of them that the object store doesn't have yet, or a quarter of `--max-memory` if that is less, because the object store is slower than the clients or can't be reached.
- Without the object store, no node can be replaced. Two copies are enough to survive one failure after the other, but not two within the same moment; use `--replication-factor 3` for that.
- Tremula hasn't been released yet. From the first release on, nodes of different versions can work together during an [upgrade](guides/OPERATIONS.md#upgrades), and later versions can read what earlier ones stored. Until then, anything can still change.
- A node only keeps a limited number of writes waiting (1024 for each connection, 100,000 altogether) and reads no more from its clients until there is room. Waiting writes are in the memory of the node that received them, so if that node crashes, only the client can repeat them.
- Repeated writes are recognised for an hour after the last write of the same client to the slot.
- With only one node, or `--replication-factor 1`, `replicated` writes wait for the object store, too. If a node fails within moments after it got a slot, the others take a second to go on without it, because it may have had writes that aren't stored.
- Batches are atomic within one slot, which means below one ownership root. Nothing is atomic across slots.
- An ownership root can't be larger than what one node can hold, nor be busier than one node can handle.
- The shard depth of a namespace can only be changed while it is empty. The number of slots of a cluster is fixed, too. Only a [restore into a new cluster](guides/OPERATIONS.md#changing-the-number-of-slots) can change them, during which nothing can be written.
- Saving a complete copy of a slot, or sending one to a new replica, pauses that slot while it is encoded.
- After a crash, a node without a journal that comes back alone waits for its own old lease to end before it takes writes.
- `--max-memory` counts replicas as well, but not everything that the process needs, which can be [three to four times as much](guides/OPERATIONS.md#sizing). After an eviction policy has removed something, it is gone: it isn't loaded from the object store again. With `noeviction`, a node that is full rejects writes, but still accepts what it has to replicate.
- A node that is written to all the time uploads up to about 20 to 50 objects per second, depending on how long an upload takes. Where requests cost money, that adds up: at $5 per million, 30 per second are about $13 a day for each node. `--flush-interval 1000` limits it to one per second, but then `replicated` writes are only in memory and in the journals for that long. `durable` writes never wait for the interval.
- With `--allow-unauthenticated`, everybody who can connect can read and write everything. Everybody who can read the object store can read all data, and the secret that nodes use among each other, unless that comes from a file (`--peer-secret-file`).
- Clients exist only for Crystal so far.

## Benchmarks

`benchmarks/bench.cr` runs separate server processes and a mixed session workload: 50% nested `get`, 20% `incr`, 15% nested `set`, 10% `stream.add`, 5% filter queries, in batches of 32. These numbers are from an 18-core Mac that was busy with other work at the time, so expect more on an idle one, but use them only as a rough guide:

| Scenario | Throughput |
|---|---:|
| One server, 32 clients, 10,000 sessions | about 600,000 ops/s |
| One server, 64 clients, 10,000 sessions | about 900,000 ops/s |
| 3 nodes, 2 copies, 24 `ClusterClient`s | about 200,000 ops/s with `replicated` writes, 64,000 to 82,000 with `durable` ones |
| 3 nodes, 2 copies, 24 `ClusterClient`s, one operation at a time | about 57,000 ops/s with `replicated` writes, p50 0.4 ms; 15,000 to 18,000 with `durable` ones, p50 1.2 ms |

The cluster keeps its data in `file://`. `WRITE_CONSISTENCY=replicated` runs the benchmark with these writes instead of the default.

An earlier version reached 1.5 to 1.8 million ops/s on one server when the machine was idle. Side by side under the same load, this version is as fast.

## Development

```shell
crystal spec -Dexecution_context # on macOS, add --link-flags="-fuse-ld=ld"
crystal tool format --check
ameba src
crystal run benchmarks/bench.cr --release -Dexecution_context # needs bin/tremula
```

Two more checks need Docker, and `helm`, `kind`, and `kubectl`. The second one installs the chart in a cluster of its own, and replaces, kills, and adds nodes there while clients write:

```shell
docker build -t tremula:test .
deploy/test/chart.sh
deploy/test/kubernetes.sh
```

The [workflow](.github/workflows/ci.yml) runs all of this on Linux, and scans the image for vulnerabilities. [Another one](.github/workflows/release.yml) publishes a version when a tag such as `v0.1.0` is pushed: the image for x86-64 and ARM, the chart, and programs for Linux.

`pathological` currently points to the sibling checkout at `../pathological` until it is published. All other dependencies are fixed in `shard.lock`.

`spec/cluster_store_spec.cr`, `spec/cluster_failover_spec.cr`, `spec/cluster_failure_spec.cr`, and `spec/cluster_writes_spec.cr` have the failure scenarios, and `spec/process_spec.cr` runs and kills real processes.
