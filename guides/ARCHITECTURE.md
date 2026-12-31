# Architecture and Clustering

This guide explains how Tremula works under the hood — from single-node memory layout and fast-path request handling to Paxos-backed cluster leadership, failover, object-store durability, local journals, and partition salvage.

- [Single-Node Engine Internals](#single-node-engine-internals)
- [Distributed Cluster Architecture](#distributed-cluster-architecture)
- [Consensus, Permits, and Failover](#consensus-permits-and-failover)
- [Replication, Object Store, and Durability](#replication-object-store-and-durability)
- [Local Disk Journal and Crash Recovery](#local-disk-journal-and-crash-recovery)
- [Network Partitions and Salvage](#network-partitions-and-salvage)
- [Object Store Envelopes and Rolling Format Upgrades](#object-store-envelopes-and-rolling-format-upgrades)

---

## Single-Node Engine Internals

Every Tremula node runs the same multi-shard `Engine` (`src/tremula/engine.cr`), partitioned into `slot_count` (default 256) independent `Shard` instances:

### Sharded concurrency and ownership roots
- Each `Shard` has its own reentrant mutex, root `Node`, `SlabAllocator`, `ExpiryHeap`, LRU access map, and monotonic version counter.
- Operations on paths under different ownership roots contend on different shards and execute in parallel across worker threads (`-Dexecution_context --workers=N`).
- All descendants of an ownership root always reside in the same `Shard`, making single-root mutations, cascading expiries, `batch` transactions, and `hll.merge`/`bit.op` lock-local and atomic.

### Memory layout and performance primitives
- **Off-heap `SlabAllocator` (`slab_allocator.cr`):** Strings and `Bytes` payloads are stored in off-heap malloc'd slabs rather than Boehm GC heap objects, keeping GC scan sets small and pause times low even with gigabytes of cached payloads.
- **`FlatMap(Node)` (`flat_map.cr`):** Open-addressing hash table for map nodes keyed by `String` with zero-allocation `get_bytes?(Bytes)` lookups using Crystal's per-process seeded SipHash (`Bytes#hash`), protecting against hash-collision DoS while avoiding per-segment string allocation on reads.
- **Zero-allocation fast path (`DottedPath` + `Server#try_fast_path`):** Simple dotted `get` (and single-node `incr` by 1 when indexes/subscriptions/memory limits are inactive) parses directly over the frame's raw byte slice, traverses `FlatMap#get_bytes?`, and encodes `SlabHandle` payloads straight into the response frame buffer without heap-allocating intermediate strings or `Request` structs.
- **`PathCache` (`path_cache.cr`):** Caches parsed `pathological` segment arrays and interns repeated path segment strings.
- **`FastClock` (`fast_clock.cr`):** Background coarse UTC clock updated at millisecond resolution to avoid `clock_gettime` overhead on every command.
- **`ExpiryHeap` (`expiry_heap.cr`):** Per-shard min-heap of `(expires_at, path)` reminders. Reads check expiration lazily on every ancestor, while a background sweep pops due reminders, deletes expired nodes, updates secondary indexes, and emits `watch` `expired` events. Stale reminders (for deleted/overwritten nodes) are compacted lazily.
- **`ProcessMemory` (`process_memory.cr`):** Periodically triggers GC once allocated garbage exceeds `max(max_memory // 3, 64 MiB)` and invokes `malloc_trim(0)` on GNU/Linux so freed slab and heap memory returns to the OS. The server also tells the GC to let at least 32 MiB be allocated between collections: the scanned heap is small, so it would otherwise stop the process dozens of times per second under load.
- **Finished fibers (`finished_fibers.cr`):** Crystal's scheduler queues keep references to fibers that have finished, and those keep whatever their blocks captured. A small patch of `Fiber` drops the block when it is done, so that upload buffers become garbage at once. `benchmarks/memory.cr` checks that the heap levels off.
- **`SubscriptionBroker` (`pubsub.cr`):** Per-subscription bounded queues decouple slow consumers from writers. If a subscriber falls behind and its queue fills, its subscription is closed with an `END_OF_STREAM` `lagged` event rather than blocking writers.

---

## Distributed Cluster Architecture

Nodes pointed at the same `--store` URI form a cluster automatically with **no static seed list or external coordinator** (no ZooKeeper/etcd). The object store is the sole shared dependency and source of truth.

### Slots, primaries, replicas, learners, and backups
- **256 slots (default):** Each slot has:
  - One **primary** that validates and applies writes, sequences them as `(term, seq)` log entries, replicates them to followers, and uploads them to the object store.
  - Up to `replication_factor - 1` **in-sync replicas** (`in_sync`) that hold full live copies in memory, answer `eventual` reads, and can take over immediately if the primary fails.
  - Optional **learners** currently receiving a full slot transfer (`replica.load`) before joining `in_sync`.
  - Optional **backups** assigned during an election immediately after a replica is lost: a backup buffers all writes not yet in the object store so that together with the object store it has 100% of confirmed writes right away, restoring memory-speed `replicated` confirmations before a full copy transfer finishes.
- **Any-node routing:** Clients can send any request to any node. Non-primary nodes transparently forward single-slot writes (`cluster.write`), scatter multi-slot operations (`cluster.scatter`), and relay subscriptions (`stream.follow`, `watch`, `live_query`). `ClusterClient` skips the extra hop by fetching `cluster.topology` and talking directly to slot owners.

---

## Consensus, Permits, and Failover

### Numbered immutable manifests
Cluster membership, slot assignments, shard-depth rules, secondary index definitions, and the active cluster format live in a numbered **manifest** (`manifest/0000000000000001`, `manifest/0000000000000002`, ...).
- Every manifest is written once using atomic create-if-absent (`put_if_absent` / `If-None-Match: *`).
- Only one node can create epoch `N + 1`, and nothing takes effect until it exists in the object store.

### Paxos elections + lease permits (preventing split-brain)
With 3 or more voting nodes, `Control` and `Council` coordinate manifest transitions via single-decree Paxos (`cluster.prepare` / `cluster.accept`) before writing epoch `N + 1` to the object store:
- **Permits:** Every primary needs active permits from a majority of voters to serve writes or `primary` reads. Peers renew permits on every `cluster.ping` (every `failover_timeout / 6`, default 10 ms), valid for `failover_timeout / 2` (default 30 ms).
- **Safe handoff:** When a majority votes to replace a silent or crashed node, voters stop granting it permits and wait for any previously granted permits to expire before finalizing `cluster.accept`. Thus an isolated or paused primary stops acting before the new primary starts — no two primaries can overlap.
- **Fast failure detection:**
  - Any failed request to a primary nudges the council to probe it immediately.
  - Asymmetric link failures (A cannot reach B, but C reaches both) do not trigger false failovers: `Council` requires a majority of voters to report a node silent, and ages third-party reports only up to `report_validity = failover_timeout / 3` so a quiet reporter's stale report is never mistaken for silence. A and B route around the broken link via `cluster.relay` through C and detour their slot replicas.
  - Self-pause protection (`Contact#excuse`): if a node itself stalls (e.g. heavy load), it does not count its own pause against peers' silence timers.
- **Store-based arbitration (no majority):** If a node loses majority contact for `4 × failover_timeout`, it *withdraws* (stops serving slots, seals its vote, flushes writes to the object store, and writes a withdrawal segment). Once enough nodes withdraw or crash (after `15 × failover_timeout`), a surviving side with object-store access fences suspended nodes (`SlotStore#fence`) and publishes the next manifest directly in the object store.
- **Unhealthy store takeover (`relieve`):** If a node cannot reach the object store for `max_outage` (half of `min(store_timeout, lease_ttl)`) while a majority of peers can, peers take over its slots. Large uploads receive size-based transfer allowances and active lightweight `probe` reads so a single slow snapshot upload never triggers false failovers.

---

## Replication, Object Store, and Durability

### Write pipeline
1. The primary assigns each write a sequential `(term, seq)` entry and appends it to its `SlotLog` (and local disk journal if enabled).
2. **Replication (`replica.append`):** The primary streams entries immediately to all replicas/learners/backups. Writes arriving while a previous batch is in flight coalesce into the next batch.
3. **Object store upload (`SlotStore`):** The primary uploads batched log segments (`log/<node>/<seq>`) combining writes across all its slots.
   - `durable` writes trigger an upload immediately (coalescing concurrent writes into one object) and reply once `put_if_absent` succeeds.
   - `replicated` and `eventual` writes reply from memory/journal and flush to the object store on the `--flush-interval` (default 20 ms) schedule.
   - Slow object-store requests are hedged (retried after 250 ms and 1 s, plus size allowance for large objects) with the first response winning.
4. **Compaction & checkpoints:** Periodically (`pack`), small segments are compacted into larger objects, and every `--checkpoint-interval` (default 5 minutes) changed slots write full snapshots (`snap/<slot>/...`), allowing older segments and snapshots to be garbage-collected.
5. **Write idempotency (`WriteIds`):** Each slot tracks recent `write_id`s (`[session, number, oldest]`) for 1 hour (up to 4,096 sessions per slot), storing results with replicated and persisted writes so retries after failover or disconnect return the original result without re-applying mutations.

---

## Local Disk Journal and Crash Recovery

Unless `--no-journal` is passed, every clustered node appends applied/replicated writes to per-node sequential `.log` files in `--journal` (default `tremula-journal/<port>`):
- Each file begins with a header naming the format (from the second one on), cluster hash, and node ID, followed by length-prefixed CRC-32-protected records.
- With `--journal-sync`, primaries `fsync` before confirming writes (protecting against power loss as well as process crashes).
- Segments whose writes are safely in the object store (or handed off) are deleted automatically, keeping journal size small.
- On restart after a crash, a node locks its journal directory, uploads any unpersisted writes to the object store, buries its previous run's lease (avoiding lease-expiry waits), and salvages any writes that moved to other primaries.
- If the local disk fills or fails, the node logs the error, cleans up any partially opened file, sets `journal_healthy = 0`, and continues serving using memory + object storage, recovering automatically when disk space returns.

---

## Network Partitions and Salvage

When a node that was isolated (for example, holding `eventual` writes or `replicated` writes from an isolated side without object-store access) rejoins after other nodes moved on, it does not discard those writes. Instead, it retains them in `LostWrites` and sends them to the current primary via `replica.salvage`:
- **Additive / commutative operations are always merged:** `incr`, `decr`, `incr_float`, `toggle`, `list.push`, `set.add`, `stream.add` (assigned a fresh monotonic ID if the stream moved on), `stream.group.create`, `stream.group.ack`, `zset.add` (skipping members already updated), `zset.incr`, `bloom.add`, `hll.add`, `hll.merge`, `ts.add`, and `bit.set`.
- **Overwrite operations (`set`, `merge`, `del`)** are applied only to paths (or map keys) that have not been modified since the divergence; otherwise the newer primary state wins (counted in `conflicting_writes`).
- **Leases** are never resurrected on salvage.
- **Late unconfirmed non-idempotent writes:** If a write returns after the 1-hour `write_id` window without confirmation and re-applying it could duplicate an effect (`incr`, `decr`, `incr_float`, `toggle`, `list.push`, `stream.add`, `zset.incr`), it is skipped and counted in `abandoned_writes`.

---

## Object Store Envelopes and Rolling Format Upgrades

### Checksummed envelopes (`Envelope`)
Every object stored in the object store begins with a 20-byte header:
- Bytes `0..3`: magic `TRML`
- Bytes `4..5`: format version (`UInt16`, big-endian)
- Bytes `6..7`: reserved (`0`)
- Bytes `8..11`: head length (prefix readable via range GET without downloading the full object)
- Bytes `12..15`: CRC-32 of the body after the head
- Bytes `16..19`: CRC-32 of header bytes `0..15` + head

Every read verifies both CRC-32s (retrying once on mismatch). Damaged objects increment `tremula_store_damaged_objects_total`, prevent corrupted slot loading, and can be repaired in place via `save` with `all: true` (`tremula shell -e "save all"`) while healthy copies remain in memory.

### Rolling format upgrades
Each Tremula binary advertises the range of storage/wire formats it understands (`formats = oldest..newest`), while the cluster manifest pins the active `format`:
1. Rolling-upgrade nodes one at a time. New nodes speak the cluster's current `format` so older nodes remain compatible and rollback is still safe.
2. Once every node supports a newer format, `tremula_cluster_upgradable` reports `1`.
3. Run `cluster.upgrade` (`tremula shell -e upgrade`) to advance the manifest to the newest mutually supported format. Until then, features that need it (objects and gates need format 2) are refused.
4. To jump across versions whose supported format ranges no longer overlap, run `tremula backup` and `tremula restore` with an intermediate version (`restore --newest-format`; without it, a restore keeps the format of the backup).

New clusters start with format 1 unless they are created with objects or gates. A node that meets a format, field, log entry, or journal record it doesn't know stops with a message instead of skipping it. The formats and rules are listed in the [protocol](PROTOCOL.md#versions).
