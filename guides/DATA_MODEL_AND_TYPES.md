# Data Model, Types, and Query Language

Tremula models the entire store as a single hierarchical tree rooted at `.`. Every scalar, collection, or specialized data structure lives at a path inside that tree and participates in the same versioning, expiration, authorization, replication, and persistence lifecycle.

- [The Global Tree and Ownership Roots](#the-global-tree-and-ownership-roots)
- [Wire and Scalar Types](#wire-and-scalar-types)
- [Stored Node Types](#stored-node-types)
  - [Maps (`map`)](#maps-map)
  - [Lists (`list`)](#lists-list)
  - [Sets (`set`)](#sets-set)
  - [Sorted Sets (`zset`)](#sorted-sets-zset)
  - [Streams (`stream`)](#streams-stream)
  - [Bloom Filters (`bloom`)](#bloom-filters-bloom)
  - [HyperLogLogs (`hll`)](#hyperloglogs-hll)
  - [Time Series (`ts`)](#time-series-ts)
  - [Bitmaps (on `bytes`)](#bitmaps-on-bytes)
- [Paths and Read Query Expressions](#paths-and-read-query-expressions)
- [Cascading Expiration and Idle TTLs](#cascading-expiration-and-idle-ttls)
- [Hierarchical Versioning](#hierarchical-versioning)
- [Memory Accounting and Eviction](#memory-accounting-and-eviction)

---

## The Global Tree and Ownership Roots

A path locates a node inside the global tree — for example:

```text
.                                    (global root)
├── sessions
│   ├── 550e8400-e29b-41d4-a716-...  (ownership root when shard depth for `sessions` is 2)
│   │   ├── user                     (map: {id, email, role})
│   │   ├── views                    (integer counter)
│   │   ├── cart                     (list of item maps)
│   │   ├── roles                    (set)
│   │   └── activity                 (stream)
│   └── ...
├── leaderboards
│   └── daily                        (zset)
└── metrics
    └── api-latency                  (ts)
```

### Ownership roots and slot assignment

To distribute data across threads (shards) and cluster nodes, Tremula divides the tree into **slots** (256 by default) by **ownership root**:

1. Every namespace has a **shard depth** (default `1`, configurable globally via `--default-depth` and per prefix via `--shard-depth PREFIX=N` or `shard.set_depth`).
2. For any path, Tremula finds the longest matching prefix rule (key by key) and takes that many leading keys as the **ownership root**:
   - With `default_depth = 1` and rule `sessions = 2`:
     - `counter` -> ownership root `counter`
     - `users.42.name` -> ownership root `users`
     - `sessions.s1.user.name` -> ownership root `sessions.s1`
     - `sessions.s1` -> ownership root `sessions.s1`
     - `sessions` -> has only 1 key (< depth 2), so it sits **above** the ownership roots and spans all slots.
3. The ownership root's keys are joined with a `0x00` byte and hashed with 64-bit FNV-1a; `hash % slot_count` is the slot number.

Everything below an ownership root lives in a **single slot** on a single primary node:
- Single-slot reads and writes acquire only that slot's lock.
- Atomic `batch` transactions, multi-source `hll.merge`, and `bit.op` require all referenced paths to belong to the same slot (otherwise they fail with `CROSSSLOT`).
- Eviction (`allkeys-lru` and `volatile-ttl`) evicts whole ownership roots at a time so partial subtrees are never left behind.
- **Operations above ownership roots** (such as `.` or `sessions` when `sessions` has depth 2):
  - Reads (`get`, `children`, `exists`, `dbsize`, `memory.usage`, `index.query`) scatter across all slots and combine results (not a single atomic point-in-time snapshot across slots).
  - `del`, `flush`, and `set` / `merge` with a map scatter across the child ownership roots, applying each child independently (not atomic across slots).
  - All other write operations above ownership roots fail with `INVALIDPATH`.

---

## Wire and Scalar Types

On the wire, all values are encoded in Tremula's restricted [CBOR (RFC 8949)](PROTOCOL.md#payloads) profile and represented in Crystal by `Tremula::Value`:

| Wire Type | Crystal Type | CBOR Encoding | `type` Command Result | Notes |
|---|---|---|---|---|
| `null` | `Nil` | `null` (`0xf6`; `undefined` `0xf7` also accepted) | `"none"` (when absent) | Cannot be stored as a node value. Null elements/values inside stored maps or arrays are dropped on `set`/`merge`. |
| `bool` | `Bool` | `false` (`0xf4`), `true` (`0xf5`) | `"boolean"` | Manipulated directly with `set` and `toggle`. |
| `int` | `Int64` | Major types 0 & 1 | `"integer"` | Signed 64-bit integer (`-2^63` to `2^63 - 1`). Overflow on `incr`/`decr` raises an error without mutating. |
| `float` | `Float64` | Half/single/double (server encodes double) | `"float"` | IEEE 754 double. Manipulated with `set` and `incr_float`. |
| `text` | `String` | Major type 3 | `"string"` | Must be valid UTF-8. Stored off-heap in the shard's `SlabAllocator`. |
| `bytes` | `Bytes` (`Slice(UInt8)`) | Major type 2 | `"bytes"` | Arbitrary binary data; also the backing store for `bit.*` bitmap operations. Stored off-heap in the shard's `SlabAllocator`. |
| `time` | `Time` | Tag 0 (RFC 3339 text) or Tag 1 (epoch int/float) | `"timestamp"` | Server always encodes UTC RFC 3339 with nanosecond precision (Tag 0). |
| `array` | `Array(Value)` | Major type 4 | `"list"` | Stored as a tree of child `Node`s (`ListData`). |
| `map` | `Hash(String, Value)` | Major type 5 | `"map"` | Keys must be unique UTF-8 strings. Stored as a `FlatMap(Node)` (`MapData`). |
| `set` | `Set(Value)` | Tag 258 on array | `"set"` | Unordered unique set of wire `Value`s (`SetData`). |

**Nesting and size limits:**
- Request payloads may nest at most **128 levels** deep; responses and internal snapshots allow up to **1024 levels**.
- Maximum frame payload size is **64 MiB** (67,108,864 bytes), or `--max-request-bytes` if lower. Before authentication (when ACLs are enabled), frame payloads are capped at **64 KiB**.

---

## Stored Node Types

Every node in the tree holds one of **15 concrete types** returned by the `type` command (`"none"` if the path does not exist or has expired):

| `type` Result | Category | Created / Populated By | Materialization on `get` |
|---|---|---|---|
| `"string"` | Scalar | `set`, `merge` | `String` |
| `"bytes"` | Scalar / Bitmap | `set`, `merge`, `bit.set`, `bit.op` | `Bytes` |
| `"integer"` | Scalar | `set`, `merge`, `incr`, `decr` | `Int64` |
| `"float"` | Scalar | `set`, `merge`, `incr_float` | `Float64` |
| `"boolean"` | Scalar | `set`, `merge`, `toggle` | `Bool` |
| `"timestamp"` | Scalar | `set`, `merge` | `Time` |
| `"map"` | Tree container | `set`, `merge`, auto-created intermediate paths, `lease.acquire` | `Hash(String, Value)` (expired children omitted) |
| `"list"` | Tree container | `set`, `merge`, `list.push` | `Array(Value)` (expired elements become `null` in place) |
| `"set"` | Collection | `set` (CBOR tag 258), `set.add` | `Set(Value)` |
| `"zset"` | Specialized | `zset.add`, `zset.incr` | `Array({"member" => Value, "score" => Float64})` |
| `"stream"` | Specialized | `stream.add`, `stream.group.create` (with `mkstream: true`) | `Array({"id" => String, "payload" => Value})` |
| `"bloom"` | Specialized | `bloom.add` | `{"layers" => Int64, "count" => Int64, "capacity" => Int64, "bytes" => Int64}` |
| `"hll"` | Specialized | `hll.add`, `hll.merge` | `Int64` (estimated cardinality) |
| `"ts"` | Specialized | `ts.add` | `Array([timestamp_ms, value])` |
| `"none"` | Absent | Missing or expired path | `nil` |

> **Auto-vivification:** Writing to a nested concrete path like `sessions.s1.profile.name` automatically creates any missing intermediate `map` nodes (`sessions`, `sessions.s1`, `sessions.s1.profile`). If an intermediate segment already exists and is not a `map` (or not a `list` for an index segment), the operation fails with `WRONGTYPE`.

### Maps (`map`)

Maps are the primary structural nodes of the tree.
- Backed by `FlatMap(Node)`, an open-addressing hash map using Crystal's per-process seeded SipHash (`Bytes#hash`) for zero-allocation lookups directly on raw UTF-8 path slices.
- Keys in a map can be any valid UTF-8 string, though only simple keys (`[A-Za-z0-9_-]+`) can be addressed directly by path segments.
- `merge` recursively merges a map into an existing map (preserving untouched sibling keys and the target's existing expiry unless a new expiry is specified). Setting a key to `null` inside a `set` or `merge` map omits that key rather than storing `null`.
- Each child entry in a map is itself a full `Node` with its own version, optional expiry, and arbitrary type (another map, a counter, a stream, a Bloom filter, etc.).

### Lists (`list`)

Lists are ordered arrays of `Node` elements (`Array(Node)`), usable both as JSON-style document arrays (indexed via `path[0]`, `path[-1]`) and as double-ended queues (`list.push` / `list.pop` with `left: true | false`).
- Elements may be any non-null `Value` (including nested maps and lists), and individual elements can be addressed and mutated by index (e.g., `incr orders.o1.items[0].qty`).
- `list.range` accepts inclusive `start` and `stop` indices (default `0` to `-1`); negative indices count from the end (`-1` is the last element).
- Expired elements inside a list materialize as `null` when the enclosing list is read with `get`, and are skipped by wildcards, slices, filters, and recursive descent.

### Sets (`set`)

Unordered collections of unique `Value` members (`Set(Value)`).
- Any wire `Value` (strings, ints, floats, booleans, arrays, maps, etc.) can be a member, except `NaN`, also within others. That goes for sets as part of other values, too.
- Equal values are the same member: `1` and `1.0`, `[1]` and `[1.0]`, or maps in any order. Numbers are compared exactly, so 2<sup>53</sup> + 1 isn't the same as the float 2<sup>53</sup>. The one that was added first stays, until any of them is removed. The same goes for sorted sets.
- Manipulated via `set.add`, `set.rem`, `set.members`, `set.is_member`, and `set.card`, or replaced wholesale via `set` with a CBOR tag 258 value.

### Sorted Sets (`zset`)

Ranked collections mapping unique `Value` members to `Float64` scores (`SortedSetData`), ideal for leaderboards, priority queues, and delayed job schedules.
- Scores must be valid finite or infinite numbers (`NaN` is rejected with `BADREQUEST`).
- **Ordering:** Members are ordered ascending by score. Ties on identical scores are broken deterministically by the text of the member, and then by a fixed type rank (`nil < bool < int < float < string < bytes < time < array < map < set`), ensuring identical ordering across snapshots and replicas (even between `1` and `"1"`). Times are in UTC there, like `2030-01-01 00:00:00 UTC`, whatever offset they were given with, and with a fraction of the second if they have one, so they are in the order of time.
- Supports O(1) score lookups (`zset.score`), O(log N) inserts/updates (`zset.add`, `zset.incr`), rank queries (`zset.rank`), index ranges (`zset.range`), score ranges with optional limit (`zset.range_by_score`), cardinality (`zset.card`), and atomic min/max pops (`zset.pop_min`, `zset.pop_max`).

### Streams (`stream`)

Append-only structured event logs (`StreamData`) with monotonic IDs, bounded retention, live push following, and competing consumer groups.
- **Stream IDs (`StreamId`):** Formatted as `<timestamp_ms>-<seq>` (for example, `1735200000000-0`).
  - Auto-generated IDs use the current millisecond timestamp with sequence `0`, incrementing `seq` if multiple entries arrive in the same millisecond or if the system clock moves backwards.
  - Explicit IDs (`opts.id`) must be strictly greater than the stream's last ID.
  - Special IDs for range/follow/group commands: `"-"` or `"0"` / `"0-0"` (minimum ID), `"+"` (maximum ID), and `"$"` (tail — only entries added after the call).
- **Payloads:** Each entry stores any wire `Value` (including `nil` when `value` is omitted on `stream.add`).
- **Retention & Trimming:** `max_len` (>= 0) caps the number of entries by dropping the oldest; `max_age_ms` (>= 0) drops entries whose `timestamp_ms < now_ms - max_age_ms`. Both can be passed per `stream.add` or explicitly via `stream.trim`.
- **Consumer Groups:**
  - `stream.group.create` registers a named group starting from `"$"` (new entries only, default) or any explicit ID (such as `"0-0"` to consume from the beginning). `mkstream` defaults to `true` (creates an empty stream if missing); set `mkstream: false` to fail if the stream does not exist.
  - `stream.group.read` delivers up to `count` (default `10`) undelivered entries to a named `consumer` and records them in the group's Pending Entries List (PEL) with `{id, consumer, delivered_at, deliveries}`.
  - `stream.group.ack` removes acknowledged IDs from the PEL.
  - `stream.group.pending` inspects unacknowledged entries (optionally filtered by `consumer`).
- **Live Following:** `stream.follow` replays entries strictly after `after` (default `"$"`) and then streams new entries as `Push` frames without gaps.

### Bloom Filters (`bloom`)

Scalable probabilistic set-membership filters (`BloomFilterData`) using double hashing (FNV-1a + SplitMix64).
- **Zero-config auto-scaling:** Created automatically on the first `bloom.add` with defaults `capacity = 1024` (valid range `1..100_000_000`) and `error_rate = 0.01` (`0 < error_rate < 1`).
- When the active layer reaches its capacity, Tremula transparently appends a new layer with `2x` capacity and `0.5x` error rate so the overall false-positive rate stays bounded without pre-sizing.
- `bloom.exists` checks all layers (guaranteed no false negatives; bounded false positives).
- `bloom.info` (and `get`) returns `{"layers", "count", "capacity", "bytes"}`.

### HyperLogLogs (`hll`)

Probabilistic distinct-element counters (`HyperLogLogData`) with precision `p = 14` (16,384 registers, ~0.81% standard error).
- Uses a compact **sparse** representation (12 bytes per populated register) for small cardinalities and promotes automatically to a fixed **16 KiB dense** register array once 1,024 registers are populated — keeping per-session or per-entity HLLs tiny.
- Supports `hll.add`, `hll.count`, and `hll.merge` (merges multiple same-slot source HLLs into a destination path and returns the merged cardinality).

### Time Series (`ts`)

Ordered `(timestamp_ms : Int64, value : Float64)` sample buffers (`TimeSeriesData`) with retention and downsampled window aggregation.
- `ts.add` defaults `timestamp_ms` to the current UTC millisecond. Out-of-order timestamps are inserted in sorted order; writing to an existing timestamp overwrites that sample's value.
- Retention supports `max_age_ms` (>= 0) and `max_len` (>= 0), validated before mutation.
- `ts.range` returns `[timestamp_ms, value]` pairs within `[from_ms, to_ms]` (inclusive).
- `ts.latest` returns the most recent `[timestamp_ms, value]` pair or `null`.
- `ts.aggregate` groups samples in `[from_ms, to_ms]` into fixed buckets of `bucket_ms` (> 0) milliseconds (`(timestamp_ms // bucket_ms) * bucket_ms`) and computes one of: `avg` (default), `sum`, `min`, `max`, `count`, `first`, or `last`.

### Bitmaps (on `bytes`)

Bit-level operations (`Data::Bitmap`) operate directly on standard `bytes` nodes — there is no separate bitmap type (`type` returns `"bytes"`).
- **Bit numbering:** Big-endian (MSB-first) within each byte: offset `0` is the highest bit (`0x80`) of byte `0`, offset `7` is `0x01` of byte `0`, offset `8` is `0x80` of byte `1`.
- **Auto-growth:** `bit.set` grows the underlying `Bytes` buffer with zero bytes as needed up to `MAX_BIT_OFFSET` (64 MiB = 536,870,912 bits). Reading past the end with `bit.get` returns `0`.
- **Population count:** `bit.count` counts set bits across inclusive byte offsets `[start, end]` (default `0` to `-1`, supporting negative byte indices).
- **Bitwise operations:** `bit.op` computes `and`, `or`, `xor` (1+ sources, zero-padded to the longest source), or `not` (exactly 1 source) across same-slot `bytes` paths and writes the result to the destination path, returning the resulting byte length.

---

## Paths and Read Query Expressions

### Concrete paths (reads and writes)

All write operations and simple reads use **concrete paths**:
- `.` refers to the global root.
- Simple keys consist of ASCII letters, digits, `_`, and `-` (`[A-Za-z0-9_-]+`), separated by `.` — so UUIDs, slugs, and numeric IDs work directly:
  - `sessions.550e8400-e29b-41d4-a716-446655440000.cart`
  - `users.42.profile.name`
- List indices use square brackets with 0-based or negative integers:
  - `orders.o1.items[0].sku`
  - `orders.o1.items[-1]`
- Maximum path depth is **128 segments** (`Paths::MAX_SEGMENTS`).
- Keys containing characters outside `[A-Za-z0-9_-]` (for example, email addresses or spaces) may be stored inside maps and returned by `get` / `children`, but cannot be addressed as path segments. Never interpolate untrusted input into a path without validating it as a simple key.

### Query expressions (reads only)

Read operations (`get`, `get_meta`, `exists`, `pttl`, `memory.usage`, `live_query`) accept `pathological` query expressions after any leading run of simple keys:

| Construct | Syntax Example | Behavior |
|---|---|---|
| Wildcard | `sessions.s1.cart[*].sku`, `users.*` | Collects all non-expired elements of a list or values of a map into an array, chaining remaining segments across each match. |
| List slice | `items[0:5]`, `items[-3:]`, `items[1:-1]` | Slices a list (`start` inclusive, `end` exclusive; negative indices count from the end) and projects following key accesses across the sliced elements. |
| Recursive descent | `org..email`, `r..` | Recursively traverses all non-expired maps and lists below the current node, collecting matching keys (or all descendants if no key is given) with deduplication by node identity. |
| Filter expression | `cart[?(@.qty > 1 && @.active)]` | Filters a list by evaluating a boolean AST against each element (`@`). Supports comparisons (`==`, `!=`, `<`, `<=`, `>`, `>=`), logical operators (`&&`, `||`, `!`), nested path expressions (`@.user.age`), literals, and truthiness (`nil` and `false` are falsy; all other values are truthy). |
| Multi-select projection | `users.alice.{name, city: address.city}` | Builds a map selecting or renaming specific fields (or nested sub-paths) from the current map; missing fields are omitted. |

**Query safety limits:**
- At most **2 recursive descent (`..`) segments** per query (`BADREQUEST` if exceeded).
- At most **50,000 visited nodes** per query (`TOOBIG` if exceeded), preventing runaway queries from stalling a slot.

---

## Cascading Expiration and Idle TTLs

Any node at any depth in the tree can carry an expiration:

- **Fixed expiration:**
  - `ttl_ms`: relative duration from now (milliseconds).
  - `expires_at`: absolute `Time` (takes precedence over `ttl_ms` if both are supplied).
  - Setting `expires_at <= now` (or `ttl_ms <= 0`) on `expire` immediately deletes the node.
- **Sliding / idle expiration (`idle_ttl_ms`):**
  - Must be between `1` and `MAX_TTL_MS` (1,000 years = `31_536_000_000_000` ms).
  - Accessing the node *or any descendant below it* (via reads, writes, or `touch`) resets its `expires_at` to `now + idle_ttl_ms`, unless it expires later than that anyway, because it was given more time.
  - To avoid unnecessary write amplification on hot keys, refreshes are coalesced until at least `idle_ttl_ms / 10` (minimum 1 ms) has elapsed since the previous expiry time, and in clusters the refreshed expiry is replicated so replicas stay in sync.
  - Calling `expire` with a fixed `ttl_ms` or `expires_at` (without `idle_ttl_ms`) clears any prior `idle_ttl_ms` so subsequent reads will not extend the new fixed deadline.
- **Cascading invalidation:**
  - When a node expires, **every descendant beneath it is immediately invisible** (lazy check on every traversal step) and freed together when the background sweep removes the node.
  - `pttl` returns the **effective** remaining lifetime: the minimum remaining time across the target node and all of its ancestors (`-1` if neither the node nor any ancestor expires; `-2` if missing or expired).
  - `persist` removes both `expires_at` and `idle_ttl_ms` from the target node itself (ancestor expirations still apply).
  - Background sweeping removes expired nodes from memory, updates secondary indexes, and publishes `watch` events with `op: "expired"`.

---

## Hierarchical Versioning

Every `Node` carries a monotonically increasing `version : UInt64` assigned from its shard's version counter:
- Any write to a node updates the `version` of that node **and every ancestor along the path to the root**.
- `get_meta` returns `{value, version, type, pttl, approx_bytes}` for any path.
- Use `set` with `if_version: <version>` for optimistic concurrency control (compare-and-swap) at any subtree level — even detecting changes made deep inside a session map before replacing the session.
- Use `batch` with `guards: [{"path": ..., "op": "version", "value": <version>}]` for multi-path optimistic transactions within a slot.

---

## Memory Accounting and Eviction

When `--max-memory` is set to a positive byte limit, Tremula continuously tracks the estimated memory usage of stored nodes, slab allocations, expiry heap reminders, and LRU access records (including replicated copies on cluster nodes):

| `--eviction` Policy | Behavior When Memory Limit Is Reached |
|---|---|
| `noeviction` (default) | Rejects growing client writes with `OOM`. Replicated writes from other primaries are still accepted so replicas do not fall behind. |
| `allkeys-lru` | Evicts least-recently-used **ownership roots** (across primaries; in a cluster, a node filled with copies asks their primaries to evict, falling back to its own slots if needed). |
| `volatile-ttl` | Evicts ownership roots that have an expiration, choosing those expiring soonest. Fails with `OOM` if no evictable expiring roots exist. |

Evicted roots emit `watch` change events with `op: "expired"` and are permanently removed (they are not re-fetched from the object store). For container memory sizing guidance (including GC overhead), see [OPERATIONS.md](OPERATIONS.md#sizing).
