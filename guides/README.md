# Tremula Guides

Tremula is an in-memory, tree-structured distributed cache and key/value store written in Crystal. Instead of a flat keyspace, all state lives in a single global tree where every command operates on a path, ownership hierarchies cascade expirations and deletions downward, and complex data structures can be updated surgically in place.

## Guide Index

| Guide | What it covers |
|---|---|
| [Data Model, Types & Queries](DATA_MODEL_AND_TYPES.md) | The global tree, ownership roots and slots, all 15 stored node types plus bitmaps, CBOR wire types, concrete paths and `pathological` query expressions, cascading and sliding TTLs, hierarchical versioning, and memory eviction. |
| [Command Reference](COMMANDS.md) | Complete reference for every client and admin operation: parameters, options, defaults, return shapes, ACL permissions, batchability, consistency/idempotency rules, and error codes. |
| [Objects with Behaviour](OBJECTS.md) | Prototype: methods that run next to the data, as WebAssembly components. How to write them, what they guarantee, and what they don't. |
| [Gates](GATES.md) | Prototype: refusing writes that would make data invalid, with JSON Schemas or code, and access that depends on the data. What is covered, and how reads are decided. |
| [CLI, Configuration & Clients](CLI_AND_CLIENTS.md) | Every `tremula` server flag and YAML key, `tremula shell` commands, `tremula backup` / `restore` workflows, Crystal `Client` and `ClusterClient` APIs, HTTP admin endpoints (`/healthz`, `/readyz`, `/metrics`), ACLs, TLS, and overload controls. |
| [Architecture & Clustering](ARCHITECTURE.md) | Engine internals (sharding, off-heap slab allocator, `FlatMap`, `DottedPath` fast path, `ExpiryHeap`), Paxos-backed manifest elections, permit-based split-brain protection, replication, object-store durability, local journals, partition salvage, and rolling format upgrades. |
| [Wire Protocol Specification](PROTOCOL.md) | Normative specification of the 8-byte binary framing, restricted CBOR payload subset, schema-verified operation tables, slot-routing test vectors, internal peer protocol, object-store envelopes, and hex frame test vectors. |
| [Operations Runbook](OPERATIONS.md) | Production deployment with Kubernetes/Helm, memory/CPU/slot sizing, client limits, backups and restores, changing slot counts, zero-downtime upgrades, live secret/TLS rotation, Prometheus metrics, and alert runbooks. |

## Product Capabilities at a Glance

- **Unified hierarchical tree**: Store arbitrarily structured documents (maps, lists, scalars) alongside rich specialized structures (`set`, `zset`, `stream`, `bloom`, `hll`, `ts`, and bitmaps on `bytes`) at any path.
- **Surgical updates without read-modify-write**: Increment counters (`incr`, `decr`, `incr_float`), flip booleans (`toggle`), deep-merge maps (`merge`), push/pop list elements, update sorted sets, append to streams, or flip bits at any depth without fetching or rewriting parent objects.
- **Ownership-based cascading expiry & invalidation**: Attach fixed (`ttl_ms`, `expires_at`) or sliding (`idle_ttl_ms`) expirations to any node. Expiring or deleting a parent automatically invalidates its entire subtree. Accessing any descendant automatically refreshes ancestor idle TTLs.
- **Rich read queries**: Navigate concrete paths or evaluate `pathological` read expressions — wildcards (`*`), list slices (`[start:end]`), recursive descent (`..`), boolean/comparison filters (`[?(@.qty > 1 && @.active)]`), and multi-field projections (`{name, total: cart.total}`).
- **Concurrency & coordination primitives**: Optimistic concurrency (`if_version` via hierarchical `get_meta` versions), atomic single-slot `batch` transactions with pre-condition `guards` and full rollback on error, and distributed `lease.*` locks with monotonic fencing tokens.
- **Opt-in secondary indexes**: Create equality indexes (`index.create`) on a nested field across all children of a prefix, automatically maintained on every write and lazily validated against expirations.
- **Multiplexed live push subscriptions**: Follow append-only streams with history replay (`stream.follow`), watch subtrees for mutations and expirations (`watch`), or subscribe to automatically re-evaluated query results (`live_query`) on the same connection as ordinary commands.
- **Distributed, object-store-backed clustering**: Shard data across configurable slots (256 by default) by ownership root, replicate in memory across primaries and replicas, persist writes to S3/GCS/Azure/local object storage with CRC-32 checksummed envelopes, protect non-durable writes with per-node local disk journals, fail over in tens of milliseconds with Paxos + lease permits, and salvage isolated writes after partitions heal.
- **Operational readiness**: Prefix-scoped ACLs with SHA-256 token hashing, TLS for clients and inter-node traffic, live reloading of tokens/certificates/peer secrets without restart (`SIGHUP` or 10-second poll), per-client rate limiting, request-size and connection limits, memory budgets with LRU/volatile-TTL eviction, offline snapshot backups and resharding restores, zero-downtime rolling format upgrades, Prometheus metrics with alert rules, and a Helm chart.
