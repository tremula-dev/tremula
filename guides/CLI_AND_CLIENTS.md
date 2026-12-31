# CLI, Configuration, Admin HTTP, and Crystal Clients

This guide covers every way to configure, run, inspect, back up, and talk to Tremula: the `tremula` server CLI and YAML configuration file, `tremula shell`, `tremula backup` / `restore`, the HTTP admin server, security/ACLs/TLS, and the native Crystal client libraries.

- [Server CLI and YAML Configuration](#server-cli-and-yaml-configuration)
- [Interactive Shell (`tremula shell`)](#interactive-shell-tremula-shell)
- [Backups and Restores (`tremula backup` / `restore`)](#backups-and-restores-tremula-backup--restore)
- [HTTP Admin Endpoints and Prometheus Metrics](#http-admin-endpoints-and-prometheus-metrics)
- [Security, ACLs, TLS, and Hot Reloading](#security-acls-tls-and-hot-reloading)
- [Crystal Clients (`Client` and `ClusterClient`)](#crystal-clients-client-and-clusterclient)

---

## Server CLI and YAML Configuration

Run `tremula [options]` to start a standalone cache or a cluster node. Options can be supplied via a strict YAML file (`--config tremula.yml`) and overridden on the command line.

### Network, workers, and limits

| CLI Flag | YAML Key | Default | Range / Values | Description |
|---|---|---|---|---|
| `-c`, `--config=FILE` | — | — | file path | Load strict YAML configuration file (unknown keys are rejected). |
| `-h`, `--host=HOST` | `host` | `127.0.0.1` | IP / hostname | Bind address. Also overridable via `TREMULA_HOST` env var. |
| `-p`, `--port=PORT` | `port` | `7420` | port | TCP listen port for the binary wire protocol. |
| `--admin-host=HOST` | `admin_host` | `127.0.0.1` | IP / hostname | Bind address for the HTTP admin server. |
| `--admin-port=PORT` | `admin_port` | disabled (`nil`) | port | Enable HTTP admin server (`/healthz`, `/readyz`, `/metrics`). |
| `-w`, `--workers=N` | `workers` | `System.cpu_count` | `>= 1` | Parallel worker threads when compiled with `-Dexecution_context`. |
| `--max-memory=BYTES` | `max_memory` | `0` (unlimited) | `>= 0` | Byte budget for stored data (including replicas). Total process RSS can reach 2–3.5× under load. |
| `--eviction=POLICY` | `eviction` | `noeviction` | `noeviction`, `allkeys-lru`, `volatile-ttl` | Eviction behavior when `max_memory` is reached. |
| `--max-connections=N` | `max_connections` | `0` (unlimited) | `0..Int32::MAX` | Maximum concurrent client connections (cluster peers are always admitted via a 256-slot reserve). |
| `--max-requests-per-second=N` | `max_requests_per_second` | `0` (unlimited) | `0..100_000_000` | Per-client request rate limit (16 KiB per request unit; 1s burst). Clients wait rather than erroring. |
| `--max-request-bytes=N` | `max_request_bytes` | `67_108_864` (64 MiB) | `1024..67_108_864` | Reject larger client requests with `TOOBIG` while keeping the connection open. |
| `--idle-timeout=SECS` | `idle_timeout_s` | disabled (`nil`) | seconds | Disconnect idle clients after N seconds of inactivity. |

### Sharding and cluster creation

> `--slots`, `--default-depth`, `--shard-depth`, `--lease-ttl`, and `--failover-timeout` are fixed in the cluster manifest when the first node initializes a new object store; subsequent nodes adopt the manifest's settings.

| CLI Flag | YAML Key | Default | Range / Values | Description |
|---|---|---|---|---|
| `--slots=N` | `slots` | `256` | `1..65_536` | Number of slots (shards). Can only be changed later via `tremula restore --slots=N`. |
| `--default-depth=N` | `default_depth` | `1` | `>= 1` | Default number of leading path keys forming an ownership root. |
| `--shard-depth=PREFIX=N` | `shard_depths` | `{}` | map of prefix to depth | Repeatable per-namespace depth override, e.g. `--shard-depth sessions=2`. |
| `--lease-ttl=MS` | `lease_ttl_ms` | `10_000` | `500..3_600_000` | Lease duration (ms) in the object store. |
| `--failover-timeout=MS` | `failover_timeout_ms` | `60` | `20..60_000` | Silence duration (ms) before a majority elects new primaries. |

### Clustering, durability, and local journal

| CLI Flag | YAML Key | Default | Range / Values | Description |
|---|---|---|---|---|
| `--store=URI` | `store` | disabled (`nil`) | `file://`, `s3://`, `gs://`, `az://`, `mem://` | Object store URI. Nodes sharing the same URI automatically form a cluster. |
| `--node-name=NAME` | `node_name` | host:port | string | Human-readable node name (used by `cluster.drain` and topology). |
| `--advertise-host=HOST` | `advertise_host` | bind host | IP / hostname | Address advertised to peers and `ClusterClient`. |
| `--advertise-port=PORT` | `advertise_port` | bind port | port | Port advertised to peers and `ClusterClient`. |
| `--advertise-tls-name=NAME` | `advertise_tls_name` | `nil` | hostname | Server name verified in TLS certificates when different from `advertise_host`. |
| `--replication-factor=N` | `replication_factor` | `2` | `1..16` | Total in-memory copies per slot (primary + replicas). |
| `--write-consistency=LEVEL` | `write_consistency` | `durable` | `eventual`, `replicated`, `durable` | Default write confirmation level when clients omit `opts.consistency`. |
| `--flush-interval=MS` | `flush_interval_ms` | `20` | `1..3_600_000` | Minimum interval between batched uploads to the object store for non-durable writes. |
| `--checkpoint-interval=SECS` | `checkpoint_interval_s` | `300` | `1..86_400` | How often changed slots write full snapshots to the object store. |
| `--journal=DIR` | `journal` | `tremula-journal/<port>` (when `--store` is non-`mem://`) | directory path | Per-node local disk directory for writes not yet in the object store. Requires `--store`. |
| `--no-journal` | `journal_enabled: false` | enabled with `--store` | bool | Disable the local disk journal (for ephemeral disks). |
| `--journal-sync` | `journal_sync` | `false` | bool | `fsync` local journal on every primary write (survives power loss). Requires journal. |
| `--recovery-wait=SECS` | `recovery_wait_s` | `0` | `0..86_400` | How long slots wait for a down node whose journal may hold the newest writes. |
| `--store-timeout=MS` | `store_timeout_ms` | `2_000` | `100..3_600_000` | Duration of store outage after which durable writes fail fast with `NOSTORE`. |
| `--write-timeout=MS` | `write_timeout_ms` | `15_000` | `100..86_400_000` | Maximum time a write waits for confirmation before failing with `TIMEOUT`. |
| `--drain-on-shutdown` | `drain_on_shutdown` | `false` | bool | On `SIGTERM`/`SIGINT`, drain slots to peers (up to 120s, interruptible by a second signal) before closing. |

### Objects with behaviour (prototype)

What is attached to objects belongs to the cluster, and [`plugin`](#shell-commands) changes it. These options are only for a new cluster, or for a single node that is and always was the only one, and where nobody has used that command. Elsewhere, they have no effect but a warning. See [Objects with Behaviour](OBJECTS.md) and [Gates](GATES.md#options-of-the-server).

| Flag | YAML key | Default | Type | Description |
|---|---|---|---|---|
| `--object-class=PATTERN=FILE` | `object_classes` | `[]` | list of text | Component with methods, validation, or access rules for the objects that match, e.g. `sales.*=flash_sale.wasm`. Can be followed by `,settings=FILE` (content of any format for the component), `,mode=report`, and `,name=NAME`. Repeatable. Needs `--store`. |
| `--methods-only=PATTERN` | `methods_only` | `[]` | list of text | Objects that only `call` can change. Repeatable. Needs `--store`. |
| `--object-instructions=N` | `object_instructions` | `10000000` | int | Instructions that a call of these components, or one decision, may take. What it has Tremula do counts, too. |
| `--object-isolation` | `object_isolation` | `false` | bool | A fresh memory for each call, which takes about 1 ms more. |

### Security and TLS

| CLI Flag | YAML Key | Default | Description |
|---|---|---|---|
| `--acl-file=FILE` | `acl_file` | `nil` | Path to newline-delimited ACL token file (hot-reloaded every 10s and on `SIGHUP`). |
| `--acl=SPEC` | `acls` | `[]` | Repeatable inline ACL spec (prefer `--acl-file` so secrets aren't visible in `ps`). |
| `--allow-unauthenticated` | `allow_unauthenticated` | `false` | Required to bind a non-loopback `--host` without tokens. |
| `--tls-cert=FILE` | `tls_cert` | `nil` | Server TLS certificate chain PEM (hot-reloaded). |
| `--tls-key=FILE` | `tls_key` | `nil` | Server TLS private key PEM (hot-reloaded). |
| `--peer-tls` | `peer_tls` | `false` | Use TLS for inter-node peer connections. |
| `--peer-tls-ca=FILE` | `peer_tls_ca` | `nil` | Custom CA PEM for verifying peer certificates (implies `--peer-tls`; hot-reloaded). |
| `--peer-secret-file=FILE` | `peer_secret_file` | `nil` | File of shared peer secrets (first line sent, all accepted; `@store` selects the store secret; hot-reloaded). Requires `--store`. |

### Environment variables

| Variable | Used by | Purpose |
|---|---|---|
| `TREMULA_HOST` | `tremula` | Overrides `host` (used by the container image to bind `0.0.0.0`). |
| `TREMULA_TOKEN` | `tremula shell` | Default authentication token for `shell` without exposing it in process args. |
| `GC_UNMAP_THRESHOLD` | runtime | Set to `1` in the container image so Boehm GC returns freed memory to the OS promptly. |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` / `AWS_DEFAULT_REGION`, `AWS_ENDPOINT_URL_S3` / `AWS_ENDPOINT_URL` | `s3://` store | S3 credentials, region, and custom S3-compatible endpoint (automatically enables path-style addressing when `endpoint` is set or bucket contains dots). |
| Provider defaults (`GOOGLE_APPLICATION_CREDENTIALS`, `AZURE_STORAGE_*`, etc.) | `gs://`, `az://` | Standard cloud SDK credentials for GCS and Azure Blob Storage. |

### Signals
- **`SIGTERM` / `SIGINT`**: Graceful shutdown (drains slots first if `--drain-on-shutdown` is set, bounded to 120s; a second signal aborts the drain and closes immediately).
- **`SIGHUP`**: Immediately reloads `--acl-file`, `--tls-cert`/`--tls-key`, `--peer-tls-ca`, and `--peer-secret-file`.

---

## Interactive Shell (`tremula shell`)

```shell
tremula shell [options]
```

| Option | Default | Description |
|---|---|---|
| `-h`, `--host=HOST` | `127.0.0.1` | Server host |
| `-p`, `--port=PORT` | `7420` | Server port |
| `-t`, `--token=TOKEN` | `$TREMULA_TOKEN` | Authentication token |
| `-e`, `--execute=COMMAND` | interactive REPL | Run one command and exit (`0` on success, `1` on error); repeatable |
| `--tls` | `false` | Connect over TLS |
| `--tls-ca=FILE` | system CAs | CA certificate PEM for TLS verification |

### Shell commands

| Command | Description |
|---|---|
| `ping` | Ping the server. |
| `get <path>` | Read a concrete path or `pathological` query expression. |
| `set <path> <json_or_str>` | Parse argument as JSON (falling back to a raw string) and write to `<path>`. |
| `del <path>` | Delete `<path>` and its subtree. |
| `incr <path> [delta]` | Increment integer at `<path>` by `delta` (default `1`). |
| `ls [path]` / `children [path]` | List immediate child keys under `path` (default `.`). |
| `info` | Print server info map. |
| `metrics` | Print sampled latency, throughput, error, and cluster metrics. |
| `top` | Print largest top-level subtrees (`memory.top`). |
| `cluster` | Print `cluster.topology`. |
| `drain [node]` | Drain `node` (or the connected node) via `cluster.drain`. |
| `upgrade` | Advance cluster format via `cluster.upgrade`. |
| `gates [path]` | Ask the gates about what is there, via `gate.check`. |
| `plugin list` | What is attached to objects, on which nodes it is missing, and what is stored. |
| `plugin put FILE` | Upload a component or settings, and print the hash. |
| `plugin attach PATTERN NAME [COMPONENT] [settings=…] [mode=report\|enforce] [instructions=N] [isolated=true] [force]` | [Attach](GATES.md#attaching-one) a plugin, or change one. `COMPONENT` and `settings` are files or hashes. What isn't given stays as it is, and `settings=` removes the settings. |
| `plugin rollback PATTERN NAME [force]` | Go back to the version before the last change. |
| `plugin detach PATTERN NAME` | Remove one. |
| `plugin prune` | Delete components and settings that aren't in use, nor former versions. |
| `save [all]` | Trigger `save` (`save all` checks and repairs all slots). |
| `follow <path> [after]` | Follow stream at `<path>` (default `after = "0-0"`), printing events until `Ctrl+C`. |
| `watch [path]` | Watch subtree at `path` (default `.`), printing change/expiry events until `Ctrl+C`. |
| `help` | List shell commands. |
| `exit` / `quit` | Close the connection and exit. |

---

## Backups and Restores (`tremula backup` / `restore`)

Backup and restore operate directly against object stores — no running Tremula nodes are required, and live clusters continue serving traffic uninterrupted.

### `tremula backup`

```shell
tremula backup --store=URI --to=URI [--name=NAME] [--keep=N] [--skip-damaged]
tremula backup --to=URI --list
tremula backup --to=URI --verify=NAME
```

| Flag | Description |
|---|---|
| `--store=URI` | Source cluster object store URI. |
| `--to=URI` | Destination backup store URI (use a separate bucket/account). |
| `--name=NAME` | Custom backup name (`[A-Za-z0-9][A-Za-z0-9._-]{0,99}`, default UTC `%Y%m%dT%H%M%SZ`). Retrying an interrupted unindexed backup cleans up its leftovers automatically. |
| `--keep=N` | After creating a backup, prune all but the latest `N` **complete** backups plus abandoned unindexed uploads older than 24h (`--skip-damaged` partial backups never evict complete ones). |
| `--skip-damaged` | Skip slots with damaged checksums rather than failing the backup. |
| `--list` | List all indexed backups (oldest first) with timestamps, sizes, and slot counts. |
| `--verify=NAME` | Read and checksum-verify every slot of `NAME` (or `"latest"`). |

### `tremula restore`

```shell
tremula restore --from=URI --store=URI [--name=NAME | --at=TIME] [--slots=N] [--default-depth=N] [--shard-depth=PREFIX=N ...]
                [--newest-format] [--examples=N] [--strict]
```

| Flag | Description |
|---|---|
| `--from=URI` | Source backup store URI. |
| `--store=URI` | Destination object store URI for the new cluster (**must be empty**). |
| `--name=NAME` | Backup name to restore (default `"latest"`). Mutually exclusive with `--at`. |
| `--at=TIME` | RFC 3339 timestamp; restores the latest backup started at or before `TIME`. |
| `--slots=N` | Reshard restored data into `N` slots (`1..65_536`, default: preserve original count). |
| `--default-depth=N` | Change default ownership-root depth on restore. |
| `--shard-depth=PREFIX=N` | Repeatable rule replacing all previous shard-depth rules on restore. |
| `--newest-format` | Use the newest storage format, which older versions can't read (default: that of the backup). |
| `--examples=N` | How many objects with problems are shown (default `20`). |
| `--strict` | Exit with status `3` if the [gates](GATES.md#restoring) of the backup object to anything. It is restored nevertheless. |

---

## HTTP Admin Endpoints and Prometheus Metrics

Enabled via `--admin-port` (and `--admin-host`, default `127.0.0.1`). The admin server has **no authentication** and must only be exposed to internal health probes and scrapers.

### Endpoints

| Endpoint | Success | Failure | Body |
|---|---|---|---|
| `GET /healthz` | `200 OK` | — | `{"status":"ok","node_id":<string\|null>,"version":"<ver>"}` |
| `GET /readyz` | `200 OK` | `503 Service Unavailable` while shutting down or loading slots | Ready: `{"status":"ready","connections":N,"slots":N}` / Not ready: `{"status":"closing"\|"loading"}` |
| `GET /metrics` | `200 OK` | — | Prometheus text exposition format (`0.0.4`) |

### Complete Prometheus metrics list

**Server & engine:**
- `tremula_build_info{version,format}` (gauge)
- `tremula_commands_total` (counter)
- `tremula_errors_total` (counter)
- `tremula_command_errors_total{code}` (counter)
- `tremula_command_duration_seconds` (histogram, 1-in-16 sampled; excludes confirmation wait)
- `tremula_used_memory_bytes`, `tremula_max_memory_bytes`, `tremula_heap_bytes` (gauges)
- `tremula_process_memory_bytes`, `tremula_process_memory_limit_bytes` (gauges, Linux cgroup/`/proc`)
- `tremula_evicted_total` (counter)
- `tremula_connections` (gauge)
- `tremula_refused_connections_total`, `tremula_throttled_requests_total` (counters)
- `tremula_subscriptions` (gauge), `tremula_dropped_push_events_total` (counter)
- `tremula_path_cache_segment_hits_total` (counter)
- `tremula_secrets_loaded_timestamp_seconds`, `tremula_secrets_failing` (gauges, when secret files are configured)

**Cluster & object store (present when `--store` is configured):**
- `tremula_cluster_nodes`, `tremula_cluster_format`, `tremula_cluster_upgradable`, `tremula_cluster_epoch`, `tremula_cluster_lease_valid` (gauges)
- `tremula_slots{role="none|loading|replica|primary"}` (gauge)
- `tremula_underreplicated_slots`, `tremula_unreplicated_writes`, `tremula_unsaved_writes`, `tremula_held_writes` (gauges)
- `tremula_failovers_total` (counter)
- `tremula_write_confirmation_seconds` (histogram, 1-in-16 sampled)
- `tremula_log_bytes` (gauge)
- `tremula_salvaged_writes_total`, `tremula_conflicting_writes_total`, `tremula_abandoned_writes_total` (counters)
- `tremula_journal_healthy`, `tremula_journal_bytes` (gauges, when journal is enabled)
- `tremula_store_request_duration_seconds{operation="get|create|list|delete"}` (histogram)
- `tremula_store_errors_total{operation}` (counter)
- `tremula_store_repeated_requests_total` (counter)
- `tremula_store_outage_seconds` (gauge)
- `tremula_store_damaged_objects_total` (counter)

---

## Security, ACLs, TLS, and Hot Reloading

### ACL file format

One token rule per line (blank lines and `#` comments ignored):

```text
TOKEN:NAME:PREFIX=rwcsa,PREFIX2=r
sha256:<64-hex-sha256>:NAME:PREFIX=rws
```

- **Prefix matching:** `*` or `.` matches every path. Otherwise `PREFIX` matches `PREFIX`, `PREFIX.<rest>`, and `PREFIX[<rest>`.
- **Permissions:** `r` (read), `w` (write), `c` (call methods of objects), `s` (subscribe), `a` (admin — also implies all permissions on matched paths).
- **Safe defaults:** Tremula refuses to bind non-loopback addresses without `--acl-file`/`--acl` unless `--allow-unauthenticated` is explicitly passed.
- **Unauthenticated limits:** Before authentication, frames are capped at 64 KiB, connections must authenticate within an absolute 10-second deadline (`HANDSHAKE_TIMEOUT`), at most 64 concurrent unauthenticated connections per IP are allowed, and failed `auth` attempts are rate-limited per IP.

### Hot reloading

`Secrets` watches `--acl-file`, `--tls-cert`, `--tls-key`, `--peer-tls-ca`, and `--peer-secret-file` every 10 seconds and immediately on `SIGHUP`:
- Valid changes take effect without restarting. Clients whose tokens were removed or changed permissions are disconnected; new TLS certs/CAs apply to new connections.
- Invalid edits keep the previous valid secrets in effect, log the error, and set `tremula_secrets_failing = 1`.
- See [OPERATIONS.md](OPERATIONS.md#tokens-certificates-and-secrets) for zero-downtime peer-secret and CA rotation steps.

---

## Crystal Clients (`Client` and `ClusterClient`)

Add Tremula to your `shard.yml` and `require "tremula"`.

### `Tremula::Client` (single connection, multiplexed)

`Tremula::Client` maintains a single TCP, TLS, or Unix socket connection with a background reader fiber that demultiplexes `Response`, `Error`, and `Push` frames by request ID — up to 65,535 requests and subscriptions can safely share one connection concurrently.

```crystal
require "tremula"

# TCP, TLS, or Unix domain socket:
client = Tremula::Client.new("127.0.0.1", 7420)
# tls_client = Tremula::Client.new("cache.example.com", 7420, tls: true, connect_timeout: 5.seconds)
# unix_client = Tremula::Client.unix("/var/run/tremula.sock")

client.auth("my-secret-token") # if ACLs are enabled
```

**Core methods on `Tremula::Client`:**
- **Raw & pipelined:**
  - `call(op, path = nil, value = nil, opts = nil)` / `call(request, timeout: nil)`
  - `pipeline(requests : Array(Wire::Request)) : Array(Value)` (sends in batches up to 16,384 frames and returns results in request order)
  - `send_no_reply(op, path = nil, value = nil, opts = nil)` (fire-and-forget frame with `NO_REPLY`)
- **Tree & expiry:** `get`, `get_meta`, `set` (supports `ttl_ms`, `ttl_s`, `idle_ttl_ms`, `expires_at`, `nx`, `xx`, `keep_ttl`, `if_version`, `consistency`), `merge`, `del`, `exists?`, `type`, `children`, `incr`, `decr`, `incr_float`, `toggle`, `expire`, `persist`, `pttl`, `ttl`
- **Batches & leases:** `batch(ops, guards = [], path = nil, consistency = nil)`, `lease_acquire`, `lease_renew`, `lease_release`
- **Collections:** `list_push`, `list_pop`, `list_range`, `list_len`, `set_add`, `set_rem`, `set_members`, `set_is_member?`, `set_card`
- **Sorted sets:** `zset_add`, `zset_range`, `zset_score`, `zset_rank` (use `call` for `zset.rem`, `zset.range_by_score`, `zset.incr`, `zset.card`, `zset.pop_min`, `zset.pop_max`)
- **Streams:** `stream_add`, `stream_range`, `stream_len`, `stream_group_create`, `stream_group_read`, `stream_group_ack` (use `call` for `stream.trim`, `stream.group.pending`)
- **Probabilistic, time series & bitmaps:** `bloom_add`, `bloom_exists?`, `hll_add`, `hll_count`, `ts_add`, `ts_aggregate`, `bit_set`, `bit_get`, `bit_count` (use `call` for `bloom.info`, `hll.merge`, `ts.range`, `ts.latest`, `ts.len`, `bit.op`)
- **Subscriptions:**
  - `stream_follow(path, after = "$", buffer_size = 64) : ClientSubscription`
  - `watch(path = ".", buffer_size = 64) : ClientSubscription`
  - `live_query(query_path, buffer_size = 64) : ClientSubscription`
  - `unsubscribe(sub : ClientSubscription) : Bool`
  - `ClientSubscription`: `#receive`, `#receive?(timeout)`, `#events`, `#ack`, `#lagged?`, `#closed?`
- **Indexes, sharding & admin:** `index_create`, `index_drop`, `index_list`, `index_query`, `shard_set_depth`, `shard_route`, `shard_rules`, `ping`, `hello`, `info`, `metrics`, `memory_top`, `flush`, `save(all: false)`, `cluster_topology`, `cluster_drain(node = nil)`, `cluster_upgrade`, `close`, `closed?`

### `Tremula::ClusterClient` (topology-aware, fault-tolerant)

For clustered deployments, prefer `Tremula::ClusterClient`:

```crystal
client = Tremula::ClusterClient.new(
  seeds: [{"node-0.internal", 7420}, {"node-1.internal", 7420}],
  token: ENV["TREMULA_TOKEN"]?,
  tls: true,
  write_timeout: 15.seconds
)

# Routes directly to the slot primary and attaches automatic write_id for idempotent retries:
client.set("sessions.s1.views", 1_i64)
client.incr("sessions.s1.views")

# Reads within 1500ms of writing to the same slot automatically go to the primary (read-your-writes);
# otherwise eventual reads balance across in-sync copies:
client.get("sessions.s1.views")

# Pipelines fan out in parallel to each target node while keeping per-slot ordering intact:
results = client.pipeline([
  Tremula::Wire::Request.new("incr", "sessions.s1.views"),
  Tremula::Wire::Request.new("get", "sessions.s2.user"),
])

client.close
```

**What `ClusterClient` handles automatically:**
- Fetches and caches `cluster.topology` (with hedged refreshes and exponential backoff when requests take longer than 30 ms).
- Routes writes and `consistency: "primary"` reads directly to each slot's primary; distributes `eventual` reads across primary + `in_sync` replicas while preserving 1,500 ms read-your-writes stickiness per slot.
- Automatically attaches per-slot `write_id`s to every write so transient network failures, `TRYAGAIN`, or node failovers retry seamlessly on the new primary without ever applying a write twice.
- Provides `call`, `pipeline`, `get`, `get_meta`, `set`, `incr`, `del`, `index_create`, `index_query`, `owner_for(path)`, `nodes`, `epoch`, `router`, and `close`.
