# Operating Tremula

> See [guides/README.md](README.md) for the full documentation set, including [Data Model & Types](DATA_MODEL_AND_TYPES.md), [Command Reference](COMMANDS.md), [CLI & Clients](CLI_AND_CLIENTS.md), [Architecture](ARCHITECTURE.md), and [Wire Protocol](PROTOCOL.md).

- [Installing it in Kubernetes](#installing-it-in-kubernetes)
- [Sizing](#sizing)
- [Limits for clients](#limits-for-clients)
- [Backups](#backups)
- [Changing the number of slots](#changing-the-number-of-slots)
- [Upgrades](#upgrades)
- [Tokens, certificates, and secrets](#tokens-certificates-and-secrets)
- [Metrics](#metrics)
- [What to do about each alert](#what-to-do-about-each-alert)

`tremula shell` connects to a node and has the commands that are mentioned here. It takes a token from the environment variable `TREMULA_TOKEN`, and `-e COMMAND` runs a single command.

## Installing it in Kubernetes

The chart is in [deploy/helm/tremula](../deploy/helm/tremula). It needs an image in a registry that the cluster can reach, an object store, and tokens:

```shell
docker build -t REGISTRY/tremula:0.1.0 . && docker push REGISTRY/tremula:0.1.0

kubectl create secret generic tremula-store --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=...
kubectl create secret generic tremula-tokens --from-file=tokens=tokens.txt

helm install cache deploy/helm/tremula \
  --set image.repository=REGISTRY/tremula \
  --set store.uri=s3://BUCKET/cache \
  --set store.existingSecret=tremula-store \
  --set acl.existingSecret=tremula-tokens
helm test cache
```

`tokens.txt` has one line for each token, see [below](#tokens-certificates-and-secrets). If the service account has access to the bucket (`serviceAccount.annotations`), `store.existingSecret` isn't needed. [values.yaml](../deploy/helm/tremula/values.yaml) explains all settings.

The object store has to support creating an object only if it doesn't exist (`If-None-Match: *`). Amazon S3, Google Cloud Storage, and Azure Blob Storage do. Of the servers that speak the S3 protocol, some don't. A cluster can't work without it.

What the chart does, and why:

- Three nodes with two copies of everything, on different machines if possible. With fewer than three nodes, replacing a failed one takes longer.
- There is **no CPU limit**. Once that is used up, Linux stops the process for tens of milliseconds at a time, and the other nodes may take it for a failure. The CPU request keeps the share of the node.
- A pod that is stopped first gives its slots to others (`drain_on_shutdown`), so updates and node maintenance don't interrupt anything. A PodDisruptionBudget lets only one go at a time.
- Nodes tell each other the IP addresses of their pods, not their names. DNS keeps returning the former address for a while after a restart.
- The journal is on a volume. It doesn't have to be backed up, and it isn't the data: that is in the object store.

## Sizing

**Memory.** Every node has to have room for its share of the data, times the number of copies: `data * replication factor / nodes`, and more while another one is down. `--max-memory` limits that. It counts what the data takes in memory, which is more than its text: about 300 bytes for a small key with a number, and 1.4 KB for a map with three fields.

The process takes more than that. In tests with constant writes and evictions, it was two to three and a half times as much, mostly because of the garbage collector, and the most right after a node took over slots of another one. If a container gets more than its memory limit, the system kills the process, and all nodes tend to get there at the same time. The chart therefore gives the data a fifth of the limit (`memoryPercent`). You can raise that if `tremula_process_memory_bytes` stays low for weeks under your load.

The image sets `GC_UNMAP_THRESHOLD=1`, which makes the garbage collector return unused memory after one collection instead of six. Without it, the process gets considerably larger when large values are replaced all the time, so set it as well if you run the program without the image.

Each client that has its own [write ids](PROTOCOL.md#write-ids), which `ClusterClient` does, takes about half a kilobyte for every slot that it has written to within the last hour.

**CPU.** Start with a core for each worker (`workers`), and leave something for the garbage collector and uploads.

**Nodes.** Several medium ones are better than two large ones: less data has to move when one fails, and pauses of the garbage collector are shorter.

**Slots.** The data is divided into 256 slots. Each belongs to one node at a time, and everything below one ownership root is in the same slot. More slots than nodes are needed to spread the load evenly, and about 10 for each node are enough for that. So 256 are good for some 25 nodes, and up to 256 can take part at all. More slots cost memory and time in each election. We measured with three nodes:

| Slots | Longest wait after a failure | Memory of an empty node |
|---:|---:|---:|
| 256 | 43 ms | 30 MB |
| 1,024 | 134 ms | 91 MB |
| 4,096 | 667 ms | 367 MB |

More slots don't help if a single key is too busy, because a key is always in one slot. The number [can be changed](#changing-the-number-of-slots) with a restore.

**Object store.** A node that is written to all the time makes 20 to 50 requests per second. `flush_interval_ms` reduces that, see the limits in the [README](../README.md#limits). If there is no answer to a request after 250 ms, Tremula sends it a second time and takes whatever arrives first. `tremula_store_repeated_requests_total` counts that. A few are normal.

## Limits for clients

| Option | What happens beyond it |
|---|---|
| `max_requests_per_second` | The client has to wait. It gets no error. A client is a token, or without tokens an address. Large requests count more than once: one for every 16 KB |
| `max_request_bytes` | The request fails with `TOOBIG`. The connection stays open |
| `max_connections` | A new client gets `BUSY` and is disconnected. Other nodes are always let in |
| `max_memory` | `eviction` decides: `noeviction` rejects writes with `OOM`, `allkeys-lru` removes the ownership roots that weren't used for longest, `volatile-ttl` those that expire next |
| `idle_timeout_s` | A client that sends nothing for so long is disconnected |

All of them are for each node, not for the cluster.

## Backups

The object store has the current state only. A mistake, such as `del` of the wrong path, is in there at once. Backups are what helps then:

```shell
tremula backup --store=s3://bucket/cache --to=s3://backups/cache --keep=14
tremula backup --to=s3://backups/cache --list
tremula backup --to=s3://backups/cache --verify=latest
```

It reads the object store, not the nodes, which can go on meanwhile. Every slot is as it was at some moment during the backup. Slots don't have to be from the same moment, just as nothing else is atomic across slots. Credentials are in the usual environment variables; both places are used with the same ones.

Choose another bucket than that of the cluster, ideally in another account, and one where objects can't be deleted for some time. In Kubernetes, `backup.enabled` and `backup.uri` run it every night. **Test a restore from time to time.** `--verify` only shows that a backup can be read.

A backup contains all data, but no tokens of clients and not the secret of the cluster. Nothing in it is encrypted by Tremula, so use the encryption of the bucket.

### Restoring everything

A restore writes a new cluster to a place where nothing is yet. It never changes the former one, so you can always go back.

```shell
tremula restore --from=s3://backups/cache --store=s3://bucket/cache-2
tremula restore --from=s3://backups/cache --store=s3://bucket/cache-2 --at=2026-01-31T12:00:00Z
```

If the cluster had [classes or gates](GATES.md#restoring), their components and settings are in the backup, and the new cluster has them as well. Everything is checked with them after it has been restored.

The first one uses the latest backup, the second the last one from that time or before. After that, start nodes with the new `--store`. **Nodes with the old and the new store must not serve clients at the same time**, or some writes go to the one and some to the other. In Kubernetes:

1. Keep the clients from writing, or accept that writes from now on are lost.
2. Run the restore in a pod with the same image and credentials:

   ```yaml
   apiVersion: v1
   kind: Pod
   metadata: {name: restore}
   spec:
     restartPolicy: Never
     containers:
       - name: restore
         image: REGISTRY/tremula:0.1.0
         args: [restore, --from=s3://backups/cache, --store=s3://BUCKET/cache-2]
         envFrom: [{secretRef: {name: tremula-store}}]
   ```

3. Stop all nodes through Helm, remove the old journal volumes (after an unclean stop they still hold the old cluster's journal, which would keep pods from starting against the new store), and start them on the new store:

   ```shell
   helm upgrade cache deploy/helm/tremula --reuse-values --set replicaCount=0
   kubectl wait --for=delete pod --selector=app.kubernetes.io/instance=cache,app.kubernetes.io/component=node --timeout=6m
   kubectl delete pvc --selector=app.kubernetes.io/instance=cache,app.kubernetes.io/component=node
   helm upgrade cache deploy/helm/tremula --reuse-values --set replicaCount=3 --set store.uri=s3://BUCKET/cache-2
   ```

### Getting back only a part

Restore the backup to a place of its own, start one node on it, and copy what is missing to the real cluster:

```shell
tremula restore --from=s3://backups/cache --store=file:///tmp/old
tremula --store=file:///tmp/old --port=7500 &
tremula shell --port=7500 -e 'get sessions.s1'
```

## Changing the number of slots

The number is fixed for a cluster, because all nodes and the stored data depend on it. A restore can choose another one:

```shell
tremula backup --store=s3://bucket/cache --to=s3://backups/cache
tremula restore --from=s3://backups/cache --store=s3://bucket/cache-2 --slots=512
```

The same goes for the shard depth of namespaces (`--shard-depth`), which decides what an ownership root is. Follow the steps for [restoring everything](#restoring-everything), and make the backup after the clients have stopped writing. Otherwise, what they write after it is missing. There is no way to do this without that interruption. It lasts about as long as the backup and the restore take.

## Upgrades

Replace one node after the other. `helm upgrade` does that: each pod gives its slots away, restarts with the new version, and has to be ready before the next one follows. Clients that are connected to a pod have to reconnect; `ClusterClient` does so by itself.

A new version may store or send something in a new format. Nodes only use the newest format that has been *enabled* for the cluster, so versions can be mixed, and going back to the former version is possible at first. While they are, nodes can answer in another order where a version changed how ties are ordered. When all nodes have the new version and you are sure that you want to keep it:

```shell
tremula shell -e upgrade
```

`tremula_cluster_upgradable` is 1 as long as that is waiting. If nodes with an older version are left, the answer names them as `waiting_for`, and nothing changes. That includes nodes that are down, until the cluster has given them up. Afterwards, nodes that don't know the format can't join any more, and there is no way back other than an older backup.

As long as nodes with an older version are left, those and new ones can treat a key differently that has an idle expiry and was given more time than that, by `expire` for example: an old node takes the additional time away when the key is used, and a new one doesn't. So such a key can expire earlier than it should, or on one copy before the other, until all nodes have the new version.

The first versions accepted `NaN` in sets and sorted sets. A new version leaves out writes with it that are only in the log. So if you have any, run `save` before you replace the nodes, and don't write more of them.

Nothing urges you to do that. New clusters start with the first format, too, so that they can be used by older versions. You only need the second one for [objects](OBJECTS.md) and [gates](GATES.md):

1. Replace all nodes with the new version, without `--object-class` and `--methods-only`. With them, a node refuses to start.
2. Run `upgrade`.
3. [Attach](GATES.md#attaching-one) what you need with `plugin attach`. No node has to restart for that.

If a node stops with "Use a newer version of Tremula", it has found something in the object store, in its journal, or from another node that it can't read. It hasn't changed anything. Start it with the version that the others have.

Every version reads all formats since the one that its release notes name as the oldest. To skip so many versions that this isn't enough, make a backup with a version in between: `restore --newest-format` writes the newest one that it knows. Without that option, the new cluster has the format of the backup.

Make a [backup](#backups) before each upgrade.

## Classes and gates

[Attaching, replacing, and detaching](GATES.md#attaching-one) them needs no restart. What to know when you operate a cluster with them:

- Components are in `plugins/` of the object store, and each node loads them from there when it starts. Until then, it gets no slots, so a restart takes longer by the time that this and compiling take.
- `plugin list` shows in `missing_on` which nodes lack something, and `pending` if a change is going on. A node that can't load something logs `Can't load NAME of PATTERN`, and tries again: after a second if it is missing or damaged, and after 30 seconds if it can't be used.
- If a component is missing or damaged in the object store, nodes that have it go on. Upload the same file again with `plugin put`, before they restart.
- Don't change plugins while you replace nodes. Nothing breaks, but each change waits for the nodes that are just starting, for up to 30 seconds, and may be cancelled.
- After a change that you are happy with, `plugin prune` gives back the space in the object store. It keeps one former version of each.
- Whoever has a token with `a` on `*` can attach code. Other rights don't suffice, and neither do requests with an identity.

## Tokens, certificates, and secrets

Everything is read from files, and used without a restart when the files change. Tremula looks every 10 seconds, and at once on `SIGHUP`. Kubernetes takes up to two minutes to pass on a changed Secret. If there is a mistake in a file, the former content stays in use, the log says why, and `tremula_secrets_failing` is 1.

**Tokens of clients** (`--acl-file`) have one line each, `TOKEN:NAME:PREFIX=rights,...`, with the rights `r`ead, `w`rite, `s`ubscribe, and `a`dminister:

```
sha256:HASH:web:sessions=rws,config=r
```

Better write hashes there than the tokens themselves. `printf %s "$token" | sha256sum` makes one. Use long random tokens, such as from `openssl rand -hex 32`. To replace one, add the new one with the same name, change the clients, and then remove the former one. That also disconnects who still uses it.

**The certificate** (`--tls-cert`, `--tls-key`) and the authority for other nodes (`--peer-tls-ca`) are used for new connections. If the authority changes, first add the new one to the file with the former one, then replace the certificates, and then remove the former one.

**The secret of the nodes** is what they authenticate with among each other. By default it is in the object store, so everybody who can read that can also act as a node. With `--peer-secret-file` (`peerSecret.existingSecret` in the chart), it comes from a file instead. A node uses the first line for itself and accepts all lines. `@store` stands for the secret in the object store. To change it without an interruption, wait after each step until all nodes have it:

| Step | From the object store to a file | From one secret to the next |
|---|---|---|
| 1. Accept the new one | `@store`, new | former, new |
| 2. Use the new one | new, `@store` | new, former |
| 3. Forget the former one | new | new |

`tremula_secrets_loaded_timestamp_seconds` tells when a node last took over new content.

**Credentials for the object store** are environment variables, so they need a restart. Access through a role of the machine or the service account is better.

## Metrics

The admin server (`--admin-port`, 7421 in the chart) has `/metrics` for Prometheus, `/healthz`, which says whether the process works, and `/readyz`, which says whether it can serve clients. It has no authentication, so only make it reachable for monitoring. The most important metrics:

| Metric | What it tells |
|---|---|
| `tremula_command_duration_seconds` | How long the server works on commands. Waiting until writes are safe isn't included |
| `tremula_write_confirmation_seconds` | How long writes wait until they are safe |
| `tremula_command_errors_total` | Failed commands, by `code` |
| `tremula_store_request_duration_seconds` | How fast the object store is, by `operation` |
| `tremula_store_outage_seconds` | For how long it hasn't been reachable, or 0 |
| `tremula_unsaved_writes` | Writes that the object store doesn't have yet. Normally very few |
| `tremula_underreplicated_slots` | Slots with too few copies |
| `tremula_failovers_total` | Nodes that were replaced because of a failure |
| `tremula_used_memory_bytes`, `tremula_max_memory_bytes` | What the data takes, and its limit |
| `tremula_process_memory_bytes`, `tremula_process_memory_limit_bytes` | What the process takes, and when the system kills it (only on Linux) |
| `tremula_evicted_total` | What was removed because the memory was full |
| `tremula_throttled_requests_total` | Requests that had to wait for `max_requests_per_second` |

## What to do about each alert

The alerts are in [alerts.yaml](../deploy/helm/tremula/files/alerts.yaml). The chart installs them with `metrics.prometheusRule.enabled`; otherwise, include the file in the configuration of Prometheus.

### TremulaObjectStoreUnreachable

Durable writes fail with `NOSTORE`. Reads go on, and so do `replicated` writes for as long as the leases last. If a node fails meanwhile, or doesn't answer for `failover_timeout_ms`, no other can be put in its place without the object store. Then all writes can fail until it is back.

1. If only one node has this, its network or credentials are the problem. The others have already taken over.
2. Look for the reason in the log. `403` means wrong or expired credentials.
3. Check the status of the provider.
4. **Don't restart nodes meanwhile.** What they have in memory is all you have, and without the object store they can't start.

When the object store is back, everything goes on by itself.

### TremulaWritesFail

The `code` says why:

- `NOSTORE`: see above.
- `OOM`: the memory is full, and `eviction` doesn't allow to remove anything. Add nodes or memory, delete data, or choose another policy. With `volatile-ttl`, only what expires can be evicted.
- `TIMEOUT`: writes couldn't be confirmed in 15 seconds. Look at `tremula_underreplicated_slots`, `tremula_store_request_duration_seconds`, and whether nodes can reach each other.
- `NOREPLICAS`: a client asks for replicated or durable writes, but the server runs without `--store`.

### TremulaObjectDamaged

Every object has a checksum, and this one doesn't match. That mustn't happen, and means that the object store or something in between has changed it.

1. The log names the object. As long as a node has the slot in memory, clients don't notice anything. **Don't restart that node.** Have the cluster write or check everything anew: `tremula shell -e "save all"`. That replaces what is damaged.
2. Make a backup right after that. It reads everything, so if it succeeds, the damage is gone.
3. If the slot was in no memory any more, it can't be loaded. If the bucket keeps former versions, restore the last good version of that object. Otherwise, use the latest backup, or make one with `--skip-damaged` and restore that: it has everything but the damaged slots, and `tremula backup` names the components that it lacks, too.

### TremulaSlotsNotLoaded

Slots are only loaded from the object store if no node has them in memory. It should take seconds. Look for the reason in the log: either the object store is slow or unreachable, or something in it is [damaged](#tremulaobjectdamaged).

### TremulaTooFewCopies

Normal for a short time after a node was lost. If it stays, there are too few nodes for `replication_factor`, or a node can't keep up. `tremula shell -e cluster` shows which nodes are there.

### TremulaFailovers

Nodes are replaced again and again.

1. Do they crash? `kubectl get pods` shows restarts. `OOMKilled` means too little memory, see [TremulaProcessNearMemoryLimit](#tremulaprocessnearmemorylimit).
2. If they are fine, and the log says "don't respond", they pause for too long. Typical reasons are a CPU limit, a machine with too much work, or a network with long delays. No data is lost by that, but writes wait each time.
3. If you can't change that, a longer `failover_timeout_ms` helps. It is fixed when a cluster is created, so it needs a [restore](#restoring-everything) into a new one.

### TremulaSlowObjectStore

Durable writes take as long as uploads. If many requests are repeated (`tremula_store_repeated_requests_total`), the network or DNS loses packets. If all are slow, ask the provider, or whether the bucket is in the same region. For writes that matter less, use `consistency: "replicated"`.

### TremulaProcessNearMemoryLimit

The system kills the process when it reaches the limit, and other nodes are probably close to it, too.

1. Raise the memory limit of the container (`resources`). Pods are replaced one after the other.
2. If that isn't possible, reduce `memoryPercent` or `max_memory`.
3. If `tremula_used_memory_bytes` is far from its limit, look at `tremula_log_bytes` and `tremula_connections`, and for very large requests (`max_request_bytes`).

### TremulaMemoryAlmostFull

Soon, data is evicted or writes are rejected, depending on `eviction`. For a cache that is fine, and the alert ends once it evicts. Otherwise, add nodes, which take over their share at once. `tremula shell -e top` shows what is largest.

### TremulaJournalBroken

The local disk is full or broken. Durable writes aren't affected. Replace the volume, or restart the pod on another machine: it gives its slots away first. If the disk works again, the node notices.

### TremulaSecretsFailing

Somebody has changed tokens or certificates and made a mistake. The former ones stay in use, but not after a restart: then the node doesn't start. The log says what is wrong.

### TremulaClientsRefused

`max_connections` is reached. Look for clients that don't close their connections or open one for each request. Set `idle_timeout_s`, or raise the limit.
