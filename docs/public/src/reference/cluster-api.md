# Cluster API

`hyperstor-meta --api ADDR` serves the cluster API, `hyperstor.v1`, which
[`hsctl`](hsctl.md) uses. One service answers the
[Connect protocol](https://connectrpc.com/docs/protocol) (JSON or
protobuf over HTTP/1.1 or HTTP/2), gRPC and gRPC-Web, so any of these
work: `curl`, `grpcurl` (with the proto file), generated clients.

The definitions are
[`cluster.proto`](https://github.com/CMKL-APEX/hyperstor/blob/main/crates/hyperstor-api/proto/hyperstor/v1/cluster.proto)
(`ClusterService`) and
[`admin.proto`](https://github.com/CMKL-APEX/hyperstor/blob/main/crates/hyperstor-api/proto/hyperstor/v1/admin.proto)
(`TokenService`, `CaService`, `NodeService`, `OperationService`,
`S3Service`), in
`crates/hyperstor-api/proto/hyperstor/v1/`.

## Security

With `--api-tls`, the API speaks only TLS. Every call but `Join` needs
a client certificate issued by the cluster's CA, whose identity
(`hyperstor://<cluster>/<role>/<id>`) decides what it may do:

| Role | May |
|---|---|
| `admin` (`hsctl`), `mgmt` | Everything |
| `node`, `meta` | `meta` also `GetClusterKey`; both also `GetSealingKeys`. Read (`GetStatus`, `ListPgs`, `ListVolumes`, `ListTokens`, `GetOperation`, `ListOperations`, `DrainNode` with `dry_run`), and renew their own certificate |
| `host` | Renew its own certificate; nothing else |
| `s3` (`hyperstor-s3`) | Read, `GetS3Gateway` (S3's keys with their secrets) and `PrepareBucket` (no other role may call them), and renew its own certificate |
| `metrics` | Read `GET /metrics` (below) and renew its own certificate; nothing else |

A certificate of another cluster is refused, and so is a revoked one:
`RevokeCertificate` (`hsctl cert revoke`) puts its serial, and
`RevokeHost` (`hsctl cert revoke --host H`) every certificate of a host
issued until then, on a list every map service member checks, on the API and between members,
until the certificate would have expired. Where the data path's TLS
mode isn't `off`, the cluster map carries the list and storage nodes
refuse the certificate too (the answer's `data_path`). `hyperstor-install` makes
the certificates in `/etc/hyperstor/pki`.

**Joining.** `Join` is the only call without a client certificate: a
single-use token from `CreateToken` authorizes it. The joining host
pins the cluster's root by the fingerprint the token carries before it
sends anything, and sends a certificate request for a key it keeps;
the token decides the identity it gets. Tokens are kept in the map
service's replicated store, only their SHA-256, so they survive restarts
and work through any member; the leader makes, uses and revokes them
(another member refuses with `not_leader` and changes nothing). Before
the map service has its first map, only its first member makes tokens,
and only `meta` ones, for the other members to join.

**Local socket.** With `--api-socket`, the API is also served on a Unix
socket (`/run/hyperstor-meta/api.sock` when installed). There the
kernel names the caller, by the user and groups it connected with:
root, the service's user and members of
`hyperstor-admin` may do everything, others nothing. It is the way in
when certificates are broken; its use is audited like any other.

Without `--api-tls` the API is plain HTTP and accepts every request:
only for loopback and tests.

**Metrics.** `GET /metrics` on the same port, beside the calls, serves
the map service's metrics in Prometheus' text format (D234, D235): this
member's `hyperstor_meta_leader`, and each scrubbed pool's
`hyperstor_pool_scrub_oldest_seconds{pool,name,kind}` and
`hyperstor_pool_scrub_overdue_pgs{pool,name}`. It needs a certificate
of role `metrics`, or any role that may read; 401 without one, 403 for
`host`. See [Managing a cluster](../admin-guide/managing.md#the-map-services-metrics).

**Audit.** Every change (`SetDeviceIn`, `SetDeviceWeight`, `SetFullRatios`, `SetKvHold`, `ReleaseKvHold`, `AddDevice`, `RemoveDevice`, `SetDeviceClass`, `UpgradeDevices`, `SetPortRole`, `SetLending`, `SetNetwork`, `ClaimPort`, `ReleaseClaim`, `CreatePool`, `SetPool`, `UndoDedup`, `StartDedupSweep`, `SetPoolCopies`, `SetScrubSettings`, `WeakenScrubSettings`, `StartScrub`, `SetPoolDevice`, `DeletePool`, `CreateVolume`, `ExpandVolume`, `DeleteVolume`, `CopyVolume`, `MoveVolume`, the snapshot calls but `ListSnapshots`, `CreateToken`, `RevokeToken`, `CreateS3Key`, `RevokeS3Key`, `SetS3Placement`, `DeleteS3Placement`, `DeleteS3Bucket`, `SetHostRealms`, `CreateFsOwner`, `ExtendFsOwner`, `DeleteFsOwner`, `Join`, `RenewCertificate`, `RevokeCertificate`, `DrainNode`, `CancelOperation`) and every refused call is
written as one JSON line on the map service's standard error, which
systemd keeps in the journal:

```sh
journalctl -u hyperstor-meta | grep '{"audit":1'
```

```json
{"audit":1,"time":1792561403.512,"principal":"hyperstor://7311402/admin/local","op":"SetDeviceIn","target":"device 2 up_in=false","result":"ok, map epoch 5"}
```

**Rate limit.** Each caller may make 200 calls per second, in bursts of
up to 1000; more are refused with `resource_exhausted`.

## Calls

Each call is a `POST` to `/hyperstor.v1.<Service>/<Method>` with a
JSON body. Field names are as in the proto file; fields with zero
values are left out of answers.

| Method | Request | Answer |
|---|---|---|
| `GetStatus` | `{}` | `cluster_id`, `epoch`, `health` (`HEALTH_OK`, `HEALTH_WARN`, `HEALTH_ERROR`), `reasons` (`level`, `text`; scrub's checks add the `pool` and its first ten `pgs`), `nodes` with their `devices` and `last_heard_ms` (time since the node's last heartbeat; absent if none since the map service started, and from a member that isn't the leader, which hears none: its answer then notes where the leader is), `pools` with PG counts, `map_address`, `full_ratios` (`nearfull`, `backfillfull`, `full`, in percent); each device's and pool's `fullness` (`ok`, `nearfull`, `backfillfull` for a device, `full`; empty before the devices report) and a pool's `fullest_device` |
| `ListPgs` | `{"pool": 1}` | `pgs`: `pool`, `pg`, `epoch`, `acting`, `up` |
| `GetPgHeat` | `{"pool": 1}`, optionally `"pg": 7` | Per PG, PG n at index n: `read_ops`, `write_ops`, `read_bytes`, `write_bytes` per second over its primary's last 5-s window (0: none in the last 20 s), and `primaries`, the reporting device; with `pg`, `top`: its busiest volumes (`id`, `name`, `pool`, `ops`, `bytes`). The leader answers; another member `unavailable` (`not_leader`) |
| `ListDevicePerf` | `{}`, or `{"device": 1002}` | `devices`: each device's `node`, `kind`, `samples` (the last 15 minutes at 5 s, oldest first: `read_ops`, `write_ops`, `read_bytes`, `write_bytes` per second as primary, `reads` and `commits` service time with `p50_us`, `p99_us`, `max_us` and 14 `buckets`, `inflight_max`) and `drive` (`model`, `firmware`, `temperature_c`, `link_width`, `link_speed` and their maximums, `numa_node`, `reactor_numa_node`, `write_cache`, `smart` or `smart_note`). The leader answers |
| `ListTopVolumes` | `{"limit": 20}` | `volumes` by requests per second, summed over their PGs: `id`, `name`, `pool`, `ops`, `bytes`. The leader answers |
| `ListFindings` | `{}` | `findings`: the Advisor's (`rule`, `severity`, `subject`, `title`, `evidence`, `action`, `command`), most serious first. The leader answers |
| `SetDeviceIn` | `{"device": 2, "up_in": false}` | `map_epoch` after the change |
| `SetDeviceWeight` | `{"device": 2, "weight": 0.5}`, or `{"device": 2}` to follow the device's capacity again | `map_epoch` after the change, and `weight` now; `invalid_argument` for a weight below 0 |
| `SetFullRatios` | `{"full": 97}`, or any of `nearfull`, `backfillfull` and `full` (percentages); what isn't given stays | `map_epoch` after the change, and `ratios` now; `invalid_argument` unless each is between 50 and 99 and `nearfull` < `backfillfull` < `full` |
| `ListKvHolds` | `{}` | `safe_point`: key–value transactions' safe point (microseconds since the Unix epoch; 0 before the first sweep); `holds`, each `name` and `ts` |
| `SetKvHold` | `{"name": "op/before-upgrade", "ts": 1797500000000000}`: 1 to 128 printable characters starting `op/` (others are clients' holds, hsfs snapshots' `fs/…`), and a transaction timestamp | `safe_point` now; `failed_precondition` (`below_safe_point`) below it, `invalid_argument` for another name. A hold older than a day warns in `GetStatus` |
| `ReleaseKvHold` | `{"name": "op/before-upgrade"}` | `released`: false if no hold had the name; `invalid_argument` for a name not `op/…` |
| `AddDevice` | `{"node": 0, "address": "192.0.2.20:9102"}`, and `"class"` if not the node's others' | `device`, its id, and `map_epoch`; `not_found` without the node, `failed_precondition` (`device_conflict`) for an address in use, `invalid_argument` for an address a node can't listen on or a bad class. A node's certificate may call it too, for its own node only, at an IP one of that node's devices has and without a class: else `permission_denied` |
| `RemoveDevice` | `{"device": 2}`; `"dry_run": true` changes nothing; `"force": true` lets pools keep fewer copies than their size. Needs step-up through hyperstor-mgmt | `moves` (each PG's `before` and `after`), `short_pools` (`pool`, the `copies` it keeps, its `size`), `fill` (each device taking data: `device`, `used_bytes` after, `total_bytes`) and, unless a dry run, the `operation` that removes the device from the map once no PG lists it, with its node if it was the last; `not_found` without the device, `failed_precondition` (`device_conflict`) when a pool would keep fewer copies than its `min` (or, unforced, its size) or a device would pass 95% full |
| `PromotePgs` | `{"pool": 3}`, with `"pgs": [17]` for some (else every PG whose copies are lost), `"device": 3001` to name the member, `"dry_run": true` to change nothing. Gives up what the lost copies acknowledged (04-decisions.md D359). Needs step-up through hyperstor-mgmt | `pgs`: each `pg`, its `candidates` (`device`, `objects` it holds, absent if it didn't answer), `differ` (objects they disagree on), and the `device` promoted or why not (`refused`); `map_epoch` once published. `not_found` without the pool, `failed_precondition` (`pg_conflict`) for a pool that isn't replicated or a PG named that hasn't lost its copies |
| `ListPorts` | `{}`, or `{"node": 1}` | `ports`: each node's port, by `node` and `name`, with its `role` (`role_set` when the operator set it), and from its node's last reports `reported`, `up`, `speed_mbps`, `addresses`, `tx_bytes_per_sec`, `rx_bytes_per_sec`, `other_bytes_per_sec` (the larger direction's traffic that isn't hyperstor's); for ports that carry storage, `lent`, `revoking_until_ms` and `weight_mbs`. The leader answers |
| `SetLending` | `{"lending": "off"}` for the cluster, `{"node": 1, "name": "ibp12s0", "lending": "always"}` for a port, without `lending` for the default | `map_epoch`; `invalid_argument` for a bad lending, or a node without a name |
| `SetDataTls` | `{"mode": "allow"}`, `"off"` or `"require"`: whether connections on the storage network authenticate with the cluster's certificates, and whether one that doesn't is served. `"require"` is refused (`failed_precondition`, `nodes_not_ready`), with the nodes named, unless the mode is `allow` and every storage node that is up holds a certificate and runs a release that refuses by it. Needs step-up through hyperstor-mgmt | `map_epoch`, and `was`, the mode before. `GetStatus` gives the mode as `data_tls` |
| `GetDataTls` | `{}` | `data_tls`, the mode, and in `allow` `unauthenticated`: each address storage nodes served without a certificate in the last ten minutes (`addr`, `connections`, `nodes`). `unauthenticated_known` is false on a member that isn't the leader, which holds no reports |
| `SetNetwork` | `{"network": {"name": "fast", "kind": "data", "trusted": false, "matches": "subnet 192.0.2.0/24"}}` adds or changes a network; with `"remove": true`, only its name, removes it | `map_epoch`; `invalid_argument` for a bad name, kind or match, `not_found` when removing a network the map doesn't have, `failed_precondition` (`network_in_use`) when devices have endpoints on it and it would go, stop carrying data or change its match, or (`nodes_not_ready`) when it would come to list `ib` or `roce` and a storage node that is up is too old, or hasn't said |
| `ClaimPort` | `{"node": 1, "name": "ibp12s0", "holder": "job 42", "exclusive": true, "ttl_secs": 60}`: the `orchestrator` role, `admin` or `mgmt` | `claim` (`node`, `name`, `holder`, under an orchestrator's name, `exclusive`, `expires_ms`) and `map_epoch`; `failed_precondition` (`claimed`) while another holder's claim is live, `invalid_argument` for a TTL outside 10 to 3600 s |
| `RenewClaim` | `{"node": 1, "name": "ibp12s0", "holder": "job 42", "ttl_secs": 60}` | `claim`; `not_found` when the holder has none. Not audited |
| `ReleaseClaim` | `{"node": 1, "name": "ibp12s0", "holder": "job 42"}`, or `"any": true` (`admin`, `mgmt`) | `map_epoch`; `not_found` without a claim, `failed_precondition` for another holder's |
| `ListClaims` | `{}`, or `{"holder": "job 42"}` | `claims`, an orchestrator's own only; `lending`, the cluster's, and `port_lending` |
| `SetPortRole` | `{"node": 1, "name": "ibp12s0", "role": "compute"}`, or without `role` for the default | `map_epoch`; `not_found` without the node, `invalid_argument` for a bad role or name |
| `UpgradeDevices` | `{"devices": [2001]}`, or `{"all": true}`. Needs step-up through hyperstor-mgmt | `map_epoch`, the devices `asked` to convert at their node's next start, and those `done` already; `not_found` without a device, `invalid_argument` for none, `failed_precondition` (`format_unknown`) while a device hasn't reported its format |
| `SetDeviceClass` | `{"device": 2, "class": "fast"}`, or `{"device": 2}` to follow its kind again | `map_epoch` and `class` now; `not_found` without the device, `failed_precondition` (`class_conflict`) for a device whose kind isn't known or a class of another kind, `invalid_argument` for a bad class |
| `CreatePool` | `{"name": "fast", "kind": "replicated", "size": 3, "classes": ["nvme"]}`; optional `min_size`, `pg_count`, `chunk_size`, `domain`, `force`, `autoscale` (default on), and for a cache pool `cache_grace` (seconds a PG waits for a down node, default 60, up to 3600) | `pool` (its id, never one a pool had), `pg_count`, `map_epoch`, `mixed_kinds`; `failed_precondition` (`pool_conflict`) for a name in use, too few failure domains or an unforced mix; `invalid_argument` for no classes, a bad name, kind, domain, copies, chunk or PG count |
| `SetPool` | `{"pool": 1, "classes": ["nvme", "ssd"]}`, `"every_device": true` for every device, `"domain": "rack"`, `"name": "fast"`; what isn't given stays; `"force": true` to allow hard disks with flash; `"pg_count": 128`, twice the pool's, splits its PGs; `"autoscale": false` stops the autoscaler for it; `"cache_grace": 300` sets a cache pool's wait for a down node, 0 to 3600 seconds; `"capabilities": true` makes the pool's storage nodes serve a client only what it has shown a sealed capability for, `false` serves as before | `map_epoch`, and `mixed_kinds` when the pool's devices mix them; `not_found` without the pool, `failed_precondition` (`pool_conflict`) for `.meta`, a name in use, too few failure domains, or an unforced mix; `invalid_argument` for a bad class, name or domain, classes with `every_device`, or nothing to change. Each pool in `GetStatus` gives its `classes` and `mixed_kinds`, `splitting` with `split_done` PGs while it splits, `placement_count`, the PGs placement goes by (below `pg_count` after a split), `autoscale`, and `cache_grace`; a grace on another kind of pool or past 3600 is `failed_precondition` |
| `UndoDedup` | `{"pool": 1}` | `operation`: each round, every PG's primary rewrites up to 64 MiB of what its references name into blocks of their own (`done` of `total` PGs with none left); done once none is left. It fails once the pool is nearfull, saying how much is still deduplicated; started again, it goes on from there. `CancelOperation` stops it after the round. `not_found` without the pool, `invalid_argument` for `.meta`, `failed_precondition` (`dedup_on`) while the pool has dedup on. Each pool in `GetStatus` gives what its last sweep measured, `dedup_referenced_bytes` and `dedup_content_bytes`, and that sweep's number, `dedup_sweep`; with dedup on, also what its passes still have to read, `dedup_backlog_bytes`, and while that isn't 0 `dedup_backlog_rate` (bytes a second), `dedup_backlog_secs` (left, for the slowest device) and `dedup_backlog_since` (Unix seconds) |
| `StartDedupSweep` | `{"pool": 1}` | `sweep` (the number of the sweep running) and `started` (false: it was already running): the pool's next sweep starts now rather than when its day comes; storage nodes pick it up at their next pass. `not_found` without the pool, `invalid_argument` for `.meta`, `failed_precondition` (`nothing_to_sweep`) for a pool with dedup off that holds no content objects; only the leader (`unavailable`, `not_leader`, elsewhere) |
| `SetPoolCopies` | `{"pool": 3, "size": 3, "min": 2}`; `"dry_run": true` changes nothing. Needs step-up through hyperstor-mgmt | `moves` (each placement group's `before` and `after`), `fill` (each device taking copies: `device`, `used_bytes` after, `total_bytes`) and `map_epoch`; `not_found` without the pool, `invalid_argument` for a `min` outside 1 to `size`, `failed_precondition` (`pool_conflict`) for `.meta`, cache and EC pools, too few failure domains, a `min` above a placement group's live copies, or a device past `backfillfull` |
| `SetScrubSettings` | `{"pool": 1, "hours": 12}`; any of `hours` (1 to 720, 0 off), `deep_every` (1 to 28), `hole_repair` (`"repair"` or `"report"`) and `deep_rate_mib` (8 to 1024); what isn't given stays | `map_epoch` and `settings` now; `failed_precondition` (`weakens_scrub`) for a change that checks less than the defaults (off, more than 168 hours, `deep_every` above 7, `report`, under 32 MiB/s), naming what; `invalid_argument` for a value out of range, a cache pool or nothing to change. Each pool in `GetStatus` gives its `scrub` settings, with `weakened` listing what is weaker than the defaults |
| `WeakenScrubSettings` | As `SetScrubSettings`, with `"reason": "..."`, required and kept in the audit log. Needs step-up through hyperstor-mgmt | As `SetScrubSettings`; `invalid_argument` without a reason |
| `GetScrubStatus` | `{}` or `{"pool": 1}` | `pools`: per pool but cache pools, its `settings`, `pg_count`, `oldest_light_secs` and `oldest_deep_secs` (a PG never scrubbed counts from when it was made or first recorded), `overdue` with up to ten `overdue_pgs`, `unchecked`, `damaged`, `inconsistent`, and `week`: totals of its PGs' last scrubs of the last 7 days. Up to a minute behind the leader; `not_found` for an unknown pool |
| `ListPgScrubs` | `{"pool": 1}`, `"overdue": true` for only those overdue | `pgs`: each PG's `since`, its last `light` and `deep` report (`at`, `took_ms`, `compared`, `inconsistent`, `repaired`, `unresolved`, `damaged`, `holes`, `holes_repaired`, `holes_skipped`), `overdue` (`light`, `deep` or empty) and `skipped` |
| `ListPgObjects` | `{"pool": 1, "pg": 5}`; `"differing": true` for only objects whose copies differ, `"deep": true` to have each member read the PG's blocks and check their CRCs first, `offset` and `limit` (default 1000, at most 10000). Admin or mgmt only, and audited; through hyperstor-mgmt, an operator | `map_epoch`, `devices` (the acting members, primary first), `errors` (members that didn't answer, with why), `objects`, `differing`, `matched` (rows after the filter), and `rows`: each object's `namespace`, `name` (hex), `version`, for a volume chunk `chunk` (`lineage`, `chunk`, `offset`, `volumes` with `id` and `name`), `differ`, and `copies`, one per member: `device`, `state` (`COPY_STATE_PRESENT`, `_MISSING`, `_DAMAGED`, or `_UNSPECIFIED` when it didn't answer), `digest` (hex) and `blocks`. `not_found` for a pool or PG that isn't there; `invalid_argument` for a cache pool |
| `StartScrub` | `{"pool": 1}`, with `"pgs": [3, 9]` for only those and `"deep": true` to read every block | `operation`: done once each PG reported a scrub since it started (`done` of `total` PGs meanwhile); `CancelOperation` has the primaries drop the PGs not yet begun. `invalid_argument` for a cache pool or a PG the pool lacks, `not_found` for an unknown pool |
| `SetPoolDevice` | `{"pool": 1, "device": 3001, "member": true}`: the pool uses the device beyond its classes; `"member": false` stops it using one; `"force": true` as for `SetPool` | `map_epoch` and `mixed_kinds`; `not_found` without the pool or the device, `failed_precondition` (`pool_conflict`) as for `SetPool`. Each pool in `GetStatus` gives its `added_devices` and `removed_devices` |
| `DeletePool` | `{"pool": 3}`; `"dry_run": true` lists what it holds and deletes nothing; `"force": true` deletes that first, as an operation. Needs step-up through hyperstor-mgmt | `map_epoch`, or for a dry run `volumes`: the pool's volumes with those in the trash; forced, `volumes` and the `operation` deleting them and then the pool; `not_found` without the pool, `failed_precondition` (`pool_conflict`) for `.meta` and while the pool holds a volume. The pool leaves the map at once, its id is never given again, and devices delete its data |
| `ListVolumes` | `{"pool": 1}` | `volumes`: `id` (32 hex digits), `pool`, `size` (bytes), `name`, `state` (`active` or `deleting`; trashed volumes aren't listed), `version`, `attached_by` (the client instance holding its lease, 16 hex digits; empty if none), `tenant` and its `realm` |
| `CreateVolume` | `{"pool": 1, "size": "1073741824", "name": "disk-a"}`, optionally `"id"` (32 hex digits; else drawn at random) and `"tenant"` (D258; clones take their volume's) | `volume`, with its `tenant`; `failed_precondition` (`pool_not_in_realm`) in a pool the tenant's realm may not use. Through mgmt in realms, `invalid_argument` (`tenant_required`) without a tenant unless `default` is your only realm. `"pool": 0` takes its project's or tenant's `pool` property (`invalid_argument`, `no_pool`, when neither sets one). `already_exists` (`dataset_exists`) for a name another volume or bucket of its project has |
| `ExpandVolume` | `{"id": "…", "size": "2147483648"}` (a multiple of 4096, not smaller than now) | `volume`; `invalid_argument` for a smaller size |
| `DeleteVolume` | `{"id": "…"}`, optionally `"force": true` (delete it even if attached: the holder is blocklisted first) | `purge_unix`: it is in the trash until then (`TrashService` below); `failed_precondition` while it is attached, without `force` |
| `ListSnapshots` | `{"id": "…"}` | `snapshots`: `epoch`, `name`, `group` (32 hex digits, or empty), `state` (`active` or `deleting`) |
| `CreateSnapshot` | `{"id": "…", "name": "before-upgrade"}` | `snapshot`; `unavailable` if the volume's client didn't pause within 2 s |
| `DeleteSnapshot` | `{"id": "…", "epoch": "4"}` | `purge_unix`: to the trash; `failed_precondition` (`in_use`) while a clone or rollback depends on it |
| `CloneVolume` | `{"id": "…", "epoch": "4", "name": "copy"}`, optionally `"new_id"` | `volume`: the clone; `already_exists` (`dataset_exists`) for a name another dataset of its project has |
| `RollbackVolume` | `{"id": "…", "epoch": "4"}` | `volume`; `failed_precondition` (`attached`) while attached |
| `FlattenVolume` | `{"id": "…"}` | `volume` as it is now, and the `operation` that copies its data (follow it with `WatchOperation`) |
| `CopyVolume` | `{"id": "…", "pool": 3}`, optionally `"epoch": "4"` (a snapshot; otherwise the head, which needs the volume detached), `"name"`, `"new_id"` | `volume` as it is now, `new_id` and the `operation` that copies it; `not_found` without the volume, snapshot or pool, `resource_exhausted` (`pool_full`) for a full pool, `failed_precondition` (`attached`) for an attached volume's head, `already_exists` for an id in use, or (`dataset_exists`) a name another dataset of its project has. With no name, the copy of a volume in a project is `NAME-copy` (`-copy-2`…) |
| `MoveVolume` | `{"id": "…", "pool": 3}` | `volume` as it is now, and the `operation` that copies its data, switches pools and deletes what is left behind; `invalid_argument` for its own pool, `failed_precondition` (`attached`) while attached, (`in_use`) while it has snapshots, as for `CopyVolume` otherwise |
| `CreateGroupSnapshot` | `{"ids": ["…", "…"], "name": "vm-7"}` | `group` and `members`: each `id` and its `snapshot` |
| `DeleteGroupSnapshot` | `{"group": "…"}` | `purge_unix`: its snapshots are in the trash |

`AuditService` (the audit log in `.meta`, newest first):

| Method | Request | Answer |
|---|---|---|
| `ListAudit` | optionally `since_unix`, `until_unix`, `principal` (contains), `op`, `limit` (default 100, at most 1000), `after` (a previous `next`) | `records` (`time_ms`, `principal`, `op`, `target`, `result`) and `next`, empty when that was all. Administrators only |
| `AppendAudit` | `lines` (JSON audit records) | `{}`. hyperstor-mgmt's identity only |
| `GetAuditSettings` | `{}` | `settings`: `retention_days` (default 365; 0 forever) |
| `SetAuditSettings` | `{"retention_days": 30}` | `settings`. On the leader |

`TrashService` (deleted volumes and snapshots, kept for their pool's grace period):

| Method | Request | Answer |
|---|---|---|
| `ListTrash` | `{"pool": 1}` (0: every pool) | `items`: `kind` (`volume` or `snapshot`), `id`, `epoch`, `name`, `pool`, `size`, `trashed_unix`, `purge_unix`, `group`, the volume's `tenant` and its `realm` |
| `RestoreFromTrash` | `{"id": "…"}`, optionally `"epoch"` (a snapshot) and `"name"` | `volume`; a volume whose name another volume of its pool or dataset of its project took comes back as `NAME-restored`; a `name` its project has, `already_exists` (`dataset_exists`) |
| `PurgeFromTrash` | `{"id": "…"}`, optionally `"epoch"` | the `operation` that deletes its data; `failed_precondition` if it isn't in the trash |
| `GetTrashSettings` | `{"pool": 1}` | `settings`: `pool`, `grace_seconds` (default 86400), `on_full` (`keep` or `purge`) |
| `SetTrashSettings` | `{"pool": 1, "grace_seconds": "604800", "on_full": "keep"}` | `settings`. On the leader |

`TokenService`, `CaService`, `MapService`, `MemberService`, `NodeService`, `S3Service`, `RealmService` and `OperationService`:

| Method | Request | Answer |
|---|---|---|
| `CreateToken` | `{"role": "node"}` (or `"meta"`, or `"mgmt"` with `"name"`: a management client such as glidex, 1–32 of a–z, 0–9 and -, or `"s3"` with `"name"`: an S3 gateway, or `"host"` with `"name"`: a host that runs VMs, by its host name), optionally `"ttl_seconds"` (default 3600, at most a week) | `token` (shown once), `info`, `api_address`. On the leader |
| `ListTokens` | `{}` | `tokens`: `id`, `role`, `expires_unix`, `used`, `revoked`, `created_by`, a token's `name` where it has one, and `bind_realms`: the realms a host token made by a bound management client binds its host to at the join |
| `RevokeToken` | `{"id": "…"}` | `{}` |
| `Join` | `token`, `csr` (PEM); a storage host: `addresses` (one per reactor) and `rack`; a member: `member_id` and `member_ips`; a management client: nothing more; a gateway: `gateway_ips`, which its certificate names | `cluster_id`, `certificate` (chain), `root`, `identity` (the URI the certificate names); a storage host: `node`, `map_addresses`; a management client: `map_addresses` (it renews with `RenewCertificate`); a member: `intermediate`, `intermediate_key`, `cluster_file`, `cluster_key` (empty where the member answering has none); a gateway: `map_addresses` |
| `RenewCertificate` | `csr` (PEM) | `certificate` for the caller's own identity and addresses, `root` |
| `ListCertificates` | `{}` | `certificates` the API issued (`serial`, `identity`, `not_after_unix`, `issued_unix`, `issued_by`, `revoked`) and `revoked` serials (`serial`, `until_unix`, `revoked_unix`, `revoked_by`) |
| `IssueHostCertificate` | `{"csr": "…", "name": "host-a"}` | `certificate` and `root`: a `host` certificate for the host a storage node runs on. Only with that node's certificate, and only for the host name the node reports; `hyperstor-install` calls it on a storage host that serves VM disks |
| `RevokeCertificate` | `{"serial": "…"}` | the `revoked` entry, and `data_path`: `nodes` (storage nodes hold the cluster map that lists it, and refuse it), `off` (the data path's TLS mode is `off`), `old_nodes` (a storage node runs a release from before the list; the map service adds it once none does) or `pending` (the map service didn't say). Answers once storage nodes hold the map. On the leader |
| `GetClusterKey` | `{}`. Map service members (`meta` certificates) only, audited: `hyperstor-install` asks for it on a member that has none | `cluster_key`; `failed_precondition` (`no_cluster_key`) where the member answering has none |
| `ListSealingKeys` | `{}` | `keys`, oldest first: `id` (1 to 255), `seq`, `created_unix`, `created_by`, `current` (the newest, which seals). Never a key's bytes |
| `RotateSealingKey` | `{}`. On the leader; audited | `keys` valid now: the new one last, the one before it still valid, older ones dropped |
| `GetSealingKeys` | `{}`. Storage nodes (`node` certificates) and map service members (`meta`, for the storage nodes on their hosts) only. The first call in a cluster makes the first key, on the leader | `keys` with their 32 bytes (`id`, `seq`, `key`), oldest first; `failed_precondition` (`no_cluster_key`) where the member answering can't open them |
| `ListMembers` (`MemberService`) | `{}` | `members` (`id`, `raft_address`, `map_address`, `voter`, `leader`, `api_address`: its cluster API as it recorded when it last led, empty if it hasn't; from the leader, `matched` and `behind`: the last entry it knows the member holds and how many it is behind; `heard_ms`: since the member last answered the answering one's Raft calls), `me`, and the answering member's `term`, `last_log_index`, `applied` and, on the leader, `quorum_ack_ms`: since a majority last answered it. `hsctl member list` shows each member as *in step*, *behind* (over 1000 entries) or *no reply* (none for 1 s) |
| `AddMember` | `id`, `raft_address`, `map_address`, `catch_up_secs` | `members`. On the leader; answers once the member has the log and votes. `catch_up_secs` (0: 120 s) bounds the wait; past it, `failed_precondition` (`member_change`) and the member stays a learner, which a repeat with the same addresses waits for again |
| `RemoveMember` | `id`, optionally `force` | `members`. On the leader; refused below three voters without `force` |
| `GetMapBackup` (`MapService`) | `{}` | `backup` (bytes), `cluster_id`, `epoch`. Administrators only: it holds the token and certificate records |
| `DrainNode` | `{"node": 3}`, optionally `"dry_run": true` | `moves` (each PG's `before` and `after`) and, unless a dry run, the `operation` |
| `CreateS3Key` (`S3Service`) | `{"tenant": 1}`, optionally `"description"` (up to 200 characters). Needs step-up through hyperstor-mgmt | `key` (`id`, `tenant`, `description`, `created_unix`, `created_by`) and `secret`, shown once: the map service keeps it encrypted with the cluster key. On the leader; `failed_precondition` (`no_cluster_key`) on a member without the cluster key, `invalid_argument` for tenant 0 |
| `ListS3Keys` | `{}` | `keys`, without secrets |
| `RevokeS3Key` | `{"id": "HS…"}` | `{}`: gateways refuse the key within seconds. On the leader; `not_found` for an unknown key |
| `SetS3Placement` | `{"placement": {"name": "default", "data_pool": "bulk", "index_pool": "flash"}}` | `{}`. Kept by the pools' ids, so a renamed pool keeps its placements. With `"realm"` in the placement, that realm's (default `default`). On the leader; `invalid_argument` for a bad name, a pool that doesn't exist, a cache pool or `.meta`; `failed_precondition` (`pool_not_in_realm`) for a pool its realm may not use. Through mgmt in realms, `invalid_argument` (`realm_required`) without a realm unless `default` is your only realm |
| `DeleteS3Placement` | `{"name": "fast"}`, optionally `"realm"` | `{}`; `not_found` for an unknown placement |
| `ListS3Placements` | `{}` | `placements`, each with its pools' names now and `data_pool_id`, `index_pool_id` (a pool deleted since has an empty name) |
| `ListS3Buckets` | `{}`, or `{"tenant": 1}` | `buckets` by tenant and name, each `tenant`, `name`, `created_unix`, its pools' names and ids, its tenant's `realm`, and `objects` and `bytes` when `counted` (not for a bucket made before buckets were counted, D257); read from the key-value store when asked (D254), `unavailable` while it can't be read |
| `GetS3Bucket` | `{"tenant": 1, "name": "photos"}` | `bucket`; `not_found` for a bucket the tenant hasn't |
| `DeleteS3Bucket` | `{"tenant": 1, "name": "photos"}` | `{}`; `in_use` while it holds objects or uploads under way (D255), `not_found` for none |
| `GetS3Gateway` | `{}`, or `{"realm": "acme"}` | the realm's tenants' `keys` with their `secret`s, and its `placements`: for `s3` certificates only, which gateways fetch every few seconds; any member answers, from its copy. Without `realm`, `default`'s; `not_found` for an unknown realm |
| `PrepareBucket` | `{"tenant": 1, "project": 2, "name": "photos"}` | `data_pool`: the pool the project's or tenant's `pool` property names, 0 for the placement's; `already_exists` (`dataset_exists`) when another volume or bucket of the project has the name (D387, D421); otherwise the name is claimed for the bucket, and `project` is the project claimed in, for the bucket's record (D424). For `s3` certificates only: gateways ask it at `CreateBucket` |
| `CreateRealm` (`RealmService`) | `{"name": "acme"}`, optionally `"description"` | `realm` (`id`, `name`, …). On the leader; `failed_precondition` (`realm_exists`) |
| `ListRealms` | `{}` | `realms`, `default` first, each with its `tenants`, the `pools` whose lists name it and their `pool_ids`; `open_pools` and `open_pool_ids`, which every realm may use. Through hyperstor-mgmt for someone acting in realms, only those |
| `DeleteRealm` | `{"name": "acme"}` | `{}`; `failed_precondition` (`realm_in_use`) while a tenant, pool or placement names it |
| `SetTenantRealm` | `{"tenant": 2, "realm": "acme"}` | `{}`; `"default"` takes it back. `failed_precondition` (`pool_not_in_realm`) while one of its buckets or volumes is in a pool the realm may not use; `unavailable` while they can't be read. Needs step-up through hyperstor-mgmt |
| `SetPoolRealms` | `{"pool": 3, "realms": ["acme"]}` | `{}`; no realms: every realm may use it. `failed_precondition` (`pool_in_use`) while a placement of a realm it leaves names the pool, or a bucket or volume of one of that realm's tenants is in it |
| `SetHostRealms` | `{"host": "hv-1", "realms": ["acme", "default"]}` | `{}`, once storage nodes can read it; no realms: unbound. The host then attaches only volumes of those realms' tenants (D251, D259). `invalid_argument` for a bad host name or an unknown realm. Needs step-up through hyperstor-mgmt |
| `SetClientTokenRoles` | `{"client": "glidex", "roles": ["host"]}` | `{}`; no roles takes it away. Lets a management client make `host` join tokens with `CreateToken` while it is bound to realms; without it a bound client gets `permission_denied` (`outside_realm`) there. `invalid_argument` for a role other than `host`, or a name that is no client's. Needs step-up through hyperstor-mgmt |
| `GetOperation` | `{"id": "…"}` | the operation: `id`, `kind`, `target`, `state` (`OPERATION_STATE_RUNNING`, `_DONE`, `_FAILED`, `_CANCELLED`), `done` of `total`, `message`, times, `created_by`, and for one on a volume its `tenant` and their `realm` |
| `ListOperations` | `{}` | `operations`, newest first: drains, device removals, pool deletes, flattens, copies, moves and purges, kept in the map service's replicated store a week after they finish; a new leader carries on with those still running |
| `WatchOperation` | `{"id": "…"}` | a stream: the operation now, then each change (and again every 2 s), ending once it has finished |
| `CancelOperation` | `{"id": "…"}` | the operation; a cancelled drain or device removal brings the devices back in; a cancelled copy deletes its new volume, and a move stops unless it has switched pools. A flatten or a purge can't be cancelled (`failed_precondition`, `not_cancellable`) |
| `ListDatasets` | `{}`, optionally `"under": "acme/ml"` (or a filesystem, listed with its children) and `"kind": "volume"` | `datasets`: each volume, filesystem and bucket reached as `tenant/project/name` (`-` for none; `@<volume id>`, `@<filesystem id>` or `@bucket` where a project's names repeat), with `kind`, `id`, `tenant`, `project`, `realm`, `pool` and `pool_name` (D360) |
| `GetDatasetProperties` | `{"dataset": "acme/ml"}`, optionally `"names": ["quota"]` | `dataset` as resolved, its `kind` (`tenant`, `project`, `volume`, `filesystem`, `bucket`) and `properties`: each `name`, `value`, `source` (`local`, `default`, or the tenant or `tenant/project` it is inherited from), `enforced`, `set_by` and `set_unix`. `not_found` for a dataset not reached; `failed_precondition` (`ambiguous`) for a name two datasets share |
| `SetDatasetProperty` | `{"dataset": "acme", "name": "pool", "value": "fast"}` | `property` as stored, audited; on the leader. `invalid_argument` for no such property, one that doesn't apply to the dataset, or a value it doesn't take; `failed_precondition` (`pool_not_in_realm`) for a pool the tenant's realm may not use |
| `InheritDatasetProperty` | `{"dataset": "acme/ml", "name": "pool"}` | `was_set`, audited; on the leader |
| `CreateFilesystem` | `{"dataset": "acme/ml/home"}`, optionally `"pool": "fast"`, `"chunk": 1048576`, `"stripe": 4`, `"uid"`, `"gid"`, `"mode": 493` | `filesystem`, as `ListDatasets` gives it, audited (D474). `-` as the project is the tenant's default; a filesystem needs a tenant. Its layout, unless given, from the `pool`, `chunk` and `stripe` properties, else 4 MiB and 16. `acme/ml/home/alice` is a child of `acme/ml/home` (D537): `failed_precondition` (`no_parent`) unless that is there, and while it is being destroyed; its layout, unless given, from properties its parent or ancestors set, else its parent's. `already_exists` (`dataset_exists`) for a name its project has; `not_found` for a tenant, project or pool there isn't; `invalid_argument` for a chunk that isn't a power of two from 4 KiB to 64 MiB, a stripe outside 1–256 or a mode past 07777; `failed_precondition` (`pool_not_in_realm`) |
| `DeleteFilesystem` | `{"dataset": "acme/ml/home"}` (or its id) | `{}`, audited; its name is freed. `failed_precondition` (`filesystem_not_empty`) while it holds anything but its root directory, or has snapshots; (`has_clones`) naming its clones; (`has_children`) naming its child filesystems, and those being made (`(being made)`); (`in_use`) while another delete of it runs; (`in_use`) naming a deleted snapshot whose data a metadata server hasn't freed yet |
| `CreateFilesystemSnapshot` | `{"dataset": "acme/ml/home", "name": "monday"}`, optionally `"recursive": true` | `{"snapshot": {"name", "epoch", "created_ms"}}`, audited. Crash-consistent: every write acknowledged before it is in it (D508). With `recursive`, each child filesystem's too, together, at one point in time (D539), named in `children`; refused as a whole if one is. `already_exists` for a name it has; `invalid_argument` for a name with `/`, `@` or NUL, `.`, `..` or over 255 bytes; `failed_precondition` (`in_use`) while another snapshot of it is being taken |
| `ListFilesystemSnapshots` | `{"dataset": "acme/ml/home"}` | `{"snapshots": [...]}`, oldest first |
| `DeleteFilesystemSnapshot` | `{"dataset": "acme/ml/home", "name": "monday"}` | `{"snapshot": {...}}`, audited: the snapshot deleted, gone from lists and mounts at once; the metadata servers free its data after (D519). Asked again while it is being freed, the same answer. `not_found` for no snapshot of that name; `failed_precondition` (`in_use`) while another of its snapshots is being deleted, or (`has_clones`) naming the clones that read through it. Needs step-up through mgmt |
| `CloneFilesystem` | `{"dataset": "acme/ml/home", "snapshot": "monday", "name": "acme/dev/home-test"}` | `{"filesystem": {...}, "operation": {...}}`: the clone, its name claimed, and the operation copying its metadata (D528, D531), audited; it mounts once the operation is done, and its name is freed if it fails. `not_found` for no such filesystem, snapshot or target project; `failed_precondition` (`other_tenant`) for a project of another tenant; `already_exists` for a name taken; `invalid_argument` for a clone 16 deep, or until every storage device speaks protocol 23 (the operation fails) |
| `FlattenFilesystem` | `{"dataset": "acme/dev/home-test"}` | `{"operation": {...}}`, audited: the operation following the flatten the metadata servers do (D532), live; once done the clone reads its own data alone and its origin forgot it. `failed_precondition` (`not_a_clone`) for a filesystem that isn't a clone, (`has_clones`) naming its own clones, (`in_use`) while its copy, a snapshot's deletion or a rollback isn't done |
| `RollbackFilesystem` | `{"dataset": "acme/ml/home", "snapshot": "monday"}` | `{"snapshot": {...}}` once the filesystem is rolled back to it, live (D511, D525), audited. Mounts pause meanwhile and stay. `not_found` for no snapshot of that name; `failed_precondition` (`newer_snapshots`) naming the newer ones, or (`in_use`) while another rollback, a snapshot or a deletion runs; `invalid_argument` until every storage device speaks protocol 22; `unavailable` if no metadata server took it within a minute (it still runs once one does). Asked again while it runs, it waits for the same rollback. Needs step-up through mgmt |
| `ListFsOwners` | `{}`, optionally `"deleted": true` | `owners`, in the order they were made: `name`, `extents` (each `guest`, `stored`, `len`), `created_unix`, `created_by` and, for one deleted, `deleted_unix` |
| `CreateFsOwner` | `{"name": "alice"}`, optionally `"extents": [{"guest": 0, "len": 65536}]` with `"stored"` to choose where | `owner`, audited; on the leader. `already_exists` for a name in use, or (`id_range_taken`) for stored ids an owner has or had; `invalid_argument` for a bad name, extents that overlap, or none from guest id 0; `failed_precondition` (`exhausted`) when no stored ids are left to pick |
| `ExtendFsOwner` | `{"name": "alice", "extents": [{"guest": 100000, "len": 65536}]}` | `owner`, audited; on the leader. Its next mounts have them. `not_found`, and as `CreateFsOwner` |
| `DeleteFsOwner` | `{"name": "alice"}` | `owner`, audited; on the leader. It mounts nothing more; its stored ids are never given out again. `not_found`. Needs step-up through mgmt |

```sh
cd /etc/hyperstor/pki
curl -s --cacert root.crt --cert admin.crt --key admin.key \
    -X POST -H 'Content-Type: application/json' -d '{}' \
    https://127.0.0.1:8850/hyperstor.v1.ClusterService/GetStatus
```

```json
{"cluster_id":"3","epoch":"2","health":"HEALTH_OK","nodes":[...],"pools":[...],"map_address":"127.0.0.1:8849"}
```

## Errors

Errors are Connect errors, with an HTTP status and a JSON body. Each
carries a `hyperstor.v1.ErrorInfo` detail whose `reason` is a stable
word for scripts (the message is for people, and may change):

```json
{"code":"not_found","message":"no device 77","details":[{"type":"hyperstor.v1.ErrorInfo","value":"…"}]}
```

| Code | Reason | When |
|---|---|---|
| `not_found` | `not_found` | No such device, pool, volume, node, token or operation |
| `already_exists` | `already_exists`, `dataset_exists`, `id_range_taken` | An owner with a name in use, or stored ids an owner has or had; `CreateVolume` with the id of a volume that exists; a new volume, clone or copy with a name another dataset of its project has |
| `invalid_argument` | `invalid_argument`, `token_invalid`, `bad_request` | A size that isn't a positive multiple of 4096, a malformed id; a token that isn't one, or is for another cluster; a certificate request that doesn't parse |
| `unauthenticated` | `unauthenticated` | No client certificate with a hyperstor identity |
| `permission_denied` | `permission_denied`, `wrong_cluster`, `revoked`, `token_used`, `token_expired`, `token_revoked` | The certificate's role or cluster doesn't allow the call, or it is revoked; the token was used, has expired or was revoked |
| `failed_precondition` | `readonly`, `attached`, `in_use`, `no_ca`, `node_conflict`, `finished`, `not_cancellable`, `below_safe_point` | `DeleteVolume` of a volume a client has attached (without `force`), or `RollbackVolume` of one; a snapshot something depends on, or an operation refused as things stand; this member can't sign (no `--ca`); a joining host's addresses belong to another node; the operation has finished, or isn't a drain; a hold below the safe point (`SetKvHold`); `ExpandVolume`, `RollbackVolume` or `FlattenVolume` of a volume whose `readonly` property is on (`readonly`) |
| `resource_exhausted` | `rate_limited`, `pool_full` | The caller is over its rate limit; `CreateVolume`, `CloneVolume`, `CreateSnapshot` or `CreateGroupSnapshot` in a pool past `full` |
| `unavailable` | `not_leader`, `not_formed`, `not_published`, `unavailable` | This member isn't the leader (the message names the leader's map service address); the map service has no map yet (it has just started; `CreateToken` waits up to 4 s for it first); a change to the map was made but couldn't be committed in time (it is published if the leader keeps the lead: read the map before trying again); the map service is stopping |

## What the answers mean

- **Reads** (`GetStatus`, `ListPgs`) come from the published map: what
  storage nodes and clients see.
- **Calls that change the map** (`SetDeviceIn`, `SetDeviceWeight`,
  `SetFullRatios`, `AddDevice`, pools, classes, endpoints, scrub settings,
  drains and removals) answer once the map with the change is published,
  so the next `GetStatus` shows it. Publishing waits until devices losing
  roles have been fenced, usually under a second. `GetStatus` then shows
  the PGs moving.
- **Health** is `HEALTH_ERROR` when a PG can't take writes (fewer copies
  than the pool's `min`, no primary, a device holding it fenced for a map
  change not yet published, or a primary that has failed to peer with its
  members for over 5 s), `HEALTH_WARN` while a node is
  down, a device is out, or PGs are degraded or backfilling, and
  `HEALTH_OK` otherwise. Each reason is listed. A node the map service
  hasn't heard from since it started is also `HEALTH_WARN`: the map
  counts it up for a short grace period after a restart.
