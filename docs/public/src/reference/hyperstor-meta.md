# hyperstor-meta

The map service. See [The map service](../admin-guide/map-service.md).

```text
usage: hyperstor-meta --listen ADDR[,ADDR...] --cluster FILE [--data DIR] [--id N] [--member N=RAFT/MAP ...] [--api ADDR[,ADDR...]] [--api-tls DIR] [--api-socket PATH] [--ca DIR] [--backup-dir DIR] [--backup-every SECS] [--backup-keep N] [--restore FILE] [--force-alone CLUSTER_ID] [--lease-ms L] [--down-after-ms N] [--down-out-secs S]
```

| Option | Default | Meaning |
|---|---|---|
| `--listen ADDR[,ADDR...]` | required | `IP:PORT` to serve the map service on, or several. Storage nodes and clients connect here. The first is the member's own, the address Raft records. The rest are recorded in the replicated store when the member leads, so a member that isn't the leader redirects a caller to the leader's address on the caller's network (a network of the cluster file); otherwise to the leader's own (`hyperstor-install --api-addresses` adds them) |
| `--cluster FILE` | required | The [cluster file](cluster-file.md). With `--data`, it seeds the map the first time; later starts add the nodes, devices and pools it has that the map lacks, and change nothing else |
| `--data DIR` | off | Keep the map in a replicated store in `DIR`, so it survives restarts. Without `--member`, this member is a group of one |
| `--id N` | 1 | This member's number in the `--member` list |
| `--member N=RAFT/MAP` | none | One member of the map service: its number, the `IP:PORT` it talks to the other members on, and the `IP:PORT` it serves on (its `--listen`). Give one per member, this one included, the same on every member; use 3 members, or 5 for large clusters. The members elect a leader, which grants leases and changes the map; the others serve the map and send the rest to the leader. Needs `--data`; members talk over mutual TLS with the `--api-tls` certificates |
| `--api ADDR[,ADDR...]` | off | Also serve the [cluster API](cluster-api.md) on `IP:PORT`, or on each of several, the same API on each. The first is where the API is advertised. With `--api-tls`, each address must be named in `api.crt` for clients to accept it (`hyperstor-install --api-addresses` sees to that) |
| `--api-tls DIR` | off | Serve the API over TLS with `DIR/api.crt` (certificate chain, ending with the root so joining hosts can pin it), `DIR/api.key` and `DIR/root.crt`. Every call needs a client certificate of this cluster, except the join, which a token authorizes. Without it the API is plain HTTP with no authentication: keep it on loopback |
| `--api-socket PATH` | off | Also serve the API on a local Unix socket (mode 0666): callers are identified by the kernel, and root, the service's own user and members of `hyperstor-admin` may do everything. Needs `--api` |
| `--ca DIR` | off | Sign certificates for hosts that join with a token, and renew certificates, with the intermediate CA in `DIR/intermediate.crt` and `intermediate.key`. The key is read from `$CREDENTIALS_DIRECTORY` first, where systemd's `LoadCredential=` puts it. `cluster.key`, read the same way where it exists, is the cluster key, which encrypts the S3 keys' secrets this member keeps; without it, S3 keys can't be made or given to gateways here. Needs `--api-tls` |
| `--backup-dir DIR` | off | The leader writes a backup of the store to DIR (`map-<time>-e<epoch>.hsbackup`, mode 0600) when it has changed, at most every `--backup-every` seconds. Needs `--data` |
| `--backup-every SECS` | 300 | At most one backup per SECS |
| `--backup-keep N` | 24 | Backups kept; older ones are removed |
| `--restore FILE` | off | Start from a backup (written by `--backup-dir` or `hsctl map backup`), as a group of one, into an empty `--data` directory. The cluster file must be the same cluster's. Its cluster API opens once the backup is written into the store |
| `--force-alone CLUSTER_ID` | off | Recover a map service that lost its majority for good, on one surviving member, stopped first: refused while any other member answers, and unless CLUSTER_ID is this cluster's. It first brings the store up to its Raft log, which a crash may have left ahead of it. The other members' certificates issued until now are revoked, the store is kept aside as `DATA.forced-<time>`, and the member starts from it as a group of one. Lost members join again afresh |
| `--lease-ms L` | 600 | Length of the map leases granted to storage nodes, in milliseconds |
| `--down-after-ms N` | 800 | Mark a node down after N ms without a heartbeat; at least 1.25 × `--lease-ms` |
| `--down-out-secs S` | 600 | Mark the devices of a node that has been down for S seconds out, so its data is copied elsewhere; they are marked in again when it returns. A short reboot moves no data |

On start it prints the number of nodes, devices, pools and PGs it
loaded, the map epoch and the lease length. It runs until stopped.

It also prints the warnings and errors of the Raft library that keeps
the members in step (openraft), such as a member it can't reach or a
vote that timed out. A message from one place is printed at most once
every 5 seconds, so a member that is down doesn't fill the journal.

| Environment | Meaning |
|---|---|
| `HS_LOG` | Which library messages to print, as `tracing`'s `EnvFilter` (default `warn`). `HS_LOG=warn,openraft=debug` shows Raft in detail, for a map service that can't commit; set it in a systemd drop-in for `hyperstor-meta.service` |

| Exit status | Meaning |
|---|---|
| 1 | The cluster file can't be read or has a mistake (the message names the line), or the `--api` or member address can't be bound, or the `--api-tls` or `--ca` files can't be read or don't fit together, or the store in `--data` can't be opened |
| 2 | A missing or malformed option |
