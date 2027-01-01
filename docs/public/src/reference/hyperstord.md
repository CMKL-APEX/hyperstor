# hyperstord

A storage node. See [Storage nodes](../admin-guide/storage-nodes.md).

```text
usage: hyperstord --node N --meta ADDR --shard [ID@]ADDR=PATH:SIZE_GIB [--shard ...] [--cpus 2,3] [--buffered] [--hdd] [--admin ADDR] [--io-timeout-secs N] [--read-timeout-ms N] [--index-cache-mib N] [--no-discard ID[,ID...]|all] [--endpoint DEV=ADDR ...] [--networks NAME[,NAME...]] [--api ADDR[,ADDR...] --identity DIR]
```

| Option | Default | Meaning |
|---|---|---|
| `--node N` | required | This node's number in the [cluster file](cluster-file.md) |
| `--meta ADDR` | required | `IP:PORT` of the map service; with several members, all of them separated by commas (`IP:PORT,IP:PORT,…`), and the node finds the leader |
| `--shard [ID@]ADDR=PATH:SIZE_GIB` | at least one | One device: serve it on `ADDR` (as listed for this node in the cluster file, in order), store it in `PATH` (a file of `SIZE_GIB` GiB, created if needed, or a block device with size `0`, formatted first with `hyperstor-install format-device`: `hyperstord` formats only files). Repeat for each device. The device is `ID` if given (one of the node's, `N × 1000` to `N × 1000 + 999`), else `N × 1000 +` its position among the `--shard` options; the map must have it on this node at `ADDR`, or the node stops (it asks the map again for 5 s first, so a device just added with `hsctl device add` is found) |
| `--cpus LIST` | not pinned | Comma-separated CPUs; the i-th `--shard`'s thread runs on the i-th CPU |
| `--buffered` | off | Use the page cache instead of `O_DIRECT`, for testing |
| `--hdd` | off | The devices are hard disks: defer small overwrites through the log |
| `--admin ADDR` | off | Serve metrics (`GET /metrics`, Prometheus format) and `GET /health` on `IP:PORT`; plain HTTP, read-only: keep it on the management network |
| `--scrub-hours`, `--hole-repair` | | Ignored, with a line in the log: scrub follows each pool's settings in the map (`hsctl scrub set`) |
| `--io-timeout-secs N` | 30 | How long a device may take to write and flush a commit before the node fails it: its placement groups go elsewhere, as after an I/O error, and the node stays up. At least 1 |
| `--read-timeout-ms N` | 2000 | How long a read may wait for its device. Past it, the read is served from another copy of the placement group; three in a row make the node report the device slow, and the map service fails it if it stays slow alone for 10 s (see [A device fails](../admin-guide/failures.md#a-device-fails)). At least 1 |
| `--index-cache-mib N` | sized from the data | On devices with the on-device index (`hyperstor-install format-device --index tree`): the memory each device's index may cache, in MiB. Without it, each device's is sized from the data it holds, a 512th of the bytes in use (about twice its index), at least 256 MiB and at most an eighth of the host's memory shared among the node's devices; it is sized again as the data grows or shrinks by an eighth, and each change is logged (`index cache N MiB, sized from …`). Clean pages past it are evicted, and when changed pages reach half of it, or 8,192 pages (32 MiB) in either of its trees, a checkpoint starts early to write them. Other devices keep their index in memory and ignore it |
| `--no-discard ID[,ID...]\|all` | none | Devices that don't discard the blocks they free, or `all`. Every other device tells its drive which blocks hold nothing (a deallocate, TRIM), or punches holes in its file, in batches after each checkpoint; that keeps an SSD's spare area and write amplification as they should be. Name a drive here if it handles discards slowly. Each `ID` must be one of this node's `--shard` devices |
| `--endpoint DEV=ADDR` | none | Also serve device `DEV` on `IP:PORT`: one of its endpoints on another network, as the [cluster file](cluster-file.md#endpoint) lists it. Repeat for each endpoint. `DEV` must be one of this node's `--shard` devices |
| `--networks NAME[,NAME...]` | none | The data networks this node reaches other storage nodes on, in order: a peer's endpoint on the first network it has one on, else its device's address. Without it, devices' addresses only |
| `--api ADDR[,ADDR...]` | none | Fetch the cluster's sealing keys from the [cluster API](cluster-api.md) at these addresses, tried in turn, at start and every 30 s. The node keeps the keys it has when no member answers. Needs `--identity`. Without it the node holds no sealing key and opens no sealed capability. `hyperstor-install` sets both on every host that has an identity |
| `--identity DIR` | none | The identity the node shows the cluster API, from `DIR`: its own `node-N.crt` and `node-N.key` (on a map service member's host), else `node.crt` and `node.key` (a host that joined as a storage host), else the member's `api.crt` and `api.key`; with `root.crt`. Also the node's identity on the storage network: what it answers and calls its peers with when the cluster's mode is `allow` (`hsctl data-tls`). Needs `--api` |

**Diagnostic build.** Built with `HYPERSTOR_DIAG=1 cargo build --release
-p hyperstor-daemon`, a node also logs, to standard error (the journal),
what it otherwise does silently: each backfill attempt and why it fails,
attempts that run long, and waits for queued writes; each kind of line at
most once every 10 s. Use it to find out why a placement group stays
below its copies; run ordinary builds otherwise.

## Checking copies {#check-copies}

`hyperstord check-copies` reads every copy of a replicated pool's volume
data and lists those that can't be read whole. It finds copies that refer
to deduplicated content that is gone
([#827](https://github.com/CMKL-APEX/hyperstor/issues/827)), which scrub
doesn't report. It only reads.

**Every storage node must run this release or later.** An older node can
crash when it is asked for a copy while it is written to, so the check
refuses to ask one.

Run it on a storage host, as `root`, with that host's node number and
identity, which it reads where they are, as the node does:

```console
# hyperstord check-copies --node 1 --meta 192.0.2.10:8849 --pool 3 \
    --identity /etc/hyperstor/pki
```

- `--pool P`: the pool. `--from-pg N` and `--pgs N` check part of it.
- `--rate MIB`: read at most this many MiB a second in all, 64 by
  default.
- `--busy-ms N`: when a read takes longer than this, 100 by default, wait
  ten times as long before the next.
- `--primaries`: check each placement group's primary copy too, not only
  the others.

It reads one copy at a time. It stops, saying where to go on from, when a
copy of the pool is missing or being filled, and it can be stopped at any
time with Ctrl-C. A copy is listed only after two failed reads, with the
devices whose copy of the same object is good.

| Exit status | Meaning |
|---|---|
| 0 | Every copy checked was read whole |
| 1 | Some copies can't be read whole. Don't restart storage hosts or complete a dedup sweep before they are repaired |
| 2 | A wrong option, or it stopped before its end |

## Starting and stopping

Devices without Hyperstor's format are formatted on first start. The node
runs until `SIGINT` or `SIGTERM`, and recovers on the next start.

| Exit status | Meaning |
|---|---|
| 1 | An address (including `--admin` and `--endpoint`) can't be bound, or a device's thread failed (the message says why) |
| 2 | A missing or malformed option |
