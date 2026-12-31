# hyperstor-vhost

Serves volumes to virtual machines on this node over vhost-user-blk: the
hypervisor (Cloud Hypervisor or QEMU) connects to a socket per volume,
and the guest sees a virtio disk. It serves hsfs filesystems to them
too, over virtio-fs (see [Filesystems](#filesystems)). One service runs
per compute node and serves every VM on it. glidex attaches and detaches
volumes and filesystems through its control socket; operators can do
the same with `ctl`.

```text
usage: hyperstor-vhost serve --meta ADDR[,ADDR...] [--dir DIR] [--allow-uid UID]... [--group GID] [--queues N] [--hold-full SECS] [--hold-outage SECS] [--hold-standby SECS] [--networks NAME[,NAME...]] [--host NAME] [--identity DIR] [--cpus LIST] [--poll-us N] [--metrics IP:PORT] | ctl [--dir DIR] hello | list | attach ID [--serial S] [--take-over | --preempt | --delegate D] [--holder NAME] [--poll] [--for USER] | detach ID [--force] | delegate ID | undelegate ID D | promote ID | fs-attach FILESYSTEM NAME [--readonly] [--owner OWNER [--group GUEST:STORED]... | --passthrough] [--for USER] | fs-detach NAME [--force]
```

| Command | Does |
|---|---|
| `serve` | Runs the service until SIGINT or SIGTERM. Its volumes stay attached for its next start (see [Restarts](#restarts)) |
| `ctl hello` | Checks the service answers, and its protocol version |
| `ctl list` | The filesystems attached here (`filesystems`: name, filesystem, socket, `readonly`, `connected`, the reactor, the files and directories its guest holds open, and `mounting` while a restart mounts it again), and the volumes (`disks`): socket, size, whether a hypervisor is connected, whether the volume was taken elsewhere (`lost`), the reactor serving it with that reactor's NUMA node (`reactor`, `node`), whether it is polled (`poll`), and the guest's requests held now (`held`, 0 for none) with what they wait for (`held_for`: `outage` or `space`), for how long (`held_secs`) and the error the latest try met (`held_cause`), and the I/O errors answered to the guest since the volume was attached (`io_errors`, `io_errors_by`, `last_io_error`, `last_io_error_at`; see [I/O errors](#io-errors)) |
| `ctl attach ID` | Takes the volume's read-write lease and opens its socket; prints the socket's path |
| `ctl detach ID` | Removes the socket and gives the lease up; refused (`busy`) while a hypervisor stays connected for 2 s, unless `--force` |
| `ctl delegate ID` | On a live migration's source: adds a delegate to the lease of the volume attached here, and prints its identity (see [Live migration](#live-migration)) |
| `ctl attach ID --delegate D` | On the target: attaches the volume as delegate `D`, standing by; `--holder NAME` labels the lease once promoted |
| `ctl promote ID` | On the target, at the switch: makes the delegate attached here the volume's holder |
| `ctl undelegate ID D` | On the source of a cancelled migration: removes delegate `D` and fences it |
| `ctl fs-attach FILESYSTEM NAME` | Mounts the filesystem (its 32-digit id) for one VM as `NAME`, and opens its socket, `fs-NAME.sock`; prints the socket's path and the tag the guest mounts, `NAME` (see [Filesystems](#filesystems)) |
| `ctl fs-detach NAME` | Removes the socket and unmounts; refused (`busy`) while a hypervisor stays connected for 2 s, unless `--force` |

| Option | Default | Meaning |
|---|---|---|
| `--meta ADDR[,ADDR...]` | | `serve`: the map service's members (their `--listen` addresses) |
| `--dir DIR` | `/run/hyperstor/vhost` | Where the control socket (`control.sock`) and the volumes' sockets (`<volume id>.sock`) are; at most 69 bytes, so a socket's path fits Unix's 107 |
| `--allow-uid UID` | | `serve`: a user allowed on the control socket besides root and the service's own; repeat for more. Each volume's socket is for the user who attached it: only they, root and the service connect (see [Who opens a disk](#who-opens-a-disk)) |
| `--group GID` | | `serve`: the group of volumes a state file from before protocol 4 names no user for; they go to the first `--allow-uid` user |
| `--queues N` | 1 | `serve`: queues each disk offers (1–64) |
| `--hold-full SECS` | 300 | `serve`: how long a write refused because a device is full is held, tried again every second, before the guest sees an I/O error (0–3600; 0: at once). See [Full devices](../admin-guide/pools-and-devices.md#full-devices) |
| `--hold-outage SECS` | 3600 | `serve`: how long a read or write is held while the cluster can't serve it (no primary for its data, the map service without a leader, storage nodes unreachable), tried again every second, before the guest sees an I/O error (0–86400; 0: after the client's own tries, about 30 s). See [Outages](#outages) |
| `--hold-standby SECS` | 30 | `serve`: how long a live migration's target holds a guest's writes before it is promoted, then fails them (0–3600; 0: at once). See [Live migration](#live-migration) |
| `--host NAME` | its hostname | `serve`: the name it gives storage nodes, by which a host is bound to realms (`hsctl realm host`) |
| `--identity DIR` | none | `serve`: The host's identity on the storage network: `host.crt` and `host.key` in `DIR` (a host joined with `hyperstor-install --role vhost --join`), else `node.crt` or `api.crt` (a storage or map service host), with `root.crt`. With it, each connection to a storage node or the map service starts TLS where the cluster's mode allows. `hyperstor-install` sets it where the host has an identity |
| `--networks NAME[,NAME...]` | none | `serve`: the data networks this host reaches storage nodes on, in order: a device's endpoint on the first network it has one on (see the [cluster file](cluster-file.md#endpoint)), else its address |
| `--cpus LIST` | the first CPU of each NUMA node | `serve`: the CPUs its reactors run on, one reactor pinned to each (`0,64` or `0-1`). See [NUMA nodes](#numa-nodes) |
| `--poll-us N` | 50 | `serve`: how long a polled disk's queues stay polled after they were last busy, in microseconds (1–10000). See [Polling](#polling) |
| `--metrics IP:PORT` | off | `serve`: serve metrics (`GET /metrics`, Prometheus format) and `GET /health` there; plain HTTP, read-only: keep it on the management network. See [Metrics](#metrics) |
| `--serial S` | empty | `attach`: the disk's serial number as the guest sees it, up to 20 characters |
| `--take-over` | off | `attach`: the volume's holder died or is cut off: wait until its lease runs out (up to 4 s), then take it |
| `--preempt` | off | `attach`: take the volume from a holder that is still running; that holder's lease on this volume is blocklisted, and its other volumes go on |
| `--delegate D` | | `attach`: attach as delegate `D` of the holder's lease, standing by, a live migration's target (see [Live migration](#live-migration)); not with `--take-over` or `--preempt` |
| `--holder NAME` | | `attach`: who asks, for the lease's label, `vhost:NAME`; glidex gives its node's name |
| `--poll` | off | `attach`: poll the disk's queues while it is busy, for latency-critical VMs. See [Polling](#polling) |
| `--for USER` | | `attach` and `fs-attach`, as root: the user the socket is for, one of `--allow-uid`'s. Without it, the socket is for whoever attaches |
| `--owner OWNER` | | `fs-attach`: the VM is this owner's (`hsctl fs-owner`), its ids mapped into their ranges (see [VMs that users own](#vms-that-users-own)) |
| `--group GUEST:STORED` | | `fs-attach` with `--owner`: a group shared with the VM, by the gid it sees and the gid stored. Repeat it for more |
| `--passthrough` | off | `fs-attach`: the VM is the tenant's own, its ids kept as they are. A filesystem with `idmap=required` wants this or `--owner` |
| `--readonly` | off | `fs-attach`: mount the filesystem read-only for this VM; its writes fail with `EROFS` |
| `--force` | off | `detach`, `fs-detach`: detach even while a hypervisor is connected; the VM loses its disk or filesystem |

Without `--take-over` or `--preempt`, `attach` is refused (`held`) while
another client has the volume attached. Attaching a volume that is
attached here already answers with its socket; one that was taken
elsewhere (`lost` in `list`, its I/O failing) is let go and attached
afresh.

`list` waits at most 2 s for each disk's reactor; a disk whose reactor
doesn't answer in time is listed as `lost`, and the service logs it. A
queue whose available index is more than a ring ahead of the device
(the hypervisor's ring and the device's view out of step) is stopped,
and the service logs `ring N is out of step`: that disk takes no more
requests until its VM is restarted, and the other disks are unaffected.

`detach` is refused (`busy`) while a hypervisor is connected to the
volume's socket, so a running VM keeps its disk whoever asks: stop the
VM first, or pass `--force` (`"force": true`) to cut it off. A
hypervisor that is still exiting (a VM just stopped) gets 2 s to hang
up, so a detach right after stopping the VM works without `--force`;
one still connected then is answered `busy`. A volume taken elsewhere
detaches without `--force`. `hyperstor-install
--no-vhost` and `uninstall` force.

```sh
sudo hyperstor-vhost serve --meta 192.0.2.10:8849 --allow-uid "$(id -u)" &
id=$(hsctl create-volume --size 20G --name vm-disk | awk '{print $2}')
sudo hyperstor-vhost ctl attach "$id" --serial vm-disk --for "$USER"
cloud-hypervisor --memory size=2G,shared=on \
  --disk vhost_user=true,socket=/run/hyperstor/vhost/$id.sock ...
```

### Who opens a disk

Each volume's socket is for the user who attached it: it has mode 0660
and that user's group, and only that user, root and the service may
connect; anyone else is cut off and the service logs it. Root attaching
for a hypervisor that runs as another user names that user with
`--for USER`. The directory has mode 0711: a socket is opened by its
path, and only the service lists them. The control socket takes any
user `--allow-uid` names.

The VM's memory must be shared with the service (`shared=on` in Cloud
Hypervisor; a `memory-backend-memfd` with `share=on` in QEMU). The disk
has 512-byte sectors on 4 KiB physical blocks and no volatile write
cache: a write is answered once every copy has it. Discard and
write-zeroes drop blocks rather than write them: one range of up to
16 MiB a request, discards on 4 KiB blocks (a partial block at either
end is left as it is), and write-zeroes may drop blocks
(`write_zeroes_may_unmap`). After a discard, a block a snapshot or the
clone's parent holds reads as theirs; after a write-zeroes, everything
reads as zeros.

The control socket takes one JSON request per line and answers each on
one line:

```text
{"id": 1, "op": "attach", "args": {"volume": "<32 hex digits>", "serial": "vm-disk", "take": "attach"}}
{"id": 1, "ok": {"socket": "/run/hyperstor/vhost/<id>.sock", "size": 21474836480}}
```

Errors are `{"id": N, "error": {"code": C, "message": M}}`, with codes
`invalid`, `denied`, `held`, `not_found`, `not_attached`, `busy`,
`unavailable` and `internal`. `hello` answers the protocol version
(5), its features (`live_migration`; `standby_hold`, a migration's
target holds the guest's writes until it is promoted; `virtio_fs`,
filesystems) and `identity`: the name in the
certificate it shows storage nodes (`hyperstor://<cluster>/host/<name>`),
or `null` when it runs without `--identity`. An `attach` may name who asks, `"holder": "<name>"` (up
to 58 printable characters; glidex gives its node's name): the lease is
labelled `vhost:<name>` (`vhost` without one). A `held` error names the
label of whoever holds the volume, `"holder"`: `vhost:<name>` for
another node's service, `hsctl` for a tool. `"poll": true`
polls the disk (see [Polling](#polling)); it is kept across restarts.

## Filesystems

An hsfs filesystem reaches a VM over virtio-fs: the service mounts it
and serves the guest's FUSE requests on the VM's own socket, so the
guest runs nothing of Hyperstor's and never reaches the storage network
or the metadata servers. Each attach is a mount of its own for one VM,
named by whoever attaches it: two VMs that share a filesystem are two
attaches under two names, each with its own socket, read-only or not.

```sh
fs=$(hsfs create acme/ml/home | grep -oE '[0-9a-f]{32}' | head -1)
sudo hyperstor-vhost ctl fs-attach "$fs" vm1-home --for "$USER"
cloud-hypervisor --memory size=2G,shared=on \
  --fs tag=vm1-home,socket=/run/hyperstor/vhost/fs-vm1-home.sock,num_queues=1 ...
# In the guest:
mount -t virtiofs vm1-home /mnt
```

| Request | Arguments | Answer |
|---|---|---|
| `fs_attach` | `filesystem` (32 hex digits), `name`, `readonly` (false), `ids` (`"passthrough"`, or `{"owner": "…", "groups": [{"guest": N, "stored": N}]}`; none), `for` (as `attach`) | `{"socket": "…/fs-<name>.sock", "tag": "<name>"}` |
| `fs_detach` | `name`, `force` (false) | `{}` |

- **The name** is 1 to 36 letters, digits, `.`, `_` and `-`, not
  starting with `.`: it is the socket's name and the guest's mount tag.
  Its socket's path must fit Unix's 107 bytes with `--dir`. Attaching a
  name again with the same filesystem, mode and user answers its socket;
  with another filesystem, mode or owner it is refused (`invalid`), and for
  another user `denied`. A filesystem that isn't there is `not_found`;
  one this host may not mount, `denied`; no metadata server answering,
  `unavailable`.
- **Queues:** a high-priority queue and `--queues` request queues
  (`num_queues` in Cloud Hypervisor). The memory must be shared, as for
  disks. There is no DAX window and no notification queue.
- **Who**, unless the attach names an owner
  ([below](#vms-that-users-own)): the guest's uids and gids reach the metadata server as they
  are, root's too: the guest is its tenant's, and the filesystem's
  capability is what keeps tenants apart. The guest's kernel checks
  permissions, with its users' supplementary groups, and the server
  doesn't check them again, since those groups don't reach it; the
  request's uid and gid own what it makes.
- **Caching** is a FUSE mount's: attributes and names for 1 s, a file's
  pages kept across opens while nothing changed it elsewhere, writes
  committed at close, `fsync` and within 5 s.
- **Restarts:** the state file names each mount, and the next start
  mounts it again on the same socket; the hypervisor reconnects. The
  guest's open files carry on: a handle the old process gave is opened
  again from what it carries. A stop first commits what the guests
  wrote; a crash loses what was written in the last 5 s and not yet
  committed, as any client's crash does. The next start resumes each
  mount's session, so the guest's `flock` and `fcntl` locks are kept;
  the old process can't write once it does. If the session expired
  meanwhile, the mount gets a new one and the guest's locks are gone.
  `list` shows `"mounting": true` until the mount is back.
- **Children:** a filesystem's children come with it on the same
  device, each mounted over its directory (made if missing), as
  `hsfs mount` does on a host: in the guest, `/mnt/alice` is a mount of
  its own once reached, listed in `/proc/mounts`, so renames and links
  across fail (`EXDEV`) and its directory can't be removed. Each child
  is a mount of its own here too, with its own session; `list` shows
  them under `children`. The children are those there at the attach,
  and a restart serves the same ones: a child made later is seen once
  the filesystem is attached again. Needs a guest kernel with virtio-fs
  submounts (checked on Ubuntu 26.04 and Fedora 45). Mount each tag once in a guest:
  while its children are mounted, Linux mounting the same tag a second
  time may show a child there instead of the filesystem; bind-mount the
  first mount instead.
- **Locks** hold between VMs and hosts, as on a FUSE mount
  ([`mount.fuse.hsfs`](mount.fuse.hsfs.md)), with one difference: in a
  VM, a process waiting for a lock can't be interrupted, not even
  killed, until the lock is free or its holder's session ends. Linux's
  virtio-fs driver doesn't pass signals on to waiting requests.

### VMs that users own

When users have root in their own VMs and share a filesystem, name each
VM's owner. Its uids and gids are then stored in ranges that are that
owner's alone, and the metadata servers check what it does to anyone
else's files.

```sh
hsctl fs-owner create --name alice          # 65536 ids, stored where hyperstor picks
hsfs set idmap=required acme/ml/home        # no mount without an owner or passthrough
# From a VM or host of the tenant's own, a directory for alice:
#   mkdir /mnt/alice && chown 2147483648:2147483648 /mnt/alice && chmod 700 /mnt/alice
sudo hyperstor-vhost ctl fs-attach "$fs" vm-alice --owner alice --group 5000:500 --for "$USER"
```

- **In the VM** it is an ordinary filesystem: its root may `chown` files
  among the VM's own ids and run services as other users. Ids that
  aren't its owner's show as 65534 (`nobody`), and a `chown` to one is
  refused (`EINVAL`). Rootless containers need more ids: `hsctl fs-owner
  extend`.
- **Others' files:** the VM gets what their mode gives others, whoever
  its processes claim to be. All of its users count as members of the
  groups in `--group`.
- **The filesystem's own root directory** isn't the owner's, so an
  administrator makes each owner a directory there, and the directory of
  a child filesystem if it is missing: a VM with an owner can't.
- **Refused:** device nodes (but overlayfs's whiteouts), and
  `security.*` and `trusted.*` attributes.
- **A hostile VM** can't name a file it wasn't shown: the ids its kernel
  uses are encrypted for the mount. One that keeps sending ids it was
  never given is detached, and the service logs it. Files it had open
  stay open across a restart of the service, as the metadata servers
  recorded them.
- **`idmap=required`** needs every metadata server on a build that knows
  it: an earlier one ignores it. It is inherited, by child filesystems
  too, and counts from the next mount. A host of the tenant's own mounts
  such a filesystem with
  [`-o idmap=passthrough`](mount.fuse.hsfs.md).
- **Not for hosts:** a user with root on a host that mounts the
  filesystem itself reaches its data past the metadata servers. Give
  them a VM, or a filesystem of their own.
- **An earlier `hyperstor-vhost`** doesn't know owners: `ctl` refuses to
  ask it for one, and other callers check that `hello` lists `fs_ids`.
  Going back to one drops these mounts at its start, rather than serve
  them with every id as it is.

## NUMA nodes

The service runs a reactor, a thread doing all of a disk's I/O, on each
CPU of `--cpus`: by default the first CPU of each NUMA node, the core
glidex keeps for the host there. `hyperstor-install` passes the CPUs
glidex reserves (`--vhost-cpus`). One reactor serves about 35,000 4 KiB
reads a second. Each disk runs on one reactor: that of the node its
guest's memory is bound to, which the service reads from the guest's
memory when the hypervisor connects. Bind a VM's memory to a node for
this (Cloud Hypervisor: `--memory size=0 --memory-zone
id=mem0,size=2G,shared=on,host_numa_node=1`; QEMU:
`memory-backend-memfd,...,host-nodes=1,policy=bind`). A guest whose
memory isn't bound to one node starts on the reactor serving the fewest
disks; once the pages its I/O uses show which node its memory is on,
its disk moves, once, to that node's reactor (a pause of a few
milliseconds while requests in flight finish). `ctl list` shows where
each disk runs. A filesystem's mount goes on the reactor serving the
fewest disks and mounts, and stays there.

## Polling

A disk attached with `poll` has its queues watched while it has
requests running and for 50 µs after (`--poll-us`): the guest makes requests
available without notifying the service, and its reactor checks for
completions instead of sleeping. Measured with one VM, 4 KiB reads one
at a time were about a fifth faster (latency 133 µs to 109 µs) and
writes a tenth; at queue depth 32 nothing was gained. It costs about a
core while the disk is busy; idle, it costs nothing. Leave it off unless
a VM's latency matters that much.

## Memory per connection

Each request holds a buffer of its data while it runs (up to 8 MiB). A
hypervisor's connection may hold up to 64 MiB in them at once; a
request that would go past that waits for the connection's earlier ones
to finish, and none is refused for it. Linux guests send at most
1280 KiB per request, so they don't reach it.

## Live migration

The service logs the guest pages it writes while a hypervisor migrates
a VM live: it offers vhost-user's dirty-page log (`LOG_SHMFD`,
`VHOST_F_LOG_ALL`), and marks the pages each request writes and the
used ring's. When the hypervisor stops a queue, the service finishes the
requests in flight on it first (for up to 35 s), so none is lost and
their data reaches the new host.

glidex moves a running VM to another node with its disks attached
throughout. The volume's lease passes from the source's service to the
target's, which never writes before it holds it:

1. **On the source,** `delegate` adds a delegate to the disk's lease and
   answers its identity, `{"delegate": "<16 hex digits>"}`.
2. **On the target,** `attach` with `"delegate"` set to it (and
   `"holder"`) attaches the volume as that delegate, standing by: the
   receiving hypervisor connects to its socket, reads work, and writes
   wait for the promotion. It is checked with the cluster first: a cluster whose
   storage nodes can't hand a lease over (older builds) refuses it
   (`invalid`), before any memory is copied. `list` shows it as
   `"role": "delegate"`, which glidex's clean-up of stale holds leaves
   alone; a holder's disk is `"role": "holder"`.
3. **At the switch,** once the source's hypervisor has stopped its
   rings (the service finishes the requests in flight first), `promote`
   on the target makes it the volume's holder at once. The source's
   lease is fenced in the background, `{"fencing": [...]}`; the guest
   reads at once, and its first write waits until the fence is in place
   (one blocklist round). The source's renewals fail from then on, and
   detaching it there fences nothing of the target's. A `promote` sent
   again after a lost answer succeeds.

   A hypervisor may resume the guest before `promote` arrives (Cloud
   Hypervisor resumes it as soon as the source sends its last state).
   Its writes before then are held, never sent, and run once the disk is
   promoted. They fail as I/O errors if it isn't promoted within
   `--hold-standby` (30 s), or when the target is detached (a cancelled
   migration, step 4).
4. **A cancelled migration:** `detach` the target (with `force`, its
   hypervisor connected) and `undelegate` it on the source, which fences
   it. The source's VM goes on throughout.

A delegate standing by isn't in the state file: a restart of the
target's service before the switch drops it, and glidex starts the
migration again. Once promoted, it is kept like any other disk.

## Outages

A guest's filesystem treats a failed write as damage: ext4 aborts its
journal and remounts read-only, and stays so until the VM restarts. So
while the cluster can't serve a request (a PG without a primary, the map
service without a leader because a majority of its members is down,
storage nodes unreachable), the service holds the request and tries it
again every second, for up to `--hold-outage` (an hour by default). The
guest just waits: virtio-blk has no request timeout, though Linux logs
"task blocked" warnings after 2 minutes. Once the cluster answers, the
held requests finish in order and the guest goes on.

- Reads, writes and write-zeroes are held; a flush has nothing to wait
  for (writes are durable once acknowledged).
- The first request held and the last let go are logged, the first with
  the error it met (`holding requests up to 3600 s (PG 1.42 has no
  primary)`, `no request held for an outage now`). While requests are
  held, `ctl list` shows how many, since when and the latest error
  (`held`, `held_for`, `held_secs`, `held_cause`), so a VM stuck at boot
  can be told from one whose disk isn't answering.
- Past the limit the guest sees an I/O error, as before.
- A lost lease, a fence or blocklist, a bad checksum or a bad request
  fail at once: waiting can't fix them.
- A live migration's switch waits at most 35 s for requests in flight;
  past that, a held request's answer is dropped, as for a write held for
  space. Don't migrate a VM through an outage: the source's held writes
  are fenced once the target is promoted.

## I/O errors

Every request answered with an I/O error (`IOERR`) is logged and counted,
so a report of I/O errors in a VM can be checked on its host:

```text
hyperstor-vhost: volume …: an I/O error to the guest: read of 4096 bytes at 0: data checksum mismatch
```

- At most 10 lines a minute are logged for each volume. The next line
  after that says how many errors were left out.
- `ctl list` counts every one of a volume since it was attached here or
  the service started: `io_errors` in all, and `io_errors_by` for each
  operation (`read`, `write`, `write_zeroes`, `discard`) and cause.
  `last_io_error` is the last one, and `last_io_error_at` its time in
  Unix seconds.
- Causes: `checksum`, `lease_lost`, `fenced`, `blocklisted`, `denied`,
  `io`, `invalid`, `space` and `outage` (past the time they are held),
  `range` (past the volume's end, or not whole sectors), `too_large`,
  `guest_memory` (the guest's buffers can't be reached) and `other`.
- With `io_errors` at 0, the service has answered the guest no `IOERR`
  since then: look inside the VM. A restart of the service or a detach
  starts the counts again, so check the log for errors before it.
- A request too short to hold an answer is given back empty and isn't
  counted.

## Metrics

With `--metrics IP:PORT` (`hyperstor-install --vhost-metrics IP:PORT`),
the service serves these for Prometheus. All but the last are labelled
with the volume's id (`volume`), and count from when it was attached here
or the service started; a detached volume's are gone.

| Metric | Type | Meaning |
|---|---|---|
| `hyperstor_vhost_held_requests` | gauge | The guest's requests held now, by `kind`: `outage` (the cluster can't serve them) or `space` (a device is full) |
| `hyperstor_vhost_held_seconds` | gauge | Seconds since the first of the requests held now was held; 0 without any |
| `hyperstor_vhost_holds_total` | counter | Holds begun, by `kind`: from no request held to one |
| `hyperstor_vhost_held_seconds_total` | counter | Seconds with at least one request held, by `kind`: a hold that began and ended between two scrapes shows here |
| `hyperstor_vhost_io_errors_total` | counter | I/O errors answered to the guest, by `op` and `cause` (see [I/O errors](#io-errors)); a pair appears with its first error |
| `hyperstor_vhost_volumes` | gauge | Volumes attached here |

If the address can't be listened on, the service says so in its log,
serves its disks all the same, and tries again every 10 s.

## Restarts

Stopping or restarting the service doesn't detach its volumes. It keeps
them in `DIR/state.json`, and its next start takes them back and opens
their sockets again; the hypervisors reconnect and the guests carry on,
after a pause of about 4 s. Requests the guest had in flight are run
again from the hypervisor's in-flight buffer. Cloud Hypervisor
reconnects by itself; give QEMU's chardev `reconnect=1` (QEMU 9.2 and
later: `reconnect-ms=1000`). A volume another node took while the
service was down is left to it.

A restart first listens on every volume's socket again, within a second
of starting. A hypervisor's connection then waits there until its volume
is taken back, and the volumes are taken back together. This matters for
Cloud Hypervisor, which gives a disk up for good if it can't connect for
60 s. Restart the service only once the map service and the local
storage node answer, so the volumes can be taken back promptly;
`hyperstor-install` restarts it last, once this host's storage nodes have
been heard by the map service's leader, so holding their map leases, for
5 s running (it waits up to 120 s, then restarts it anyway; D448).

A volume the cluster can't serve yet is tried again every 5 s, for as
long as `--hold-outage` holds a guest's I/O through an outage (an hour by
default): no map service leader, a storage node without its map lease,
no primary for the volume's PG, a lost connection. Its socket listens all
the while, so the hypervisor's connection waits there rather than
failing. The control socket answers after at most 30 s; until a volume
is taken back, `list` shows it with `"taking_back": true`, `attach`
answers `busy`, and `detach` needs `--force`, which gives it up. The
state file keeps it, so another restart meanwhile takes it back too. A
volume deleted, or held by another client, is dropped at once. A volume
still held under this host's label (`vhost:<host>`), by an earlier lease
or one still renewed, is tried again the same way until that lease runs
out: a storage node that restarted, or a PG that changed, times a lease
afresh, so during a roll the lease can outlast a single wait.

A stopping service refuses new connections on the volumes' sockets
before it exits, so a hypervisor that reconnects at once is refused and
tries again until the next start listens. (Before this, Cloud Hypervisor
could connect to the exiting service, be cut off in the middle of
setting the disk up, and give the disk up until the VM restarted.)

The state file is in the runtime directory: a reboot clears it, and with
it the VMs that used the volumes. To stop the service for good, detach
its volumes first (`ctl detach`); a stopped service's volumes stay held.
`hyperstor-install uninstall` and `--no-vhost` do this.

`hyperstor-install --vhost` installs it as `hyperstor-vhost.service`
(see [hyperstor-install](hyperstor-install.md)).
