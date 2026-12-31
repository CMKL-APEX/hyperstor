# Datasets and hsfs

One noun, the **dataset**, over volumes, filesystems and buckets, with
inherited properties, snapshots, clones, send and receive, and a native
client that reads and writes many storage nodes at once. Part of the
hyperstor design; sections keep their numbers across documents, so `§N`
in one document is the same section everywhere (see
[README.md](README.md)).

Status: **H0 and H2 built; H1 and H3 mostly built; usage and quotas (§32.12) built; ids of users' own VMs (§32.13, D590–D594) settled 2026-12-28, built for VMs (I660, I665), hosts' grants (D593) not** (01-implementation-notes.md I439,
I440, I442: the sealing keys, the capability's format, storage nodes
holding the keys, and reactors checking capabilities in pools that
require them; metadata servers issue capabilities since H2b (I567), and peers aren't told
from clients until D25. I459: dataset names over volumes and buckets,
every property kept and inherited, `pool` enforced, and `hsfs`; I461:
`readonly` for volumes; I468: the name index; D387–D389 and D420–D421 settled 2026-11-27, D424 2026-11-28, points 351–353, 379, 380 and 384). H2's stages and choices, D467–D471, settled 2026-12-08 (points 403–407); H2a, the metadata core, is built (I541, open for review). D472–D475, H2b's, settled 2026-12-09 (points 408–411), D476 (the `fsmeta` role) 2026-12-10 (point 412), and D478–D481 (one token per identity, the `fsmeta` exemption in pools that require capabilities, mounts sharing a capability, index pools chosen at creation) 2026-12-10 (points 413–416); its first parts, filesystems as datasets, sessions with open files in the metadata, the metadata servers with their protocol and place in the map, their sealed capabilities, join tokens and installation, and their metadata in index pools that require capabilities, are built (I545, I546, I566, I567, I568; D477, their port, open for review). H2c's file chunk names and truncate fences, D482 and D483, settled 2026-12-11 (points 417 and 418); its first part, file data in stripe groups and the client's striped reads and writes, is built (I550). The rest of H2 is built: data versions at primaries and punched holes through fences (I570, I588), files through a mount (I569), FUSE over io_uring with `mount.fuse.hsfs` (I571–I574), virtio-fs from `hyperstor-vhost` (H2e, I579), and advisory locks across hosts and VMs (I585). Of H3, snapshots are built but for promote (I595), and deleting them (I603), live rollback (I607), clones (I611), flatten (I612), child filesystems (I620, I622) and children as a VM's submounts (I626); the web UI's Filesystems page is built (I624). Of H1, bucket names and most properties (quotas among them) aren't enforced yet. Usage and quotas (§32.12; D552, D556–D561, D565, D569) are built (I632, I638, I640). The order agreed with the owner (2026-11-25):
H0, then the data path's mutual TLS (D25), then H1 and H2. D360–D371 are settled with the owner
(05-decision-log.md points 323–334, 2026-11-24 and 2026-11-25), D361 (the name `hsfs`)
and D367 (no striping across clusters) among them. Host checks G62–G66
are still to run. It builds on the
filesystem ([00-filesystem.md](00-filesystem.md) F1–F12), volumes
(10-volumes.md §10), tenants and projects (20-tenants.md §24), NFS
([22-nfs.md](22-nfs.md) §26) and federation (21-federation.md §25).

## 32. Datasets and hsfs

### 32.1 Why

- Volumes, filesystems and buckets each have their own commands, quotas,
  snapshots and grants, or will. An operator learns three surfaces; a
  tenant's plan is set in three places.
- ZFS shows the model that works: datasets in a tree, properties
  inherited down it, snapshots and clones that cost nothing to take,
  `send` and `receive`, delegation. We take the model, not the code or
  the name.
- ZFS is one host. Its range locks, transaction groups and ARC live in
  one kernel. hsfs is the same model where every client talks to many
  storage nodes, so its concurrency rules (§32.5) and its trust rules
  (§32.6) are its own.

### 32.2 The dataset (D360)

- A dataset is a **volume**, a **filesystem** or a **bucket**. Its name
  is `tenant/project/name`, and a filesystem may have child datasets
  below it (`tenant/project/home/alice`).
- Tenants and projects (D299–D304) are the top two levels. They hold
  properties and no data.
- A child filesystem is a directory of its parent with its own
  properties, snapshots and usage. Crossing into it is like crossing a
  mount: a rename or hard link across the boundary is refused (`EXDEV`).
  As built (D537–D540): a filesystem of its own (its table, lineage and
  inode numbers), named below a filesystem of its project, which must be
  there; its layout its parent's unless given, its properties inherited
  through its ancestors; mounted by `hsfs mount` of its parent over its
  directory there, a FUSE mount of its own, so the kernel refuses
  `EXDEV`; listed, snapshotted (`-r`, together) and destroyed (`-r`,
  children first) with it, and a parent with children not destroyed,
  nor while a child is being made (a mark in the name index, I622);
  their properties shown (`get -r`) and their snapshots of a name
  deleted (`snapshot-destroy -r`, the deepest first) with it (#713).
  Made only in a project (D553). A VM sees them as submounts of its
  one virtio-fs device (D551, I626): `hyperstor-vhost` mounts them with
  the filesystem, each over its directory there, and the guest's kernel
  mounts each where its device marks it.
- Existing commands stay: `hsctl volume …` is the dataset
  commands with `type=volume`.
- A name is unique in its project (D387): a new volume, clone or bucket
  may not take one another dataset there has; a copy named by none is
  `NAME-copy`. Two that shared a name before are addressed as
  `name@<volume id>` and `name@bucket`. The name is claimed in an index
  before the dataset is made, so two makers never both take it (D424).

Why: one place for quotas, grants, snapshots and replication, and
glidex maps a project to one subtree.

### 32.3 Properties

Set on any level, inherited by everything below unless set there.
`hsfs get` says where each value comes from.

| Property | Applies to | Meaning |
|---|---|---|
| `quota`, `refquota` | all | Limit with, or without, snapshots and children |
| `reservation` | all | Space kept for the subtree |
| `pool`, `chunk`, `stripe` | all | Layout of new data (F4, D130); fixed per file or volume at creation |
| `index_pool` | filesystem | Where a new filesystem's metadata goes, never `.meta` (D481); its data pool when unset |
| `compression`, `encryption` | all | As the pool allows; a key per branch (D162) |
| `readonly` | all | Refuses writes at the metadata server and in capabilities (§32.6) |
| `reads` | all | `primary` or `any` (D140) |
| `weight`, `class` | all | Fair share and priority class (D46, D62) |
| `snapdir` | filesystem | Whether `.snapshot/` is visible |
| `idmap` | filesystem | `required`: a mount must say whose its ids are (§32.13, D590) |
| `nfs` | filesystem | The export's options (D141 becomes this property) |
| `s3` | bucket | The bucket's gateway options |
| `sync` | all | Replication policy for `hyperstor-sync` (D64) |

Why inherited: a tenant's plan is one `set` at the tenant; a project
overrides what it needs. Layout stays fixed per file because moving
data on a property change would be a hidden rebalance.

### 32.4 The client, in three layers

One core in Rust (`hyperstor-client`, F8), three ways in:

1. **Objects.** A dataset handle gives objects by id: ranged reads and
   writes, attributes, and atomic operation lists (I68). Requests go
   straight to PG primaries, many at once. Public but small (D364): no
   transactions across objects; those are `hyperstor-kv`'s.
2. **POSIX.** The filesystem core of F1–F12, as a mount (FUSE over
   io_uring, virtio-fs) and as a library an application links without a
   mount.
3. **Administration.** The `hsfs` command (D361), the cluster API and
   the UI:

```text
hsfs create [-o prop=value] [-V size | -b] tenant/project/name
hsfs set prop=value … name      hsfs get [-r] prop|all name
hsfs list [-r] [-t volume|filesystem|bucket|snapshot] [name]
hsfs snapshot [-r] name@snap    hsfs rollback name@snap
hsfs clone name@snap newname    hsfs flatten name
hsfs destroy [-r] name[@snap]   hsfs rename old new
hsfs send [-i @from] name@snap  hsfs receive name
hsfs allow|unallow who perm… name
hsfs mount name /path           hsfs unmount /path
```

**The name (D361).** The filesystem, its mount type
(`mount -t fuse.hsfs`) and the command are `hsfs`. `hsfs` is a small
binary over the same cluster API as `hsctl dataset`, which stays
for scripts that already use `hsctl`. Never `zfs`: OpenZFS
installs that command on the same hosts, and its semantics differ where
it matters (one host against many).

**How a client reaches it (D369).**

| Client | Path |
|---|---|
| glidex VMs | virtio-fs from `hyperstor-vhost`; no daemon in the guest |
| Bare metal, Kubernetes | FUSE over io_uring: every program, no kernel module |
| Data-heavy jobs on those hosts | The same mount, plus `libhsfs-preload.so`: I/O on the mount's paths goes to the client core in process, with no kernel crossing |
| Applications that link the library | The POSIX or object layer in process (D364) |
| GPU-direct | `libhyperstor-gpu` (F9) |
| Hosts that can't run our daemon | pNFS (the `nfs` property) |

**virtio-fs for VMs (H2e, D487–D489).** `hyperstor-vhost` mounts a
filesystem for each VM that `fs_attach` names, a mount of its own with
its own socket, session and capability, read-only if asked; two VMs
that share a filesystem are two mounts (D487). The guest's FUSE
requests come on virtio-fs's rings and are served as the FUSE mount
serves its own (H2d), with the guest's uids and gids as they are
(D489). A restart of the service keeps the mounts: its next start
mounts them again, and a file handle carries its open's mode, so the
guest's open files are opened again from it (D488). No DAX window and
no notification queue: Cloud Hypervisor offers neither, and Linux's
driver has no notification queue.

The filesystem's children come with it on the same device (D551, I626),
each a mount of its own with its own session. A child is served over
its directory in its nearest ancestor, made there if missing, as
`hsfs mount` mounts it on a host (D538): a lookup of that directory
answers the child's root marked a submount (`FUSE_ATTR_SUBMOUNT`), and
the guest's kernel mounts it there, a superblock of its own, so renames
and links across fail (`EXDEV`). Each mount on the device is a slot,
its node ids carrying the slot in their top 16 bits; the filesystem's
are slot 0, its node ids its inode numbers as before. A restart serves
the same children in the same slots, as the guest holds their node ids;
a child made after the attach is seen once the VM's device is attached
again. Needs virtio-fs submounts in the guest's kernel (G80).

The preloaded library is a fast path, never the only one: what it
doesn't catch falls through to the mount, and both go through the same
client core's rules (§32.5), so a process with it and one without see
the same file. No kernel module (00-filesystem.md §1).

**Parallel and striped I/O.** A file's chunks are spread by stripe
groups over `W` PGs (D130), and PGs over nodes by placement
(07-placement.md §5). The client core splits a read or write by chunk
and sends the parts to their primaries together, on a connection per
reactor (D39). One large file is read from, and written to, as many
nodes as its stripe width reaches; many files reach every node. There
is no server between the client and the primaries (F5). G62 measures
how throughput grows with stripe width and client count.

**Metadata (H2a, D471, D472).** A filesystem's inodes and entries are
one transactional table of `hyperstor-kv` (D426), `fs/<id>` in store 3,
named by a random 128-bit id that the name index holds for its name;
the table's record holds its name, tenant, project, lineage and default
layout. The map service makes it, through the cluster API (`hsfs
create`, D474), and deletes it while it holds nothing. Rows: `i` and the inode (column `a` its
attributes, `x…` its extended attributes); `d`, the parent, a 32-bit
hash of the name and the name (column `e`: the child and its kind,
F2); `n`, the inode counter, read for a block of 1,024 at a time (F3);
`o` and an inode, a file without links kept until reclaimed (F11).
Each operation is one transaction, retried from its start while it
conflicts; one whose commit outcome is lost is settled before it answers
(D473). Clients' sessions are rows of the same table (`s`, F7): a
client id for the blocklist, the authenticated host, read-only or not, and
an expiry its client renews. Once past it, any server ends the session,
blocklists its client (D24) and drops its opens. A session's opens of a
file are rows kept by inode (`p`) and by session (`q`); one counts only
while its session is live, and a file without links is kept while one
does (F11). An open locks the inode a reclaim rewrites, so the two can't
both commit. Close, `fsync` and the time limit commit what a client wrote
(F5): the size grows to its highest write, never shrinks, and only under
the data version it wrote under, so writes made before a truncate don't
grow the file again. Servers run with certificates of their own role,
`fsmeta` (D476).

**File data (D482, I550).** A file's chunks are objects of the engine's
`fs` namespace, named by the filesystem's lineage, the inode, the chunk,
the file's stripe width and its chunk size's log2 (then the branch, for
branches but the first). Storage nodes place each from its name alone:
each 64 GiB segment's chunks go round-robin over `W` consecutive PGs
from a base hashed from the lineage, inode and segment (D130), and
splits move them as they move every key. Clients read and write them
directly (F5) in whole 4 KiB blocks, reading and merging a partial block
first, so a block is never torn (§32.5); a chunk never written reads as
zeros. A mount's capability for its lineage covers its files' chunks.

**Truncates and data versions (D483, I570).** A write carries the
file's data version, as the writer's open or getattr gave it. Each PG
that holds a stripe slot of a segment keeps a fence for it, an object
named after the slot's first chunk: the newest version a truncate
fenced and whether its cut is done. A primary refuses a write under
an older version (`Truncated`; the writer opens again) and holds one
under the fence's own version until the cut is done. A truncate
commits the new size and data version with a pending cut, then the
metadata server sends a fence to every slot of every segment from the
cut to the inode's high-water mark, which a writer raises (`Mark`)
before it first writes past it; once all answer, the cut is cleared
and the truncate answered. A primary takes a fence's version before
anything else, so every write that passed the older one is in the
engine, then deletes the chunks wholly past the cut and cuts the one
holding it, zeroing the rest of its last block. One cut at a time per
file: a truncate, an open, a getattr or a mark behind a pending cut
finishes it first, and a sweep finishes those whose fences failed. A
write never lands in a cut range, and a later extend reads zeros.

**Punched holes (D483, D507, I588).** `fallocate`'s `PUNCH_HOLE`
deallocates a range the same way: the metadata server commits a new
data version with a pending cut that ends where the hole does (at most
the size, which stays), and the fences carry that end (protocol 18).
A primary deletes the chunks wholly in the hole, drops the whole blocks
of those at its edges and zeroes the partial ones. A punch is refused
(`EOPNOTSUPP`) while a primary it would reach is older, checked before
anything is committed. `ZERO_RANGE` is a punch that may grow the file;
plain fallocate only grows the size, keeping no space, since hsfs is
thin: a later write may still fail `ENOSPC`. Collapsing, inserting and
unsharing ranges are refused.

**Files through a mount (I569).** A mount opens a file as a row of its
session and reads and writes its data straight to storage nodes
(`hyperstor_fsmeta::file::OpenFile`). A read stops at the size the open
knows: the last committed, or the end of its own writes since. A write
past the high-water mark raises it first; one refused `Truncated` learns
the new data version with a getattr and goes again, so it lands as a
write after the truncate. `fsync` and close commit what was written as
a size that only grows under the same data version (F5). A file without
links goes at its last close, or at the sweep: its data cut from byte 0
under a new data version, fenced to the mark, then its inode removed
(F11).

**FUSE requests (H2d, I571).** `hyperstor-fuse` serves the kernel's
FUSE requests (protocol 7.45) from a mount: each opcode becomes the
metadata server's operation, or a read or write of an open file. Node
ids are hsfs's inode numbers, the root 1 in both, so there is no table
and `forget` keeps nothing. Each request carries its caller to the
server, which checks the mode bits (D485). The opens of one inode on a
mount share its size: the committed one, or the furthest of their writes
not yet committed, so a getattr between a write and its commit doesn't
shrink the kernel's file and one open reads another's writes. A truncate
commits those writes first. `flush`, at every `close(2)`, commits what
its open wrote (F6). A directory reads `.` and `..`, then its entries a
page at a time; an offset maps back to the server's cursor, and one from
before the cursors kept is reached by reading from the start again.
Attributes and names are cached for 1 s (F10).

**The mount (H2d, I572).** `mount.fuse.hsfs` (`hyperstor-fuse`, by its
installed link's name) takes a filesystem's id, mounts `/dev/fuse` as
`fuse.hsfs` with `allow_other` (D485), answers `INIT` offering FUSE over
io_uring, and refuses a kernel that doesn't offer it (D470). It then
registers each possible CPU's queue on a ring of 128-byte entries of its
own, beside the reactor's, and serves every request from the reactor's
thread; `/dev/fuse` carries only what the kernel still sends there
(`forget`, `interrupt`). It returns once the mount serves, from a
process that goes on in the background. Its defaults are
`/etc/hyperstor/hsfs.conf`'s, which the installer writes (the map
service's addresses and the host's certificates); the installer also
turns FUSE over io_uring on at once and at every boot (D484), and the
helper turns it on when it is off. `hsfs mount NAME PATH` finds the id
by name through the cluster API and runs the helper.

**Commits in time and caches kept (H2d, I573).** An open's writes are
committed at most 5 s after the first one not yet committed, while the
file stays open (F5), besides at `flush`, `fsync` and close. A commit
keeps pending any writes made while it was on its way. An open keeps
the kernel's page cache of its file (`keep_cache`, F10) when the file's
data version, size, mtime and ctime are those of this mount's last open
of it. Writes don't move the data version, only truncates do, but every
commit moves the ctime, so an unchanged ctime means no host committed
since. Otherwise the cache is dropped, and the kernel is first told its
attributes of the file are stale (`FUSE_NOTIFY_INVAL_INODE`), so an
`fstat` right after the open sees what was closed elsewhere (F6). A
`forget` ends what the mount remembers of an inode.

**Capabilities and installation (I567).** A metadata server fetches
the sealing keys from the cluster API with its `fsmeta` certificate,
as storage nodes do (D370), and seals each mount a capability for its
filesystem's lineage (§32.6, D363): read-write or read-only as the
mount, bound to the client instance and host, until the session's
expiry. A renewal seals a later one. The client shows it to storage
nodes, so a pool that requires capabilities serves the mount its
filesystem's data and nothing else; of its mounts of one filesystem,
it shows the strongest capability still valid (D480). In such a pool,
storage nodes serve the cluster's own services (certificates of role
`node`, `meta` and `fsmeta`) every object that is no dataset's chunk,
and clients nothing but their chunks (D479, I568). A filesystem's
metadata goes in its index pool, named at creation or by the
`index_pool` property, else its data pool, and never `.meta` (D481):
made to require capabilities, it keeps clients off the metadata. `hyperstor-install --fsmeta`
installs the server: on a map service host with a certificate signed
there (`meta-N`), elsewhere from an `fsmeta` join token
(`--role fsmeta`, or `--fsmeta` on a joined storage host).

**Metadata servers (I566).** `hyperstor-fsmeta` serves `FsCall`s on the
data path's framing (protocol 16, D468; port 8847 by default, D477) and
heartbeats to the map service every 3 s; the map lists each by its
certificate's id and address (format 29) until it is silent for 15 s,
and only once every storage node reads that format. A client mounts by
filesystem id through any listed server: the host's realms must take
the filesystem's tenant (F12), and the session is bound to the client
instance and host that began it. Later calls go to the server that
last answered, else to another, and the session, a row of the table,
serves on any. Each server sweeps every filesystem: a session past its
expiry by 2 s is ended, its client blocklisted, its opens dropped and
the files only it held reclaimed. An unmount blocklists nothing. Every change to a directory's entries rewrites the
directory's inode (times, and link count for subdirectories), so `rmdir`
and a create in that directory share a key and can't both commit under
snapshot isolation. A directory's inode keeps its parent; a rename that
moves a directory walks its target's parents to the root, refusing a
cycle, and locks each one it read (D425), so two renames can't each
move a directory into the other. The library checks POSIX permissions
itself (owner, group, other; sticky and setgid directories; who may
`chown`, `chmod` and set times), since clients other than the kernel
reach it. `readdir` goes in hash order, with an opaque cursor.

### 32.5 Concurrent reads and writes (D365)

| Case | Rule | Why |
|---|---|---|
| Writes to different blocks of a file, any clients | No coordination; each is atomic at its primary (D22) | What parallel writers of checkpoints and shards need |
| File size | Committed as a maximum (as D132) ; only truncate shrinks it | Appenders at known offsets commit in any order |
| Overlapping writes | Last writer wins per 4 KiB block; a write is never torn inside a block | No distributed lock on the data path |
| `O_APPEND` | The metadata server assigns the offset, then the client writes there | The only way two appenders can't collide |
| Truncate, deallocate, clone of a range | Bumps the file's data version; primaries refuse writes carrying an older one, and the client re-reads the inode | The same race D132 closes with layout recalls |
| Visibility | Close-to-open; `O_DIRECT` immediate (F6) | Unchanged |
| Exclusion | Advisory locks (F7) | For applications that need it |

No byte-range leases. Strict coherence of cached data between clients
stays out of scope (00-filesystem.md §1).

**Advisory locks (F7, D498–D501).** Mounts ask their kernels for lock
requests (`FUSE_POSIX_LOCKS`, `FUSE_FLOCK_LOCKS`), so locks hold across
hosts and VMs, not only within one kernel.

- A file's locks are one value in its row (`l`), each with its owner:
  a session and the owner the kernel names. A session's files with
  locks are indexed (`m`).
- `fcntl` byte ranges and `flock` locks don't see each other, as on
  Linux. An owner's `fcntl` locks merge and split.
- Each lock, unlock and test is a transaction at the metadata server
  (D501); a conflict answers `EAGAIN`.
- A blocked lock is retried by the client, from 5 ms up to 500 ms, and
  woken at once by an unlock on the same mount (D498). The kernel's
  `INTERRUPT` ends the wait with `EINTR`. No deadlock detection (D500).
- A process's close of a file lets go of its `fcntl` locks of it, and
  an open's release of its `flock` lock: the mount calls only for owners
  it may hold locks for.
- A session's end lets go of its locks: an unmount, or the sweep of an
  expired session after its client is blocklisted (D24).
- `hyperstor-vhost` resumes each mount's session after a restart, so a
  guest's locks carry on (D499).
- In a VM, a process waiting for a lock can't be interrupted or killed
  until the lock is free (D502, G79): Linux's virtio-fs driver doesn't
  send `INTERRUPT`.
- A test (`F_GETLK`) names the holder's process only to its own mount:
  another host's process is none here.

### 32.6 Trust: sealed dataset capabilities (D363)

**The gap.** Tenancy isolates by capability at attach time: a volume
lease names the tenant (20-tenants.md §24.3). A mounted filesystem has
no lease per object. A tenant with root on a bare-metal host holds a
valid host certificate and could ask a primary for another dataset's
chunks.

**The rule.**

- At mount, the metadata server checks F12 and the dataset's grants and
  issues a **capability**: tenant, lineage, branch, access (`ro` or
  `rw`), the client's session and authenticated host, and an expiry,
  under a MAC with the cluster's sealing key (the key, key ids and
  rotation of D133).
- Storage nodes hold the sealing keys: each fetches them from the
  cluster API on a thread of its own, at start and every 30 s (D370).
- A pool requires capabilities only when flagged, off by default (D371).
- The client presents its capabilities when it opens a connection to a
  reactor. The reactor checks the MAC and the connection's host once and
  keeps `(tenant, lineage, branch, access)` with the connection. Each
  request is then a table lookup on the chunk's lineage. A request for a
  lineage the connection holds no capability for is refused.
- The tenant id feeds the reactor's fair-share queues (D62), as a
  lease's does.
- Capabilities are renewed with the session (F7). A session that
  expires is blocklisted (D24), which revokes them everywhere.
- `readonly`, a snapshot mount and a `ro` grant give a `ro` capability:
  the primary refuses writes, not only the client.
- virtio-fs needs none in the guest: `hyperstor-vhost` holds the
  capability and the guest never reaches the storage network.

What it does not do: enforce one user against another inside a mount.
POSIX permissions are checked by the client core and the metadata
server, as an NFS server trusts a host's uids (D135). The capability is
the tenant's wall.

Why: no lookup per I/O, as §24.3 asks; one sealing mechanism for pNFS
and native clients; and the bare-metal FUSE mount becomes as safe as
the pNFS export.

### 32.7 Snapshots, clones, send and receive (D362, D366)

- **A filesystem dataset has a lineage and branches**, as a volume has
  (D21). File chunks are keyed `(lineage, inode, chunk)` with versions
  by branch and epoch; a stripe group's base is
  `hash(lineage, inode, segment)`. This amends F4 and D130, which hashed
  the filesystem's id.
- **Snapshot:** one `hyperstor-kv` timestamp for the metadata and one
  epoch for the chunks, taken in one transaction. Constant time. `-r`
  takes the same timestamp for every child (D539): each noted pending
  with the group in one transaction, every write floor set, then all
  ended in one transaction; a writer refused by a floor ends the whole
  group, so the snapshots are crash-consistent across the children.
- **Crash-consistent (D508).** File chunks carry the head epoch as
  their version, as a volume's do. A snapshot is noted as pending,
  its new epoch published as the lineage's write floor in the map and
  held by every storage node, then committed with the new head epoch
  in one transaction. Writes under the old epoch are refused from the
  floor on, and their clients ask for the head epoch and write again:
  a write acknowledged under the old epoch is in the snapshot, and none
  after. Cuts (truncate, punch, reclaim) drop only versions at the head
  epoch; older versions in a cut range are hidden by masks in the
  inode.
- **Deleting a snapshot (D519–D522)** returns at once: it is gone from
  lists and new mounts, and its mounts answer `ESTALE` from their next
  renewal. Once a session's time has passed, a metadata server's sweep
  frees the chunk versions only it kept: per chunk, those since the next
  older snapshot are dropped when no newer snapshot nor the file shows
  them, else merged into newer versions where no mask tells them apart
  (D104). Then its row and hold go. Once the newest is deleted, cuts
  remove versions from one past the newest kept (the cut floor), so a
  truncate frees what no snapshot keeps.
- **Read by mounting `name@snap` (D510)**, read-only: metadata at the
  snapshot's timestamp, chunks through the layers up to its epoch.
  `.snapshot/` (the `snapdir` property) comes later in H3.
- **Clone (D509, D528–D531):** a new branch of the same lineage, in
  any project of the origin's tenant. `CloneFilesystem`, `hsctl dataset
  clone` and `hsfs clone FS@SNAP TENANT/PROJECT/NAME` start an
  operation that copies the origin's inodes, entries, orphans, pending
  cuts and inode counter as of the snapshot's timestamp into the clone's
  own table; it mounts once the copy is done. Its epochs start one past
  the snapshot's, and its reads go through its own branch, then each
  parent's up to the epoch it was cloned at, so masks and cuts work as
  in any filesystem. A clone's unwritten chunks are its parent's
  versions in the same PG on the same devices, so reading through never
  crosses the network. Chunk names carry the branch (D482), so inode
  numbers that repeat across branches never collide. Its mounts hold
  read-only capabilities for its parents' branches (D530). A snapshot a
  clone reads through isn't deleted, nor a filesystem with clones
  destroyed; clones of clones chain, at most 16 deep.
- **Rollback** to the newest snapshot in place, live (D511,
  D523–D526). `RollbackFilesystem`, `hsctl dataset rollback` and
  `hsfs rollback FS@SNAP` mark it in the filesystem's table and answer
  once it ends; a snapshot with newer ones is refused, naming them. A
  metadata server takes it: it publishes the next epoch as the write
  floor, moves the head there and notes the epochs since the snapshot
  as skipped, then rewrites every inode, its entries and extended
  attributes, as they were at the snapshot's timestamp, tagged with the
  new head. Mounts pause (`EBUSY`, retried) on any inode until it ends.
  Every restored file's data version is the new head shifted up 32
  bits, past every version before it, so its open files drop what they
  cached and wrote; reads skip the skipped epochs, and storage nodes
  refuse a mount's reads under the floor until it learns of them
  (protocol 22). An open file whose inode is gone answers `ESTALE`.
  After, the server drops the chunk versions of the skipped epochs, and
  forgets them. **Flatten** (D532–D535, in place of a promote that
  swaps a clone with its origin): `FlattenFilesystem`, `hsctl dataset
  flatten` and `hsfs flatten FS` mark it, and a metadata server copies
  what the clone still reads through its chain into its own branch,
  live, under the epoch it was cloned at, with the origin's snapshot's
  masks; drops the chain from its record, which mounts learn at their
  next renewal; frees the copies no reader shows, as a deleted
  snapshot's window; and, a time-to-live later, has its origin forget
  it. It then stands alone, and its origin's snapshot and the origin
  can go. A clone with clones of its own isn't flattened.
- **Send and receive** are the interface to `hyperstor-sync` (D64):
  `send -i` is the versions between two snapshot epochs. Within a
  federation a `sync` policy does it continuously; `hsfs send` to a
  stream is for moving a dataset by hand.

Why lineage in the key now: it is on-disk naming. Deciding it after
files exist would mean rewriting every chunk.

### 32.8 Across clusters (D367)

**One file is never striped across clusters.** A PG never spans a
wide-area link (D63, 21-federation.md §25.1), and a file's chunks live
in the pools of the cluster that is home to its inode's range (D65).

| Where the nodes are | Parallel, striped reads | Parallel, striped writes |
|---|---|---|
| One cluster, one site | Yes | Yes |
| One cluster, several sites within 1 ms (D63) | Yes; `reads=any` prefers the reader's site | Yes; each write waits for the copies its pool places at other sites |
| Another cluster, data replicated here (D64) or in a sourced cache pool (D67) | Yes, from the local copy, which is a snapshot | No: the copy is immutable |
| Another cluster, data only at its home | Yes, striped over the home's nodes across the link | Yes, to the home's nodes across the link; metadata forwards to the home (D65) |
| Home unreachable | Local copies only | Creates and data commits queue (D66) |

Why not stripe one file over two clusters: every write would wait for
the slower link, the file would be unreadable when either cluster is
away, and placement, epochs and fencing are per cluster. What users
want from it, speed and local reads, comes from wide stripes at the
home and snapshot replicas elsewhere. A namespace can still span
clusters: sibling datasets homed at different clusters under one tree
(D65), each striped inside its own.

### 32.9 Against pNFS

Both are doors to the same datasets; pNFS is the `nfs` property.

| Concern | hsfs client | pNFS |
|---|---|---|
| Tenant VMs under glidex | Better: virtio-fs, no storage network in the guest | Guest needs routes to MDS and data servers |
| Tenant-root bare metal | Equal once D363 is built | Sealed stateids per open (D133) |
| Metadata scaling | Stateless servers, any takes any operation (F1) | One MDS instance per export (D134, G38) |
| Snapshots, clones, quotas | First class | A directory, or invisible |
| Unmodified clients | Needs our daemon | Stock Linux |
| GPU-direct | Native handle (F9) | None |

### 32.10 Order of work (D368)

Part of HS14, in stages. N0 (22-nfs.md §26.10) needs H0–H2.

| Stage | What | Needs |
|---|---|---|
| H0 | Sealing key in the map service; capabilities at reactors; `ro` enforced | D133's key |
| H1 | Dataset names and inherited properties over volumes and buckets; `hsfs` for them | HS15's tenant ids |
| H2 | The POSIX core: `hyperstor-fsmeta`, FUSE and virtio-fs mounts, lineage-keyed chunks, §32.5 | HS11b |
| H2a | The metadata core as a library (D467, D471) | HS11b |
| H2b | `hyperstor-fsmeta` servers over `hyperstor-rpc` (D468, D469): sessions, open files (F11), size and data versions at close (F5), capabilities issued | H2a, H0 |
| H2c | File data: chunks keyed `(lineage, inode, chunk)` in stripe groups, the client's striped I/O, data versions at primaries (§32.5, G65) | H2b |
| H2d | The FUSE mount over io_uring (D470), `mount.fuse.hsfs` (G64) | H2c |
| H2e | virtio-fs in `hyperstor-vhost` | H2d |
| H3 | Snapshots, clones, rollback, flatten; child datasets | H2 |
| H4 | `send`, `receive` and `sync` policies for filesystems | H3, HS16 |

### 32.11 Host checks

- **G62. Striped throughput** (§32.4). On the pilot, one client reading
  and writing one large file at stripe widths 1, 4 and 16, then 1 to 8
  clients on one file at different offsets: throughput against width
  and clients, and where it stops growing (client CPU, network or
  devices).
- **G63. Capability checks cost nothing per I/O** (D363). 4 KiB reads at
  queue depth 1 and 32 with and without the per-connection lineage
  table; the difference should be within noise.
- **G64. FUSE mount type and helper** (D361). That `mount -t fuse.hsfs`
  and an `/etc/fstab` line work through a `mount.fuse.hsfs` helper on
  the distributions we ship, and that no package claims `hsfs` (Solaris
  used the name for its ISO 9660 driver; check Linux distributions).
  The name half holds for Debian 13 and Fedora (I459, 2026-11-27) and
  Ubuntu 24.04, 26.04 and 27.04 (I466, 2026-11-28). On Ubuntu 24.04,
  `mount -t fuse.hsfs` and fstab lines reach `mount.fuse.hsfs` as
  `SOURCE TARGET -o OPTIONS`, `_netdev` and `nofail` included; a name
  starting with `-` needs `--source` or fstab (I466). The helper mounts
  and serves on Ubuntu 26.04's 7.0 kernel, run directly and through
  `hsfs mount` (I572). **Checked in VMs of each distribution's cloud
  image with Hyperstor installed (2026-12-13, I574):** on Ubuntu 26.04
  (7.0, util-linux 2.41.3) and Fedora 45 (7.2, util-linux 2.42.4),
  `mount -t fuse.hsfs`, an fstab line mounted by its mount point, with
  `mount -a` and through systemd's unit (`_netdev` makes it wanted by
  `remote-fs.target`), and the line at boot, once the helper waits for
  the cluster's services starting beside it (D486). On Debian 13
  (6.12, util-linux 2.41.5) `mount` runs the helper, which refuses: the
  kernel has no FUSE over io_uring. With trixie-backports' cloud kernel
  (7.3.4, `CONFIG_FUSE_IO_URING=y`, 2026-12-14), Debian 13 passes all
  of the above. The test is `vm_mount`, with `HS_VM=1`.
- **G66. What interception catches** (D369). With `libhsfs-preload.so`:
  Python (CPython's `open`, NumPy, PyTorch's `DataLoader` workers after
  `fork`), `dd`, `cp`, `tar`, a Go binary and a statically linked one.
  Which go in process and which fall through to FUSE, and that a file
  written one way reads the same the other. Then the gain: a data
  loader's throughput with and without it (with FG2's numbers).
- **G65. Stale data versions** (§32.5). A writer racing a truncate from
  another client: no write lands in a truncated range, under a
  randomized test against a model. Checked in-process (I570,
  `cluster::hsfs_truncates_fence_writes_made_before_them`), and through
  mounts (I569); on the pilot once a mount serves FUSE (H2d).
- **G77. Creates in one directory** (D471). On the pilot, 1, 4, 16 and
  64 clients creating files in one directory, then each in its own:
  creates a second, conflicts retried per create, and latency at the
  99th percentile. If one directory stops growing early, consider the
  assertion D471 didn't take (a key or range read unchanged, without
  writing it).
- **G78. hsfs in VMs over virtio-fs** (H2e, D487–D490). That guests
  mount `hyperstor-vhost`'s filesystems with `mount -t virtiofs` and an
  fstab line; a file written in one VM reads the same, with its size
  right after the open, in another (close-to-open without a
  notification queue); a read-only mount refuses writes; a file held
  open keeps taking writes across a restart of the service; and what a
  guest user gets through a supplementary group. **Checked on Ubuntu
  26.04 (7.0) under Cloud Hypervisor v55 (2026-12-14, I579):** all of
  the above; the supplementary group was refused by the metadata
  server until D490. The test is `vm_virtiofs`, with `HS_VM=1`.
- **G79. Advisory locks in guests and on FUSE mounts** (F7, D498,
  D502). That `flock` and `fcntl` locks taken in one VM, or through one
  of a host's FUSE mounts, hold off another's; that a process blocked
  in `F_SETLKW` is woken when the holder closes the file; and what a
  signal does to it. **Checked (2026-12-15, I585):** in two Ubuntu
  26.04 guests under Cloud Hypervisor v55, locks hold across VMs and a
  waiter got the lock 1.2 s after it tried, the holder closing 1 s in;
  but a waiter killed after 3 s stayed until the holder let go at
  20 s: Linux's virtio-fs driver doesn't send `INTERRUPT` (D502).
  Through two FUSE mounts on Ubuntu 26.04, Fedora 45 and Debian 13
  (backports kernel), locks hold across sessions, `SIGINT` and
  `SIGKILL` end a waiter at once, and the holder's exit hands the lock
  on within 0.2 to 1 s. The tests are `vm_virtiofs` and `vm_mount`,
  with `HS_VM=1`.
- **G80. A filesystem's children as virtio-fs submounts** (D551, I626).
  That a guest's kernel offers `FUSE_SUBMOUNTS` on virtio-fs, mounts a
  directory whose attributes are marked `FUSE_ATTR_SUBMOUNT` as a
  superblock of its own when it is reached (its own `st_dev`, a line in
  `/proc/mounts`), refuses renames across it (`EXDEV`), and refuses
  removing the directory it covers. **Checked on Ubuntu 26.04 (7.0)
  and Fedora 45 (7.2) under Cloud Hypervisor (2026-12-22, I626):** all
  of the above. Found: while a tag's children are mounted, mounting the
  same tag again in the guest showed a child's root, not the
  filesystem's; the docs say to mount each tag once. The test is
  `vm_virtiofs`, with `HS_VM=1`.

### 32.12 Usage and quotas (D552, D556–D561, D565, D569)

Built: bytes and files counted and shown (I632, I639), `quota` and
`refquota` enforced and `df` showing the nearest limit (I640; D560,
D561 and D569's form open for review).
What a filesystem uses, and the limits on
it, with the same meanings as ZFS's and the same counting as volumes'
(20-tenants.md §24.4).

**What is counted.**

| Count | Of | From |
|---|---|---|
| `referenced` | Bytes the filesystem's head reads from branches it owns | The walk (D556) |
| `snapshots` | Bytes its branches hold that its head doesn't read: kept by its snapshots, or by its clones through them | The walk (D556) |
| `used` | `referenced` + `snapshots` + each child's `used` | Summed when read (D560) |
| `files` | Its head's inodes, directories included, as `df -i` counts them | kv's per-range counts (D557) |

- **Bytes come from the walk (D556).** Every 30 s each PG's primary
  already walks its copy of the PG for volumes (D335, D338). It walks
  file chunks too (`Namespace::Fs`, named by lineage, inode, chunk and
  branch, D362), laying each chunk's versions over each other.
  - A block is `referenced` if the head reads that version. The head
    reads every epoch, newest first, up to the head epoch.
  - The head doesn't read what a cut hides, nor epochs a rollback
    skipped (D523). A cut is a truncate, a punched hole, or an unlinked
    file a snapshot still keeps. Each fence records the cuts it made
    (range and epoch, at most 64, the newest kept), and the walk reads
    the fence of each head's own branch beside the chunk (D565). A cut
    made under an epoch the head skips was undone by its rollback, and
    is passed over.
  - Every other version's blocks count as `snapshots`.
  - The map service sends primaries the skipped epochs and the chains
    of filesystems with clones or rollbacks, as it sends heads for
    volumes (D338). Any other lineage is one filesystem on branch 0,
    reading all its epochs.
  - Counts are logical bytes of one copy, at most 30 s old (D339);
    deduplicated blocks count as if not shared (D497).
- **Files come from kv (D557, I639).** A transaction that makes or
  frees an inode also puts a delta of ±1 under a random key, as a
  bucket's writes count its objects (D257). The delta goes in the
  operation that commits: in the range of the transaction's primary
  (25-kv-ranges.md §28.9), which no reader commits for it, so it lands
  once. A rollback counts each inode it brings back or removes, and a
  clone's copy each inode it copies. The range's primary folds the
  deltas; splits and merges carry them. `files` is the sum over the
  filesystem's table's ranges, which the leader reads with its catalog.
  A filesystem made before files were counted has no `U` row, and its
  files are unknown. No row is written by every
  create, so creates in one directory don't take turns on a counter
  (D471). No limit on files yet; a `filequota` can come later on these
  counts.
- **Attributed when read (D560).** The map service's leader resolves
  each lineage and branch to its filesystem, as it does a volume's from
  the catalog it reads every 30 s (D335).
  - A clone counts only what its own branch holds. Blocks it reads
    through its origin's snapshot count to the origin (D336).
  - A filesystem being destroyed counts until its data is freed (D337).
  - `used` sums the children by their names when read (D537), so a
    child made, destroyed or moved changes its ancestors' `used` at
    once.
  - Usage belongs to the filesystem and so to its owning tenant and
    project (HS15's sums per pool and project include it), whoever
    mounts it, so sharing a filesystem with other tenants (#717)
    moves no usage.
  - Per-uid and per-gid counts can be added beside these later (D559).
    They would be deltas keyed by uid and gid on the same transactions,
    plus the walk's bytes split by inode owner, which needs the
    inodes' owners and is not designed yet.

**Limits.**

| Property | Limits | Counting |
|---|---|---|
| `refquota` | The filesystem's `referenced` | Its head alone |
| `quota` | The filesystem's `used` | With snapshots and every child |

- **Enforced at the metadata servers, from the latest counts (D558).**
  - Every 30 s the leader compares each filesystem's counts with the
    `refquota` set on it. It also compares each filesystem's `used`
    with the `quota` set on that filesystem or inherited from an
    ancestor.
  - Filesystems over a limit go in the map as a set of their ids (format
    33), like a pool past `full` (D27). Every metadata server learns the
    set with the map. The set goes in only once every storage node that
    is up reads format 33 (version 29); the leader keeps it while its
    space view is incomplete after taking over (I640).
  - For a filesystem in the set, the metadata server refuses `EDQUOT` to
    anything that would make bytes or inodes: making an inode (create,
    `mkdir`, `mknod`, `symlink`), raising a file's high-water mark (the
    `Mark` a write past it asks first, §32.4), and growing a file by
    `setattr` or `fallocate`.
  - Overwrites within a file's size, reads, deletes, truncates, hard
    links, renames and snapshot deletes keep working, so a tenant can
    always free space.
  - Writes already past the mark when the limit is passed, and up to
    30 s of others, go through: a limit may be overshot by that much,
    as HS15's tenant quotas may.
  - A `quota` on a filesystem also refuses in its children, which its
    `used` sums.
  - Only a value set on the filesystem counts, and for `quota` one set
    on an ancestor filesystem: a child doesn't take its parent's
    `refquota`, which limits the parent's head alone. A `quota` on a
    tenant or project is HS15's, a sum over its datasets; such values
    are kept and shown, not enforced, until HS15 (I640).
  - HS15's quotas per pool and project, and per pool and tenant, apply
    to filesystems too, through the same set.
- **What `df` shows (D561).**
  - `statfs` in a mount answers the filesystem's `referenced` as used.
  - Its size is `referenced` plus what is left: the least of what its
    `refquota` leaves, what each `quota` on it or an ancestor leaves,
    and the pool's free space.
  - Without a limit, the pool's usable and free space (D159).
  - `files` is the inodes used; the inodes free are as before (2^40).
  - This replaces the nominal petabyte (§32.4). The leader works out
    each filesystem's `referenced` and room with the set, every 30 s;
    metadata servers learn them with their heartbeats' answers, only
    when they change (D569), and count the inodes from the table's
    counts, read at most every 2 s. A mount asks its metadata server
    (`Statfs`); one from before answers the nominal petabyte.

**Open, to check when building.**

- ~~That a chunk's fences sit beside its versions in the index's order.~~
  Checked when building (I632): a fence records only its data version,
  the cut's range being the inode's masks', so fences record their cuts
  too (D565). A fence is named by its slot's first chunk and sorts after
  that chunk's versions; the walk looks each head's fence up in the
  index, with no second pass.
- ~~That a delta in a transaction's write set is folded the same way as
  one in a one-row batch.~~ Checked when building (I639): a delta is a
  plain key in the range, not a transactional cell, so folds, splits and
  merges treat it as a batch's; the transaction puts it in its committing
  operation.
- The walk's cost with file chunks added: measured as D338's was
  (02-benchmarks.md, 2026-11-15).

### 32.13 Ids of VMs that users own (D590–D594; settled, partly built)

**Built:** the registry with `hsctl fs-owner` (D591) and mapped sessions
in the metadata servers (D592), I660; attaching for an owner,
`idmap=required`, encrypted node ids and handles by the server's record
(D590, D594), I665, with G82's test. **Not built:** grants to hosts
(D593).

**The gap.** A guest's uids reach the metadata server as they are
(D489), and the server refuses a VM's mount nothing for permissions
(D490). That is right while a VM is its tenant's. When each user owns a
VM and several share one filesystem, each guest's root can act as every
other user. The capability (§32.6) is no help: it is the wall between
filesystems, not between users of one.

A filesystem per user needs none of this. A map is for filesystems
that several owners share.

**Which mounts are mapped (D590).**

| Mount | Ids |
|---|---|
| A VM one user owns | `map`: the attach names the owner |
| A VM or host the tenant controls | `passthrough`: as today |
| A host whose root is a user's | Not mapped: see "Bare metal" below |

- `idmap=required` on a filesystem refuses a mount that names neither.
  Why: a caller that forgets the owner must not get every user's files.
  - It is a property (§32.3), inherited by child filesystems too. The
    metadata server asks the map service's leader at each mount that
    names neither, so a change counts at once, and such a mount waits
    for a leader.
  - A metadata server from before it doesn't know it.
- `fs_attach` takes `ids`: `"passthrough"`, or an owner and the groups
  shared with it. A FUSE host says `-o idmap=passthrough`; it has no way
  to name an owner (D593).
- A service from before `ids` would ignore them and mount with ids as
  they are. So `hello` lists `fs_ids`, `ctl` checks it, and the state
  file keeps mapped mounts under a name of their own, which such a
  service doesn't read: a downgrade drops them.
- `hyperstor-vhost` names the owner to the metadata server, which can't
  check it: it sees the host's certificate. So the hosts that run VMs
  are the operator's.
- `--for USER` (D355) is not the owner: it says which local user may
  open the socket, and local uids differ between hosts.

**The registry (D591).**

- An owner has a name and a list of extents. An example with room for
  rootless containers:

| Guest ids | Stored ids |
|---|---|
| 0–65535 | 1000000–1065535 |
| 100000–165535 | 1065536–1131071 |

- The same extents serve uids and gids.
- The map service keeps the registry. A metadata server asks for an
  owner's extents at mount and keeps them with the session, so a change
  counts from the next mount.
- **Standalone:** an administrator makes owners with `hsctl` and names
  one when attaching. With glidex, glidex does both over the same API.
- **Several clusters:** a filesystem sent to another cluster (§32.7)
  keeps its stored ids, so its owners need the same starts there.
- Stored starts must stay clear of ids in use on `passthrough` mounts,
  such as a directory's. Hyperstor picks from 2147483648 (2^31) up, above
  the default ranges of common directories and of systemd's containers.
  Where those ids are in use, an administrator gives the start.

**Rootless containers.** They take ids from the guest's `/etc/subuid`,
often 100000–165535. The container's ids become guest ids in the guest's
kernel, then stored ids in the server. Without the second extent, a
`chown` to one is refused (`EINVAL`). Each further user of the guest who
runs them needs another extent, or a guest whose `/etc/subuid` fits in
the first.

**What the server does (D592).**

- **In:** the request's uid and gid, and those of a `chown`, are mapped
  through the extents. A `chown` to one in no extent is refused
  (`EINVAL`), and so is making anything as such a caller; it may still
  read what others may.
- **Out:** every attribute answered is mapped back. A stored id in no
  extent shows as 65534.
- **An inode whose uid is the owner's, and whose gid is the owner's or
  shared:** the guest's kernel has decided, as today (D490). A shared
  gid counts, or an owner could not `chmod` their own file in a shared
  directory.
- **Any other inode:** the server checks the mode bits, sticky
  directories included. The guest is "other", or in the inode's group if
  that group is shared with the mount. It may not `chmod` or `chown` it.
  - It may hard-link only a regular file it can read and write, as
    Linux's `fs.protected_hardlinks`: that is a setting the guest's root
    can turn off, and a link would keep another owner's file and its
    quota.
  - It may lock only what it can read or write, or it would hold up
    another owner's programs.
- **Shared groups:** a mount's grant lists them, each with the gid the
  guest sees. The whole VM is a member: its root can claim any group.
- **Refused:** device nodes but overlayfs's 0:0 whiteout (`EPERM`),
  `security.*` and `trusted.*` attributes (`EOPNOTSUPP`, which the
  kernel's `exec` takes as "none"). Why: another VM, mounting without
  `nosuid` and `nodev`, would honour what this guest's root planted.
  POSIX ACLs hold ids; hsfs refuses them everywhere today, and they are
  mapped when they are built.
- **The filesystem's root directory** is stored root's, so an owner
  can't create there. An administrator makes each owner a directory and
  gives it to the owner's stored start.

- **Mixed versions.** A mapped mount is an operation of its own, and its
  session a record of a new version. A metadata server from before maps
  refuses both, rather than serve ids as they are.
- **A mount whose kernel checks nothing for it** (not virtio-fs) has its
  users told apart by the server, and only the map's root is over the
  owner's inodes.

**What a guest can name (D594).** Today a node id is the inode number
under its slot (D551), and a handle from before a restart is opened
again as root, in the mode it carries (D488). A hostile guest can make
up both. In a mapped mount:

- **Node ids are encrypted**, all 64 bits (slot and inode number), under
  a key made for the mount. The device's root stays 1, as FUSE asks.
  - The key is in `hyperstor-vhost`'s state file, so ids outlive a
    restart or a crash, with no table.
  - A made-up id almost always decrypts to a slot that isn't there. In
    64 bits a lucky guess is unlikely, not impossible, so a mount that
    keeps sending such ids is detached, and the server's check of the
    inode's own mode still applies to a lucky one.
  - As built, "keeps sending" is 64 ids of no slot over the mount's life
    in one process: from then on every request fails, and the service
    detaches it within a second. With few children nearly every guess
    is one of no slot; the more slots there are, the more pass uncounted.
  - The cipher is FF1 (NIST SP 800-38G) with AES-256 over 64 binary
    digits: a permutation of all 64-bit ids. 0 and 1 stand for
    themselves, the cipher walked past them. An id costs microseconds
    (02-benchmarks.md), so each device remembers those lately met. Not
    taken: triple DES, cheaper, but its software uses tables, which a
    guest on the same host might time.
- **A handle is opened again by the server's record.** The metadata
  keeps each session's opens (F11), and a restarted service resumes the
  session (D499).
  - If the record has the file open in the handle's mode, it is opened
    without a check: its opener was checked then.
  - If not, as when the session expired, it is a fresh open by the
    request's caller, checked. An open whose file's mode changed since
    may then fail.
  - The record counts opens, those that write and, as built, those that
    read. A handle taken up again is the open the record has, not another,
    so closing it closes that one; closed without being used since the
    restart, its record goes too.
  - The record has files alone. A directory's handle is a fresh open.
  - A read through a handle opened only to write is refused here: the
    guest's kernel does so, but a hostile one doesn't.
- **What stays:** a guest keeps the ids it was given. Closing a parent
  directory later doesn't take away files it already looked up: change
  the file's own mode, or detach the mount. Files already open stay
  open, as in POSIX.
- `passthrough` mounts keep plain ids, so nothing changes under a
  running guest.

**Bare metal (D593).** A FUSE host holds the capability itself, for the
whole filesystem. Its root can read and write any chunk without asking
the metadata server, so a map there would protect names and not data. A
user with a host gets a filesystem of their own. That isn't enough
today:

- a mount checks only the host's realms (D251), so the host may mount
  every filesystem in them, and an unbound host every filesystem;
- pools require capabilities only when flagged (D371), and a capability
  stops a hostile host only with the data path's TLS in `require`
  (30-data-path-tls.md §33).

D593 closes the first with a `hosts` property for hosts marked
`untrusted`, and makes the other two conditions of their mounts. Until
it is built, such users get VMs. Volumes have the same gap, as a host
attaches any volume of its realms; it is not covered here.

**Open, to check when building.**

- **G82. A hostile guest gets nothing by making ids up** (D594). *Passes
  (I665):* `virtiofs::a_hostile_guest_gets_nothing_by_making_ids_up`, a
  FUSE client of our own on a mapped mount's rings. It sends made-up node
  ids, slots, handles and modes, and ids of another mount, also across a
  restart, a crash and an expired session, and gets only what the server
  gives it by path, or by an id it was given.
- That overlayfs works with its upper directory on a mapped mount
  (whiteouts, `userxattr`), as rootless containers may ask for.
- That a guest's page and attribute caches never show it another
  owner's data that the server would refuse.
