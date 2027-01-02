# Status

<!-- Generated from spec/tracking.toml by `scripts/tracking.py status`;
     CI fails if it is out of date. Don't edit by hand. -->

Hyperstor is built in milestones. This page lists what each one
delivers and what is available today; every item marked done is
covered by tests that run on every change or, where it is a
measurement, by a recorded run.

| Milestone | Status |
|---|---|
| HS0: Local storage engine and reactor | In progress |
| HS1: Replicated pools over TCP | In progress |
| HS2: Failure handling | Done |
| HS3: Virtual machine disks (vhost-user-blk) and the glidex driver | In progress |
| HS4: Snapshots, clones and the host read cache | In progress |
| HS5: NVMe over TCP | Planned |
| HS5b: Lower CPU cost per operation | In progress |
| HS6: RDMA over RoCEv2 and InfiniBand | In progress |
| HS6b: NVMe over RDMA | Planned |
| HS7: Erasure-coded pools | Planned |
| HS8: GPU-direct storage on bare metal | Planned |
| HS9: GPU-direct storage in virtual machines | Planned |
| HS10: Hard-disk pools with flash log devices | Planned |
| HS10b: Cache pools and priority classes | Planned |
| HS11: Key-value ranges | Done |
| HS11b: Key-value transactions | In progress |
| HS12: S3 gateway | Done |
| HS13: S3 over RDMA | Planned |
| HS14: Distributed filesystem | In progress |
| HS15: Tenancy: quotas and fair share between tenants | In progress |
| HS16: Sites and replication between clusters | Planned |
| HS17: Global namespace and federation | Planned |
| HS18: Pools and devices at run time | In progress |
| HS19: Networks | In progress |
| HS20: Data-path mutual TLS | In progress |
| HS21: Kubernetes CSI driver | In progress |
| HS22: The on-device index | In progress |
| AD0: Administration API, identities and CLI | In progress |
| AD1: Installer and cluster join | In progress |
| AD2: Management service and read-only web UI | In progress |
| AD3: Administration from the UI and CLI, with roles, trash and audit | In progress |
| AD5: People from glidex directories | Done |
| AD4: A tenant's storage in glidex's UI | In progress |

## HS0: Local storage engine and reactor

| Feature | Status |
|---|---|
| Per-core I/O reactor on io_uring: tasks, TCP, timers, cross-thread wake-ups | Done |
| General objects: sparse data with checksums, attributes, key-value tables, atomic operation lists | Done |
| Group commit, small-write deferral, checkpoints and recovery | Done |
| Feature flags in the device superblock; only a blank device is formatted | Done |
| Each device's superblock names its device and cluster: a device of another device or cluster (a drive moved, swapped paths) is refused before it is opened, and one formatted without a cluster gets it recorded | Done |
| A slow device no longer holds its reactor: commits wait for the device in the background (first stage) | Done |
| Checkpoints and deferred in-place writes go on the ring with the commit round (third stage) | Done |
| Reads wait for the device in the background, with freed extents held for them and a read timeout served by a member (second stage) | Done |
| Slow reads make a device slow, not failed: the map service fails one slow alone after 10 s, and none while most devices are slow (the storage underneath) | Done |
| A held reactor logs where the time went: on a CPU, waiting for one or off it, and its longest task poll by where the task was spawned | Done |
| A held reactor's log line also says what the time went on: CPU time in the program and in the kernel, page faults, and the engine's work on the index (#793) | Done |
| Recovery, backfill, repair and deep scrub read on the ring, with a share of reads of their own; a push whose object is written meanwhile is read again | Done |
| A flatten reads its parents on the ring, holding the chunk; writes racing it win | Done |
| The connection writer joins only small frames, up to 256 KiB a send, and sends a push uncopied | Done |
| Crash safety: randomized crash tests against a model | Done |
| A device that lies: damaged blocks, lost and misdirected writes never lose acknowledged changes silently; damage to the log, a shard superblock or a checkpoint page nothing scrubbed refuses the shard (D268) | Done |
| Checkpoint directories written twice, the copy read when the first is damaged; each device reads its checkpoint pages once per deep scrub period and rewrites a damaged one before a restart needs it | Done |
| Freed space discarded on the device (a deallocate on a drive, a punched hole in a file) in batches after each checkpoint, only where still free; on by default, hyperstord --no-discard turns it off per device; a start after a clean superblock discards only what the log freed | Done |
| The v0.0.8 shard format: chained log records, superblock mirrors in the log ring, dense block maps relative to the shard; new devices formatted with it, older ones converted when an operator asks (hsctl device upgrade), at their node's next start | Done |
| A backup device superblock in the last block, read when both copies fail; a device whose copies are blank over its shards' superblocks is damaged, never formatted over | Done |
| A format cut short anywhere (power loss, a kill) leaves a device that is formatted again, never one read as damaged; the installer doesn't restart a storage node it just started | Done |
| Device back ends: memory, files and block devices through io_uring with O_DIRECT | Done |
| NVMe passthrough back end | Planned |
| Performance gate against SPDK on a storage test host | In progress |

## HS1: Replicated pools over TCP

| Feature | Status |
|---|---|
| Placement of data across failure domains | Done |
| Wire protocol and encoding, with checksums on every block | Done |
| Cluster map and map service, configured from a cluster file | Done |
| Storage daemon: replicated writes and reads, group commit | Done |
| Client library: request splitting, map refresh and retries | Done |
| Replicated map service (Raft) | In progress |
| Map backups by the leader and on request, and restoring a lost store from one | Done |
| Changing the map service's members at run time, recovering a group that lost its majority, and a leader without one saying so | Done |
| Each map service member's Raft state in the leader's view, and the hosts it shares with storage nodes, in the web UI and the CLI; changes of leader in the audit log | Done |
| Live migration's handover: a delegate handed out by the source, standing by on the target, promoted at the switch with the old holder fenced after (hyperstor-vhost delegate, attach --delegate, promote, undelegate) | Done |
| A drive whose by-id path is gone found by its superblock's label, with udev rules matching the superblock too | Done |
| Nodes' host names: reported by each storage node, kept beside the map, shown by the API, hsctl nodes and the web UI's Nodes page | Done |
| Volume metadata: headers, directories and volume leases | Done |
| Test block devices through ublk | Done |
| hyperstor-ublk holds reads and writes through an outage of the cluster (--hold-outage, 300 s by default), then answers EIO | Done |

## HS2: Failure handling

| Feature | Status |
|---|---|
| Failure detection by heartbeats, and writes that continue with fewer copies | Done |
| Backfill: returning or replacement nodes are refilled | Done |
| A device deletes its copies of PGs it no longer serves, once they are clean elsewhere | Done |
| Objects too large for one frame are pushed in parts (backfill, peer sync, scrub repair) | Done |
| A primary fetches a member's copy of a large object in parts (repair of its own copy) | Done |
| A copy being replaced in parts is marked on the device until every part is in, and counts as damaged until then, also after a crash | Done |
| Peer and map-service calls have deadlines; one connection per peer; TCP keepalive and connect timeouts | Done |
| Map leases with fencing and pushes: a cut-off primary stops serving | Done |
| Failure reports from peers, pinged over UDP with TCP as the fallback | Done |
| Flap damping: a node that goes down is held down, longer each time; health warns | Done |
| Peering and delta recovery, by content digests instead of a PG log | Done |
| Reads: under map leases (no replica read leases), served from a member when the primary's copy fails its checksums | Done |
| Scrub | Done |
| A PG's objects listed copy by copy: hsctl pg objects, the cluster API and the web UI | Done |
| Promoting a live member of a PG whose copies are lost | Done |
| Blocklist and forced takeovers | Done |
| Down and out, and failed devices | Done |
| Slow and unreachable replicas leave a PG | Done |
| Fault-injection test rig: kill, partition, slow disk | Done |
| A flapping node leads no PG another copy can lead, until ten quiet minutes have passed (#419) | Done |

## HS3: Virtual machine disks (vhost-user-blk) and the glidex driver

| Feature | Status |
|---|---|
| hyperstor-vhost: volumes over vhost-user-blk on the reactor, staged through its control socket, as 512e disks | In progress |
| VMs boot from volumes under Cloud Hypervisor and QEMU | Done |
| Reactors per NUMA node: a disk on its guest's node's reactor, its connection and lease moved there | In progress |
| Adaptive polling: a disk attached with `poll` has its queues polled while busy and for a window after, its reactor spinning | Done |
| A reactor pass runs tasks for at most 10 ms before collecting completions, and the tasks completions woke run first in the next pass | Done |
| Zero copy from guest memory | Planned |
| A restarted service keeps its leases; hypervisors reconnect, and requests in flight run again | Done |
| Only root, the service's user and those allowed (`--allow-uid`) connect to a volume's socket; the state file is never readable by others | Done |
| Each volume's socket belongs to the user who attached it (root: `attach --for USER`); the directory stays hyperstor's, mode 0711 | Done |
| A detach is refused while a hypervisor is connected, unless forced | Done |
| Requests held when a ring stops or its connection closes are given up, and later ones wait for what they sent | Done |
| hyperstor-vhost for live migration: dirty-page logging (LOG_SHMFD, VHOST_F_LOG_ALL) and ring stops that finish their requests in flight | Done |
| A connection's requests hold at most 64 MiB in buffers; more wait, in order, and none is refused | Done |
| hyperstor-install --vhost / --role vhost: the service and its unit, for the users named | Done |
| hyperstor-install restarts hyperstor-vhost last, once the map service and the host's storage nodes answer | Done |
| Discard and write-zeroes that drop blocks rather than write them, in hyperstor-vhost and hyperstor-ublk, decided per block by each chunk's primary | Done |
| Blocks of zeros in volume writes dropped at the chunk's primary where nothing else holds them | Done |
| Dedup DD0: reference runs in the index (format 7), clients read content objects and cache references | Done |
| Dedup DD1: content objects, lookup/store/convert, the pass over cold data | In progress |
| Dedup DD2: the sweep frees unreferenced content, per pool, two sweeps after the last reference goes; candidates trimmed | Done |
| Dedup DD3: logical usage with savings apart, hsctl, web UI, metrics, undo | In progress |
| Dedup's passes: what each pool still has to read, the time left and since when, in status, hsctl pools, the Pools page and the Operations page | Done |
| `hyperstord check-copies`: a read-only check of every copy of a pool's volume data, for copies that refer to deduplicated content that is gone (#827) | Done |
| Copies refer only to content their primary's does: compared when a device returns and before a sweep counts a PG; a copy whose content is gone is damaged, and healed from a good one (#827) | Done |
| Expand signalled to the guest (the config-change event) | Planned |
| Fencing one volume of a shared client: a lease identity per attached volume, with delegates acting under it | Done |
| Client readahead | Planned |
| The glidex hyperstor driver (glidex #177): create, delete, expand, stage through hyperstor-vhost, images as golden snapshots and clones; hyperstor's side: mgmt tokens and enrolment, ExpandVolume, write-volume and read-volume | Done |
| Metering of hyperstor disks in glidex | Planned |

## HS4: Snapshots, clones and the host read cache

| Feature | Status |
|---|---|
| Engine: chunk versions read through layers, and merged without copying | Done |
| Snapshots, clones, rollback, flatten and snapshot deletion | Done |
| Copies and moves between pools: a snapshot or a detached head copied into a new volume, a detached volume moved keeping its id, as long operations of the leader; in the API and hsctl | Done |
| Consistency groups | Done |
| Paged checkpoints: only the pages changed since the last | Done |
| The host read cache, in the client library | In progress |

## HS5b: Lower CPU cost per operation

| Feature | Status |
|---|---|
| Adaptive polling: a storage reactor polls for a window after activity before it sleeps (`hyperstord --spin-us`, default 200 µs) | Done |
| The reactor counts its passes, its calls into the kernel and its spins (hit or miss, time, window), exported by `hyperstord` as metrics | Done |
| A cheaper reactor pass: one clock read per kernel call and per poll, a waker per task, the ready queue taken in one lock | Done |
| An adaptive spin window under `--spin-us` (halt-polling style), for measurements (`HS_SPIN_ADAPTIVE=1`); the default awaits the owner | In progress |
| Payloads not copied into each outgoing frame, once per replica, nor out of incoming ones: vectored sends (`SendMsg`) of owned or shared payloads, reads in place, a client's write sent from its own buffer; then zero-copy sends (`SEND_ZC`) | In progress |
| CRC32C at hardware speed (`crc32c` 0.6.9): 41 µs per MiB, from 184 | Done |
| CRC32C by the faster library for the CPU: `crc-fast` with AVX-512 VPCLMULQDQ or on Arm (about 2× on a 4 KiB block), `crc32c` elsewhere | Done |
| The engine takes the CRCs that came with write data, checked on arrival, instead of computing them again | Done |
| A read's answer carries the CRCs its blocks were checked against, plain and layered, in the buffer the device read into; a hole, a block still in memory and an object never written have theirs computed from the bytes sent | Done |
| Stage timers for large reads and writes (HS_STAGE_TIMES), off by default: a node's read, write and replicated write count the whole and every part once an operation, so the parts' means add up; the client's and the RDMA transport's stages beside them; in a node's metrics and hyperstor-bench's output | Done |
| The payload region (HS_PAYLOAD_ARENA_MB), off by default: named payload buffers only (a client's read, a received payload) are pieces of one region; pieces of one size only; a size that is no region's is refused and said; in place and copied counted by kind | Done |
| The payload region on queue pairs: each side of the RDMA transport registers it once, a calling side only where it has windows to lend through; pieces in it are read into, written from and lent where they are. Its tests need an InfiniBand port, which CI doesn't have; none yet ends a session with an answer being written from a piece | In progress |
| Writes in operation lists (S3 object data) carry the writer's CRCs to every copy's media, checked on arrival; plain writes to peers of the protocol before | Done |
| Buffers not zeroed before they are overwritten: frames' receive buffers and the engine's aligned copies of write data | Done |
| Write data received into a block-aligned buffer, shared with the frames to replicas, and written by the engine from it: no copy on the primary or its replicas | Done |
| Registered (fixed) io_uring buffers for network receives and device writes, if pinning pages per I/O shows in a profile | Planned |
| Measured against the end-to-end benchmark: CPU and latency per 4 KiB read and replicated write, before and after | Done |

## HS6: RDMA over RoCEv2 and InfiniBand

| Feature | Status |
|---|---|
| One transport layer: a `Transport` trait in the reactor, with TCP (io_uring sockets) behind it first | Done |
| A verbs module on rdma-core (devices, protection domains, completion queues polled by the reactor, RC queue pairs), in a small FFI module | Done |
| Connection setup over the authenticated TCP session: queue pair numbers, GIDs and credits exchanged, the session kept for a clean close and a dead peer | Done |
| A shared receive queue per reactor, and flow control by credits returned in every reply | Done |
| Payloads: inline SENDs for small messages, headers from registered buffers, data by RDMA reads and writes that only the server starts; no server rkey leaves the server | Done |
| Transports per network in the map (`tcp`, `roce`, `ib`), RDMA to a peer when both have it on a common network, TCP otherwise | Done |
| A traffic class per network set on every queue pair: DSCP and PFC priority on RoCE, a service level on InfiniBand | In progress |
| Fabric readiness checks: no separate traffic class on a converged or compute port, a PFC priority that isn't lossless, a service level equal to NCCL's, a RoCE address on a port of another device without neighbour entries | Done |
| Measured on InfiniBand between two hosts against the perftest baseline: QD1 latency, and throughput per port | Done |

## HS11: Key-value ranges

| Feature | Status |
|---|---|
| Per-key assertions on an object's key-value table, and its size in bytes from a sized lookup | Done |
| Tables, rows and range objects found through the root; one-row atomic changes and scans | Done |
| Splits and merges by each range's primary, resumed after failover | Done |
| Range objects nothing names deleted an hour after they appear | Done |
| The deletion queue, drained by the range's primary | Done |

## HS11b: Key-value transactions

| Feature | Status |
|---|---|
| K1: transactional tables (plain batches and reads refused on them), versions per key by commit timestamp, AssertKvEmpty, the leader's timestamp oracle (reserved through Raft, a new leader above the last reservation, clients batching and waiting through elections), transactions that read a snapshot with their own writes, scan across ranges at one timestamp, lock what they read, and commit in one operation on one range, with the primary's read marks (AssertReadsBefore, ForgetReads at a merge) | Done |
| K2: transactions across ranges and tables: prewrite by range, the primary's commit, the rest in the background; readers resolving locks (roll forward, undo, wait), writers resolving finished ones and conflicting on live ones; time-to-live renewed by the client, the 10-minute bound; locks on reads; histories under node, network and client faults checked against the timestamp model on both index layouts (D466) | Done |
| K3: old versions collected below the safe point, held back by holds (hsfs snapshots hold their timestamps): the leader's safe point and holds in Raft, holds through the cluster API, hsctl and the map protocol, ranges' safe marks refusing older reads and writes, sweeps by each primary resolving old locks and removing old versions, removal only below the lowest mark every PG reported (D516), new ranges marked at the safe point | Done |
| K4: async commit, if G73 calls for it | Planned |

## HS12: S3 gateway

| Feature | Status |
|---|---|
| The object layer: buckets (named per tenant, D243), PUT, GET with ranges, HEAD, DELETE, ListObjectsV2, uploads left behind given up | Done |
| The HTTP gateway: path-style, SigV4 in headers and presigned URLs, aws-chunked bodies, checksums, S3's errors (another tenant's buckets unknown, D244), replaced chunks kept 15 minutes (stage 2) | Done |
| Access keys and placements in the map service, kept with the cluster key, `hsctl s3`, gateways reading them over the API, CreateBucket into a placement (stage 3, first part) | Done |
| The `s3` role in the installer: `--s3`, `--role s3` with an s3 token, a gateway in the all-in-one cluster with its default placement (stage 3, second part) | Done |
| Realms on S3: realms and their tenants, pools listed per realm, placements per realm, a gateway per realm (before stage 4) | Done |
| Multipart uploads, copy, conditional requests, multi-object delete, checksum headers (stage 4) | Done |
| Virtual-hosted addressing, buckets and keys in mgmt's UI and hsctl, public docs (stage 5) | Done |

## HS14: Distributed filesystem

| Feature | Status |
|---|---|
| hsfs H0: sealing keys in the map service (made on a storage node's first ask, rotated with the one before still valid, bytes for storage nodes and members only, audited), the sealed capability's format, and storage nodes fetching the keys from the cluster API (D370), which their reactors open clients' capabilities with (the item below) | Done |
| hsfs H0: a pool flag requires capabilities (D371); clients show sealed capabilities on each connection and reactors serve a flagged pool's chunks only as granted, read-only where so; metadata servers issue them at mount and renewal (H2b, I567) | Done |
| hsfs H1, first part: dataset names `tenant/project/name` over volumes and buckets (qualified where a project's names repeat), every property of §32.3 set on a tenant, project or dataset and inherited with its source, `pool` choosing a volume's pool, names unique in a project (copies `-copy`, restores `-restored`), DatasetService, `hsctl dataset` and `hsfs`; `readonly` is enforced (the second part), and a new filesystem takes `pool`, `chunk`, `stripe` and `index_pool`; bucket names, `quota`, `refquota`, `reservation`, `compression`, `encryption`, `reads`, `weight`, `class`, `snapdir`, `nfs`, `s3` and `sync` not enforced yet | In progress |
| hsfs H1, second part: `readonly=on` on a volume (set on it or inherited) makes its chunks' primaries refuse clients' writes while it still reads, and on a bucket its gateways refuse writes; both in the cluster map; expand, rollback and flatten refused; CreateBucket asks the map service (PrepareBucket) for the name among the project's datasets and the `pool` | Done |
| hsfs H1: a dataset's name claimed in a key-value index (store 2) before it is made, by any member, and freed when it is deleted or not made; stale claims taken over; datasets from before the index indexed by the leader | Done |
| hsfs H2a: the metadata core, a library on key–value transactions: a filesystem's inodes, entries, inode blocks and orphans in one transactional table; lookup, attributes, create, mkdir, mknod, symlink, link, unlink, rmdir, rename (no-replace, exchange, cycles refused under locks on the ancestors read), readdir, readlink and extended attributes; POSIX permissions; every entry change rewriting its directory's inode | Done |
| hsfs H2b, part 1: filesystems as datasets: a table each in store 3 named by a random id, made by the map service (CreateFilesystem: name claimed in its project, tenant required, layout from the request or inherited properties) and deleted while empty (DeleteFilesystem), listed with datasets, `hsctl dataset create|destroy` and `hsfs create|destroy`; the metadata library settling commits whose outcome it lost | Done |
| hsfs H2b, part 2a: sessions and open files in the metadata (sessions begun, renewed, ended past their time and dropped; opens counted per session and kept both ways; a file without links kept while a live session has it open; writes committed at close as a size that only grows under its data version), and the `fsmeta` certificate role | Done |
| hsfs H2b, part 2b1: `hyperstor-fsmeta` servers over hyperstor-rpc (protocol 16: `FsCall`, `FsReply`): mounts checked against the host's realms, every call bound to its session's client and host, read-only sessions, heartbeats listed in the cluster map (format 29, once every node reads it) and dropped when silent, sessions renewed and swept (ended, client blocklisted, opens dropped, orphans reclaimed), and the client's side moving to another server when one fails | Done |
| hsfs H2b, part 2b2: sealed capabilities issued at mount and renewal, `fsmeta` join tokens, and the server installed, with its mutual TLS end to end | Done |
| hsfs H2b, part 2c: in pools that require capabilities, storage nodes serve the cluster's services (`node`, `meta`, `fsmeta`) objects that are no dataset's chunk; a filesystem's metadata in an index pool chosen at creation (`index_pool`), never `.meta` | Done |
| hsfs H2c, part 1: file chunks named by lineage, inode, chunk and layout in the `fs` namespace, placed in stripe groups from the name and split with it; capabilities over a mount's files' chunks; the client's striped reads and writes of any byte range, partial blocks merged | Done |
| hsfs H2c, part 2: data versions at primaries: a high-water mark in the inode, fences per PG of each segment a truncate, deallocate (fallocate's punched holes and zeroed ranges) or reclaim cuts, writes carrying their data version (G65) | Done |
| hsfs H2c, part 3: mounts reading and writing files through their sessions, sizes committed at close, deleted files' chunks reclaimed | Done |
| hsfs H2d, part 1: FUSE requests served from a mount: the kernel's protocol both ways, every namespace, attribute, open, read, write, directory and extended-attribute opcode, opens of one inode sharing its size, callers passed to the server's permission checks | Done |
| hsfs H2d, part 2: the kernel's side: /dev/fuse and FUSE over io_uring queues on the reactor, mount(2), mount.fuse.hsfs and hsfs mount, FUSE over io_uring turned on by the installer and the helper | Done |
| hsfs H2d, part 3: sizes committed after F5's time limit, and the page cache kept across opens while the data version is unchanged (keep_cache) | Done |
| hsfs through each distribution's mount(8): mount -t fuse.hsfs, fstab lines by hand, with mount -a, through systemd and at boot, on Ubuntu 26.04, Fedora 45 and Debian 13 with its backports kernel (its own kernel refused); mount.fuse.hsfs retries while the cluster starts (VMs, HS_VM=1) | Done |
| hsfs H2e: filesystems served to VMs over virtio-fs by hyperstor-vhost: a mount per VM attached through the control socket (fs_attach, fs_detach, list), the guest's FUSE requests on its rings, its ids as they are and its kernel's permission checks trusted, mounts kept across restarts with the guest's open files opened again | Done |
| hsfs advisory locks across hosts and VMs: fcntl byte ranges and flock kept by the metadata servers per session, waits retried by the client and ended by INTERRUPT, released at close, release and a session's end; hyperstor-vhost resumes a mount's session after a restart, keeping its locks | Done |
| hsfs H3, part 1: crash-consistent snapshots: file chunks under the filesystem's head epoch, the write floor in the map held by every storage node before a snapshot ends, writers refused below it learning the new head, cuts masking what snapshots keep; snapshots taken and listed through the API, hsctl and hsfs, and mounted read only as NAME@SNAPSHOT. Not yet: promote, child datasets | In progress |
| hsfs H3, part 1b: deleting a filesystem's snapshot: marked and gone from lists and mounts at once, its mounts stale and their sessions ended as unmounts; the metadata servers free its data after a session's time (versions dropped where no newer snapshot nor the file shows them, else merged into newer ones where no mask tells them apart), then its row and hold go; the cut floor lets truncates free what no snapshot keeps once the newest is deleted; through the API, hsctl and hsfs; a filesystem with snapshots isn't destroyed | Done |
| hsfs H3, part 2: live rollback to the newest snapshot: marked through the API, hsctl and hsfs, which wait for it; a metadata server fences writes with the next epoch, moves the head past the epochs since the snapshot (skipped) and rewrites every inode as it was, tagged, while mounts pause; restored files' data versions start past all before; open files of removed inodes answer ESTALE, others drop their caches; storage nodes refuse a mount's reads under the floor (protocol 22); the skipped epochs' versions dropped after. Refused for a snapshot with newer ones, naming them | Done |
| hsfs H3, part 3: clones of a filesystem's snapshot, in any project of its tenant: a new branch of the lineage whose metadata is copied from the snapshot by a long operation, mounted once copied; reads chain through each parent up to its epoch, writes stay the clone's own; mounts hold read-only capabilities for the parents' branches; storage nodes fence reads by the reader's branch (protocol 23); a snapshot clones read through, or a filesystem with clones, isn't deleted, naming them; clones of clones; through the API, hsctl and hsfs; flattened in part 4 | Done |
| hsfs H3, part 4: flattening a clone, live: a metadata server copies what it reads through its chain into its own branch under the epoch it was cloned at, drops the chain (mounts learn at their next renewal), frees the copies no reader shows, then has the origin forget it, so the snapshot and the origin can go; refused for a filesystem that isn't a clone or has clones; through the API, hsctl and hsfs | Done |
| hsfs H3, part 5: child filesystems: filesystems of their own named below a filesystem of their project, which must be there; their layout their parent's, properties inherited through it; listed under it; snapshotted with it by snapshot -r at one timestamp, crash-consistent across them; a parent with children not destroyed, destroy -r children first; get -r shows their properties, snapshot-destroy -r deletes their snapshots of a name, the deepest first; hsfs mount mounts them over their directories | Done |
| hsfs H3, part 7: a filesystem's children served to a VM on its one virtio-fs device: hyperstor-vhost mounts them with it, each over its directory, made if missing; a lookup of it answers the child's root marked a submount, which the guest's kernel mounts there, so renames across fail (EXDEV) and the directory can't be removed (EBUSY); the same children in the same slots after a restart | Done |
| The web UI's Filesystems page: a tenant's or project's filesystems as a tree, each listed with its layout, a clone's origin and when it was made; a panel with its snapshots, its properties and their sources, and how to mount it (hsfs mount, fstab lines, a snapshot read only); create, create below, snapshot with children, roll back and destroy with children once the name is typed, clone, flatten, delete a snapshot, set and inherit properties, each showing its hsctl command, for storage administrators | Done |
| hsfs usage, part 1: each filesystem's referenced and snapshot-only bytes from the primaries' 30 s walk over file chunks, laid over each filesystem's head (its chain, less the epochs its rollbacks skipped); each fence records its cuts, and what a cut hides of versions a snapshot keeps counts as snapshot-only; attributed by the leader, used summed over children when read; in ListDatasets, hsctl dataset list, hsfs list, hsctl space and the Filesystems page | Done |
| hsfs usage, part 2: each filesystem's files (inodes, directories and orphans included), counted exactly by the transactions that make and free them as deltas in the committing operation (kv transactions count, Txn::count), by rollbacks and by clones' copies; read by the leader with its catalog; in ListDatasets, hsctl dataset list, hsfs list and the Filesystems page | Done |
| hsfs usage, part 3: refquota and quota enforced by the metadata servers from the latest counts (EDQUOT on growth, the set in the map); df shows the nearest limit, sent with heartbeats' answers | Done |
| hsfs ids for VMs that users own, part 1: a registry of owners and id ranges that no two ever share, through the API and hsctl, and mounts whose ids the metadata servers map into an owner's ranges and check; no command mounts so yet | Done |
| hsfs ids for VMs that users own, part 2: hyperstor-vhost attaches a filesystem for an owner, idmap=required refuses mounts that don't say whose their ids are, node ids are encrypted and handles opened again by the server's record, so a hostile guest gets nothing by making them up | Done |
| hsfs ids for VMs that users own, part 3: mounts granted per filesystem to hosts whose root is a user's | Planned |

## HS15: Tenancy: quotas and fair share between tenants

| Feature | Status |
|---|---|
| Per-bucket objects and bytes, counted exactly per key–value range by the writes themselves (folded by primaries, kept through splits and merges), in the API, hsctl and the UI | Done |
| Space each volume uses, head and snapshot-only bytes apart (each chunk's versions laid over each other in D155's 30 s walk on each primary), summed per project and per tenant in each pool when read, trash and deletes counted until freed, clones' shared blocks to their parent; GetSpace, ListVolumes' rows, hsctl space and volumes, the UI's volumes; reports to glidex directories send volume_used_bytes from them | Done |
| A tenant on volumes (optional at creation, inherited by clones), checked against its realm's pools; moving a tenant, or taking a pool from a realm, refused while its buckets or volumes are in pools the realm may not use | Done |
| Hosts bound to realms, by the name each gives (`--host`): the header's primary refuses a lease from a host bound to other realms; bindings and tenants' realms in the cluster map; `hsctl realm host` | Done |
| Roles granted on a realm (`role@realm`): mgmt names the realms a call reaches and the map service shows and changes only those realms' volumes, buckets, keys, placements and grants; a realm's security administrators manage its keys and people; `--in-realm` in hsctl and a realm picker in the UI | Done |
| A realm's operations seen by its people, whoever started them; lists naming each row's realm (volumes, trash, operations) in the API, hsctl and the UI; creations in realms name their tenant or realm | Done |
| Tenants and projects as records (ids given once in the cluster, a default project per tenant, a bare tenant's number adopted); volumes, clones and buckets name their project, a clone maybe another tenant's; S3 keys name their buckets' project; deletes refused while something is in them; `hsctl tenant` and `project` | Done |
| Roles on a tenant or a project (`role@tenant:NAME`, `role@project:TENANT/NAME`): mgmt names them with the realms a call reaches, and the map service shows and changes only their volumes, buckets, keys and projects | Done |
| Moving a project to another tenant, of the same realm or another, as an operation: checks first, buckets renamed with their table ids kept, then the project's record; resumed after a failover, undone if it can't finish; moved projects' tenants in the map for storage nodes' host checks; `hsctl project move` | Done |
| Space counted per (pool, tenant) across volumes, snapshots, trash and buckets, with a soft quota that warns and a hard quota that refuses new allocations in that pool | In progress |
| Two-level fair share in the reactors: tenants share each priority class by weight, then volumes within a tenant | Planned |

## HS18: Pools and devices at run time

| Feature | Status |
|---|---|
| A device added to a running node: registered, weighted once it runs, then given PGs | In progress |
| Device ids named in --shard and the cluster file; a node serves only devices the map has, on it, at their address | Done |
| Block devices are formatted by the installer after a check for other systems' signatures; the node formats only files | Done |
| A replicated pool's copies changed, with a dry run and step-up (stage 7) | In progress |
| The installer adds a block device to an installed node and keeps it across runs, on map service and storage-only hosts | In progress |
| Each device's kind reported; classes follow it unless an operator sets one | Done |
| Pools place on a set of device classes; hard disks and flash mix only when forced | Done |
| Pools made at run time on the device classes they name | Done |
| A pool deleted once it holds nothing: out of the map at once, its id kept, its data deleted by each device | Done |
| A pool deleted with its volumes, snapshots and trash when forced, as an operation | Done |
| A pool renamed, or its failure domain changed, with its PGs following | Done |
| A pool's devices added beyond its classes, and removed from them | Done |
| A device removed once its PGs have moved, its node with its last device, ids never given again | Done |
| A PG split in place: objects moved to their new PG's key without a copy, PG by PG | Done |
| The autoscaler: a pool's PG count doubled as devices are added, one pool at a time, unless off | Done |
| A cache pool's data kept across splits, the moves they cause and restarts (cache generations) | Done |
| Cache PGs wait for a down node up to their pool's grace: reads miss, a write moves the PG | Done |

## HS19: Networks

| Feature | Status |
|---|---|
| Networks in the cluster file, endpoints per reactor ranked by closeness, control apart from data, on glidex's topology crate (stage 1; built: networks and endpoints in the cluster file and the map, nodes and clients using them; the installer proposing endpoints from the host's topology and keeping them in the map) | In progress |
| Path choice per I/O with warm paths, health per network, fencing independent of the path (stage 2; built: a device's endpoints chosen per request by outstanding requests; health per network, with endpoints marked down on peer reports and damped; fencing shown on two networks; not built: the tie-breaks by round-trip time and by RDMA credits, and warm paths, which wait for G53) | In progress |
| #620: a host's identity passes over an expired certificate for a later good one, the installer reads the map as the node's own certificate first, and keeps each node's endpoints and networks when it can't read the map | Done |
| A host that joined as a storage host is recorded in install.conf, so a promoted host runs without node.crt | Done |
| Storage nodes, VM hosts and ublk hosts take a renewed certificate in without a restart | Done |
| The fabric reconciler in the map service's leader: port roles as leases, weights from counters, dwell and revocation (stage 3; built: nodes' port reports with hyperstor's own bytes, the reconciler every 10 s in the leader, leases and weights in the map, senders weighting endpoints by their ports, roles set by the operator; G52 to tune it) | Done |
| Claims by orchestrators and the orchestrator role; lending policies; glidex's scheduler as the first client (stage 4; built: claims on ports, the orchestrator role, lending per cluster and per port; VFs with stage 5, glidex's scheduler in glidex) | Done |
| RDMA endpoints with a transport per endpoint (until then a network's transports cover its endpoints), and GPU-direct pairing on bare metal and in VMs (stage 5) | Planned |
| Networks set on a running cluster (also on the web UI's Networks page), nodes serving the endpoints the map has for their devices, and a host's clients (VM disks, S3, hsctl's volume commands) on its storage's networks | Done |

## HS20: Data-path mutual TLS

| Feature | Status |
|---|---|
| T0: certificates on every host: `node` certificates on member hosts, `host` tokens and `--role vhost --join` | Done |
| T1: `--identity` on every data-path binary; the TLS 1.3 handshake after `Hello` (`StartTls`, protocol version 8) in rustls on the reactor, the turn back to plaintext, modes `off` and `allow`, identities kept with connections, unauthenticated connections counted | Done |
| T2: revoked certificates in the cluster map (format 24, protocol version 9): refused by storage nodes, the map service's data port and callers, at the handshake and once revoked; `cert revoke` answers once nodes hold the map | Done |
| T2: authorization by certificate role on storage nodes and the map service (protocol version 10): clients', nodes' and the map service's messages, a node's reports only as itself, a host's name from its certificate, callers checking who answered; `require`, set only once every node that is up holds a certificate and refuses by it | Done |
| T2: UDP pings keyed with the sealing key (protocol version 11), plain ones ignored in `require`; the TCP ping fallback authenticated | Done |
| T2: `hsctl --identity DIR` for the commands that move data; a host named by its `host` certificate whether it says so or not; a `host` certificate on map service members' hosts | Done |
| T2: the addresses storage nodes serve without a certificate, reported to the leader and listed by `hsctl data-tls status` (`GetDataTls`) | Done |
| T2: `mgmt` certificates refused on the data path once glidex passes `--identity` | Planned |
| T3: sessions encrypted on networks not marked trusted, behind a cluster switch (map format 25): either end asks (`StartTlsOffer`, protocol version 12), and the rustls session moves to kernel TLS; plaintext connections from before are made again | Done |
| Post-quantum key exchange: every TLS connection (cluster API, map service, data path, mgmt, S3) agrees its keys by hybrid X25519 + ML-KEM-768 on rustls' aws-lc-rs provider, X25519 with older peers | Done |

## HS21: Kubernetes CSI driver

| Feature | Status |
|---|---|
| C1: volumes on storage-network nodes: `hyperstor-csi` controller and node, filesystem and raw block, RWO and RWOP, expansion, stats, ids derived from CSI names, node identities, csi-sanity | Done |
| C2: snapshots and clones: snapshot names unique per volume, volumes from snapshots and from volumes | Done |
| C3: node plugin restarts keep their devices: ublk user recovery and the plugin's state file | Planned |
| C4: ReadOnlyMany: read-only snapshot attachments with no lease, in the client and hyperstor-ublk | Planned |
| C5: the image on GitHub's registry, the Helm chart, release CI, the Kubernetes suite on kind, the operator guide | In progress |
| C6: Kubernetes on glidex VMs: the controller through glidex's API, hot-plugged disks found by serial | Planned |

## HS22: The on-device index

| Feature | Status |
|---|---|
| X0: index pages with checksums that name their place, block-map inner nodes, and the buffer pool with a page table | Done |
| X1: the copy-on-write B+tree for block maps on its own, with range and packed leaves, CRC pages and checkpoints as new roots, tested against a model with crashes | Done |
| X2: the tree in the shard behind a new incompatible format flag, with log replay into it, bitmap free space, 64-bit blocks and a conversion an operator asks for | Done |
| X3: metadata trees for key-value tables and attributes, with variable-length keys | Done |
| X4: a memory budget with eviction, the head map for long version chains, and the pilot's devices converted | In progress |
| Format 6: every link to an index page carries the page's checksum (a Merkle tree): block-map and metadata trees, the bitmap's radix pages and overflow chains; the device flag and superblock; deep scrub of the index; the conversion from formats 3 to 5 | Done |
| A device that fails for want of index pages logs what the round drew from the trees' page reserve: at its start, after its checkpoint step, and per list (op kinds, bytes, estimate) | Done |
| #587: on a tree device with no free block, lists that only free space draw the trees' page reserve below its low mark, down to a floor kept for them, so deletes still go through | Done |
| T3: the installer loads the kernel's `tls` module and checks it (`ktls`); `--encrypt on` refused until every node that is up keeps an encrypted session (D414, I463); G69's cost is measured (I462) | Done |
| Leaf sizing (D408's gauges) stops a slice once it has held the reactor 5 ms, so a device with a cold on-device index isn't held past its peers' ping deadline | Done |
| Backfill backs off after a failure (200 ms doubling to 30 s) and runs at most 8 at once to a target; a device answers at most 4 light Digests and Holds at once, and one that waited past the caller's deadline is answered Busy | Done |
| An index checkpoint stages at most about 8,192 dirty pages a tree, copied into a staging buffer used again (D460) | Done |
| Deep scrub of the index keeps its map of what names each page current from each checkpoint's changes, rather than walking the trees again after every checkpoint (I536) | Done |
| The index's page cache keeps inner pages while it can evict leaves (I537) | Done |
| Formats 3 to 5 of the on-device index are deprecated: a device on one logs it, with the command to convert, when it opens (D461) | Done |
| Index pages read in a reactor's own calls are counted and timed, by what it was doing (client and background reads, commits, walks, leaf sizing, usage), as metrics and in reactor-held lines (#571, R0) | Done |
| #571 R1: calls that only read run without index reads and are run again once the pages they missed are read elsewhere and taken in, checked (D462) | Done |
| The index-read counter's other kind is worked out at one moment and never goes back (I540) | Done |
| Every index read in a reactor's own calls has a label (open, strays among them), and a peer's catching up lists and compares PGs in batches (I577) | Done |
| #571 R2: leaf sizing and PG walks (holds, digests) read the index pages they miss in batches through the reactor's io_uring and run again, falling back to their own reads after a few rounds (D462, D464) | Done |
| #571 R3: client and background reads plan without reading the index in the reactor's own calls, the pages a plan misses read in batches through the ring and the plan made again; a plan that missed is never left in flight (D462) | Done |
| #571: usage walks (D155, D335) step through a PG without index reads in the reactor's own calls, the leaves a step misses read in batches through the ring (D462) | Done |

## AD0: Administration API, identities and CLI

| Feature | Status |
|---|---|
| Cluster health with its reasons, from what clients see | Done |
| Cluster API (status, placement groups, taking devices out and in), callable with curl | In progress |
| Command-line tool: status, nodes, pools, placement groups, devices out and in, I/O test | In progress |
| Metrics on each storage node's admin port | In progress |
| Certificates, identities and roles for the API | In progress |
| Revoking certificates by serial, refused by the API and between map service members | Done |

## AD1: Installer and cluster join

| Feature | Status |
|---|---|
| Host checks before installing, as lines or as JSON for provisioning tools (check --json, stable names) | Done |
| One-command trial cluster on one host, with system services, updated in place on later runs (every binary read before any is written; services on replaced binaries restarted, I293) | Done |
| Installing a cluster across hosts from a shared cluster file | Done |
| A host's roles changed by the installer: promote a storage host to a member, demote a member to storage, replace a member | Done |
| Joining storage hosts and map service members (also running a storage node of the cluster file) with single-use join tokens, and renewing their certificates; a storage host that serves VM disks gets a `host` certificate with its node's (`IssueHostCertificate`) | Done |
| Backing up the root CA's key, encrypted, and restoring it | Done |
| Installing storage hosts on whole devices | Planned |
| Other tools see Hyperstor's devices: a libblkid prober (TYPE hyperstor, the format version, the cluster id as UUID, device-N as label, checked by CRC32C), built into Ubuntu's own libblkid per release by scripts/build-libblkid-deb.sh and installed with hyperstor-install --libblkid-deb as a copy of the library beside Ubuntu's package, removed by an apt hook when Ubuntu updates libblkid1; the host check says whether libblkid knows them, warns once an update replaced the build, and warns on apt's unmet dependencies on libblkid1 | Done |

## AD2: Management service and read-only web UI

| Feature | Status |
|---|---|
| Read-only dashboard on loopback: health, I/O, space, pools, placement groups, nodes | In progress |
| Grafana dashboard and Prometheus scrape configuration for the storage nodes' metrics | Done |
| The PAM helper, and the management service's rows in the map service's store | Done |
| People log in to the management service with their password (sessions, API tokens, roles in Cedar, step-up, the first administrator's claim, the cluster API on their behalf) | Done |
| A new claim code for the first security administrator from `hsctl security claim-code`, with the administrator's certificate: every mgmt takes it with none restarted, it is refused once someone is a security administrator, and the code is in no log or audit record (#747) | Done |
| The web UI's footer names the installed build: release, branch and commit, linked to GitHub | Done |
| Logins with an identity provider (OIDC), hsctl through the management service, and the person named in the map service's audit | Done |
| People reach mgmt on the host's addresses over HTTPS: a certificate from the cluster CA, the operator's own re-read when it changes, the node's Tailscale certificate | Done |
| Every host's mgmt sends its calls to the map service's leader, found from the member list; mgmt behind a proxy or a CDN: any CA's certificate and its names, proxies known by a client certificate or address, the person's address from them only, proxy-only | Done |
| The web UI (React, @glidex/ui-kit): overview, nodes, pools and PGs, volumes and snapshots, operations, members, security; installed as files and served by hyperstor-mgmt --ui | Done |
| Pools, devices and volumes managed in the web UI: pools created, changed, their devices chosen and deleted; devices added, weighted, classed and removed after their plan; volumes expanded | Done |

## AD3: Administration from the UI and CLI, with roles, trash and audit

| Feature | Status |
|---|---|
| Deletes go to a trash: restore, purge at once (step-up), a purger after each pool's grace period, a full pool purging its oldest trash when set to, its settings; in the API, hsctl and the UI | Done |
| Audit of every change and every refused call, in .meta (a day per object, a year kept), with mgmt's records; in the API, hsctl and the UI | Done |
| The audit log bounded after a retry storm: repeated refusals summarised a minute at a time, and a day written as numbered parts per member of at most 16 MiB, merged on read and pruned whole | Done |
| Long operations: draining a node (with a dry run, cancellable), flattening a clone and purging from the trash; kept in the replicated store a week, resumed by a new leader once it has fenced the last one, watched as a stream; in the API, hsctl (--wait, op watch) and the UI | Done |
| A grid of each pool's PGs in the web UI and hsctl pg-grid, sent a byte per PG and only when the map's epoch has moved; one PG's sets on request | Done |
| Each PG's usage in the grid: primaries report the bytes their copies hold, the leader answers with a level per PG as a share of the fullest, the UI shades each cell and hsctl pg-grid --usage prints a digit | Done |
| Load and drives: per-PG requests and top volumes from primaries, each device's service time and in flight, drives' sysfs and NVMe SMART (through hyperstor-smart), kept by the leader 15 minutes; pg-grid --heat, perf, top-volumes and advise; the PG grid's Reads and Writes views, the device matrix and panel, busiest volumes with Move to pool, and the Advisor in the web UI | Done |
| Background I/O governor: each device slows dedup passes, sweeps, undo and deep scrub in proportion while its small reads or commits take over four times their quietest, with metrics and log lines | In progress |
| Each pool's usable space and each device's raw space in GetStatus: every device reports its data region and free bytes to the leader, divided by the pool's redundancy for pools; hsctl pools and nodes show FREE and TOTAL and status the raw space summed over the devices in, the web UI bars on the Pools, Nodes and Overview pages | Done |
| Device weights from capacity: each device's weight is its data region in TiB, set by the leader from its space reports (all at once, so devices of one size move nothing), 0 for a joining host until it reports; hsctl weight sets one, kept and marked until set back to auto | Done |
| Fullness thresholds: cluster-wide ratios in the map, set with hsctl full-ratios; past full a device refuses new objects and writes to unwritten blocks while overwrites, keys of existing objects and deletes go on; devices past backfillfull get no new backfill; each device's and pool's fullness in health, the tables, the UI and the audit log, and no new volume, clone or snapshot in a full pool | Done |
| A write refused for space held by hyperstor-vhost, retried every second for up to 300 s (--hold-full), before the guest gets an I/O error | Done |
| Reads and writes held by hyperstor-vhost while the cluster can't serve them, retried every second for up to an hour (--hold-outage), before the guest gets an I/O error | Done |
| hyperstor-vhost serves metrics on a port of its own: each volume's requests held, for how long, and the I/O errors its guest was answered; the installer writes the host's Prometheus targets | Done |
| Every I/O error hyperstor-vhost answers to a guest is logged, up to a rate per volume, and counted by operation and cause in ctl list | Done |
| A pool's usable space under its failure-domain rule: no domain counts for more than one copy, or one EC shard, of each PG, so the smallest of as many hosts as copies bounds the pool | Done |
| Scrub settings per pool in the map (hours, deep every, hole repair, deep rate), followed by storage nodes from the next PG; SetScrubSettings, and WeakenScrubSettings with a reason (step-up through mgmt), audited; hsctl scrub set; health warns while scrub is reduced | Done |
| Scrub reports per PG kept through Raft, each pass from the PG scrubbed longest ago and deep by each PG's age; health warns of overdue and unchecked PGs and fails on damage; GetScrubStatus, ListPgScrubs, hsctl scrub status and scrub pgs | Done |
| Scrub on demand as an operation (StartScrub, hsctl scrub start, cancel), and each recovered PG scrubbed light, holes checked, once clean | Done |
| The UI's Scrub card per pool (settings edited in place, coverage, Scrub now), the PG grid's Scrub view, and health's scrub reasons linked to the pool's PGs; hsctl scrub start goes on to the leader's API, which members record and ListMembers returns | Done |
| Per-pool scrub metrics (hyperstor_pool_scrub_oldest_seconds, hyperstor_pool_scrub_overdue_pgs, hyperstor_meta_leader) at GET /metrics on the API's port, for a certificate of the new metrics role; hsctl cert renew | Done |

## AD5: People from glidex directories

| Feature | Status |
|---|---|
| mgmt trusts glidex directories: offers, redeem and ends, the feed replica and the tenants and projects it makes, reports with storage counts | Done |
| Logins through a directory (browser, access and API tokens, hsctl auth login), roles from the feed's links and for the operator tenant's members, partitions past max_staleness; their names at the directory on the People page | Done |
| Accounts in one browser, one per directory, and the tenant and project pickers with links to the directory's pages (D310); also shown end to end by directory_ui::glidex_s_server_reads_a_tenant_s_storage_for_a_person | Done |
| The web UI's Tenancy page: realms with their pools, hosts and clients; tenants and projects as a tree with their space, moves as operations; trusted directories, the operator tenant and offers (token shown once, pin from mgmt's own certificate); a directory's records refused to every caller; GetSpace without volume rows | Done |
| A glidex directory trusted as a whole: a directory offer redeemed by its owner, tenants opting in without an offer, admitted open or by approval with the directory's default caps, ended as a whole (#386, glidex#523) | Done |
| Trust reports carry each linked project's storage, trash included, so the directory holds the delete of a project that still holds something (#390, glidex D89) | Done |
| The Tenancy page's Directories tab for a directory trusted as a whole: an offer to the whole directory, its admission setting and default caps changed, opt-ins approved or refused, the trust ended as a whole (#471) | Done |
| glidex's driver, a management client, bound to realms (realm client) and naming a disk's project by glidex's id; only hyperstor-mgmt's own identity acts for people (D311) | Done |
| A bound management client makes VM hosts' join tokens once an administrator lets it (realm client-tokens), so that glidex's servers can join their nodes (D382) | Done |
| A host that joins with a bound management client's token is bound to that client's realms, so its certificate opens no other realm's volumes (D383) | Done |
| A bound management client allowed host tokens lists the tokens it made and revokes the hosts it joined, every certificate of the name (hsctl cert revoke --host), and no other host (D597, D598) | Done |

## AD4: A tenant's storage in glidex's UI

| Feature | Status |
|---|---|
| mgmt answers glidex's server, which relays a fixed set of reads for its UI with a person's directory access token, server to server, under their grants; no CORS (D310, D314); glidex's pages and relay are glidex's half | In progress |
