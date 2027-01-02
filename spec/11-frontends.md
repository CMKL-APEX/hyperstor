# Front ends

vhost-user-blk for VMs, the NVMe-oF target, the host read cache, and later front ends. Part of the hyperstor design; sections keep their numbers across documents, so `§N` in one document is the same section everywhere (see [README.md](README.md)).

## 11. Front ends

### 11.1 vhost-user-blk (D1, D26)

- `hyperstor-vhost` serves one socket per attached disk,
  `/run/hyperstor/vhost/<disk-id>.sock`, built on the rust-vmm crates.
- Guest memory is shared with the service. VMs with a vhost-user disk
  therefore need a shared memory backend: memfd, or hugepages per
  host-topology §8a, as vhost-user networking already does.
- **Virtio features:** multiqueue (one queue per vCPU, up to the reactors
  on the VM's NUMA node), packed virtqueues, `EVENT_IDX`, discard,
  write-zeroes, flush (10-volumes.md §10.1), and the config-change event for expand.
- **Request size:** the device advertises `size_max` 64 KiB and `seg_max`
  128, 8 MiB a request. UEFI firmware ignores both and reads a whole
  file in one request, so a request of up to 1 GiB is served, 8 MiB at a
  time (D297). Why: a VM's firmware loads large files (a unified kernel
  image), and a request holds one piece's buffer however long it is.
- **Outages** (D354). While the cluster can't serve a request (no
  primary for its PG, the map service without a leader, storage nodes
  unreachable), the service holds the guest's reads and writes and tries
  them again every second, for up to an hour (`--hold-outage`), before
  answering `IOERR`; a write refused for space is held the same way for
  up to `--hold-full` (D183). Why: virtio-blk has no "try later" status,
  and a guest's filesystem turns read-only at its first failed write,
  until the VM restarts. The first request held logs the error it met, and
  `ctl list` shows each disk's requests held, for what, since when and
  the latest error (I527, #419): a VM stuck at boot behind a hold looked,
  in #419, like one whose disk wasn't answering. Every `IOERR` answered is
  logged, at most 10 lines a minute for each volume, and counted by
  operation and cause in `ctl list` (I664, #805). `hyperstor-ublk` holds
  its reads, writes and zeroings the same way, for up to 300 s by default
  (`--hold-outage`, D542): a process waiting on a host block device
  sleeps uninterruptibly meanwhile, and a full cluster still answers
  `ENOSPC` at once.
- **The disk's serial number** is the first 20 characters of the glidex
  disk id without dashes, unique within the VM. Tools in the guest, and
  the guest library (D33), find the volume behind a disk by it.
- **Reactors** (D290–D292). One per NUMA node with CPUs, pinned to the
  core glidex reserves for the host there (`--cpus`; by default each
  node's first physical core, host-topology.md H7). A disk runs whole on
  one reactor, that of the node its guest's memory is bound to (read
  with `get_mempolicy` when the memory table arrives, G59); a guest
  whose memory isn't bound starts on the least-loaded reactor and moves
  to the node holding most of its pages once they are faulted in. Every
  reactor's client uses the service's one instance id, so a disk's lease
  doesn't move with it. Why: one reactor serves about 35,000 4 KiB reads
  a second (I350).
- **Fewer VM exits:**
  - for a disk attached with `poll: true` (D293; off by default), while
    a queue is busy the reactor polls it and uses `EVENT_IDX` to tell the
    guest not to notify, so submitting I/O costs the guest no exit;
  - after 50 µs (configurable) without new requests, the queue re-enables
    notifications and the reactor waits on its eventfd (adaptive
    polling). Why opt-in: it helps only latency-bound I/O (4 KiB reads
    at QD1 +22%, nothing at QD32), for about a core while the disk is
    busy (I350, I359);
  - completions are signalled through irqfd, which KVM delivers as a
    posted interrupt where the CPU supports it, again without an exit;
  - a VM marked latency-critical can use polled queues in its own
    virtio-blk driver (`poll_queues`), giving up guest CPU for the lowest
    latency.
- **Zero copy.** Guest memory is registered with the service's RDMA
  protection domain when the VM attaches:
  - on NICs with on-demand paging (mlx5 ODP), the whole guest memory is
    registered without pinning it;
  - otherwise the VM's memory must be hugepage-backed, and the
    registration pins it once, at attach (G8).

  With TCP, sends use `SEND_ZC` from guest memory.
- **Restart.** The service keeps its leases in a state file. After a
  restart it re-registers them, and the hypervisor reconnects to its
  sockets: QEMU with `reconnect`, Cloud Hypervisor on its own (G6). The
  requests in flight run again from the frontend's in-flight buffer
  (D143, D145), once per start of a ring by the frontend: a ring started
  again after a move's park (D292), which keeps its place, runs nothing
  again, as its requests are still running (I501). Each socket listens again before its volume is taken
  back, and all the volumes are taken back together: Cloud Hypervisor
  stops trying to connect after 60 s (D447).
- **Live migration** (D349; glidex's live migration, which also needs
  the target's delegate, §11.4). The service offers
  `VHOST_USER_PROTOCOL_F_LOG_SHMFD` and `VHOST_F_LOG_ALL`: while the
  hypervisor copies a running guest's memory to another host, every
  guest page a request writes (read data, the status byte) and the used
  ring's pages are marked in the dirty-page log it gives (one bit per
  4 KiB page). A ring stopped by `GET_VRING_BASE`, or turned off by
  `SET_VRING_ENABLE` (how Cloud Hypervisor pauses a disk, I681), first finishes the
  requests it has taken, up to 35 s, so their data and completions are
  in the guest's memory, and logged, before the hypervisor reads the
  ring's state. Why: a read finishing during the copy writes guest
  memory the target would otherwise never receive, and a request in
  flight at the stop would be lost. On the target, a ring with no
  in-flight record starts at the used ring's index, not at the base it is
  given when that is further on: Cloud Hypervisor gives the available
  index, past requests the source never took (I681).
- **A stopped ring's requests leave guest memory alone** (#847, I690).
  A request still held when its connection closes, or when its ring's
  stop has waited 35 s, is given up: it isn't tried again, and neither
  its data nor its status is written. So once `GET_VRING_BASE` is
  answered, the service writes that ring's buffers no more. A write
  already sent to the cluster can't be called back, so the disk's next
  requests, from the ring started again or from a new connection, wait
  until it has ended. Why: a guest that is reset during an outage uses
  its memory anew, and writes the same blocks again.
- **Who opens a disk** (D355, I430). Each volume's socket belongs
  to the user whose `attach` made it, the control socket's peer, or to
  the user root names with `attach --for USER`: mode 0660, that user's
  group, and only that uid, root and the service's own accepted.
  The directory stays `hyperstor`'s with mode 0711, so a socket is opened
  by its path and only `hyperstor` lists them (G61); the service never
  gives the directory away, so systemd leaves the sockets' owners alone
  across restarts (G60). Why: separation between the apps on one host;
  one group for every socket let each reach every VM's disk.
- **Detach.** A detach is refused (`busy`) while a hypervisor is
  connected to the disk, unless forced, so a client's mistake can't pull
  a running VM's disk (D256, I297). It waits up to 2 s for a hypervisor
  to hang up first: one just stopped closes its socket only once its
  process has exited (I313).
- **As built** (HS3, D116, D117; 01-implementation-notes.md I158–I161):
  the control socket, write-through 512e disks (512-byte
  sectors on the volume's 4 KiB blocks, D126; I169) with multiqueue, `EVENT_IDX`, flush, and discard and write-zeroes that drop
  blocks rather than write them (D357, D358, I434: one range of up to
  16 MiB a request, discards on 4 KiB blocks, `write_zeroes_may_unmap`;
  a partial block at either end is written with zeros by a
  write-zeroes and left by a discard); VMs boot from volumes
  under Cloud Hypervisor and QEMU; restarts that keep the volumes (the
  state file, in-flight tracking; D143, D145, I173, I174), and its unit
  from `hyperstor-install --vhost` (D142, D144, I175); reactors per NUMA
  node, a disk placed by its guest's memory policy when the memory table
  arrives, its connection and its lease moving there, and a disk whose
  guest's memory isn't bound moved once the pages its requests use show
  their node (D290–D292, I357), on the CPUs glidex reserves, which
  `hyperstor-install` passes (I358); disks attached with `poll`, their
  queues polled while busy and for `--poll-us` after (D293, I359). Not
  yet: packed rings, zero copy and the config-change event.
- **Filesystems too** (H2e; 29-hsfs.md §32.4, D487–D490, I579): the same
  service serves hsfs filesystems over virtio-fs, on the same rings,
  memory, in-flight buffer and reactors. `fs_attach` on the control
  socket makes a mount of its own for one VM, with its socket
  `fs-<name>.sock`; the guest's FUSE requests are the FUSE mount's
  (H2d). Its mounts stay on one reactor, not placed by the guest's
  memory.

### 11.2 NVMe-oF target (D19)

- `hyperstor-gw` runs the client library behind an NVMe-oF target
  written in Rust. NVMe/TCP comes first, NVMe/RDMA (RoCEv2 and IB) after.
- **Subsystems.** One subsystem per volume,
  `nqn.2026-10.org.glidex:hyperstor:<cluster-id>:<volume-id>`, with
  namespace 1. A read-only attachment of a snapshot exports it read-only.
- **Multipath.** Every gateway exports every attached volume; all of
  them are ANA-optimized, and the host spreads I/O over them (D17).
- **Access:**
  - a host allowlist of host NQNs, from the volume's attachments;
  - DH-HMAC-CHAP with keys from the credential store (credentials.md);
  - NVMe reservations, held for the host by the gateway: acquire takes
    the volume's `rw` lease, and preempt is a forced takeover (06-metadata.md §9).
- **Discovery** service on port 8009, listing only the subsystems the
  connecting host may see.
- **Stopgap (D19):** until the target is ready, each exported volume is
  a ublk device served by `hyperstor-ublk`'s crate (hyperstor's own
  ublk on its reactor, D94, D95, not the `libublk` crate), and
  is exported by the kernel's `nvmet` through configfs. The gateway
  manages that configuration and gives the same NQNs, so hosts don't
  change when the stopgap is replaced.

### 11.3 Host read cache (D32)

- **What is cached:** only versions that can't change, that is, versions
  with an epoch older than the volume's head epoch, read through a
  snapshot attachment, or read by a clone through to its parent. A
  read of a head version always goes to the primary.
- **Where:** memory first (default: 5% of the node's memory, at most
  64 GiB), and optionally a partition of a local NVMe device as a second
  tier. The second tier is a plain cache: it is dropped on restart if its
  header doesn't match, and nothing is ever written back from it.
- **Keys and verification.** Entries are keyed by `(lineage, chunk,
  branch, epoch, block)` and keep the blocks' CRCs from the storage node,
  checked again on every read from the NVMe tier.
- **Eviction:** least recently used, with a scan-resistant admission
  rule (a block is admitted to the NVMe tier on its second miss), so one
  large sequential read doesn't flush the cache.
- **Deleted snapshots** are dropped from the cache when the map delta
  (or the header notification) reports them.
- The GPU library (12-gpu.md §12) can use a host's cache through
  `hyperstor-vhost` on glidex nodes; on bare metal it reads directly.

### 11.4 Later

- **Kubernetes.** A CSI driver, designed in 31-csi.md §34 (D390): first
  for nodes on the storage network, each volume a ublk device served by
  the node plugin; then for Kubernetes on glidex VMs, where the controller
  calls glidex's API to create a hyperstor disk and hot-plug it into the
  VM as vhost-user-blk, so the guest never reaches the storage network.
  `ReadOnlyMany` volumes are read-only snapshot attachments, served by
  the host read cache. The second needs vhost-user-blk hot-plug in
  glidex (16-glidex.md §20).
- **NVMe emulation over vfio-user**, for guests that need a real NVMe
  device (some Windows and appliance images). For Linux guests,
  virtio-blk performs as well.
- **The vhost client on a DPU** (BlueField SNAP and similar), presenting
  virtio-blk or NVMe functions to the guest with no host CPU. Worth it
  at scale, but tied to one vendor and hard to combine with live
  migration.
- **Live migration** (built: D349–D352). The destination attaches as a
  delegate (D33) during the copy, handed out by the source and standing
  by without writing (D350), and is promoted to holder at switchover,
  with the source fenced in the background rather than a blocklist round
  first; its first write waits for the fence, its reads don't (D351).
  A guest the hypervisor resumes before the promotion has its writes
  held, unsent, until it (D381); `hello` lists `standby_hold` for this,
  so glidex can refuse a target from before it. glidex checks each host's `hello` and the destination's
  attach checks the storage node (D352).
