# Overview

Status: **draft, implementation started.** The design is split by topic
(see [README.md](README.md)). Decisions are in
[04-decisions.md](04-decisions.md): D1–D19, D38–D55, D61–D68, D69–D92, D94–D97 and D101–D106 were settled
with the owner; D20–D26, D28–D37, D56–D60 and D66's merge rule were made while
drafting and are open to review, as are D281 and D282 (map service health in the UI). D465 (where `.meta` places, 06-metadata.md §4.2) is settled (2026-12-07). For NFS and pNFS (22-nfs.md), D127, D129,
D130 and D138–D141 are settled, and D128 and D131–D137 since 2026-11-05 (point 194). For networks (26-networks.md),
D203–D213, D215–D217 and D237–D241 are settled, and D214 (copies and moves between pools); for load and drives (27-performance.md), D218–D222, and a governor per device that slows background work while its latency is high (D573–D575, settled; its floor and steps open for review; I647), with G81 to run. For the data path's mutual TLS (30-data-path-tls.md), D372–D380, D382–D386 and D405–D407 are settled (2026-11-25 to 27), D414 is open for review, and stages T0–T3 are built (I444, I445, I450, I451, I453–I455, I460) but for refusing `mgmt` certificates (D385); the on-device index's design (08-engine.md §7.6), D408–D413 and D415–D419, settled 2026-11-28, built as HS22 in stages X0–X4 (D433, #486): X0–X3 and format 6 (D452, D453) are built, opt-in per device, and X4 partly, with the pilot's devices not yet converted (I475, I608); D417's open-time fixes are in; G69 is measured; G75 (FDP for the log, index pages and data) to run. For datasets and hsfs (29-hsfs.md), D360–D371, D387–D389, D420, D421 and D424 are settled (2026-11-24 to 28), and G62–G66 and G77–G79 are its host checks; H2's stages and choices, D467–D471, are settled (2026-12-08), and H2a, the metadata core, is built (I541, open for review); H2b's choices, D472–D476, are settled (2026-12-09 and 12-10), and its first parts, filesystems as datasets, sessions with open files in the metadata, the metadata servers with their protocol and place in the map, their sealed capabilities, join tokens and installation, and their metadata in index pools that require capabilities, are built (I545, I546, I566, I567, I568; D477 open for review), D478–D481 settled (2026-12-10); H2c's naming and fences, D482 and D483, are settled (2026-12-11), H2d's enabling of FUSE over io_uring and root-only mounts, D484 and D485 (2026-12-13), its first part, file data in stripe groups and the client's striped reads and writes, is built (I550), its second, data versions at primaries and truncates' fences, with G65 checked in-process (I570), and its third, files read and written through mounts' sessions and deleted files' data reclaimed (I569); H2d's first part, FUSE requests served from a mount, is built (I571), its second, the mount itself over FUSE over io_uring with `mount.fuse.hsfs` and `hsfs mount` (I572), and its third, commits within F5's time limit and page caches kept across opens while nothing was committed (I573); G64 is checked in VMs of Ubuntu 26.04, Debian 13 (its backports kernel) and Fedora 45, with D486 settled (2026-12-13; I574); H2e, virtio-fs from `hyperstor-vhost`, is built with D487–D490 settled (2026-12-14), and G78 checked in Ubuntu 26.04 guests (I579). Advisory locks across hosts and VMs (F7) are built with D498–D502 settled (2026-12-15), and G79 checked (I585); punched holes and the rest of fallocate (D507) finish H2c (I588); H3, snapshots, clones and rollback of filesystems, is under way with D508–D511 settled (2026-12-16): its first part, crash-consistent snapshots, listed and mounted read only, is built (I595, open for review), and deleting them, with D519–D522 settled (2026-12-18; I603), and live rollback to the newest snapshot, with D524–D526 settled (2026-12-19) and D523 open for review (I607), and clones of snapshots in any project of the tenant, chained, the snapshots they read through kept, with D528 settled (2026-12-19) and D529–D531 open for review (I611), and flattened live, with D532 settled (2026-12-19) and D533–D535 open for review (I612), and child filesystems, snapshotted together, with D537–D540 open for review (I620, I622); the web UI shows them on a Filesystems page, D547–D550 settled (2026-12-21; I624, open for review); VMs see the children as submounts of one virtio-fs device, D551 settled and G80 checked (2026-12-22; I626, open for review); usage and quotas are designed (29-hsfs.md §32.12, #724), D556–D559, D565 and D569 settled and D560–D561 open for review, each filesystem's bytes and files are counted and shown, and `quota` and `refquota` are enforced with `df` showing the nearest limit (I632, I639, I640, open for review). For key–value transactions (32-kv-transactions.md, HS11b), D425–D432 and D446 are settled (2026-11-28 and 12-02), with G73–G74 to run; K1 and K2 are built (transactions in one range, then across ranges; D466 settled 2026-12-07; I495 and I538 open for review), and K3, old versions collected below the safe point (D512–D518, I596); K4 waits on G73. For scrub settings and reports (28-scrub.md), D224–D230 are settled (2026-11-04) and built (I263, I265, I267, I271, I272). For deduplication (34-dedup.md), blocks of zeros are dropped (D491, I581); of content-addressed dedup, DD0 and DD2 are built, DD1 for volume chunks and most of DD3 (I604–I606, I609, I614, I615, I621, I625, I628, I629); a pool's next sweep can be started at once (D571, settled; I644); passes read the index through the ring, paced, and read no revision they needn't (D572, settled; I646), and list and forget a PG in slices (I648); a sweep scans a PG in slices, again if a reference moved meanwhile (D576, settled; I649); content PGs keep their candidates in two generations, so no lookup or sweep goes over all of them (#776; I651, open for review). Host checks G1–G24 and G39–G46 (17-milestones.md
§22), G25–G38 (22-nfs.md §26.11) and G48–G53 (26-networks.md §29.13; G47 is answered) G54–G55 (27-performance.md §30.7), G56 (14-s3.md §14.8), G57 (08-engine.md §7.3) and G58 (08-engine.md §7.4) are still open. What is built, and the
decision points still open, are in
[01-implementation-notes.md](01-implementation-notes.md) and
[05-decision-log.md](05-decision-log.md).

Hyperstor is a sharded, distributed block store for glidex nodes. It
exports volumes over NVMe-oF (TCP, RoCEv2, InfiniBand), protects them by
replication or erasure coding, and supports snapshots, clones and the
regular datastore operations. It is written in pure Rust on Linux
io_uring, with no SPDK or DPDK dependency (D3).

To glidex it is one more datastore driver, `hyperstor`, with `shared`
topology ([storage.md](https://github.com/CMKL-APEX/glidex/blob/main/spec/storage.md) S4, §11). glidex keeps its own records
(`Datastore`, `Disk`, `Image`); hyperstor owns everything below them.
Hyperstor also runs without glidex (D2).

Below the block layer, hyperstor is a general object layer with a
transactional key–value store on top (D34, D35). Block volumes are its
first client; an S3 gateway (D36) and a distributed filesystem (D37,
specified in [00-filesystem.md](00-filesystem.md)) come later on the same
layers.

**References to glidex.** Hyperstor is developed for
[glidex](https://github.com/CMKL-APEX/glidex) and integrates with it
(16-glidex.md §17). Names of documents that aren't hyperstor's
(`storage.md`, `clustering.md`, `host-topology.md`, `networking.md`,
`metering.md`, `security.md`, `tenancy.md`, `credentials.md`,
`hypervisors.md`, `architecture.md`, `images.md`) are glidex's, in its
[`spec/`](https://github.com/CMKL-APEX/glidex/tree/main/spec) directory,
and their section and decision numbers (`storage.md S16`, `clustering.md
D7`) refer to those documents.


## 1. Scope

- **In:**
  - volumes: create, delete, expand (shrink refused), thin provisioning;
  - replicated pools (2 or 3 copies) and erasure-coded pools (k+m);
  - crash-consistent snapshots, consistency groups, clones from a
    snapshot, rollback, flatten, snapshot deletion and garbage
    collection;
  - NVMe-oF export over TCP, RoCEv2 and InfiniBand;
  - a vhost-user-blk path for glidex VMs (D1);
  - GPU-direct storage: one network hop and zero copies into GPU memory,
    behind the cuFile (GDS) and hipFile APIs (D13–D18);
  - read-only multi-attach of snapshots (D18);
  - a host-wide read cache for data that never changes (D32);
  - GPU-direct storage inside glidex VMs, through a delegate of the
    host's lease (D33);
  - NVMe, SAS and SATA SSDs, and hard disks with their log on flash
    (D29);
  - a native data path over RoCEv2 and InfiniBand, without NVMe-oF (D30);
  - placement by failure domain, rebalancing, recovery, backfill, scrub;
  - per-volume QoS (IOPS and bandwidth limits);
  - the glidex driver, deployment by node role, and accounting of the
    cores, NICs and NVMe devices hyperstor takes;
  - the general object layer and the transactional key–value store
    (D34, D35). Their engine format is part of the first milestone, even
    though their first users come later.
- **Later, designed in:**
  - an S3 gateway, with S3-over-RDMA to GPU memory (D36, 14-s3.md §14);
  - a distributed filesystem with POSIX metadata, mounted by VMs through
    virtio-fs and elsewhere through FUSE (D37, 00-filesystem.md);
  - incremental snapshot diff export (backup);
  - PG splitting (doubling a pool's PG count, 07-placement.md §5.1);
  - a libfabric transport, for Ultra Ethernet (UET) and other fabrics
    without RDMA verbs (D30);
  - Mellanox dynamically connected (DC) queue pairs (13-protocol.md §13.2), required by
    the S3-over-RDMA milestone (D36);
  - a CSI driver for Kubernetes: on nodes of the storage network through
    ublk, then on glidex VMs with disks hot-plugged as vhost-user-blk
    (31-csi.md §34, D390);
  - NVMe emulation for guests over vfio-user (11-frontends.md §11.4);
  - the vhost client on a DPU (11-frontends.md §11.4);
  - lease hand-over during live migration (11-frontends.md §11.4);
  - NVMe/TCP TLS;
  - encryption at rest;
  - tenancy: tenant ids on containers, quotas, two-level fair share
    (D61, D62, 20-tenants.md §24);
  - sites as a failure domain, asynchronous replication between
    clusters, a global namespace with range homes, cache sources and
    the federation view (D63–D68, 21-federation.md §25).
- **Out:**
  - zoned devices (SMR hard disks, ZNS SSDs);
  - PGs stretched over a wide-area link (D63): sites in one cluster
    stay within 1 ms; farther apart means another cluster;
  - active-active writes to one volume or file from two clusters.

## 3. Architecture

```
   compute node                      bare-metal / non-glidex host
 ┌──────────────────────┐          ┌──────────────────────────────┐
 │ VM ─ virtio-blk      │          │ app ─ cuFile / hipFile        │
 │   │ vhost-user       │          │   │ libhyperstor-gpu (D13)    │
 │ hyperstor-vhost (D26)│          │   │       or                  │
 │   client library     │          │ kernel nvme-rdma / nvme-tcp   │
 └─────┬────────────────┘          └───┬───────────────┬──────────┘
       │ D5 protocol                   │ D5 (native)   │ NVMe-oF
       │ (TCP / RDMA)                  │               ▼
       │                               │        hyperstor-gw (D19)
       │                               │          client library
       ▼                               ▼               │
 ┌───────────────────────────────────────────────────────────────┐
 │ storage nodes: hyperstord                                     │
 │   reactors (one per core) · PG primaries and replicas         │
 │   local engine per NVMe namespace                             │
 └───────────────────────────────────────────────────────────────┘
 │   `.meta` pool: volume headers, leases, directories (D28)    │
 └───────────────────────────────────────────────────────────────┘
                 ▲ map, PG epochs, blocklist
 ┌───────────────┴───────────────────────────────────────────────┐
 │ hyperstor-meta ×3 or ×5 (Raft, D2, D20)                       │
 │   management API (every member; volume ops as a client)       │
 └───────────────────────────────────────────────────────────────┘
                 ▲ management API (gRPC, mTLS)
          glidex control plane (datastore driver, 16-glidex.md §17) · hsctl
          · hyperstor-mgmt (standalone UI and people, 19-administration.md §23)
```

| Process | Runs on | Role |
|---|---|---|
| `hyperstor-meta` | 3 or 5 nodes; glidex server hosts by default | Cluster map, PG table, blocklist (06-metadata.md §4.1); the cluster API (15-operations.md §16, 19-administration.md §23.5) |
| `hyperstor-mgmt` | standalone only; any nodes | Web UI, people's authentication and authorization, audit (19-administration.md §23.7, D50) |
| `hyperstord` | storage nodes | PG primary and replica roles; local engines (08-engine.md §6–09-replication.md §8) |
| `hyperstor-vhost` | compute nodes | vhost-user-blk for local VMs (11-frontends.md §11.1) |
| `hyperstor-gw` | storage nodes, or nodes chosen as gateways | NVMe-oF target (11-frontends.md §11.2) |
| `libhyperstor-gpu` | inside applications | Native GPU-direct client (12-gpu.md §12) |
| `hyperstor-s3` (later) | any nodes, behind a load balancer | S3 gateway (14-s3.md §14) |
| filesystem metadata servers and clients (later) | see 00-filesystem.md | distributed filesystem (D37) |

The client library (`hyperstor-client`) is one crate used by
`hyperstor-vhost`, `hyperstor-gw` and `libhyperstor-gpu`. It holds a
cached cluster map, a volume lease, connections to storage reactors, and
the request splitting and retry logic (10-volumes.md §10.1).

**Ports:**

| Port | Protocol | Between |
|---|---|---|
| 8849/tcp | D5 protocol | map service: storage nodes and clients → `hyperstor-meta` (D69) |
| 8850/tcp | gRPC over mTLS (connectrpc, D51), management network | cluster API: `hsctl`, glidex, `hyperstor-mgmt` → any `hyperstor-meta` member (D69) |
| 8852/tcp | HTTPS | browsers and `hsctl` → `hyperstor-mgmt` (D59) |
| 8853/tcp | HTTPS, mTLS, management network | metrics and health, on each daemon (D58, D59) |
| 8851/tcp | Raft over mTLS | `hyperstor-meta` members |
| one port per reactor, recorded per device in the map (D39) | D5 protocol (TCP, and RDMA connection setup) | clients ↔ storage nodes, storage ↔ storage |
| 4420/tcp | NVMe/TCP and NVMe/RDMA (rdma-cm port) | hosts → `hyperstor-gw` |
| 8009/tcp | NVMe-oF discovery | hosts → `hyperstor-gw` |
