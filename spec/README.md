# Hyperstor Design Specification

This directory is the authoritative design reference for Hyperstor, a
sharded, distributed block, object and file store in Rust, built for
[glidex](https://github.com/CMKL-APEX/glidex) nodes and usable without
them.

The top-level `README.md` is a *user* document. Documents here are for
contributors: they capture **invariants**, **contracts between
components**, and **why** the code is shaped the way it is, things a
fresh reader cannot infer just by reading the source.

## How the design is organized

The design is split by topic. **Section numbers are global**: `§8.4` is
the same section whichever document cites it, and a reference to a
section in another document names the file (`08-engine.md §7.3`).
**Decisions** (`D1`…) are all in [04-decisions.md](04-decisions.md), and other
documents cite them by number.

| Document | Sections | What needs consideration there |
|---|---|---|
| [03-overview.md](03-overview.md) | §1, §3 | Scope (in, later, out), processes and ports |
| [18-workloads.md](18-workloads.md) | (own) | The target workloads (agent VMs, inference, agent memory, fine-tuning, RAG) and what each implies; proposed pool semantics and index flavours |
| [04-decisions.md](04-decisions.md) | §2 | Every design decision with its why; D20–D26, D28–D37, D56–D60 and D66's merge rule still open to review |
| [06-metadata.md](06-metadata.md) | §4, §9 | What goes through Raft and what doesn't; `.meta` header objects; volume leases, delegates and the blocklist |
| [07-placement.md](07-placement.md) | §5 | Chunk-to-PG hashing, weighted rendezvous over failure domains, rebalancing, EC shard positions |
| [08-engine.md](08-engine.md) | §6, §7 | Reactors, device back ends, the on-device format, write atomicity and deferral, checkpoints, the transactional key–value store |
| [09-replication.md](09-replication.md) | §8, §15 | Write and read paths, epochs and leases, peering, recovery, backfill, scrub, erasure coding, failure behaviour |
| [10-volumes.md](10-volumes.md) | §10 | Client I/O, snapshots, clones, flatten, QoS |
| [11-frontends.md](11-frontends.md) | §11 | vhost-user-blk, the NVMe-oF target, the host read cache |
| [12-gpu.md](12-gpu.md) | §12 | GPU-direct storage behind cuFile and hipFile, in VMs, alongside NCCL and RCCL |
| [13-protocol.md](13-protocol.md) | §13 | Message framing; TCP, RoCEv2 and InfiniBand transports; port roles and traffic classes |
| [14-s3.md](14-s3.md) | §14 | The S3 gateway and S3 over RDMA |
| [26-networks.md](26-networks.md) | §29 | Hosts with several network ports: networks and endpoints, control apart from data, path choice per I/O, health per network, the fabric reconciler, claims by orchestrators, GPU-direct pairing (stages 3–4 built, 1–2 partly, 5 not yet; D203–D213 settled) |
| [28-scrub.md](28-scrub.md) | §31 | Scrub settings per pool in the map, who may weaken them, each PG's last scrub kept through Raft, health checks, scrubbing on demand and after recovery, the API, CLI and UI (built; D224–D230 settled) |
| [29-hsfs.md](29-hsfs.md) | §32 | Datasets and hsfs: one noun over volumes, filesystems and buckets, inherited properties, the `hsfs` command, the native client's parallel and striped I/O, concurrent-write rules, sealed dataset capabilities, snapshots and clones of filesystems, what crosses clusters, against pNFS (H0 and H2 built, H1 and H3 mostly, usage and quotas not yet; D360–D371 and D467–D471 settled; G62–G66, G77) |
| [30-data-path-tls.md](30-data-path-tls.md) | §33 | Data-path mutual TLS: the handshake after `Hello`, the modes off, allow and require, who may send what by certificate role, certificates on every host, encryption off trusted networks in kernel TLS, stages T0–T3 (built; D372–D380, D382–D386 and D405–D407 settled; G67–G69) |
| [31-csi.md](31-csi.md) | §34 | Kubernetes CSI driver: `hyperstor-csi` in controller and node modes, volumes on storage-network nodes as ublk devices with user recovery, idempotent ids, snapshots, clones and ReadOnlyMany from read-only snapshot attachments, node identities, the image and Helm chart, then Kubernetes on glidex VMs through hot-plugged disks; stages C1–C6 (design; D390–D404 settled; G70–G72) |
| [27-performance.md](27-performance.md) | §30 | Load and drives: per-PG heat and top volumes, device service time, drives' sysfs and SMART (through `hyperstor-smart`), the leader's 15 minutes, the views and the Advisor (built; D218–D222 settled); the background I/O governor (§30.9, D573–D575) |
| [22-nfs.md](22-nfs.md) | §26 | NFSv4.1/4.2 and pNFS for unmodified clients: the metadata server, files layouts, data servers in the storage nodes, stripe groups, fencing, failover (investigation; D127, D129, D130 settled) |
| [15-operations.md](15-operations.md) | §16, §18, §19 | Management API and CLI, crates and units, roles and resources, upgrades, security |
| [19-administration.md](19-administration.md) | §23 | Installer, cluster API, `hsctl`, the management service and web UI, certificates, people's authentication and authorization, trash and audit |
| [20-tenants.md](20-tenants.md) | §24 | Tenant ids on containers, isolation by lease, per-tenant accounting and quotas, two-level fair share |
| [21-federation.md](21-federation.md) | §25 | Sites as a failure domain, asynchronous replication of immutable versions, the global namespace with range homes, cache sources, the federation view |
| [25-kv-ranges.md](25-kv-ranges.md) | §28 | `hyperstor-kv`'s range layer (HS11): tables, rows, range objects, the root, splits and merges, the deletion queue (built; D191, D200–D202) |
| [32-kv-transactions.md](32-kv-transactions.md) | §35 | Key–value transactions (HS11b): snapshot isolation with locks on what a transaction read, transactional tables chosen at creation, versions and locks per key, the leader's timestamp oracle, one-operation commits in one range and two phases across ranges, resolving another client's locks, old versions' collection; stages K1–K4 (K1–K3 built; D425–D432, D446 and D466 settled; G73–G74) |
| [33-index-io.md](33-index-io.md) | §36 | Reading the on-device index off the reactor: what reads it at run time, prefetching against resumable operations (restart on a miss, or an async engine), and a hybrid (restart for read-only calls, prefetch for commits); stages R0–R5 (hybrid chosen: D462–D464; G76; hyperstor#571) |
| [34-dedup.md](34-dedup.md) | §37 | Deduplication: what clones, holes and zero ranges already avoid, zero detection, copies by reference, dedup in a PG or through a content-addressed pool, compression for comparison, and `hsctl dedup-estimate` to measure the gain first (zeros, DD0 and DD2 built; DD1 and DD3 mostly) |
| [24-pools-and-devices.md](24-pools-and-devices.md) | §27 | Devices added to and removed from running nodes, device identity and formatting, classes and class sets, pools made, changed and deleted, PG splits (settled; mostly built on `main`) |
| [16-glidex.md](16-glidex.md) | §17, §20 | The glidex datastore driver and the glidex changes it needs |
| [17-milestones.md](17-milestones.md) | §21, §22 | Milestones HS0–HS22 and AD0–AD5, and host checks G1–G24, G39–G46 (G25–G38 in 22-nfs.md, G47–G53 in 26-networks.md, G54–G55 and G81 in 27-performance.md) |
| [00-filesystem.md](00-filesystem.md) | (own) | The distributed filesystem (outline), decisions F1–F12 |
| [05-decision-log.md](05-decision-log.md) | — | Decision points reviewed with the owner, answers, and points still open with their trade-offs |
| [01-implementation-notes.md](01-implementation-notes.md) | — | What is built, decisions made while building it (I1…), bugs the tests found |
| [02-benchmarks.md](02-benchmarks.md) | — | Hosts, methods, results and findings |

What each milestone delivers, how far it is built and the tests that
show it are tracked in [tracking.toml](tracking.toml), which CI checks
against every test run (`scripts/tracking.py`).

The work under way, who carries it and whether it is merged and
deployed, is on the [Hyperstor project](https://github.com/orgs/CMKL-APEX/projects/1): one issue per
workstream (CLAUDE.md, "Working on the host").

## Conventions

- **File names** are `NN-topic.md`, numbered in the order the documents
  were written (documents split from one at the same time follow their
  section numbers). A new document takes the next free number and never
  renumbers the others; references always name the numbered file
  (`09-replication.md §8.5`). `README.md` and `SUMMARY.md` keep their
  names, which mdBook needs. `scripts/spec-check.py` checks all three.

- **Decisions** (`D…`, `F…`, `I…`) are tables: the decision, then *why*.
  Never renumber them; a dropped decision is removed and its number not
  reused. A decision that changes an earlier one says so in both.
- **Host checks** (`G…`, `FG…`) are things to verify on real hardware
  before the sections that depend on them are final.
- **Milestones** (`HS0`…) list what each step delivers and depends on;
  a milestone added to 17-milestones.md §21 needs an entry in tracking.toml.
- References to glidex documents (`storage.md`, `host-topology.md`, …)
  are to glidex's `spec/` directory (see 03-overview.md).
