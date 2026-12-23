# Introduction

Hyperstor is a sharded, distributed storage system written in Rust. It
stores data on many storage nodes, keeps two or three copies of every
piece, and keeps serving reads and writes when a node fails. It is built
for [glidex](https://github.com/CMKL-APEX/glidex) clusters and also runs
on its own.

> **Early implementation.** Hyperstor is not ready for production data.
> Today it provides replicated block volumes over TCP, used through a
> Rust client library, as virtual machines' disks over vhost-user-blk,
> or, for testing, as Linux block devices through ublk; objects through
> an S3 gateway; and files through hsfs, a distributed POSIX filesystem
> that is new and not yet for production; with failure handling,
> snapshots and clones, tenants and realms, and tools to install and
> manage a cluster. There is no front end for remote hosts yet (NVMe
> over TCP). The data path between clients and storage nodes can
> authenticate with the cluster's certificates and encrypt on untrusted
> networks, but an upgraded cluster starts with that off
> ([Authenticated connections](admin-guide/managing.md#authenticated-connections-on-the-storage-network)).
> See [Status](status.md) for what is built and what comes next.

## What it does today

- **Replicated pools.** Data is split into chunks, and each chunk is
  written to two or three storage nodes in different failure domains
  (devices, hosts or racks). A write returns once every copy has it.
  Pools are made, changed and deleted while the cluster runs, on the
  device classes they name (`nvme`, `ssd`, `hdd`, or your own); their
  placement groups are split as devices are added, and a pool can be
  given more or fewer copies.
- **Cache pools** keep one copy of data that can be recomputed: a failed
  device's data is lost instead of recovered. Expiry and eviction are
  not built yet.
- **Devices at run time.** Devices are added to and removed from running
  nodes. Each device gets data in proportion to its size. A device past
  its `full` threshold refuses new data, while overwrites and deletes go
  on, so space can always be freed.
- **Its own storage engine.** Each storage device is driven directly
  through Linux io_uring, with checksums on every 4 KiB block, crash
  recovery, and a device format that notices damaged, lost and
  misplaced writes rather than returning them.
- **Failure handling.** The map service notices when a node stops
  answering, moves its work to other nodes, and refills a node when it
  comes back with only what it missed. A short reboot moves no data, and
  a node that keeps going down and up is held down. A failed device, or a
  replica too slow to answer, is replaced at once. A background scrub
  compares the copies and repairs one that is damaged or differs.
- **A replicated map service.** Three or five members keep the cluster
  map with Raft, so losing one doesn't stop the cluster. Members are
  added and removed while it runs, and a storage host can become one.
- **Volumes** with one writer at a time: a client attaches a volume by
  holding its lease, and one that dies is fenced off when another takes
  the volume over. Each attached volume is fenced on its own, so taking
  one volume from a client leaves its others alone.
- **Snapshots and clones.** Crash-consistent snapshots of one volume or
  of a group at one instant, instant clones and rollbacks, and snapshot
  deletion that moves no data. Deleted volumes and snapshots go to a
  trash first.
- **Virtual machine disks.** `hyperstor-vhost` serves volumes to the VMs
  of a host over vhost-user-blk. VMs boot from them under Cloud
  Hypervisor and QEMU, and restarting the service keeps their disks.
  It runs a reactor on each NUMA node, on the CPUs glidex keeps for the
  host, and serves each disk from its VM's node; a latency-critical VM's
  disk can be polled rather than woken.
- **Block devices for testing.** `hyperstor-ublk` serves a volume as
  `/dev/ublkbN`, for `mkfs`, `mount` and fio.
- **An S3 gateway.** `hyperstor-s3` serves buckets and objects over S3's
  HTTP API: signed requests, multipart uploads, copies, conditional
  requests, path-style and virtual-hosted addressing. Its index lives in
  key-value ranges on the same pools.
- **Tenants and realms.** Volumes and buckets belong to tenants, and
  each bucket's objects and bytes are counted. Realms group tenants,
  pools, hosts and S3 gateways, and roles can be granted on one realm
  only. Quotas and fair share between tenants are not built yet.
- **Networks.** A cluster can name its data networks (a subnet each);
  nodes serve each device on them and clients pick theirs, keeping
  storage traffic off the control network.
- **A distributed filesystem (new).** hsfs keeps its metadata in
  key-value transactions, served by stateless metadata servers, and its
  file data striped over the pools. Hosts mount it through FUSE over
  io_uring, and `hyperstor-vhost` gives it to VMs over virtio-fs. Locks
  hold across hosts and VMs; snapshots, rollback, clones, child
  filesystems, usage and quotas are built ([hsfs](reference/hsfs.md)).
- **Datasets.** Volumes, buckets and filesystems are named
  `tenant/project/name`, with properties inherited from their tenant
  and project.
- **Deduplication** of cold volume data, turned on per pool
  ([Deduplication](admin-guide/pools-and-devices.md#deduplication)).
- **A client library** for Rust programs to read and write volumes, with
  a read cache that the clones of one image on a host share.
- **Administration.** `hyperstor-install` installs a trial cluster on one
  host, or a cluster across hosts that join with single-use tokens.
  `hsctl` and a web UI manage it, with people's logins (a
  password or an identity provider), roles, an audit log, and long
  operations such as draining a node. Clusters are
  [upgraded](admin-guide/upgrading.md) one host at a time while they run.

## What is planned

NVMe over TCP and RDMA, erasure coding, GPU-direct storage, hard-disk
pools with flash log devices, expiry and eviction in cache pools,
quotas and fair share between tenants, S3 over RDMA, and the rest of
hsfs (send and receive, NFS), all on the same object layer. The
[Status](status.md) page lists the milestones.

## How this documentation is organized

| Part | For | Contents |
|---|---|---|
| [Quick start](quick-start.md) | Everyone | A three-node cluster on one machine, in a few minutes |
| [Concepts](concepts.md) | Everyone | Nodes, pools, placement groups, volumes and the map |
| [User guide](user-guide/index.md) | Developers who store data in Hyperstor | The ways in, the client library, what it guarantees, its errors |
| [Administrator guide](admin-guide/index.md) | People who install and run clusters | Installation, planning, managing a cluster, the services, failures |
| [Developer guide](developer-guide/index.md) | People who work on Hyperstor, or want to know how it works | Architecture, algorithms, design trade-offs, performance, comparison with other systems |
| [Reference](reference/index.md) | Both | Every command-line option, the cluster file and the cluster API |
