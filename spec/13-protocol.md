# Internal protocol and transports

Messages, and TCP, RoCEv2 and InfiniBand transports. Part of the hyperstor design; sections keep their numbers across documents, so `§N` in one document is the same section everywhere (see [README.md](README.md)).

## 13. Internal protocol (D5)

### 13.1 Messages

- **Framing.** Every message is a fixed header:
  - magic, version, message type and flags;
  - request id, header length, payload length;
  - CRC32C of the header.

  Then a typed header body, encoded little-endian with a fixed layout
  and no general-purpose serializer, then the payload.
- **Every request to a PG names its target**: pool, PG, map epoch, PG
  epoch, and the lease identity it acts under (D150; 0 for none), 32
  bytes.
- **Messages:**

| Group | Messages |
|---|---|
| Session | `Hello` (version range, identity, reactor wanted), `Ping` |
| I/O | `Read`, `Write`, `WriteZeroes`, `Discard` |
| Replication | `Repl`, `ReplAck` (with a read-lease grant) |
| Volume metadata | `ObjGet`, `ObjCas`, `LeaseAcquire` (with the holder's label, D153), `LeaseRenew`, `LeaseRelease`, `LeaseDelegates` (D151), `Quiesce`, `Resume`, `Notify` |
| Peering and recovery | `PeerQuery`, `PeerInfo`, `PushOps`, `BackfillScan`, `BackfillObjects` |
| EC | `LogAppend`, `FragmentWrite`, `FragmentRead` |
| Errors | `StaleMap{current}`, `NotPrimary{epoch}`, `Blocklisted` (the client instance), `Fenced` (the lease identity, D150), `CasConflict{version}`, `NoSpace`, `Checksum`, `Busy{retry_after}` |

- **Versions.** `Hello` agrees on the highest version both sides speak.
  Each release speaks its own version and the one before, so rolling
  upgrades work node by node (15-operations.md §18.4). The exception is
  version 2 (lease identities), which replaced 1 at once (D152).
- **The header's version is the frame's, not the protocol's** (I311):
  every header says 2, the layout since D150, whatever version `Hello`
  agreed; a peer refuses a frame whose header version it doesn't read.
  A new message is negotiated through `Hello` and sent only to peers
  that answered a version that has it (`Host`, version 3, D261).
- **TLS on a connection** (version 8, D373, D376, I445). `StartTls`, right
  after `Hello`, answered `StartTlsOk`: the next bytes both ways are a
  TLS 1.3 handshake, after which each side sends `close_notify` and
  frames go on in plaintext (30-data-path-tls.md §33.3). A peer without
  an identity, or in a cluster whose mode is `off`, answers `Error`.
- **Sessions that stay encrypted** (version 12, D406, D407, I460).
  `StartTlsOffer { encrypt }` in place of `StartTls` to a peer of
  version 12, answered `StartTlsEncrypted` when either side's map says
  the address is encrypted: the handshake's session then stays, in
  kernel TLS (30-data-path-tls.md §33.11).
- **Transactions** (version 13, D428, D431, D446, I495;
  32-kv-transactions.md §35). `Timestamps { count }` to the map service's
  leader, answered `TimestampsOk { first }`. `Lookup` with a read
  timestamp (its own kind) marks the range object read at it. In
  operation lists, `AssertKvEmpty { from, to }`, `AssertReadsBefore { ts,
  token }` (refused with `ReadAfter`, code 15, and the token) and
  `ForgetReads`, all decided by the primary and never sent to replicas.
  Sent only to a peer of version 13; `ForgetReads` is left out for an
  older primary, which served no timestamped reads.
- **Sessions moved to RDMA** (version 14, I505). `StartRdma`, once the
  session is set up (`Hello`, and TLS where the cluster has it) and
  before any request, to a storage node of version 14: the caller's
  queue pair number, first packet number, LID and GID, the chunks it
  lets the answerer have outstanding, and the largest chunk it takes.
  Answered `StartRdmaOk` with the answerer's own, after which frames
  both ways go by the queue pairs (§13.2) and the connection stays
  open, idle; or `Error`, after which they go on as before. A session
  that stays encrypted isn't moved: a queue pair's bytes aren't
  encrypted (D405). The map service answers `Error` and never asks:
  control traffic stays on TCP (D206). A caller asks, and a storage
  node agrees, only where the map lists `ib` or `roce` for the network
  of the address the caller dialled (§13.2; 26-networks.md §29.3, I525,
  I575); the queue pairs then send in that network's traffic class
  (D31): its service level on InfiniBand (I526), its DSCP value and
  PFC priority on RoCE (I576).
- **The path MTU of a moved session** (version 32, D581, I657). Between
  peers of version 32, `StartRdma` and `StartRdmaOk` end with the
  sender's port's active path MTU in bytes (a `u16`: 256, 512, 1024,
  2048 or 4096), and both queue pairs use the smaller. Left out for an
  older peer, which refuses bytes it doesn't know; each end then uses
  its own port's, as before. Why: queue pairs whose MTUs differ fail at
  the first large message.
- **Large payloads on a moved session** (version 15, D13, I524). Between
  peers of version 15 a chunk's first eight bytes also say how many of
  the peer's named buffers this end has read, and, in a frame's first
  chunk, how many buffers it names (address, length and key, 16 bytes
  each) for its answer and how many hold its payload, or that its
  payload was written into the buffers its request named. Only a
  session's caller names buffers and only its answerer reads or writes
  them (§13.2): a request's payload is read from the caller's buffers,
  and the payload of an answer to a `Read` or a `ReadAt` is written
  into the buffers that request named. A frame that names none goes in
  chunks as before, as do all frames to a peer of version 14.
- **hsfs metadata servers** (version 16, D468, D475, I566). A server's
  `FsHeartbeat { id, addr }` to the map service's leader every 3 s,
  answered `Noted`, or `Error` with `Unavailable` while a storage node
  that is up speaks an older version: the map lists servers (format 29)
  only once every node reads it. A client's `FsCall`, after `Hello`, TLS
  and `Host` as to a storage node, carries one metadata request in its
  payload, `hyperstor-fsmeta`'s encoding (`wire`), and is answered
  `FsReply` with the answer in its payload, or `Error` (`Blocklisted`
  for a blocklisted client). A server answers nothing else but `Ping`,
  and storage nodes answer `FsCall` as unknown.
- **Files' data versions** (version 17, D483, I570; 29-hsfs.md §32.5).
  `FsWrite { to, key, off, crcs, version }` writes a file chunk under
  the file's data version; its primary refuses it with `Truncated`
  (code 16) once the fence of the chunk's segment and stripe slot is
  newer, and with `Unavailable` while a fence at that version is
  cutting. `FsFence { to, key, version, from }`, from a metadata server
  (`fsmeta` role), to the primary of one slot's PG: it takes the
  version, drops the file's chunks of that segment in the PG past byte
  `from`, and is answered `ExecOk` once done. Sent only to a peer of
  version 17. From version 18, `FsFence` may end with `end`: only the
  file's bytes in `[from, end)` are dropped, a punched hole (D507,
  I588); sent with it only to a peer of 18, and without it for a cut
  to the file's end.
- **Capabilities** (version 7, D363, D371, I442). `Capability { sealed }`,
  after `Hello` and `Host`: a sealed capability the connection keeps,
  answered `Noted`, or `Error` with `Denied` (code 14) and why it doesn't
  open. In a pool that requires capabilities, a client's request on an
  object the connection holds none for is answered `Denied` too.
- **Checksummed writes in operation lists** (version 4, D279, I323).
  `WriteCrcs { off, data, crcs }` is a write with the CRC32C of each
  4 KiB block, taken by the writer (the S3 gateway, as it cuts a chunk).
  The primary checks them on arrival, its engine stores them as given,
  and each replica checks them again; a mismatch is `Checksum`. A
  storage node greets its peers with `Hello` too, so a primary sends
  replicas of version 3 plain writes, and a client whose primary
  refuses the list as malformed (version 3) sends it once more plain.
- **Dedup's references** (version 21, D505, I605; 34-dedup.md
  §37.10.4). A `Read` or `ReadAt` from a client that said version 21
  in its `Hello`, whose blocks include some in content objects, is
  answered `ReadRefsOk { crcs, sources, refs }` (kind 126): as
  `ReadOk` or `ReadAtOk` (`sources` empty for a `Read`), the referenced
  blocks zeros in the payload and their CRCs the references', and each
  reference `{ at, domain, content, offset, crcs }`: from block `at` of
  the read, the blocks of content object `(domain, content)` (namespace
  8, in the pool read) from `offset` of its unit. The client reads them
  there and checks them against the CRCs. Any other reader, and a
  client of an older version, gets the data: its node reads the content
  objects for it. `Refer { off, domain, content, offset, crcs }` (op
  22) in an operation list converts blocks to a reference, and
  `AssertRevision(r)` (op 23) holds it to the revision a dedup pass
  read; only a primary of version 21 is sent them. `DedupLookup { to,
  domain, ids }` (kind 127), node to node: a pass asks the primary of
  the PG holding content objects what it knows of each content id, with
  a hash of where its unit is; answered `DedupLookupOk { answers }`
  (kind 128), per id `new` (0), `seen` (1, a unit elsewhere was) or
  `present` (2) (I609). The map's format 31 carries pools' dedup
  setting, only while a pool has it on. `DedupSweep { pool, pgs }`
  (kind 129, version 24), a PG's primary to the map service's leader:
  the PGs it scanned and marked for a sweep, as (PG, PG epoch, PG
  count, sweep); answered `DedupSweepOk { running, complete }` (kind
  130) with the pool's running sweep and the last complete (D494,
  D536, I614). From version 25, `DedupLookup` may carry `from`, its
  chunk version's name and version, appended, sent only to a node of
  25; and `DedupConvert { to, name, version }` (kind 134), a content
  PG's primary to the primary of that chunk's PG once another unit
  stored the content, answered `DedupConvertOk` (kind 135): the chunk is
  read again at the next pass. The map's format 32 carries pools' dedup
  rounds and rates, only while one isn't the default (D546, I621).
  From version 26 (D555, I625), `DedupSweep` carries `bytes`, appended
  and sent only to a leader of 26 (always then, empty for an ask): per
  PG reported, bytes its reference runs name and bytes of its own
  content objects; such a node is answered `DedupSweepOk` with `pool`
  appended: what the last sweep measured (bytes referenced, bytes in
  content objects, if it did) and whether the pool is swept with dedup
  off. `DedupUndo { to, max_bytes }` (kind 136), the map service's
  leader to a PG's primary, for `UndoDedup`: rewrite up to `max_bytes`
  of what the PG's reference runs name into blocks of their own;
  answered `DedupUndoOk { rewritten, left }` (kind 137), `left` the
  bytes its reference runs still name.
  From version 34 (D601, I683), `Referring { to, after }` (kind 144), a
  PG's primary to a member: the content objects its copies refer to,
  from the first object after `after`; answered `ReferringOk { next }`
  (kind 145), its payload each object's key and its content as (domain,
  id), with `next` the object to go on from if there may be more.
- **hsfs quotas** (version 29, D558, D561, D569, I640; 29-hsfs.md
  §32.12). The map's format 33 carries the filesystems over a `quota` or
  `refquota`, by id, only while there are any. `FsBeat { id, addr,
  rooms }` (kind 138), sent in place of `FsHeartbeat` to a map service of
  29, names the version of what `df` shows that the server holds; it is
  answered `FsBeatOk { map_epoch, version, rooms }` (kind 139), with each
  filesystem's `FsRoom { fs, referenced, avail }` only when `version`
  isn't the one named, or as `FsHeartbeat` is. In `hyperstor-fsmeta`'s
  encoding, `Statfs` (36) is answered `Statfs { referenced, avail, files }`
  (15), and `EDQUOT` (122) refuses what grows a filesystem over a quota.
- **Dedup's sweep rate with dedup off** (version 30, D570, I641;
  34-dedup.md §37.10.6). The map's format 34 carries, per pool with
  dedup off, the rate its sweeps write at, only while one has a rate
  other than the default. No new message.
- **Owners of ids** (version 31, D591, I660; 29-hsfs.md §32.13).
  `FsOwner { name, groups }` (kind 140), from a metadata server to the
  map service's leader at a mapped mount, is answered `FsOwnerOk {
  extents }` (kind 141), each (guest start, stored start, length), or
  `Denied` for no such owner or a group that can't be shared. In
  `hyperstor-fsmeta`'s encoding, `MountMapped { readonly, checked,
  resume, owner, groups }` (37) is answered as `Mount`.
  `FsIdmap { tenant, project, fs }` (kind 142, D590, I666; no version of
  its own, as an older map service refuses it safely), at a mount that
  doesn't say whose its ids are, names the filesystem and its parents, the
  nearest first; `FsIdmapOk { required }` (143) says whether
  `idmap=required` holds there. An older map service answers `Invalid`:
  none is set. `Reopen { ino, read, write }` (38) takes up an open of an
  earlier process of a mapped mount's (D594), `Close` with whether it read
  is 39, and `MountPassthrough` (40) is `Mount` that says its ids pass as
  they are.
- **Security** per D25.

### 13.2 Transports (D30)

- **One transport layer.** The reactor talks to a `Transport` trait with
  two implementations, TCP (io_uring sockets) and verbs (rdma-core).
  The messages of §13.1 are the same on both. A libfabric
  implementation can be added behind the same trait (D30).
- **Networks and transports in the map.** Each network a node is on
  lists its address and the transports it offers there: `tcp`, `roce`
  (RoCEv2, with GID index and traffic class) or `ib` (with GID, LID and
  partition key). A sender uses RDMA to a peer when both have it on a
  common network and TCP otherwise, so a cluster can mix InfiniBand
  storage nodes with Ethernet-only compute nodes. A network is on one
  fabric: it lists `ib` or `roce`, not both. On RoCE each end uses the
  RoCE v2 entry of its port's GID table that holds its address on the
  network, and reaches its peer by the GID the peer sent (I575).
- **Connection setup.** Every connection starts with the authenticated
  TCP session of D25 (over IPoIB on an InfiniBand-only fabric). The two
  sides exchange queue pair numbers, GIDs and receive-buffer credits over
  it, then move to the queue pair. The TCP session stays open, idle, to
  carry a clean close and to detect a dead peer.
- **Queue pairs** are reliable connected (RC). A reactor posts receive
  buffers to one **shared receive queue** for all its queue pairs, so
  memory doesn't grow with the number of peers. **Later:** on mlx5
  devices, dynamically connected (DC) queue pairs let one queue pair
  reach every peer, which removes per-peer queue pairs altogether.
- **No reliance on order.** Every message carries what its receiver
  needs to place it: request ids for replies, PG sequence numbers for
  `Repl` (09-replication.md §8.1). A reply that covers an RDMA write is sent only after
  that write has completed at the target (on libfabric, with
  delivery-complete semantics). The protocol then also runs on
  transports that deliver out of order, such as UET's unordered mode
  (D30).
- **Payloads:**
  - messages up to the inline limit (typically 256 bytes) go as inline
    `SEND`s;
  - other headers go as `SEND`s from the reactor's registered buffers;
  - data moves by RDMA operations that only the server starts: for a
    read, the server writes into the client's buffer; for a write, the
    server reads from it. The client names its buffer by address,
    length and rkey. No server rkey ever leaves the server (D13).
  - **the payload region** (I553; off unless a process asks for one,
    `HS_PAYLOAD_ARENA_MB`): a process may put the payloads it sends and
    receives in one region of memory that each side of its transport
    registers once. Data then moves from and into the buffers that
    already hold it, with no copy through the transport's own: a node
    plans a client's read into a piece of the region and writes the
    answer from there; a server reads a write's payload into a piece,
    which the engine writes from and a primary lends on to its replicas
    as it is. Only buffers asked for by name are pieces (a client's
    read, a payload being received). A payload takes a piece of the
    smallest size that holds it, and the allocator's memory when none of
    that size is free. The region is no more reachable than the
    transport's own buffers: it is registered for local use, and lent
    only through a window bound for one session onto one piece. A
    calling side registers it for its windows alone, so one whose device
    binds none registers nothing (I565). A read's answer still lands in
    a buffer of the client's transport and is copied out of it.
- **Flow control** is by credits. Each side grants the other a number of
  receive buffers at setup and returns credits in every reply. A sender
  without credits queues, so receivers never see receiver-not-ready
  retries.
- **Several ports.** A node with more than one RDMA port (or several
  NICs, one per NUMA node) lists each as its own address. A reactor
  uses the port on its own NUMA node. Replaced by D207
  (26-networks.md §29.5): each reactor lists endpoints ranked by
  closeness to its device, and senders choose among them per I/O
  (26-networks.md §29.6).
- **Port roles and traffic classes** (D31; amended by roles as leases
  from the fabric reconciler, D209, and the per-host GPU NIC default,
  D211, in 26-networks.md §29.8 and §29.10):
  - each port has a role, `storage`, `compute` or `converged`. The
    installer proposes `compute` for ports that sit under the same PCIe
    switch as a GPU, and `storage` for the others; the operator
    confirms;
  - each network has a traffic class for hyperstor: a DSCP value and PFC
    priority on RoCE, a service level on InfiniBand. Hyperstor sets it on
    every queue pair;
  - hyperstor uses `storage` ports. It uses `converged` ports with its
    traffic class. It uses a `compute` port only for GPU-direct on a host
    whose policy is `gpu_nic: rail`, and then with its traffic class.
    The default policy is `gpu_nic: storage`: GPU-direct goes through the
    storage NIC, at the cost of a hop through the CPU's root complex
    instead of the GPU's PCIe switch;
  - the readiness check warns when a `converged` or `compute` port has
    no separate traffic class for hyperstor, or when the class's PFC
    priority isn't lossless on the NIC. As built (I589): the `class`
    and `pfc` lines of `hyperstor-install check`
    (19-administration.md §23.4.1), for each of the host's RDMA ports
    that is on a network listing `ib` or `roce`. A class is the
    network's own when it isn't the default one: a service level other
    than 0, or a DSCP value or PFC priority other than 0. PFC is read
    with `dcb pfc show`.
- **NVIDIA SHARP.** Hyperstor doesn't use in-network reduction:
  - SHARP's operations (sums, minimum and maximum, bitwise operations)
    can't compute Reed–Solomon parity, which needs Galois-field
    arithmetic; only single-parity XOR would fit, and EC pools need
    `m ≥ 2`;
  - replication needs reliable point-to-point transfers, which SHARP
    doesn't provide;
  - SHARP trees are set up per job for a fixed group of members, and
    switches hold few of them at a time.

  On an InfiniBand fabric where the aggregation manager (`sharp_am`)
  runs, hyperstor's service level must differ from the ones SHARP and
  NCCL use. The subnet manager should then map it to its own virtual
  lane, so collectives and storage don't queue behind each other. The
  host can't read the switches' SL-to-VL tables, so this is an
  installation step, with a readiness warning when hyperstor's service
  level equals the one in the host's NCCL or SHARP configuration
  (`NCCL_IB_SL`, `SHARP_COLL_*`). As built (I589, I600): the `class`
  line warns when the level equals `NCCL_IB_SL` in the checker's
  environment, `/etc/nccl.conf`, the file `NCCL_CONF_FILE` names, or
  `/etc/environment`. SHARP's level isn't read: its documentation names
  no setting for it on a host, so comparing it stays a step by hand.
- **Fabric requirements** (RoCEv2): a lossless traffic class (PFC) or
  ECN with DCQCN congestion control, consistently on NICs and switches.
  The node's readiness check (as in host-topology §5) reports, per RDMA
  device: the link layer, MTU, the RoCE mode and GID table, the PFC and
  trust settings of the NIC, and whether ECN is on. A mismatch is a
  warning, not a refusal, since switches can't be checked from the host.
  On InfiniBand it checks the port state, the subnet manager and the
  partition key. As built (I589): the `rdma` line gives each device's
  link layer and state, with the netdev's MTU on Ethernet (the RDMA
  path's is smaller) and the subnet manager's LID and the first
  partition key on InfiniBand.
  Not yet: the RoCE mode and GID table, the trust settings and ECN.
  Of the GID table, one case is checked (I643, #678): where a RoCE
  network's address is on a netdev that is itself a port of another
  device (a Linux bridge that is a port of an Open vSwitch bridge), the
  address's RoCE v2 GID is on that netdev, and the kernel finds a
  peer's link address through it. ARP replies go to the device it is a
  port of, so it learns no neighbour and connections fail as their
  queue pairs are set up. The `neighbour` line warns when that netdev
  has no neighbour entry in the network's subnet, as
  `ip neigh show dev` prints them. A bridge, a bond and Open vSwitch
  are taken as such devices; a VRF leaves its ports their ARP
  replies, and a port of one has no line.
