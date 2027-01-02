# Hyperstor: notes for coding agents

Hyperstor is a sharded, distributed block, object and file store in
Rust, built for [glidex](https://github.com/CMKL-APEX/glidex) nodes and
usable without them. Read `spec/README.md` first, then the status line
of `spec/03-overview.md` and the decisions in `spec/04-decisions.md`; the
design is split by topic, with section numbers kept across files.

## Where things stand

- **Implemented:** HS0, HS1 and HS2 on `main`,
  including dense maps, peer reports, cache pools without expiry or
  eviction, peering, delta recovery and light and deep scrub by content
  digests, and the replicated map service (3 or 5 members on
  `glidex-raftstore`), atomic operation lists on objects, and volume
  headers in the `.meta` pool (create, list, expand, delete), volume
  leases (attach, detach, renewals), the blocklist and forced takeovers,
  down and out, failed devices and slow replicas, a primary repairing
  its own copy, and the in-process fault rig; volumes as ublk block
  devices (`hyperstor-ublk`, our own ublk on the reactor); snapshots,
  clones, rollback (in place to the newest snapshot), flatten and
  consistency groups, in the client library, the API and `hsctl`,
  and, in part, the host read cache (HS4, I134); paged checkpoints that write only the
  pages changed (D105); the first part of AD0 and AD1: the cluster API on the map
  service over mutual TLS with roles and stable error reasons,
  `hsctl` (checked against every RPC of the protos), join tokens
  (replicated through Raft) for storage hosts and map service members
  with certificate renewal over the API, an encrypted backup of the root
  CA's key, drains as operations, and `hyperstor-install` with host
  checks, an all-in-one trial cluster and `--join`; in AD2, people's
  password and OIDC logins to `hyperstor-mgmt` (sessions, API tokens,
  Cedar roles with step-up, the first administrator's claim, the cluster
  API on their behalf, named in the map service's audit), and
  `hsctl --mgmt` with a person's token, and the React web UI on
  `@glidex/ui-kit` with browser tests; in HS3, `hyperstor-vhost` (volumes
  as VM disks over vhost-user-blk, staged through its control socket; VMs
  boot from them under Cloud Hypervisor and QEMU), with each attached
  volume fenced on its own and D33's delegates (D150–D153); HS11,
  `hyperstor-kv`'s ranges (tables, one-row batches, scans, splits and
  merges by each range's primary, the deletion queue, leftover ranges;
  25-kv-ranges.md §28); HS11b K1 and K2, transactions in one range and
  across ranges (the leader's timestamp oracle, primaries' read marks,
  prewrite and the primary's commit, resolving locks; 32-kv-transactions.md
  §35, D446, D466), and K3, old versions collected below the safe point,
  held back by named holds (D512–D516, I596); HS14 H2a, hsfs's metadata core (`hyperstor-fsmeta`,
  a library on those transactions: every namespace operation and POSIX's
  permissions; 29-hsfs.md §32.4, D467–D471), and the first part of H2b,
  filesystems as datasets made by the map service (D472–D474, I545),
  then sessions and open files in the metadata (I546), and the metadata
  servers, their protocol and their place in the map (I566), with
  sealed capabilities, join tokens and the installer (I567); H2c and H2d,
  file data, mounts over FUSE over io_uring and `mount.fuse.hsfs` (I569–I574); H2e, hsfs for VMs over virtio-fs from `hyperstor-vhost`
  (D487–D490, I579); advisory locks across hosts and VMs
  (F7, D498–D502, I585), and fallocate's punched holes through fences
  (D507, I588); in H3, crash-consistent filesystem snapshots, listed and mounted read only (D508, D510, I595), and deleted, their data freed by the metadata servers (D519–D522, I603), and live rollback to the newest snapshot (D523–D526, I607), and clones of snapshots, chained, in any project of the tenant (D528–D531, I611), flattened live (D532–D535, I612), and child filesystems (D537–D540, I620), served to VMs as submounts of one virtio-fs device (D551, D554, I626); the web UI's Filesystems page (D547–D550, I624); dedup: blocks of zeros dropped at the primary (D491, I581), DD0 and DD2 of content-addressed dedup (I604–I606, I614), and DD1 and DD3 partly (I609, I615, I621, I625, I628, I629; 34-dedup.md §37.10.9); HS20, the data path's mutual TLS, stages T0–T3 (I444, I445, I450, I451, I453–I455, I460; fixes I591, I630); HS12, the S3 gateway; most of HS15 (tenants, realms and projects, space per volume and bucket; not fair share); HS19's stages 3 and 4 (the fabric reconciler, orchestrators' claims); AD3; AD5, people from glidex directories; and most of HS6, RDMA over RoCEv2 and InfiniBand. `spec/01-implementation-notes.md` has
  what was built, the decisions taken while building it (I1…), what to
  discuss with the owner, and bugs the tests found;
  `spec/02-benchmarks.md` has the measurements.
- **Settled with the project owner:** D1–D19, D38–D55, D61–D68, D69–D126, D127–D144, D147–D149, D150–D153, D154–D202, D214, D218–D230, D234, D235, D243–D275, D283, D286, D359–D404, D420, D421, D423, D424, D425–D432, D446, D465, D466, D467–D476, D478–D490, D498–D511, D512–D518, D519–D522, D524–D526, D527, D528, D532, D536, D547–D554, D556–D559, D565, D577–D585, D590–D594 and D27 in 04-decisions.md, and the
  choices behind D28–D31 and D34–D37; I427, I430, I596 and I603 (I425 retired by
  D355) and host checks G60 and G61.
- **Open for the owner's review:** D20–D26, D28–D37, D56–D60 and D66's merge
  rule, D145, D146, D477, D523, D529–D531, D533–D535, D537–D540, D560, D561, F1–F12 in detail, I1–I78, I80–I243, I246, I247, I249, I253, I254, I255, I256, I257, I259, I260, I261, I262, I263, I264, I265, I267, I268, I269, I271, I272, I279, I280, I292, I416, I439, I440, I441, I442, I443, I444, I445, I495, I538, I541, I545, I546, I566, I567, I569, I570, I571, I572, I573, I574, I579, I585, I588, I595, I607, I611, I612, I614, I615, I620, I621, I622, I624, I626, I632, I639, I640, I660, I666, I681, I690, I520 (format 6 as built: the whole index rebuilt on conversion, index scrub; D452, D453), every host check (G1–G46, G62–G69,
  FG1–FG2), and points 97–103 (the engine's layout and AI workloads) and
  128–137 (S3 sooner) of `spec/05-decision-log.md`. Pools and devices at
  run time (`spec/24-pools-and-devices.md`, D163–D176, D184, D186–D188)
  are built through PG splits and the autoscaler (stage 5).
- **Next:** reading the index off the reactor, R4 of 33-index-io.md
  (commits' pages prefetched; R0–R3 are built, I535, I539, I542, I543);
  the rest of §11.1 (reactors per NUMA node, partly built; adaptive
  polling is done, D293, I359); zone or FDP placement for write-once pools (D105, G23);
  the pilot's devices converted to the on-device index (HS22, D43, D44; built and opt-in, its final
  layout format 6, D452, D453), on the owner's go; cache-pool expiry and eviction and priority classes
  (HS10b, D45, D46).
  Administration (installer, API, CLI, UI, security) is designed in
  `spec/19-administration.md`, milestones AD0–AD5; AD3 (trash, audit, long
  operations) and AD5 are done; next there: the rest of AD4, storage
  administration in glidex, partly built (I401); operations streamed through mgmt (I166).
  Installing on whole devices waits for a storage test host.

## Design work

- **Resolve design questions before drafting.** When a choice is the
  owner's to make, ask, with options and a recommendation first, rather
  than picking silently. Record the answer as a numbered decision.
- **Decisions** (`D…` in 04-decisions.md, `F…` in 00-filesystem.md) are a table:
  the decision, then *why*. Never renumber them; a dropped decision is
  removed and its number not reused. Decisions you make while drafting
  are marked open for review in the status line.
- **Host checks** (`G…`, `FG…`) are claims to verify on real hardware or
  software before the dependent sections are final. When you aren't
  sure a kernel, driver or library behaves a certain way, write a check,
  not an assertion.
- **Style**, as in glidex's specs: short sentences, plain words, bullets
  and tables, a *why* for every rule. Cite external facts with versions.
- **Cross-references:** `§N` is a section of the same document; names
  of glidex documents (`storage.md S16`, `host-topology.md H7`) refer to
  glidex's `spec/`. When sections move, update every `§` reference and
  leave references into glidex untouched.
- Spec files are `NN-topic.md`, numbered in the order they were written.
  A new spec document takes the next free number (never renumber the
  others) and needs an entry in `spec/README.md` and `spec/SUMMARY.md`.
  Always cite the numbered name (`09-replication.md §8.5`);
  `scripts/spec-check.py` rejects a topic name alone.

## Code conventions

- Rust 2024, rustfmt defaults (`cargo fmt --check`), crates under
  `crates/hyperstor-*` (15-operations.md §18.1).
- Before every pull request, run
  `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo fmt --check`, `cargo build --workspace --release`, then
  `cargo test --workspace --release` (the end-to-end suite runs the built
  binaries and refuses stale ones), `scripts/spec-check.py` and
  `scripts/skills-check.py`. CI
  (`.github/workflows/ci.yml`) runs them all.
- **Track what is built** in `spec/tracking.toml`: each milestone's items,
  their status (`done`, `partial`, `planned`) and the tests that show them
  working. CI fails when a tracked test is renamed, removed or failing,
  or when a `done` item has no test; untracked tests are only listed.
  An item that is a measurement names its section of
  `spec/02-benchmarks.md` instead (`measured`).
  After changing it, regenerate the public status page
  (`scripts/tracking.py status > docs/public/src/status.md`).
- **User-facing changes update `docs/public/`** (docs/README.md): a new
  or changed option of a binary changes its reference page, which CI
  checks against the binary's usage line.
- New behaviour comes with tests; anything that persists data or crosses
  a crash gets a randomized test against a model (see the engine's crash
  test). Anything an operator does (install, manage, fail over, security)
  gets an end-to-end test in `crates/hyperstor-test`, which installs
  clusters from the built binaries into scratch roots; `scripts/e2e.sh`
  runs it, and `--installed` checks a host where Hyperstor is installed. Record measurements in `spec/02-benchmarks.md` with the host and
  the command, and decisions in `spec/01-implementation-notes.md`. To gather
  data for the owner's decisions, use the `collect-decision-data` skill
  (`.claude/skills/`) and `scripts/collect-decision-data.sh`.
- No SPDK or DPDK dependency (D3). The data path is hyperstor's own
  io_uring reactor, with no third-party async runtime; tokio is for the
  control path only.
- FFI (io_uring passthrough, rdma-core verbs, dma-buf) stays in small,
  dedicated modules, and every `unsafe` block has a `// SAFETY:` comment.
- The libraries shared with glidex (`glidex-raftstore`, `-auth`,
  `-authd`, `-tls`, `-topology`, `-trust`) and the UI kit come from
  [glidex-commons](https://github.com/CMKL-APEX/glidex-commons) at one
  release tag (D356); changes to them are glidex-commons pull requests and
  a release, then a repin here (the kit with `scripts/ui-kit-sync.sh TAG`).
- **Skills** for agents are in `.claude/skills/`: `hyperstor-dev` for work
  here, `hyperstor-admin` and `hyperstor-user` for people who run or build
  on Hyperstor. Keep them short and let them point at `docs/public/`.
- License: MIT OR Apache-2.0. Vendored third-party code keeps its own
  license, noted where it lives.

## Working on the host

- Work on a branch in your own worktree or clone; other sessions may be
  using the main checkout. Commit and push only when asked; open pull
  requests against `main`.
- **Track workstreams on the [Hyperstor project](https://github.com/orgs/CMKL-APEX/projects/1)**, not in
  the repository: no shared file for parallel sessions to conflict on.
  Before starting, check the project and `gh pr list` that nobody has
  it. Then take the work's issue (or open one), add it to the project
  with Status *In progress*, Owner (your session's link or your name)
  and Spec milestone (`HS2`, `AD3`, …). PRs say `Part of #N`, the last
  one `Closes #N`. Keep Status current: *Blocked* (say on what, in the
  issue), *In review* while a PR is open, *Merged* once on `main`, and
  *Deployed* when it runs on the pilot, with the commit and date in the
  Deployed field. Progress goes in issue comments.
- Use your own `CARGO_TARGET_DIR`. Never point it at another checkout's
  target directory (such as glidex's): cargo mixes the builds.
- On shared development hosts, build with `-j1` or `-j2` to avoid
  running out of memory.
- Never commit secrets, internal hostnames or addresses, or real
  credentials, in code, specs, tests or logs.
