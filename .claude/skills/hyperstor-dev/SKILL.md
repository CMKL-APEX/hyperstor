---
name: hyperstor-dev
description: Change Hyperstor's own code, specs or docs - find the right crate and spec, follow the project's rules, build and test safely on shared hosts, and get a pull request through CI. Use when fixing a bug, adding a feature, writing tests or reviewing changes in the hyperstor repository. Not for operating a cluster (hyperstor-admin) or building on Hyperstor (hyperstor-user).
---

# Working on Hyperstor

`CLAUDE.md` holds the rules and wins over this page, which is the order
to do things in.

## 1. Before writing code

1. `git fetch`, then a worktree of your own from `origin/main`. Others
   use the main checkout.
2. Check nobody has the work: the GitHub project board and `gh pr list`.
   Take or open the issue, and set its Status.
3. Read the spec section and the notes that built it. `spec/README.md`
   maps topics to files; `grep` the crate's comments for `D…`, `I…`
   and `§` to find why the code is as it is.
4. If the choice is the owner's, stop and ask, with options and a
   recommendation first. Record the answer as a numbered decision.

| Change to | Code | Spec |
|---|---|---|
| Disk format, log, index | `hyperstor-engine` | `08-engine.md`, `33-index-io.md` |
| Replication, recovery, scrub | `hyperstor-daemon` | `09-replication.md`, `28-scrub.md` |
| Dedup | `hyperstor-daemon`, `hyperstor-engine` | `34-dedup.md` |
| Map, placement, pools | `hyperstor-map`, `-placement`, `-meta` | `06-metadata.md`, `07-placement.md`, `24-pools-and-devices.md` |
| Wire messages | `hyperstor-proto`, `-rpc` | `13-protocol.md`, `30-data-path-tls.md` |
| Volumes, snapshots | `hyperstor-client` | `10-volumes.md` |
| VM disks, ublk | `hyperstor-vhost`, `-ublk` | `11-frontends.md` |
| Key–value, hsfs | `hyperstor-kv`, `-fsmeta`, `-fuse` | `25-kv-ranges.md`, `32-kv-transactions.md`, `29-hsfs.md` |
| S3 | `hyperstor-s3` | `14-s3.md` |
| API, CLI, installer, UI | `hyperstor-api`, `-ctl`, `-install`, `-mgmt` | `19-administration.md`, `20-tenants.md` |
| Networks, RDMA | `hyperstor-fabric` | `26-networks.md` |

## 2. While writing

- **Never hold the reactor.** Work that grows with a PG, a table or a
  device goes in slices with a yield between. A long poll delays every
  client of that device, and past the lease the node is marked down.
- **After any `.await`, what you read may have changed.** Assert the
  epoch or revision you decided on in the operation itself; don't go on
  with a fresh copy whose checks you skipped.
- **Mixed versions run together during an upgrade.** A new message or
  field needs a protocol version and is sent only to peers that take
  it. A new map or device format is written only once it is needed, and
  every node that must read it can.
- **Data path:** the io_uring reactor only, no tokio, no SPDK or DPDK.
  Every `unsafe` block has a `// SAFETY:` comment.
- **A bug fix starts with a test that fails without it.** Check that it
  does, by taking the fix out.

## 3. Tests

| Change | Needs |
|---|---|
| Any behaviour | A unit or cluster test (`crates/hyperstor-daemon/tests/cluster.rs`) |
| Persists data, or crosses a crash | A randomized test against a model |
| Something an operator does | An end-to-end test in `crates/hyperstor-test` |
| Performance | An A/B against `main`, alternating (the `collect-decision-data` skill) |

```sh
export CARGO_TARGET_DIR=~/.cache/YOUR-OWN-target       # never another checkout's
cargo test -j2 --release -p hyperstor-daemon --test cluster NAME
```

- Build with `-j1` or `-j2` on shared hosts.
- **Don't run the whole workspace suite or `scripts/e2e.sh` on a host
  that serves a cluster,** or whose disk one does: each starts many
  clusters and saturates it. If unsure which host may, ask.
- End-to-end tests run the built binaries: `cargo build --workspace
  --release` first. Their scratch is `CHECKOUT/target/tmp`, whatever
  `CARGO_TARGET_DIR` says.
- A flaky test is a bug until shown otherwise. Read its log before
  running it again; don't raise a timeout to hide it.

## 4. Keep these in step

| You changed | Also |
|---|---|
| A binary's options | Its page in `docs/public/src/reference/` |
| A cluster API RPC | `hsctl`'s command table, mgmt's `policy.rs` and Cedar schema, `buf generate` in `crates/hyperstor-api` |
| What is built | `spec/tracking.toml`, then `scripts/tracking.py status > docs/public/src/status.md` |
| How something works | The spec section, and a note `I…` in `spec/01-implementation-notes.md` |
| What an upgrade needs | `docs/public/src/admin-guide/upgrading.md` |
| A command, option or path a skill names | `.claude/skills/`; `scripts/skills-check.py` finds them |

`D…` and `I…` numbers are never reused. Take the next free one after
checking `main` and the open branches, again just before pushing.

## 5. Before the pull request

```sh
cargo fmt --check
cargo clippy -j2 --workspace --all-targets -- -D warnings
cargo build -j2 --workspace --release
python3 scripts/spec-check.py
python3 scripts/skills-check.py
python3 scripts/cli-docs-check.py "$CARGO_TARGET_DIR/release"
```

Then the workspace tests, where they may run. Commit and push only when
asked, and merge only on the owner's word. In the pull request say what
you ran, what you didn't, and what failed. No secrets, internal
hostnames or addresses in code, specs, tests or logs.
