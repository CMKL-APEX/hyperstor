---
name: hyperstor-user
description: Store data in Hyperstor from a program, VM or host - choose between volumes, S3 objects and hsfs files, write code with the hyperstor-client Rust library, use an S3 SDK with a Hyperstor gateway, mount hsfs, take snapshots and clones, and handle errors and guarantees correctly. Use when someone is building on Hyperstor or debugging their program's use of it. Not for operating the cluster (hyperstor-admin) or changing Hyperstor's code (hyperstor-dev).
---

# Storing data in Hyperstor

## Choose a way in

| You need | Use | You get from the administrator |
|---|---|---|
| Objects, from any language | S3 (`hyperstor-s3`) | Endpoint, access key, CA certificate |
| Shared files on several hosts or VMs | hsfs (new, not for production) | The filesystem's name, and a host set up for it |
| A disk for a VM | A volume through `hyperstor-vhost`; glidex does this for its VMs | A volume, or a glidex datastore |
| Raw block I/O from a Rust program | The `hyperstor-client` crate | Map service addresses, a pool number |
| A block device for testing | `hyperstor-ublk` | A volume id |

Start with S3 unless something rules it out. A volume has **one writer
at a time**; for sharing, use S3 or hsfs. Remote block devices (NVMe over
TCP) and NFS aren't built.

## S3

```sh
aws --endpoint-url https://HOST:8848 --ca-bundle root.crt s3 mb s3://first
aws --endpoint-url https://HOST:8848 --ca-bundle root.crt s3 cp FILE s3://first/
```

- Use path-style addressing unless the gateway has a domain set up.
- Trust the cluster's root certificate; don't turn verification off.
- Keep the secret in the SDK's credential store or environment, never in
  code. It is shown once, when the key is made.
- Not every S3 feature exists. Check `docs/public/src/status.md` (HS12)
  before relying on one.

## hsfs

```sh
hsfs list acme/ml                                  # names are tenant/project/name
sudo hsfs mount acme/ml/home /mnt/home             # Linux 6.14 or later
hsfs snapshot acme/ml/home@before
sudo hsfs mount acme/ml/home@before /mnt/before    # read only
```

- POSIX permissions, `flock` and `fcntl` locks hold across hosts and VMs.
- A child filesystem is a mount of its own: renaming or linking across
  one gives `EXDEV`, so copy instead.
- Writes past a quota get `EDQUOT`; a deleted snapshot's mount gives
  `ESTALE`.

## The Rust client

The crate isn't on crates.io: depend on it by git and pin a `rev`.

```rust
use hyperstor_client::Client;
use hyperstor_reactor::block_on;

fn main() {
    let meta = "192.0.2.10:8849".parse().unwrap();
    block_on(async move {
        let client = Client::connect(meta, 1).await.expect("connect");
        let v = client.create_volume(1, 1 << 30, None, "scratch").await.expect("create");
        let disk = client.attach(v.id).await.expect("attach");
        disk.write(0, vec![0xab; 4096]).await.expect("write");
        let back = disk.read(0, 4096).await.expect("read");
        assert_eq!(back, vec![0xab; 4096]);
        disk.detach().await.expect("detach");
    });
}
```

- **It runs on Hyperstor's own reactor, not tokio.** `Client` isn't
  `Send`: one per thread, under `block_on`. From a tokio program, give it
  a thread of its own and talk over channels.
- **Offsets and lengths are multiples of 4096.**
- **Attach a volume before writing.** `client.write(pool, volume, ...)`
  bypasses the lease that keeps out a second writer.
- With several map service members, use `Client::connect_members`.

## What you can rely on

- `Ok` from a write: every copy in use has it on its device, flushed.
- An error from a write: it may have landed on some copies. Write the
  same data again; that is safe.
- A write across chunks isn't atomic. Overlapping writes in flight land
  in any order.
- A snapshot is crash-consistent, as after a power cut. Flush your
  application first if it needs more. For several volumes at one
  instant, use `snapshot_group`.

## Errors that need a decision

| Error | Do |
|---|---|
| `Exhausted` | Retry after a few seconds: a node failure takes that long to detect |
| `LeaseHeld` | Someone else has the volume. `take_over` only if that holder is dead |
| `LeaseLost`, `Fenced` | Stop writing through this handle at once: another writer has the volume. Attach again only if that is right |
| `NoSpace`, `ENOSPC` | Not retried. Free space or tell the administrator; overwrites and deletes still work |
| `SnapshotInUse` | A clone reads from it: flatten or delete the clone first |
| `Checksum`, `Io` from the server | Report it to the administrator |

Never answer `LeaseHeld` by calling `preempt` in a loop: it cuts off a
live writer.

## Where to read

`docs/public/src/` in https://github.com/CMKL-APEX/hyperstor, at the
cluster's release:

- `user-guide/client-library.md`, `user-guide/guarantees.md`: the library,
  and every error.
- `reference/hyperstor-s3.md`, `reference/hsfs.md`,
  `reference/mount.fuse.hsfs.md`: options and needs.
- `concepts.md`: pools, volumes, leases, the trash.
- `quick-start.md`: a throwaway cluster on one machine to test against.
