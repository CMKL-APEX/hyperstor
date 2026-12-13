# hyperstor-fsmeta

An hsfs metadata server: it serves filesystems' namespaces (names,
attributes, permissions) and clients' sessions to hsfs clients. Run one
or more, on any hosts that reach the map service and the storage nodes.
They keep no state of their own: every filesystem's metadata and every
client's session are in the cluster, so a client moves to another
server when one fails, without remounting.

> **New, not yet installed.** The servers, their protocol and their
> place in the cluster map are built (see the [status](../status.md)).
> The installer doesn't set them up yet, nor issue `fsmeta` join tokens,
> and nothing mounts a filesystem through them yet: the FUSE mount is a
> later stage.

```text
usage: hyperstor-fsmeta --meta ADDR[,ADDR...] (--identity DIR --api ADDR[,ADDR...] | --id NAME) [--listen ADDR] [--advertise ADDR] [--reactors N]
```

| Option | Default | Meaning |
|---|---|---|
| `--meta ADDR[,ADDR...]` | | The map service's members (their `--listen` addresses) |
| `--identity DIR` | | The server's certificate, `fsmeta.crt` and `fsmeta.key`, of role `fsmeta`, and the cluster's `root.crt`. The certificate's id names the server in the cluster map. Needed in a cluster whose data path authenticates (`hsctl data-tls`) |
| `--api ADDR[,ADDR...]` | | With `--identity`: the cluster API of the map service's members, tried in turn. The server fetches the sealing keys there at start and every 30 seconds, and seals each mount a capability for the filesystem's data, which storage nodes check in pools that require capabilities |
| `--id NAME` | | Instead of `--identity`, in a cluster whose data path is unauthenticated (mode `off`): the server's name in the map, 1–32 of `a-z`, `0-9` and `-` |
| `--listen ADDR` | `0.0.0.0:8847` | Where clients connect |
| `--advertise ADDR` | `--listen`'s | The address the cluster map gives clients: needed when `--listen` is a wildcard address |
| `--reactors N` | 2 | Threads that serve clients and talk to the cluster (1–64) |

```sh
hyperstor-fsmeta --meta 192.0.2.10:8849 --api 192.0.2.10:8850 \
  --identity /etc/hyperstor/pki --advertise 192.0.2.21:8847
```

The server heartbeats to the map service every 3 seconds. The cluster
map lists it while it does, and drops it after 15 seconds of silence;
the map lists metadata servers only once every storage node runs a
build that reads them. Clients find servers there.

A client mounts a filesystem through any server. The mount is refused
when the client's host is bound to realms that don't include the
filesystem's tenant, as attaching a volume is. Each mount is a session
that the client renews every 10 seconds; a session not renewed for 30
seconds is ended by a server, and its client is blocklisted, so nothing
it still has in flight reaches the storage nodes. Files it held open
that no longer have names are then removed.
