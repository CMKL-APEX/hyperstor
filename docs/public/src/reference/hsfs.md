# hsfs

Datasets and their properties, in the order `zfs` users type them:
[hsctl](hsctl.md) run by the name `hsfs` (the installer
puts `/usr/local/bin/hsfs` as a link to it), whose commands are
`hsctl dataset`'s. See [datasets and their
properties](../admin-guide/managing.md#datasets-and-their-properties).
Run with no command, it prints the usage line, on standard error, with
status 2.

```text
usage: hsfs [--api ADDR] [--tls DIR] [--socket PATH] [--mgmt URL [--token-file F] [--mgmt-ca FILE] [--in-realm R]] [--timeout-secs N] [--json | -o json|yaml] list [-r] [-t volume|filesystem|bucket] [TENANT[/PROJECT[/FILESYSTEM]]] | get [-r] all|PROPERTY[,PROPERTY...] DATASET | set PROPERTY=VALUE... DATASET | inherit PROPERTY... DATASET | create [-o pool=P] [-o chunk=B] [-o stripe=N] TENANT/PROJECT/NAME | destroy [-r] DATASET | snapshot [-r] FILESYSTEM@NAME | snapshots FILESYSTEM | snapshot-destroy [-r] FILESYSTEM@NAME | rollback FILESYSTEM@NAME | clone FILESYSTEM@NAME TENANT/PROJECT/NAME | flatten FILESYSTEM | mount [-o OPTION[,OPTION...]] FILESYSTEM MOUNTPOINT
```

| Command | Does |
|---|---|
| `list [-r] [-t KIND] [TENANT[/PROJECT[/FILESYSTEM]]]` | `hsctl dataset list`: every dataset reached, or those below a tenant or project, or a filesystem and its children (`-r` or not), of one kind with `-t`; with each one's `USED` (with its snapshots and children) and `REFER` (what its head reads), in bytes, and a filesystem's `FILES` (its inodes) |
| `get [-r] all\|P[,P...] DATASET` | `hsctl dataset get`: the properties of a tenant, a project or a dataset, with where each comes from; `-r` a filesystem's children's too, each after its parent, in one table |
| `set P=V... DATASET` | `hsctl dataset set`: sets each, in order |
| `inherit P... DATASET` | `hsctl dataset inherit`: clears each, which is then inherited |
| `create [-o P=V]... TENANT/PROJECT/NAME` | `hsctl dataset create`: makes a filesystem, its files' layout from `-o pool=`, `-o chunk=` and `-o stripe=`, or else inherited; other properties are set after, with `set`. `acme/ml/home/alice` is a child of `acme/ml/home`, which must be there |
| `destroy [-r] DATASET` | `hsctl dataset destroy`: deletes an empty filesystem without snapshots, clones or children; `-r` deletes its children first |
| `snapshot [-r] FILESYSTEM@NAME` | `hsctl dataset snapshot`: takes a crash-consistent snapshot, every write acknowledged before it in it; `-r` takes one of each child too, at the same point in time |
| `snapshots FILESYSTEM` | `hsctl dataset snapshots`: its snapshots, oldest first |
| `snapshot-destroy [-r] FILESYSTEM@NAME` | `hsctl dataset snapshot-destroy`: deletes a snapshot; its data is freed in the background; `-r` its children's of that name too, the deepest first, passing by those without one. Not `destroy FILESYSTEM@NAME`, which would name a filesystem by its id |
| `rollback FILESYSTEM@NAME` | `hsctl dataset rollback`: rolls the filesystem back to its newest snapshot, live, and answers once done |
| `clone FILESYSTEM@NAME TENANT/PROJECT/NAME` | `hsctl dataset clone --wait 86400`: makes a new filesystem from the snapshot, in a project of the same tenant, and answers once its metadata is copied and it mounts |
| `flatten FILESYSTEM` | `hsctl dataset flatten --wait 86400`: copies what a clone still reads through its origin's snapshot into its own data, live, and answers once its origin has forgotten it: that snapshot and the origin can then be deleted |
| `mount [-o O,...] FILESYSTEM MOUNTPOINT` | `hsctl dataset mount`: mounts a filesystem, by its name or id (`NAME@SNAPSHOT` for one of its snapshots, read only), with [mount.fuse.hsfs](mount.fuse.hsfs.md) and its options, then its children over their directories; as root |

`DATASET` is a tenant (by name or number), `tenant/project`, or
`tenant/project/name`, with `@<volume id>`, `@<filesystem id>` or
`@bucket` where two datasets of the project share the name. `-o` with
`NAME=VALUE` is `create`'s property, and any `-o` but `json` and
`yaml` is `mount`'s option; `-o json` or `-o yaml` the output's
format.

| Option | Default | Meaning |
|---|---|---|
| `--api ADDR` | | As for hsctl: the cluster API to call |
| `--tls DIR` | | As for hsctl: the certificates to call it with |
| `--socket PATH` | | As for hsctl: the map service's local socket |
| `--mgmt URL` | | As for hsctl: call through hyperstor-mgmt, as a person |
| `--token-file F` | | As for hsctl: the person's token, with `--mgmt` |
| `--mgmt-ca FILE` | | As for hsctl: the CA mgmt's certificate is checked against |
| `--in-realm R` | | As for hsctl: act in one realm only |
| `--timeout-secs N` | | As for hsctl: how long a call may take |
| `--json` | off | Print the API's answer as JSON (`-o yaml` for YAML) |
