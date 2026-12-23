// hsfs filesystems (19-administration.md §23.7, D547–D550): the tenant's or
// project's filesystems as a tree, a child below its parent; a panel per
// filesystem with its snapshots, its properties and how to mount it; and
// dialogs to create, snapshot, roll back, clone, flatten and destroy
// (storage administrators), each showing its hsctl command.
import { Fragment, useEffect, useMemo, useState } from "react";
import { cluster, datasets, inScope, realms, tenants } from "../api";
import type { Dataset, DatasetProperty, FilesystemSnapshot } from "../gen/hyperstor/v1/admin_pb";
import { ActionDialog, Button, Card, Cli, ErrorText, Field, Table, fmtBytes, fmtTime, input, parseSize, td, useCan, useNarrow, usePoll, useScope } from "../ui";

type Dialog =
  | { kind: "create"; parent?: Dataset }
  | { kind: "destroy"; fs: Dataset; below: Dataset[] }
  | { kind: "snapshot"; fs: Dataset; below: Dataset[] }
  | { kind: "rollback"; fs: Dataset; s: FilesystemSnapshot }
  | { kind: "clone"; fs: Dataset; s: FilesystemSnapshot }
  | { kind: "deleteSnap"; fs: Dataset; s: FilesystemSnapshot }
  | { kind: "flatten"; fs: Dataset }
  | { kind: "set"; fs: Dataset; prop?: DatasetProperty }
  | { kind: "inherit"; fs: Dataset; prop: DatasetProperty };

/** A filesystem's parent's name: its name less its last part, if a
 * filesystem has it. */
function parentOf(name: string, names: Set<string>): string | null {
  const i = name.lastIndexOf("/");
  const p = i > 0 ? name.slice(0, i) : "";
  // `tenant/project` is no filesystem: two slashes at least.
  return p.split("/").length >= 3 && names.has(p) ? p : null;
}

/** The filesystems as a tree: each followed by its children, by name,
 * with its depth and its descendants. */
function tree(list: Dataset[]) {
  const names = new Set(list.map((d) => d.name));
  const kids = new Map<string, Dataset[]>();
  const roots: Dataset[] = [];
  for (const d of [...list].sort((a, b) => a.name.localeCompare(b.name))) {
    const p = parentOf(d.name, names);
    if (p == null) roots.push(d);
    else kids.set(p, [...(kids.get(p) ?? []), d]);
  }
  const rows: { fs: Dataset; depth: number; parent: string | null; below: Dataset[] }[] = [];
  const walk = (d: Dataset, depth: number, parent: string | null): Dataset[] => {
    const row = { fs: d, depth, parent, below: [] as Dataset[] };
    rows.push(row);
    for (const k of kids.get(d.name) ?? []) row.below.push(k, ...walk(k, depth + 1, d.name));
    return row.below;
  };
  for (const r of roots) walk(r, 0, null);
  return rows;
}

/** The last part of a filesystem's name, for a mountpoint. */
const leaf = (name: string) => name.slice(name.lastIndexOf("/") + 1).replace(/@.*/, "");

/** How to mount it (D549): `hsfs mount`, fstab lines (parents first, a
 * child's below its parent's), and a snapshot read only. */
function Mounting({ fs, below, newest }: { fs: Dataset; below: Dataset[]; newest?: FilesystemSnapshot }) {
  const [dir, setDir] = useState(`/mnt/${leaf(fs.name)}`);
  const at = (d: Dataset) => (d.name === fs.name ? dir : `${dir}${d.name.slice(fs.name.length)}`);
  const fstab = [fs, ...below].map((d) => `fs-${d.id}  ${at(d)}  fuse.hsfs  _netdev,nofail  0  0`).join("\n");
  const pre = "text-xs p-2 rounded-sm bg-slate-100 dark:bg-slate-800 overflow-x-auto";
  return (
    <div className="grid gap-2" data-testid="mounting">
      <h4 className="font-medium text-sm">Mounting</h4>
      <p className="text-xs text-slate-500">
        As root on a host with FUSE over io_uring, in a cluster with a metadata server (mount.fuse.hsfs). This page
        mounts nothing.
      </p>
      <Field label="Mount at">
        <input className={input} value={dir} onChange={(e) => setDir(e.target.value)} />
      </Field>
      <pre className={pre} data-testid="mount-cmd">{`hsfs mount ${fs.name} ${dir}`}</pre>
      {below.length > 0 && <p className="text-xs text-slate-500">That mounts its children too, each over its directory.</p>}
      <p className="text-xs text-slate-500">
        In /etc/fstab, a line mounts one filesystem: {below.length > 0 ? "one per filesystem, parents first" : "this one"}.
      </p>
      <pre className={pre} data-testid="fstab">{fstab}</pre>
      {newest && (
        <>
          <p className="text-xs text-slate-500">Its newest snapshot, read only:</p>
          <pre className={pre} data-testid="mount-snapshot">{`hsfs mount ${fs.name}@${newest.name} ${dir}-${newest.name}`}</pre>
        </>
      )}
    </div>
  );
}

/** A filesystem's panel: its snapshots, newest first; its properties,
 * each with where it comes from; how to mount it. */
function Panel({ fs, below, open }: { fs: Dataset; below: Dataset[]; open: (d: Dialog) => void }) {
  const can = useCan();
  const snaps = usePoll(async () => (await datasets.listFilesystemSnapshots({ dataset: fs.name })).snapshots.slice().reverse(), 5000);
  const props = usePoll(async () => (await datasets.getDatasetProperties({ dataset: fs.name })).properties, 5000);
  const newest = snaps.data?.[0];
  return (
    <div className="pl-4 py-2 border-l-2 border-sky-200 dark:border-sky-800 grid gap-4" data-testid={`panel-${fs.name}`}>
      <div>
        <h4 className="font-medium text-sm">Snapshots</h4>
        <ErrorText error={snaps.error} />
        <Table head={["Name", "Taken", "Epoch", ""]} empty="No snapshots.">
          {(snaps.data ?? []).map((s) => (
            <tr key={String(s.epoch)} data-testid={`fs-snapshot-${s.name}`}>
              <td className={td}>{s.name}</td>
              <td className={td}>{fmtTime(s.createdMs / 1000n)}</td>
              <td className={`${td} font-mono text-xs`}>{String(s.epoch)}</td>
              <td className={`${td} flex gap-2`}>
                {can("store") && (
                  <>
                    <Button onClick={() => open({ kind: "clone", fs, s })}>Clone</Button>
                    {s === newest && <Button onClick={() => open({ kind: "rollback", fs, s })}>Roll back</Button>}
                    <Button kind="danger" onClick={() => open({ kind: "deleteSnap", fs, s })}>
                      Delete
                    </Button>
                  </>
                )}
              </td>
            </tr>
          ))}
        </Table>
        <Cli cmd={`dataset snapshots --dataset ${fs.name}`} />
      </div>
      <div>
        <h4 className="font-medium text-sm">Properties</h4>
        <ErrorText error={props.error} />
        <Table head={["Property", "Value", "From", ""]} empty="No properties.">
          {(props.data ?? []).map((p) => (
            <tr key={p.name} data-testid={`prop-${p.name}`}>
              <td className={td}>
                {p.name}
                {!p.enforced && <span className="text-xs text-slate-500"> (not enforced yet)</span>}
              </td>
              <td className={td}>{p.value || "–"}</td>
              <td className={td} title={p.setBy ? `set by ${p.setBy}, ${fmtTime(p.setUnix)}` : undefined}>
                {p.source === "local" ? "set here" : p.source === "default" ? "default" : `inherited from ${p.source}`}
              </td>
              <td className={`${td} flex gap-2`}>
                {can("store") && (
                  <>
                    <Button onClick={() => open({ kind: "set", fs, prop: p })}>Set</Button>
                    {p.source === "local" && <Button onClick={() => open({ kind: "inherit", fs, prop: p })}>Inherit</Button>}
                  </>
                )}
              </td>
            </tr>
          ))}
        </Table>
        <Cli cmd={`dataset get --dataset ${fs.name}`} />
      </div>
      <Mounting fs={fs} below={below} newest={newest} />
    </div>
  );
}

export default function Filesystems() {
  const can = useCan();
  const narrow = useNarrow();
  const scope = useScope();
  const list = usePoll(async () => (await datasets.listDatasets({ kind: "filesystem" })).datasets, 5000);
  // The pools a new filesystem may go to, as the Volumes page's.
  const pools = usePoll(async () => {
    if (!narrow) return (await cluster.getStatus({})).pools.filter((p) => p.id !== 0).map((p) => ({ id: p.id, name: p.name }));
    const r = await realms.listRealms({});
    const mine = r.realms.flatMap((x) => x.poolIds.map((id, i) => ({ id, name: x.pools[i] })));
    return [...mine, ...r.openPoolIds.map((id, i) => ({ id, name: r.openPools[i] }))];
  }, 0);
  // Tenants' and projects' names, for a new filesystem's.
  const names = usePoll(async () => (await tenants.listTenants({})).tenants, 0);
  const rows = useMemo(() => tree((list.data ?? []).filter((d) => inScope(scope, d.tenant, d.project))), [list.data, scope]);
  // Folded past the first level (D547): the parents unfolded.
  const [unfolded, setUnfolded] = useState<Set<string>>(new Set());
  const [open, setOpen] = useState<string | null>(null);
  const [dialog, setDialog] = useState<Dialog | null>(null);
  const [notice, setNotice] = useState("");
  // The forms' fields.
  const [name, setName] = useState("");
  const [pool, setPool] = useState("");
  const [chunk, setChunk] = useState("");
  const [stripe, setStripe] = useState("");
  const [recursive, setRecursive] = useState(false);
  const [typed, setTyped] = useState("");
  const [value, setValue] = useState("");
  // What a new filesystem inherits: its parent's layout, or its
  // project's or tenant's properties.
  const [inherits, setInherits] = useState<{ pool: string; chunk: string; stripe: string } | null>(null);

  const visible = rows.filter((r) => {
    // Shown if each of its parents is unfolded.
    for (let p = r.parent; p != null; p = rows.find((x) => x.fs.name === p)?.parent ?? null) if (!unfolded.has(p)) return false;
    return true;
  });

  // Where a new filesystem goes: the parent named, else the tenant and
  // project picked above.
  const container = (() => {
    const t = names.data?.find((x) => x.id === scope.tenant);
    if (!t) return "";
    const p = t.projects.find((x) => x.id === scope.project);
    return `${t.name}/${p && p.id !== t.defaultProject ? p.name : "-"}/`;
  })();
  const newParent = dialog?.kind === "create" ? dialog.parent : undefined;
  useEffect(() => {
    if (dialog?.kind !== "create") return;
    if (newParent) {
      setInherits({ pool: newParent.poolName || String(newParent.pool), chunk: fmtBytes(newParent.chunk), stripe: String(newParent.stripe) });
      return;
    }
    // `tenant/project/` typed: that project's properties.
    const m = /^([^/]+\/[^/]+)\//.exec(name);
    if (!m) return setInherits(null);
    let gone = false;
    datasets
      .getDatasetProperties({ dataset: m[1], names: ["pool", "chunk", "stripe"] })
      .then((r) => {
        if (gone) return;
        const v = (n: string) => r.properties.find((p) => p.name === n)?.value ?? "";
        setInherits({ pool: v("pool"), chunk: v("chunk") || "4M", stripe: v("stripe") || "16" });
      })
      .catch(() => !gone && setInherits(null));
    return () => {
      gone = true;
    };
  }, [dialog?.kind, newParent, /^([^/]+\/[^/]+)\//.exec(name)?.[1]]);

  const close = (done: boolean) => {
    setDialog(null);
    setName("");
    setPool("");
    setChunk("");
    setStripe("");
    setRecursive(false);
    setTyped("");
    setValue("");
    if (done) list.reload();
  };
  const show = (d: Dialog) => {
    setNotice("");
    setDialog(d);
  };

  // The create dialog's options, as hsctl's.
  const createProps = [pool && `pool=${pool}`, chunk && `chunk=${chunk}`, stripe && `stripe=${stripe}`].filter(Boolean) as string[];

  return (
    <Card
      title="Filesystems"
      actions={
        can("store") && (
          <Button
            kind="primary"
            onClick={() => {
              setName(container);
              show({ kind: "create" });
            }}
          >
            Create filesystem
          </Button>
        )
      }
    >
      <ErrorText error={list.error} />
      {notice && <p className="text-sm text-emerald-700 mb-2">{notice}</p>}
      <Table head={["Name", "Used", "Referenced", "Files", "Pool", "Chunk", "Stripe", "Origin", "Made", ""]} empty="No filesystems here.">
        {visible.map(({ fs, depth, below: kids }) => (
          <Fragment key={fs.id}>
            <tr data-testid={`fs-${fs.name}`}>
              <td className={td} style={{ paddingLeft: `${depth * 1.25}rem` }}>
                {kids.length > 0 ? (
                  <button
                    type="button"
                    className="mr-1 text-slate-500"
                    aria-label={`${unfolded.has(fs.name) ? "fold" : "unfold"} ${fs.name}`}
                    aria-expanded={unfolded.has(fs.name)}
                    onClick={() =>
                      setUnfolded((u) => {
                        const n = new Set(u);
                        if (n.has(fs.name)) n.delete(fs.name);
                        else n.add(fs.name);
                        return n;
                      })
                    }
                  >
                    {unfolded.has(fs.name) ? "▾" : "▸"}
                  </button>
                ) : (
                  <span className="mr-1 inline-block w-3" />
                )}
                {depth > 0 ? leaf(fs.name) : fs.name}
                {kids.length > 0 && !unfolded.has(fs.name) && (
                  <span className="text-xs text-slate-500"> ({kids.length} below)</span>
                )}
              </td>
              {/* Used: with its snapshots and children; referenced: what its
                  head reads (D560). Unknown away from the leader. */}
              <td className={td} data-testid={`used-${fs.name}`}>
                {fs.usageKnown ? fmtBytes(fs.used) : "–"}
              </td>
              <td className={td}>{fs.usageKnown ? fmtBytes(fs.referenced) : "–"}</td>
              {/* Its inodes (D557): unknown away from the leader, or for one
                  made before files were counted. */}
              <td className={td} data-testid={`files-${fs.name}`}>
                {fs.files !== undefined ? fs.files.toString() : "–"}
              </td>
              <td className={td}>{fs.poolName || fs.pool}</td>
              <td className={td}>{fs.chunk ? fmtBytes(fs.chunk) : "–"}</td>
              <td className={td}>{fs.stripe || "–"}</td>
              <td className={`${td} text-xs`}>{fs.origin || "–"}</td>
              <td className={td}>{fmtTime(fs.createdMs / 1000n)}</td>
              <td className={`${td} flex gap-2`}>
                <Button onClick={() => setOpen(open === fs.id ? null : fs.id)}>{open === fs.id ? "Hide" : "Details"}</Button>
                {can("store") && (
                  <>
                    <Button onClick={() => show({ kind: "snapshot", fs, below: kids })}>Snapshot</Button>
                    <Button
                      onClick={() => {
                        setName(`${fs.name}/`);
                        show({ kind: "create", parent: fs });
                      }}
                    >
                      Create below
                    </Button>
                    {fs.origin && <Button onClick={() => show({ kind: "flatten", fs })}>Flatten</Button>}
                    <Button kind="danger" onClick={() => show({ kind: "destroy", fs, below: kids })}>
                      Destroy
                    </Button>
                  </>
                )}
              </td>
            </tr>
            {open === fs.id && (
              <tr>
                <td colSpan={10}>
                  <Panel fs={fs} below={kids} open={show} />
                </td>
              </tr>
            )}
          </Fragment>
        ))}
      </Table>
      <Cli cmd="dataset list --kind filesystem" />

      {dialog?.kind === "create" && (
        <ActionDialog
          title={dialog.parent ? `Create a filesystem below ${dialog.parent.name}` : "Create a filesystem"}
          submit="Create"
          cli={`dataset create --dataset ${name || "TENANT/PROJECT/NAME"}${createProps.map((p) => ` --property ${p}`).join("")}`}
          run={async () => {
            let c = 0;
            if (chunk) {
              const b = parseSize(chunk);
              if (b == null || b < 4096n || b > 64n << 20n || (b & (b - 1n)) !== 0n) throw new Error("chunk: a power of two from 4K to 64M");
              c = Number(b);
            }
            const w = stripe ? Number(stripe) : 0;
            if (!Number.isInteger(w) || w < 0 || w > 256) throw new Error("stripe: from 1 to 256");
            const r = await datasets.createFilesystem({ dataset: name, pool, chunk: c, stripe: w });
            setNotice(`Created ${r.filesystem?.name}.`);
            if (dialog.parent) setUnfolded((u) => new Set(u).add(dialog.parent!.name));
          }}
          onClose={close}
        >
          <Field label="Name (tenant/project/name; - for the default project)">
            <input className={input} value={name} onChange={(e) => setName(e.target.value)} autoFocus />
          </Field>
          {dialog.parent && <p className="text-xs text-slate-500">A child: mounted over its directory, its layout and properties inherited through it.</p>}
          <Field label="Pool (empty: inherited)">
            <select className={input} value={pool} onChange={(e) => setPool(e.target.value)}>
              <option value="">{inherits?.pool ? `inherited: ${inherits.pool}` : "inherited"}</option>
              {(pools.data ?? []).map((p) => (
                <option key={p.id} value={p.name || String(p.id)}>
                  pool {p.id} {p.name}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Chunk (empty: inherited)">
            <input className={input} value={chunk} placeholder={inherits?.chunk ?? "4M"} onChange={(e) => setChunk(e.target.value)} />
          </Field>
          <Field label="Stripe (empty: inherited)">
            <input className={input} value={stripe} inputMode="numeric" placeholder={inherits?.stripe ?? "16"} onChange={(e) => setStripe(e.target.value)} />
          </Field>
        </ActionDialog>
      )}
      {dialog?.kind === "snapshot" && (
        <ActionDialog
          title={`Snapshot of ${dialog.fs.name}`}
          submit="Take snapshot"
          cli={`dataset snapshot --dataset ${dialog.fs.name} --name ${name || "NAME"}${recursive ? " --recursive" : ""}`}
          run={async () => {
            const r = await datasets.createFilesystemSnapshot({ dataset: dialog.fs.name, name, recursive });
            setNotice(
              `Snapshot ${dialog.fs.name}@${r.snapshot?.name}${r.children.length ? `, and of ${r.children.length} below it, at one moment` : ""}.`,
            );
            setOpen(dialog.fs.id);
          }}
          onClose={close}
        >
          <Field label="Name">
            <input className={input} value={name} onChange={(e) => setName(e.target.value)} autoFocus />
          </Field>
          {dialog.below.length > 0 && (
            <label className="text-sm flex gap-2 items-center">
              <input type="checkbox" checked={recursive} onChange={(e) => setRecursive(e.target.checked)} />
              Its {dialog.below.length} children's too, at one moment
            </label>
          )}
          <p className="text-xs text-slate-500">Crash-consistent: every write acknowledged before it is in it, and none after.</p>
        </ActionDialog>
      )}
      {dialog?.kind === "rollback" && (
        <ActionDialog
          title={`Roll ${dialog.fs.name} back to ${dialog.s.name}`}
          submit="Roll back"
          kind="danger"
          disabled={typed !== dialog.fs.name}
          cli={`dataset rollback --dataset ${dialog.fs.name} --name ${dialog.s.name}`}
          run={async () => {
            await datasets.rollbackFilesystem({ dataset: dialog.fs.name, snapshot: dialog.s.name });
            setNotice(`Rolled ${dialog.fs.name} back to ${dialog.s.name}.`);
          }}
          onClose={close}
        >
          <p className="text-sm">
            Clients that have it mounted see the tree as it was at {dialog.s.name} at once, and what was written since
            that snapshot is gone. This needs a login of the last 10 minutes.
          </p>
          <Field label={`Type ${dialog.fs.name} to roll it back`}>
            <input className={input} value={typed} onChange={(e) => setTyped(e.target.value)} autoFocus />
          </Field>
        </ActionDialog>
      )}
      {dialog?.kind === "clone" && (
        <ActionDialog
          title={`Clone ${dialog.fs.name}@${dialog.s.name}`}
          submit="Clone"
          cli={`dataset clone --dataset ${dialog.fs.name} --name ${dialog.s.name} --target ${name || "TENANT/PROJECT/NAME"}`}
          run={async () => {
            const r = await datasets.cloneFilesystem({ dataset: dialog.fs.name, snapshot: dialog.s.name, name });
            setNotice(`Cloning to ${r.filesystem?.name}: operation ${r.operation?.id} (Operations).`);
          }}
          onClose={close}
        >
          <Field label="The clone's name (a project of the same tenant)">
            <input className={input} value={name} onChange={(e) => setName(e.target.value)} autoFocus />
          </Field>
          <p className="text-xs text-slate-500">
            Its metadata is copied by an operation, followed on the Operations page; it mounts once that is done.
          </p>
        </ActionDialog>
      )}
      {dialog?.kind === "deleteSnap" && (
        <ActionDialog
          title={`Delete snapshot ${dialog.fs.name}@${dialog.s.name}`}
          submit="Delete"
          kind="danger"
          cli={`dataset snapshot-destroy --dataset ${dialog.fs.name} --name ${dialog.s.name}`}
          run={() => datasets.deleteFilesystemSnapshot({ dataset: dialog.fs.name, name: dialog.s.name })}
          onClose={close}
        >
          <p className="text-sm">
            Gone from lists at once; its mounts fail soon after. Refused while clones read through it. This needs a login
            of the last 10 minutes.
          </p>
        </ActionDialog>
      )}
      {dialog?.kind === "flatten" && (
        <ActionDialog
          title={`Flatten ${dialog.fs.name}`}
          submit="Flatten"
          cli={`dataset flatten --dataset ${dialog.fs.name}`}
          run={async () => {
            const r = await datasets.flattenFilesystem({ dataset: dialog.fs.name });
            setNotice(`Flattening: operation ${r.operation?.id} (Operations).`);
          }}
          onClose={close}
        >
          <p className="text-sm">
            Copies in what it reads through {dialog.fs.origin}, so that snapshot and its filesystem can be deleted. Mounts
            stay. It runs as an operation, followed on the Operations page.
          </p>
        </ActionDialog>
      )}
      {dialog?.kind === "destroy" && (
        <ActionDialog
          title={`Destroy ${dialog.fs.name}`}
          submit="Destroy"
          kind="danger"
          disabled={recursive && typed !== dialog.fs.name}
          cli={`dataset destroy --dataset ${dialog.fs.name}${recursive ? " --recursive" : ""}`}
          run={async () => {
            // Its children first, the deepest first, as hsfs destroy -r;
            // the first refusal stops it.
            const order = recursive ? [...dialog.below].sort((a, b) => b.name.split("/").length - a.name.split("/").length) : [];
            for (const d of [...order, dialog.fs]) {
              try {
                await datasets.deleteFilesystem({ dataset: d.name });
              } catch (e) {
                if (d !== dialog.fs) list.reload();
                if (e instanceof Error) e.message = `${d.name}: ${e.message}`;
                throw e;
              }
            }
            setNotice(`Destroyed ${dialog.fs.name}${order.length ? ` and ${order.length} below it` : ""}.`);
          }}
          onClose={close}
        >
          <p className="text-sm">
            Only an empty filesystem with no snapshots and no clones is destroyed; its name is freed.
          </p>
          {dialog.below.length > 0 && (
            <>
              <label className="text-sm flex gap-2 items-center">
                <input type="checkbox" checked={recursive} onChange={(e) => setRecursive(e.target.checked)} />
                Its {dialog.below.length} children too, the deepest first
              </label>
              {recursive && (
                <Field label={`Type ${dialog.fs.name} to destroy it and its children`}>
                  <input className={input} value={typed} onChange={(e) => setTyped(e.target.value)} />
                </Field>
              )}
            </>
          )}
        </ActionDialog>
      )}
      {dialog?.kind === "set" && (
        <ActionDialog
          title={`Set a property of ${dialog.fs.name}`}
          submit="Set"
          cli={`dataset set --dataset ${dialog.fs.name} --property ${dialog.prop?.name ?? name}=${value}`}
          run={() => datasets.setDatasetProperty({ dataset: dialog.fs.name, name: dialog.prop?.name ?? name, value })}
          onClose={close}
        >
          {dialog.prop ? (
            <p className="text-sm">
              {dialog.prop.name}: {dialog.prop.value || "–"} now.
            </p>
          ) : (
            <Field label="Property">
              <input className={input} value={name} onChange={(e) => setName(e.target.value)} />
            </Field>
          )}
          <Field label="Value">
            <input className={input} value={value} onChange={(e) => setValue(e.target.value)} autoFocus />
          </Field>
        </ActionDialog>
      )}
      {dialog?.kind === "inherit" && (
        <ActionDialog
          title={`Inherit ${dialog.prop.name} on ${dialog.fs.name}`}
          submit="Inherit"
          cli={`dataset inherit --dataset ${dialog.fs.name} --property ${dialog.prop.name}`}
          run={() => datasets.inheritDatasetProperty({ dataset: dialog.fs.name, name: dialog.prop.name })}
          onClose={close}
        >
          <p className="text-sm">It is set here to {dialog.prop.value}; cleared, it takes its parent's, its project's or its tenant's, else the default.</p>
        </ActionDialog>
      )}
    </Card>
  );
}
