// Pools with their PG states, and one pool's PGs as a grid (D154): a
// PG's acting and up sets when it is picked, the whole table on request.
// Storage administrators create pools, change them (classes, name,
// domain, a split, autoscale, a cache pool's grace), choose the devices
// they use beyond their classes, and delete them. An open pool shows its
// Scrub card (28-scrub.md §31.8); `?pool=P&view=scrub&pg=G` opens one
// there, as health's links do. Each pool shows its dedup and what dedup
// saved at its last sweep; storage administrators turn dedup on and off,
// set its cold-after, round and rate (with dedup off, the rate its
// sweeps keep, D570), and undo it, typing the pool's name, at a rate if
// they give one (D564, D566, D567), or start its next sweep now (D571).
import { useEffect, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { cluster } from "../api";
import { backlogText, dedupChange, dedupForm, dedupOn, dedupSettings, savedCell, sweepBlocked, undoBlocked, undoRequest, type DedupForm } from "../dedup";
import type { Device, Pool, Volume } from "../gen/hyperstor/v1/cluster_pb";
import { PgGrid, type GridView } from "../PgGrid";
import { PgObjects } from "../PgObjects";
import { PgScrubDetail, ScrubCard, usePgScrubs } from "../Scrub";
import { fmtRate } from "../perf";
import { ActionDialog, Button, Card, Cli, ErrorText, Field, Space, Table, fmtTime, input, td, useCan, usePoll } from "../ui";

type Dialog =
  | { kind: "create" }
  | { kind: "edit"; p: Pool }
  | { kind: "devices"; p: Pool }
  | { kind: "delete"; p: Pool; volumes: Volume[] }
  | { kind: "dedup"; p: Pool }
  | { kind: "undo"; p: Pool }
  | { kind: "sweep"; p: Pool };

/** Whether pool `p` uses device `d` (D180): of its classes (none: every
 * device), less those removed from it, plus those added. */
const uses = (p: Pool, d: Device) =>
  p.addedDevices.includes(d.id) ||
  ((p.classes.length === 0 || p.classes.includes(d.class)) && !p.removedDevices.includes(d.id));

const splitClasses = (s: string) =>
  s
    .split(",")
    .map((c) => c.trim())
    .filter(Boolean);

const STATES = [
  ["clean", "bg-emerald-500"],
  ["degraded", "bg-amber-500"],
  ["backfilling", "bg-sky-500"],
  ["inactive", "bg-red-500"],
] as const;

const NONE = 4294967295;
const set = (v: number[]) => `[${v.map((d) => (d === NONE ? "-" : d)).join(",")}]`;

/** The pool's devices, each used or not, with a button to change it. */
function PoolDevices({ p, devices, onChange }: { p: Pool; devices: Device[]; onChange: () => void }) {
  const [error, setError] = useState<unknown>();
  const [force, setForce] = useState(false);
  const toggle = async (d: Device) => {
    setError(undefined);
    try {
      await cluster.setPoolDevice({ pool: p.id, device: d.id, member: !uses(p, d), force });
      onChange();
    } catch (e) {
      setError(e);
    }
  };
  return (
    <div className="grid gap-2">
      <Table head={["Device", "Class", "Used", ""]}>
        {devices.map((d) => (
          <tr key={d.id} data-testid={`pool-device-${d.id}`}>
            <td className={td}>{d.id}</td>
            <td className={td}>{d.class || "–"}</td>
            <td className={td}>
              {uses(p, d) ? "yes" : "no"}
              {p.addedDevices.includes(d.id) && " (added)"}
              {p.removedDevices.includes(d.id) && " (removed)"}
            </td>
            <td className={td}>
              <Button onClick={() => toggle(d)}>{uses(p, d) ? "Stop using" : "Use"}</Button>
            </td>
          </tr>
        ))}
      </Table>
      <label className="text-sm flex gap-2 items-center">
        <input type="checkbox" checked={force} onChange={(e) => setForce(e.target.checked)} />
        Allow hard disks with flash (force)
      </label>
      <ErrorText error={error} />
      <p className="text-sm">Its PGs move as its devices change (D180).</p>
      <Cli cmd={`pool add-device --pool ${p.id} --device D`} />
    </div>
  );
}

export default function Pools() {
  const can = useCan();
  const status = usePoll(() => cluster.getStatus({}), 2000);
  const [dialog, setDialog] = useState<Dialog | null>(null);
  const [error, setError] = useState<unknown>();
  const [notice, setNotice] = useState("");
  // The forms' fields.
  const [name, setName] = useState("");
  const [kind, setKind] = useState("replicated");
  const [classes, setClasses] = useState("");
  const [copies, setCopies] = useState("");
  const [min, setMin] = useState("");
  const [pgCount, setPgCount] = useState("");
  const [domain, setDomain] = useState("host");
  const [autoscale, setAutoscale] = useState(true);
  const [grace, setGrace] = useState("60");
  const [split, setSplit] = useState(false);
  const [force, setForce] = useState(false);
  const [dd, setDd] = useState<DedupForm>({ on: false, coldAfter: "", everyHours: "", rateMib: "" });
  const [typed, setTyped] = useState("");
  const [undoRate, setUndoRate] = useState("");
  const devices = (status.data?.nodes ?? []).flatMap((n) => n.devices);
  const close = (done: boolean) => {
    setDialog(null);
    setForce(false);
    setSplit(false);
    setTyped("");
    setUndoRate("");
    if (done) status.reload();
  };
  const create = () => {
    setName("");
    setKind("replicated");
    setClasses(Array.from(new Set(devices.map((d) => d.class).filter(Boolean))).join(","));
    setCopies("");
    setMin("");
    setPgCount("");
    setDomain("host");
    setAutoscale(true);
    setGrace("60");
    setDialog({ kind: "create" });
  };
  const edit = (p: Pool) => {
    setName(p.name);
    setClasses(p.classes.length ? p.classes.join(",") : "any");
    setDomain(p.domain);
    setAutoscale(p.autoscale);
    setGrace(String(p.cacheGrace));
    setDialog({ kind: "edit", p });
  };
  const editDedup = (p: Pool) => {
    setDd(dedupForm(p));
    setDialog({ kind: "dedup", p });
  };
  // The dialog's request and command, or why it can't be sent.
  const ddChange = (p: Pool) => {
    try {
      return dedupChange(p, dd);
    } catch (e) {
      return e as Error;
    }
  };
  // What a delete would take with it, first (D176).
  const planDelete = async (p: Pool) => {
    setError(undefined);
    try {
      const r = await cluster.deletePool({ pool: p.id, dryRun: true });
      setDialog({ kind: "delete", p, volumes: r.volumes });
    } catch (e) {
      setError(e);
    }
  };
  const num = (s: string, what: string) => {
    if (s.trim() === "") return undefined;
    const n = Number(s);
    if (!Number.isInteger(n) || n < 0) throw new Error(`${what} is a whole number`);
    return n;
  };
  const createCli = () =>
    [
      `pool create --name ${name || "N"} --classes ${classes || "C"}`,
      kind !== "replicated" && `--kind ${kind}`,
      copies && `--copies ${copies}`,
      min && `--min ${min}`,
      pgCount && `--pgs ${pgCount}`,
      domain !== "host" && `--domain ${domain}`,
      !autoscale && "--autoscale off",
      kind === "cache" && grace !== "60" && `--cache-grace ${grace}`,
      force && "--force",
    ]
      .filter(Boolean)
      .join(" ");
  const editCli = (p: Pool) => {
    const was = p.classes.length ? p.classes.join(",") : "any";
    return [
      `pool set --pool ${p.id}`,
      classes !== was && `--classes ${classes}`,
      name !== p.name && `--name ${name}`,
      domain !== p.domain && `--domain ${domain}`,
      split && `--pgs ${p.pgCount * 2}`,
      autoscale !== p.autoscale && `--autoscale ${autoscale ? "on" : "off"}`,
      p.kind === "cache" && grace !== String(p.cacheGrace) && `--cache-grace ${grace}`,
      force && "--force",
    ]
      .filter(Boolean)
      .join(" ");
  };
  const [params] = useSearchParams();
  const param = (k: string) => (params.get(k) != null && /^\d+$/.test(params.get(k)!) ? Number(params.get(k)) : null);
  const [pool, setPool] = useState<number | null>(param("pool"));
  const [pg, setPg] = useState<number | null>(param("pg"));
  const [all, setAll] = useState(false);
  const [view, setView] = useState<GridView>(params.get("view") === "scrub" ? "scrub" : "state");
  // A link followed while the page is open.
  useEffect(() => {
    const p = param("pool");
    if (p == null) return;
    setPool(p);
    setPg(param("pg"));
    setAll(false);
    if (params.get("view") === "scrub") setView("scrub");
  }, [params]);
  const scrubs = usePgScrubs(pool, view === "scrub");
  // The picked PG's load and top volumes, every 5 s while a load view shows.
  const loadView = view === "reads" || view === "writes";
  const pgHeat = usePoll(async () => (pool == null || pg == null || all || !loadView ? null : await cluster.getPgHeat({ pool, pg })), loadView ? 5000 : 0);
  // Loaded when asked for, not polled: a pool may have many PGs.
  const pgs = usePoll(
    async () => (pool == null || (pg == null && !all) ? null : (await cluster.listPgs({ pool, pg: all ? undefined : pg! })).pgs),
    0,
  );
  const { reload } = pgs;
  useEffect(() => {
    reload();
  }, [reload, pool, pg, all]);
  const reloadHeat = pgHeat.reload;
  useEffect(() => {
    reloadHeat();
  }, [reloadHeat, pool, pg, all, view]);
  const open = (p: number) => {
    setPool(p);
    setPg(null);
    setAll(false);
  };
  return (
    <>
      <Card title="Pools" actions={can("store") && <Button onClick={create}>Create pool</Button>}>
        <ErrorText error={status.error ?? error} />
        {notice && <p className="text-sm text-emerald-700 mb-2">{notice}</p>}
        <Table head={["Pool", "Kind", "Copies", "Domain", "Chunk", "PGs", "Space", "Dedup", "States", "Clean", "Degraded", "Backfilling", "Inactive", ""]}>
          {(status.data?.pools ?? []).map((p) => {
            const c = p.pgs;
            const total = p.pgCount || 1;
            const saved = savedCell(p);
            const blocked = undoBlocked(p);
            const noSweep = sweepBlocked(p);
            return (
              <tr key={p.id} data-testid={`pool-${p.id}`}>
                <td className={td}>
                  {p.id} {p.name}
                </td>
                <td className={td}>{p.kind}</td>
                <td className={td}>
                  {p.size}/{p.minSize}
                </td>
                <td className={td}>{p.domain}</td>
                <td className={td}>{p.chunkSize ? `${p.chunkSize / 1024}K` : "–"}</td>
                <td className={td}>{p.pgCount}</td>
                <td className={td}>
                  <Space total={p.totalBytes} free={p.freeBytes} testId={`pool-${p.id}-space`} />
                  {(p.fullness === "nearfull" || p.fullness === "full") && (
                    // Past a threshold (D27): full refuses new data.
                    <div
                      data-testid={`pool-${p.id}-fullness`}
                      className={`text-xs ${p.fullness === "full" ? "text-red-700 dark:text-red-400" : "text-amber-700 dark:text-amber-400"}`}
                    >
                      {p.fullness}
                      {p.fullestDevice != null && ` (device ${p.fullestDevice})`}
                    </div>
                  )}
                </td>
                <td className={td} data-testid={`pool-${p.id}-dedup`}>
                  {p.id === 0 ? (
                    "–"
                  ) : (
                    <>
                      {dedupOn(p) ? "on" : "off"}
                      {dedupSettings(p) != null && <div className="text-xs text-slate-500 whitespace-normal max-w-64">{dedupSettings(p)}</div>}
                      {saved != null && (
                        <div className="text-xs whitespace-normal max-w-64" data-testid={`pool-${p.id}-saved`} title="Saved by dedup: bytes referenced less bytes held in content objects, at the pool's last sweep (D555)">
                          {saved}
                        </div>
                      )}
                      {backlogText(p, fmtTime) != null && (
                        <div className="text-xs whitespace-normal max-w-64" data-testid={`pool-${p.id}-backlog`} title="Cold data dedup's passes haven't read within the round; the time left is that of the slowest device (D589)">
                          {backlogText(p, fmtTime)}
                        </div>
                      )}
                    </>
                  )}
                </td>
                <td className={td}>
                  <div className="flex h-2.5 w-40 rounded-sm overflow-hidden bg-slate-200 dark:bg-slate-700">
                    {STATES.map(([k, color]) => {
                      const n = c?.[k] ?? 0;
                      return n ? <span key={k} className={color} style={{ width: `${(100 * n) / total}%` }} /> : null;
                    })}
                  </div>
                </td>
                <td className={td}>{c?.clean ?? 0}</td>
                <td className={td}>{c?.degraded ?? 0}</td>
                <td className={td}>{c?.backfilling ?? 0}</td>
                <td className={td}>{c?.inactive ?? 0}</td>
                <td className={`${td} flex gap-2 items-center`}>
                  <button className="text-sky-700 dark:text-sky-300 hover:underline" onClick={() => open(p.id)}>
                    PGs
                  </button>
                  {can("store") && p.id !== 0 && (
                    <>
                      <Button onClick={() => edit(p)}>Edit</Button>
                      <Button onClick={() => setDialog({ kind: "devices", p })}>Devices</Button>
                      <Button onClick={() => editDedup(p)}>Dedup</Button>
                      <Button disabled={noSweep != null} title={noSweep ?? "Start the pool's next dedup sweep now, not when its day comes"} onClick={() => setDialog({ kind: "sweep", p })}>
                        Sweep now
                      </Button>
                      <Button kind="danger" disabled={blocked != null} title={blocked ?? "Give the pool's deduplicated data blocks of its own again"} onClick={() => setDialog({ kind: "undo", p })}>
                        Undo dedup
                      </Button>
                      <Button kind="danger" onClick={() => planDelete(p)}>
                        Delete
                      </Button>
                    </>
                  )}
                </td>
              </tr>
            );
          })}
        </Table>
        <Cli cmd="pools" />
      </Card>
      {dialog?.kind === "create" && (
        <ActionDialog
          title="Create a pool"
          submit="Create"
          cli={createCli()}
          run={async () => {
            const size = num(copies, "Copies");
            const r = await cluster.createPool({
              name: name.trim(),
              kind,
              size: size ?? (kind === "cache" ? 1 : 3),
              minSize: num(min, "Min"),
              pgCount: num(pgCount, "PGs"),
              domain,
              classes: splitClasses(classes),
              force,
              autoscale,
              cacheGrace: kind === "cache" ? num(grace, "The grace") : undefined,
            });
            setNotice(`Pool ${r.pool} ${name} made, ${r.pgCount} PGs.`);
          }}
          onClose={close}
        >
          <Field label="Name">
            <input className={input} value={name} onChange={(e) => setName(e.target.value)} />
          </Field>
          <Field label="Kind">
            <select className={input} value={kind} onChange={(e) => setKind(e.target.value)}>
              <option value="replicated">replicated</option>
              <option value="cache">cache</option>
            </select>
          </Field>
          <Field label="Classes (comma-separated)">
            <input className={input} value={classes} onChange={(e) => setClasses(e.target.value)} />
          </Field>
          <div className="grid grid-cols-3 gap-2">
            <Field label={`Copies (${kind === "cache" ? 1 : 3})`}>
              <input className={input} value={copies} onChange={(e) => setCopies(e.target.value)} />
            </Field>
            <Field label="Min (half, rounded up)">
              <input className={input} value={min} onChange={(e) => setMin(e.target.value)} />
            </Field>
            <Field label="PGs (about 100 per device)">
              <input className={input} value={pgCount} onChange={(e) => setPgCount(e.target.value)} />
            </Field>
          </div>
          <Field label="A copy per">
            <select className={input} value={domain} onChange={(e) => setDomain(e.target.value)}>
              <option value="device">device</option>
              <option value="host">host</option>
              <option value="rack">rack</option>
            </select>
          </Field>
          <label className="text-sm flex gap-2 items-center">
            <input type="checkbox" checked={autoscale} onChange={(e) => setAutoscale(e.target.checked)} />
            Double its PGs as devices are added (autoscale)
          </label>
          {kind === "cache" && (
            <Field label="Seconds a PG waits for a down node (0–3600)">
              <input className={input} value={grace} onChange={(e) => setGrace(e.target.value)} />
            </Field>
          )}
          <label className="text-sm flex gap-2 items-center">
            <input type="checkbox" checked={force} onChange={(e) => setForce(e.target.checked)} />
            Allow hard disks with flash (force)
          </label>
        </ActionDialog>
      )}
      {dialog?.kind === "edit" && (
        <ActionDialog
          title={`Change pool ${dialog.p.id} ${dialog.p.name}`}
          submit="Save"
          cli={editCli(dialog.p)}
          run={async () => {
            const p = dialog.p;
            const was = p.classes.length ? p.classes.join(",") : "any";
            const every = classes.trim() === "any";
            const r = await cluster.setPool({
              pool: p.id,
              classes: classes !== was && !every ? splitClasses(classes) : [],
              everyDevice: classes !== was && every,
              name: name !== p.name ? name.trim() : undefined,
              domain: domain !== p.domain ? domain : undefined,
              pgCount: split ? p.pgCount * 2 : undefined,
              autoscale: autoscale !== p.autoscale ? autoscale : undefined,
              cacheGrace: p.kind === "cache" && grace !== String(p.cacheGrace) ? num(grace, "The grace") : undefined,
              force,
            });
            setNotice(
              `Pool ${p.id} changed${split ? `; splitting to ${p.pgCount * 2} PGs` : ""}${r.mixedKinds ? " (hard disks with flash)" : ""}.`,
            );
          }}
          onClose={close}
        >
          <Field label="Name">
            <input className={input} value={name} onChange={(e) => setName(e.target.value)} />
          </Field>
          <Field label="Classes (comma-separated; any: every device)">
            <input className={input} value={classes} onChange={(e) => setClasses(e.target.value)} />
          </Field>
          <Field label="A copy per">
            <select className={input} value={domain} onChange={(e) => setDomain(e.target.value)}>
              <option value="device">device</option>
              <option value="host">host</option>
              <option value="rack">rack</option>
            </select>
          </Field>
          <label className="text-sm flex gap-2 items-center">
            <input type="checkbox" checked={autoscale} onChange={(e) => setAutoscale(e.target.checked)} />
            Double its PGs as devices are added (autoscale)
          </label>
          {!dialog.p.splitting && (
            <label className="text-sm flex gap-2 items-center">
              <input type="checkbox" checked={split} onChange={(e) => setSplit(e.target.checked)} />
              Split its {dialog.p.pgCount} PGs to {dialog.p.pgCount * 2}
            </label>
          )}
          {dialog.p.kind === "cache" && (
            <Field label="Seconds a PG waits for a down node (0–3600)">
              <input className={input} value={grace} onChange={(e) => setGrace(e.target.value)} />
            </Field>
          )}
          <label className="text-sm flex gap-2 items-center">
            <input type="checkbox" checked={force} onChange={(e) => setForce(e.target.checked)} />
            Allow hard disks with flash (force)
          </label>
          <p className="text-sm">PGs move as its classes or domain change; a split pauses each PG for a moment.</p>
        </ActionDialog>
      )}
      {dialog?.kind === "devices" && (
        <ActionDialog title={`Pool ${dialog.p.id} ${dialog.p.name}'s devices`} submit="Done" run={async () => {}} onClose={close}>
          <PoolDevices
            p={(status.data?.pools ?? []).find((q) => q.id === dialog.p.id) ?? dialog.p}
            devices={devices}
            onChange={status.reload}
          />
        </ActionDialog>
      )}
      {dialog?.kind === "delete" && (
        <ActionDialog
          title={`Delete pool ${dialog.p.id} ${dialog.p.name}`}
          submit={dialog.volumes.length ? "Delete it and its volumes" : "Delete"}
          kind="danger"
          cli={`pool delete --pool ${dialog.p.id}${dialog.volumes.length ? " --force" : ""}`}
          run={async () => {
            if (dialog.volumes.length && !force) throw new Error("Tick the box to delete its volumes too");
            const r = await cluster.deletePool({ pool: dialog.p.id, force: dialog.volumes.length > 0 });
            setNotice(
              r.operation?.id
                ? `Deleting pool ${dialog.p.id} with its volumes: operation ${r.operation.id} (Operations).`
                : `Pool ${dialog.p.id} deleted.`,
            );
          }}
          onClose={close}
        >
          <p className="text-sm">
            It leaves the map at once and its id is never given again; each device deletes its data within a minute or so
            (D181). This needs a login of the last 10 minutes.
          </p>
          {dialog.volumes.length > 0 && (
            <>
              <p className="text-sm text-red-700">
                It holds {dialog.volumes.length} volume(s), deleted first with their snapshots, even attached ones:
              </p>
              <ul className="text-xs font-mono max-h-40 overflow-auto">
                {dialog.volumes.map((v) => (
                  <li key={v.id}>
                    {v.name || v.id}
                    {v.attachedBy && ` (attached by ${v.attachedBy})`}
                  </li>
                ))}
              </ul>
              <label className="text-sm flex gap-2 items-center">
                <input type="checkbox" checked={force} onChange={(e) => setForce(e.target.checked)} />
                Delete them too (force)
              </label>
            </>
          )}
        </ActionDialog>
      )}
      {dialog?.kind === "dedup" &&
        (() => {
          const p = dialog.p;
          const ch = ddChange(p);
          return (
            <ActionDialog
              title={`Dedup in pool ${p.id} ${p.name}`}
              submit="Save"
              disabled={ch == null || ch instanceof Error}
              cli={ch == null || ch instanceof Error ? undefined : ch.cli}
              run={async () => {
                if (ch instanceof Error) throw ch;
                if (ch == null) return;
                await cluster.setPool({ pool: p.id, ...ch.req });
                setNotice(`Pool ${p.id}: dedup ${ch.req.dedup ? "on" : "off"}${!ch.req.dedup && ch.req.dedupRateMib != null ? `, sweeps at ${ch.req.dedupRateMib} MiB/s a device` : ""}.`);
              }}
              onClose={close}
            >
              <label className="text-sm flex gap-2 items-center">
                <input type="checkbox" checked={dd.on} onChange={(e) => setDd({ ...dd, on: e.target.checked })} />
                Deduplicate cold data (dedup on)
              </label>
              {dd.on ? (
                <div className="grid grid-cols-3 gap-2">
                  <Field label="Cold after (seconds unchanged)">
                    <input className={input} inputMode="numeric" value={dd.coldAfter} onChange={(e) => setDd({ ...dd, coldAfter: e.target.value })} />
                  </Field>
                  <Field label="Round (hours, 1–720)">
                    <input className={input} inputMode="numeric" value={dd.everyHours} onChange={(e) => setDd({ ...dd, everyHours: e.target.value })} />
                  </Field>
                  <Field label="Rate (MiB/s a device, 1–1024)">
                    <input className={input} inputMode="numeric" value={dd.rateMib} onChange={(e) => setDd({ ...dd, rateMib: e.target.value })} />
                  </Field>
                </div>
              ) : (
                <div className="grid grid-cols-3 gap-2">
                  <Field label="Sweep rate (MiB/s a device, 1–1024)">
                    <input className={input} inputMode="numeric" value={dd.rateMib} onChange={(e) => setDd({ ...dd, rateMib: e.target.value })} />
                  </Field>
                </div>
              )}
              {ch instanceof Error && <p className="text-sm text-red-700 dark:text-red-400">{ch.message}</p>}
              <p className="text-sm">
                {dd.on
                  ? "Passes look up each chunk unchanged for the cold-after once a round, reading at most the rate on each device, and turn copies into references to one content object. On needs the on-device index on every device of the pool."
                  : "Off stops the passes; what is deduplicated stays so and reads as before, and sweeps free content objects nothing names, writing at most the sweep rate on each device. Undo dedup gives it blocks of its own again."}
              </p>
            </ActionDialog>
          );
        })()}
      {dialog?.kind === "sweep" && (
        <ActionDialog
          title={`Dedup sweep in pool ${dialog.p.id} ${dialog.p.name}`}
          submit="Sweep now"
          cli={`pool dedup sweep --pool ${dialog.p.id}`}
          run={async () => {
            const r = await cluster.startDedupSweep({ pool: dialog.p.id });
            setNotice(`Pool ${dialog.p.id}: dedup sweep ${r.sweep} ${r.started ? "started" : "already running"}${r.operation ? `: operation ${r.operation.id} (Operations)` : ""}.`);
          }}
          onClose={close}
        >
          <p className="text-sm">
            Starts the pool's next sweep now rather than when its day comes; while one runs, that one goes on. Each PG
            marks the content objects its references name, writing at most the pool's dedup rate on each device. Content
            objects marked in neither of the last two complete sweeps are freed, so space comes back after two sweeps, and
            what dedup saved is measured again. It runs as an operation, followed and cancelled on the Operations page.
          </p>
        </ActionDialog>
      )}
      {dialog?.kind === "undo" &&
        (() => {
          const p = dialog.p;
          let u: ReturnType<typeof undoRequest> | Error;
          try {
            u = undoRequest(p, undoRate);
          } catch (e) {
            u = e as Error;
          }
          return (
            <ActionDialog
              title={`Undo dedup in pool ${p.id} ${p.name}`}
              submit="Undo dedup"
              kind="danger"
              disabled={typed !== (p.name || String(p.id)) || u instanceof Error}
              cli={u instanceof Error ? undefined : u.cli}
              run={async () => {
                if (u instanceof Error) throw u;
                const r = await cluster.undoDedup(u.req);
                setNotice(`Undoing dedup in pool ${p.id}: operation ${r.operation?.id} (Operations).`);
              }}
              onClose={close}
            >
              <p className="text-sm">
                Every PG rewrites what its references name into blocks of their own, in rounds, so the pool's use only
                grows. It stops, failed, once the pool is nearfull, saying how much is left; started again, it goes on
                from there. It runs as an operation, followed and cancelled on the Operations page.
              </p>
              {savedCell(p) != null && <p className="text-sm">At its last sweep: {savedCell(p)}.</p>}
              <Field label="Rate (MiB/s for the whole pool, copies counted, 1–1024; empty: 64 a device)">
                <input className={input} inputMode="numeric" value={undoRate} onChange={(e) => setUndoRate(e.target.value)} />
              </Field>
              {u instanceof Error && <p className="text-sm text-red-700 dark:text-red-400">{u.message}</p>}
              <Field label={`Type ${p.name || p.id} to undo dedup in it`}>
                <input className={input} value={typed} onChange={(e) => setTyped(e.target.value)} autoFocus />
              </Field>
            </ActionDialog>
          );
        })()}
      {pool != null && (
        <Card
          title={`Pool ${pool}'s PGs`}
          actions={
            <>
              <div className="flex rounded-md border border-slate-300 dark:border-slate-600 overflow-hidden text-sm" role="group" aria-label="Show">
                {(["state", "reads", "writes", "scrub"] as GridView[]).map((v) => (
                  <button key={v} className={`px-2 py-1 ${view === v ? "bg-sky-600 text-white" : "bg-white dark:bg-slate-800"}`} onClick={() => setView(v)} data-testid={`grid-view-${v}`}>
                    {v === "state" ? "State" : v === "reads" ? "Reads" : v === "writes" ? "Writes" : "Scrub"}
                  </button>
                ))}
              </div>
              {!all && <Button onClick={() => setAll(true)}>List all</Button>}
            </>
          }
        >
          <PgGrid
            key={pool}
            pool={pool}
            max={16}
            view={view}
            scrub={scrubs.data}
            picked={all ? null : pg}
            onPick={(i) => (setAll(false), setPg(i))}
          />
          {view === "scrub" && <ErrorText error={scrubs.error} />}
          {view === "scrub" &&
            pg != null &&
            !all &&
            (() => {
              const g = scrubs.data?.pgs.find((x) => x.pg === pg);
              return g ? <PgScrubDetail pool={pool} g={g} /> : null;
            })()}
          {pgHeat.data && pg != null && loadView && (
            <div className="text-sm grid gap-2" data-testid="pg-heat">
              <p>
                PG {pool}.{pg}: {fmtRate(pgHeat.data.readOps[pg] ?? 0)} reads/s, {fmtRate(pgHeat.data.writeOps[pg] ?? 0)} writes/s
                {pgHeat.data.primaries[pg] != null && pgHeat.data.primaries[pg] !== 4294967295 && ` on device ${pgHeat.data.primaries[pg]}`}
              </p>
              <Table head={["Volume", "Pool", "Requests/s", "MiB/s"]} empty="No volume traffic in the last window.">
                {pgHeat.data.top.map((v) => (
                  <tr key={v.id || v.name}>
                    <td className={td}>{v.name || v.id}</td>
                    <td className={td}>{v.pool || "-"}</td>
                    <td className={td}>{fmtRate(v.ops)}</td>
                    <td className={td}>{(v.bytes / 1048576).toFixed(1)}</td>
                  </tr>
                ))}
              </Table>
            </div>
          )}
          {pg != null && !all && can("operate", true) && (
            <PgObjects
              key={`${pool}.${pg}`}
              pool={pool}
              pg={pg}
              inconsistent={(() => {
                const g = scrubs.data?.pgs.find((x) => x.pg === pg);
                return !!(g?.light?.unresolved || g?.deep?.unresolved);
              })()}
            />
          )}
          <ErrorText error={pgs.error} />
          {(pg != null || all) && (
            <Table head={["PG", "Epoch", "Acting", "Up"]}>
              {(pgs.data ?? []).map((g) => (
                <tr key={g.pg}>
                  <td className={td}>
                    {pool}.{g.pg}
                  </td>
                  <td className={td}>{String(g.epoch)}</td>
                  <td className={`${td} font-mono`}>{set(g.acting)}</td>
                  <td className={`${td} font-mono`}>{set(g.up)}</td>
                </tr>
              ))}
            </Table>
          )}
          <Cli
            cmd={
              view === "scrub"
                ? `scrub pgs --pool ${pool}`
                : view !== "state"
                ? `pg-grid --pool ${pool} --heat ${view === "reads" ? "read" : "write"}${pg != null && !all ? ` --pg ${pg}` : ""}`
                : pg != null && !all
                  ? `pgs --pool ${pool} --pg ${pg}`
                  : `pg-grid --pool ${pool}`
            }
          />
        </Card>
      )}
      {pool != null && <ScrubCard pool={pool} />}
    </>
  );
}
