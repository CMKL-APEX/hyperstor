// One PG's objects, compared copy by copy (#535): for an operator looking
// into a PG whose copies differ. Asked on request only: each listing asks
// every acting member for its digests and is audited, since object names
// are data (S3 keys, file names).
import { useState } from "react";
import { Link } from "react-router-dom";
import { cluster } from "./api";
import { CopyState, type ListPgObjectsResponse, type ObjectCopy, type PgObject } from "./gen/hyperstor/v1/cluster_pb";
import { Button, Cli, ErrorText, Pill, Table, td } from "./ui";

const PAGE = 200;

function copyText(c: ObjectCopy) {
  switch (c.state) {
    case CopyState.PRESENT:
      return c.digest;
    case CopyState.MISSING:
      return "missing";
    case CopyState.DAMAGED:
      return "damaged";
    default:
      return "unknown";
  }
}

function what(o: PgObject) {
  const c = o.chunk;
  if (!c) return <span className="font-mono">{`ns ${o.namespace} ${o.name}`}</span>;
  const vols = c.volumes.length
    ? c.volumes.map((v, i) => (
        <span key={v.id}>
          {i > 0 && ", "}
          <Link className="text-sky-700 dark:text-sky-300 hover:underline" to={`/volumes?id=${v.id}`}>
            {v.name || v.id}
          </Link>
        </span>
      ))
    : <span className="font-mono">{`lineage ${c.lineage}`}</span>;
  return (
    <span>
      {vols} chunk {String(c.chunk)} at {String(c.offset)}
    </span>
  );
}

export function PgObjects({ pool, pg, inconsistent }: { pool: number; pg: number; inconsistent?: boolean }) {
  const [differing, setDiffering] = useState(!!inconsistent);
  const [deep, setDeep] = useState(false);
  const [offset, setOffset] = useState(0);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [r, setR] = useState<ListPgObjectsResponse | null>(null);
  const load = async (at: number) => {
    setBusy(true);
    setError(null);
    try {
      setR(await cluster.listPgObjects({ pool, pg, differing, deep, offset: at, limit: PAGE }));
      setOffset(at);
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className="grid gap-2 text-sm" data-testid="pg-objects">
      <div className="flex flex-wrap items-center gap-3">
        <Button onClick={() => load(0)} disabled={busy}>
          {busy ? (deep ? "Reading the PG…" : "Asking the members…") : r ? "List again" : "List objects"}
        </Button>
        <label className="flex gap-1 items-center">
          <input type="checkbox" checked={differing} onChange={(e) => setDiffering(e.target.checked)} data-testid="pg-objects-differing" />
          Only copies that differ
        </label>
        <label className="flex gap-1 items-center" title="Each member reads the PG's blocks and checks their CRCs first, as a deep scrub does">
          <input type="checkbox" checked={deep} onChange={(e) => setDeep(e.target.checked)} />
          Read the data (deep)
        </label>
      </div>
      <ErrorText error={error} />
      {r && (
        <>
          <p data-testid="pg-objects-summary">
            PG {pool}.{pg} at map epoch {String(r.mapEpoch)}: {r.objects} object(s),{" "}
            {r.differing ? <Pill tone="error">{r.differing} differing</Pill> : <Pill tone="ok">copies agree</Pill>}
          </p>
          {r.errors.map((e) => (
            <p key={e.device} className="text-amber-700 dark:text-amber-400">
              Device {e.device} didn't answer: {e.message}
            </p>
          ))}
          <div className="overflow-x-auto">
            <Table
              head={["", "Object", "Version", ...r.devices.map((d, i) => `Device ${d}${i === 0 ? " (primary)" : ""}`)]}
              empty={differing ? "No copies differ." : "The PG holds no objects."}
            >
              {r.rows.map((o) => (
                <tr key={`${o.namespace}/${o.name}/${o.version}`} data-testid="pg-object" className={o.differ ? "bg-red-50 dark:bg-red-950" : undefined}>
                  <td className={td}>{o.differ ? "≠" : ""}</td>
                  <td className={td}>{what(o)}</td>
                  <td className={td}>{String(o.version)}</td>
                  {o.copies.map((c) => (
                    <td key={c.device} className={`${td} font-mono`}>
                      {copyText(c)}
                      {c.blocks != null && <span className="text-slate-500"> · {String(c.blocks)} blocks</span>}
                    </td>
                  ))}
                </tr>
              ))}
            </Table>
          </div>
          {r.matched > PAGE && (
            <div className="flex gap-2 items-center">
              <Button onClick={() => load(Math.max(0, offset - PAGE))} disabled={busy || offset === 0}>
                Previous
              </Button>
              <span>
                {offset + 1}–{Math.min(offset + PAGE, r.matched)} of {r.matched}
              </span>
              <Button onClick={() => load(offset + PAGE)} disabled={busy || offset + PAGE >= r.matched}>
                Next
              </Button>
            </div>
          )}
        </>
      )}
      <Cli cmd={`pg objects --pool ${pool} --pg ${pg}${differing ? " --differing" : ""}${deep ? " --deep" : ""}`} />
    </div>
  );
}
