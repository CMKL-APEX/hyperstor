// Running and recent operations (drains, flattens, purges, dedup undos;
// finished ones are kept a week) with their progress; cancel those that
// stop part way (operators). In a realm, those on its tenants' volumes
// and one's own (D283).
import { useState } from "react";
import { cluster, ops } from "../api";
import { backlogText, catchingUp } from "../dedup";
import { OperationState, type Operation } from "../gen/hyperstor/v1/admin_pb";
import { ActionDialog, Card, Cli, ErrorText, Pill, Table, fmtTime, realmOf, td, useCan, usePoll, useRealm, Button } from "../ui";

// The kinds that stop part way when cancelled, as the map service
// allows (D121, D555); the others run to their end.
const CANCELLABLE = new Set(["drain", "remove-device", "copy", "move", "scrub", "dedup-undo", "dedup-sweep", "dedup-free"]);

const STATE: Record<number, [string, "ok" | "warn" | "error" | "muted"]> = {
  [OperationState.RUNNING]: ["running", "warn"],
  [OperationState.DONE]: ["done", "ok"],
  [OperationState.FAILED]: ["failed", "error"],
  [OperationState.CANCELLED]: ["cancelled", "muted"],
};

export default function Operations() {
  const can = useCan();
  const realm = useRealm();
  const list = usePoll(async () => (await ops.listOperations({})).operations, 2000);
  // Dedup's passes aren't operations, as they never end; what they still
  // have to read shows here while there is any (D589). Not in a realm,
  // which has no pools of its own.
  const pools = usePoll(async () => (realm ? [] : (await cluster.getStatus({})).pools.filter(catchingUp)), 10000);
  const [cancel, setCancel] = useState<Operation | null>(null);
  return (
    <Card title="Operations">
      <ErrorText error={list.error} />
      {(pools.data ?? []).map((p) => (
        <p key={p.id} className="text-sm mb-2" data-testid={`dedup-backlog-${p.id}`}>
          Dedup catch-up, pool {p.id} {p.name}: {backlogText(p, fmtTime)}
        </p>
      ))}
      <Table
        head={["Id", "Kind", "Target", ...(realm ? [] : ["Realm"]), "State", "Progress", "Started", "Finished", "By", "Message", ""]}
        empty="No operations."
      >
        {(list.data ?? []).map((o) => {
          const [text, tone] = STATE[o.state] ?? ["unknown", "muted"];
          return (
            <tr key={o.id} data-testid={`op-${o.id}`}>
              <td className={`${td} font-mono text-xs`}>{o.id}</td>
              <td className={td}>{o.kind}</td>
              <td className={td}>{o.target}</td>
              {!realm && <td className={td}>{o.tenant === undefined ? "–" : realmOf(o.realm, o.tenant)}</td>}
              <td className={td}>
                <Pill tone={tone}>{text}</Pill>
              </td>
              <td className={td}>
                {o.total ? (
                  <div className="flex items-center gap-2">
                    <div className="w-24 h-2 rounded-sm bg-slate-200 dark:bg-slate-700 overflow-hidden">
                      <div className="h-full bg-sky-500" style={{ width: `${(100 * o.done) / o.total}%` }} />
                    </div>
                    {o.done}/{o.total}
                  </div>
                ) : (
                  "–"
                )}
              </td>
              <td className={td}>{fmtTime(o.startedUnix)}</td>
              <td className={td}>{fmtTime(o.finishedUnix)}</td>
              <td className={`${td} text-xs`}>{o.createdBy}</td>
              <td className={`${td} whitespace-normal`}>{o.message}</td>
              <td className={td}>
                {!realm && can("operate") && o.state === OperationState.RUNNING && CANCELLABLE.has(o.kind) && <Button onClick={() => setCancel(o)}>Cancel</Button>}
              </td>
            </tr>
          );
        })}
      </Table>
      <Cli cmd={`${realm ? `--in-realm ${realm} ` : ""}op list`} />
      {cancel && (
        <ActionDialog
          title={`Cancel ${cancel.kind} ${cancel.id}`}
          submit="Cancel it"
          kind="danger"
          cli={`op cancel --id ${cancel.id}`}
          run={() => ops.cancelOperation({ id: cancel.id })}
          onClose={(done) => {
            setCancel(null);
            if (done) list.reload();
          }}
        >
          <p className="text-sm">
            {cancel.kind === "drain"
              ? "A cancelled drain brings the node's devices back in."
              : cancel.kind === "dedup-undo"
                ? "What it rewrote stays; started again, it goes on from what is left."
                : cancel.kind === "dedup-sweep"
                  ? "The sweep is abandoned: it never completes, and the next starts at its usual time or with Sweep now. Freeing still waits for two complete sweeps."
                  : cancel.kind === "dedup-free"
                    ? "Each node stops after the PG it is on. The pool's next completed sweep frees the rest."
                    : "It stops part way, undoing what it can."}
          </p>
        </ActionDialog>
      )}
    </Card>
  );
}
