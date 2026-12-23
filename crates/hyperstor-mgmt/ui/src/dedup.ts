// Dedup on the Pools page (D564, 34-dedup.md §37.10.5–§37.10.7): what a
// pool's state and savings read as, what its settings dialog sends, and
// when an undo may start. Plain functions, as hsctl's, tested with
// `bun test` (dedup.test.ts).
import type { Pool } from "./gen/hyperstor/v1/cluster_pb";

/** The pool fields dedup reads. */
export type DedupPool = Pick<
  Pool,
  "id" | "dedupColdAfter" | "dedupEveryHours" | "dedupRateMib" | "dedupReferencedBytes" | "dedupContentBytes" | "dedupSweep"
>;

/** What `SetPool` takes when nothing is said (D503, D546). */
export const DEFAULTS = { coldAfter: 86400, everyHours: 24, rateMib: 64 } as const;
/** A round's hours and a pass's rate, as the map service takes them (D546). */
export const ROUND_HOURS = [1, 720] as const;
export const RATE_MIB = [8, 1024] as const;

/** Bytes as hsctl prints them (`bytes_text`): `512 B`, `1.5 MiB`. */
export function bytesText(n: bigint | number): string {
  const units = ["KiB", "MiB", "GiB", "TiB", "PiB"];
  const b = typeof n === "bigint" ? n : BigInt(Math.max(0, Math.floor(n)));
  if (b < 1024n) return `${b} B`;
  let v = Number(b) / 1024;
  let u = 0;
  while (v >= 1024 && u + 1 < units.length) {
    v /= 1024;
    u++;
  }
  return `${v.toFixed(1)} ${units[u]}`;
}

export const dedupOn = (p: DedupPool) => p.dedupColdAfter != null;

/** Its settings while on: cold-after, round and rate, as the map holds
 * them; null while off. */
export function dedupSettings(p: DedupPool): string | null {
  if (p.dedupColdAfter == null) return null;
  return `cold after ${p.dedupColdAfter} s, every ${p.dedupEveryHours ?? DEFAULTS.everyHours} h, ${p.dedupRateMib ?? DEFAULTS.rateMib} MiB/s a device`;
}

/** What the last sweep that measured the pool found (D555), as hsctl's
 * `dedup_saved`; null until one did. */
export function savedText(p: DedupPool): string | null {
  const r = p.dedupReferencedBytes;
  const c = p.dedupContentBytes;
  if (r == null || c == null) return null;
  return `saved ${bytesText(r > c ? r - c : 0n)} (${bytesText(r)} referenced in ${bytesText(c)} of content objects) at sweep ${p.dedupSweep ?? 0n}`;
}

/** The Pools page's *saved by dedup* cell: the savings; with dedup on
 * and nothing measured yet, that (not 0); with it off, the savings only
 * while content objects are left (as `hsctl pools`), else nothing. */
export function savedCell(p: DedupPool): string | null {
  const s = savedText(p);
  if (dedupOn(p)) return s ?? "not measured yet: the next sweep measures it";
  return s != null && (p.dedupContentBytes ?? 0n) > 0n ? s : null;
}

/** Why an undo can't start now, or null if it can (D555: refused while
 * dedup is on; .meta has none). */
export function undoBlocked(p: DedupPool): string | null {
  if (p.id === 0) return ".meta has no dedup";
  if (dedupOn(p)) return "Dedup is on: turn it off first, as the cluster refuses an undo while it is on";
  return null;
}

/** The settings dialog's fields, as typed. */
export type DedupForm = { on: boolean; coldAfter: string; everyHours: string; rateMib: string };

/** The form a pool's settings dialog opens with: its own, else the
 * defaults. */
export function dedupForm(p: DedupPool): DedupForm {
  return {
    on: dedupOn(p),
    coldAfter: String(p.dedupColdAfter ?? DEFAULTS.coldAfter),
    everyHours: String(p.dedupEveryHours ?? DEFAULTS.everyHours),
    rateMib: String(p.dedupRateMib ?? DEFAULTS.rateMib),
  };
}

/** `SetPool`'s dedup fields (11–14). */
export type DedupChange = { dedup?: boolean; dedupColdAfter?: number; dedupEveryHours?: number; dedupRateMib?: number };

/** What saving the form asks of `SetPool`, and the hsctl command that
 * does the same; null when it changes nothing. A setting goes only when
 * it differs from the pool's own (or, turning dedup on, from the
 * default), as hsctl leaves an unsaid one as it is. Throws on a value
 * out of range. */
export function dedupChange(p: DedupPool, f: DedupForm): { req: DedupChange; cli: string } | null {
  const cmd = `pool set --pool ${p.id}`;
  if (!f.on) return dedupOn(p) ? { req: { dedup: false }, cli: `${cmd} --dedup off` } : null;
  const whole = (s: string, what: string, lo: number, hi: number) => {
    const t = s.trim();
    const n = Number(t);
    if (t === "" || !/^\d+$/.test(t) || n < lo || n > hi) throw new Error(`${what}: a whole number from ${lo} to ${hi}`);
    return n;
  };
  const cold = whole(f.coldAfter, "Cold after (seconds)", 0, 4294967295);
  const every = whole(f.everyHours, "Round (hours)", ...ROUND_HOURS);
  const rate = whole(f.rateMib, "Rate (MiB/s)", ...RATE_MIB);
  const now = dedupForm(p);
  const req: DedupChange = { dedup: true };
  const args = [`${cmd} --dedup on`];
  if (String(cold) !== now.coldAfter) {
    req.dedupColdAfter = cold;
    args.push(`--cold-after ${cold}`);
  }
  if (String(every) !== now.everyHours) {
    req.dedupEveryHours = every;
    args.push(`--dedup-every ${every}`);
  }
  if (String(rate) !== now.rateMib) {
    req.dedupRateMib = rate;
    args.push(`--dedup-rate ${rate}`);
  }
  if (dedupOn(p) && args.length === 1) return null;
  return { req, cli: args.join(" ") };
}
