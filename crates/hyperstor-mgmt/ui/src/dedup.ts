// Dedup on the Pools page (D564, 34-dedup.md §37.10.5–§37.10.7): what a
// pool's state and savings read as, what its settings dialog sends, and
// when an undo may start and at what rate (D566, D567, D570), and when a
// sweep may be started now (D571). Plain functions, as hsctl's, tested with
// `bun test` (dedup.test.ts).
import type { Pool } from "./gen/hyperstor/v1/cluster_pb";

/** The pool fields dedup reads. */
export type DedupPool = Pick<
  Pool,
  "id" | "dedupColdAfter" | "dedupEveryHours" | "dedupRateMib" | "dedupReferencedBytes" | "dedupContentBytes" | "dedupSweep"
> &
  Partial<Pick<Pool, "dedupBacklogBytes" | "dedupBacklogRate" | "dedupBacklogSecs" | "dedupBacklogSince">>;

/** What `SetPool` takes when nothing is said (D503, D546). */
export const DEFAULTS = { coldAfter: 86400, everyHours: 24, rateMib: 64 } as const;
/** A round's hours and a pass's rate, as the map service takes them (D546). */
export const ROUND_HOURS = [1, 720] as const;
export const RATE_MIB = [1, 1024] as const;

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
 * them; while off, the rate its sweeps write at if it kept one (D570, as
 * hsctl's "dedup off, sweeps at R MiB/s a device"); else null. */
export function dedupSettings(p: DedupPool): string | null {
  if (p.dedupColdAfter == null) return p.dedupRateMib == null ? null : `sweeps at ${p.dedupRateMib} MiB/s a device`;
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

/** A time left in its two largest units, as hsctl's `left_text`. */
export function leftText(secs: bigint | number): string {
  const s = Number(secs);
  if (s < 60) return `${s} s`;
  const m = Math.ceil(s / 60);
  if (m < 60) return `${m} min`;
  if (m < 1440) return `${Math.floor(m / 60)} h ${m % 60} min`;
  return `${Math.floor(m / 1440)} d ${Math.floor((m % 1440) / 60)} h`;
}

/** Whether dedup's passes have cold data left to read this round (D589). */
export const catchingUp = (p: DedupPool) => (p.dedupBacklogBytes ?? 0n) > 0n;

/** What dedup's passes still have to read (D589); null where the cluster
 * doesn't say. `when` prints the Unix time it started. */
export function backlogText(p: DedupPool, when: (unix: bigint) => string): string | null {
  if (p.dedupBacklogBytes == null) return null;
  if (!catchingUp(p)) return "caught up";
  const parts = [`catching up: ${bytesText(p.dedupBacklogBytes)} to read`];
  if (p.dedupBacklogRate != null && p.dedupBacklogSecs != null) parts.push(`about ${leftText(p.dedupBacklogSecs)} left at ${bytesText(p.dedupBacklogRate)}/s`);
  if (p.dedupBacklogSince != null) parts.push(`since ${when(p.dedupBacklogSince)}`);
  return parts.join(", ");
}

/** Why an undo can't start now, or null if it can (D555: refused while
 * dedup is on; .meta has none). */
export function undoBlocked(p: DedupPool): string | null {
  if (p.id === 0) return ".meta has no dedup";
  if (dedupOn(p)) return "Dedup is on: turn it off first, as the cluster refuses an undo while it is on";
  return null;
}

/** Why a sweep can't be started now, or null if it can (D571): .meta has
 * none; a pool with dedup off is swept only while its last sweep found
 * content objects. */
export function sweepBlocked(p: DedupPool): string | null {
  if (p.id === 0) return ".meta has no dedup";
  if (!dedupOn(p) && (p.dedupContentBytes ?? 0n) === 0n) return "Dedup is off and the pool holds no content objects: nothing to sweep";
  return null;
}

/** The settings dialog's fields, as typed. */
export type DedupForm = { on: boolean; coldAfter: string; everyHours: string; rateMib: string };

/** The form a pool's settings dialog opens with: its own (while off, the
 * rate it kept), else the defaults. */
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

/** A whole number from `lo` to `hi`, typed; throws, naming `what`, if it
 * is not one. */
function whole(s: string, what: string, lo: number, hi: number): number {
  const t = s.trim();
  const n = Number(t);
  if (t === "" || !/^\d+$/.test(t) || n < lo || n > hi) throw new Error(`${what}: a whole number from ${lo} to ${hi}`);
  return n;
}

/** What saving the form asks of `SetPool`, and the hsctl command that
 * does the same; null when it changes nothing. A setting goes only when
 * it differs from the pool's own (or, turning dedup on, from the
 * default), as hsctl leaves an unsaid one as it is. Off takes a rate
 * too: what sweeps write at while content objects are left (D570);
 * unsaid, the pool keeps the rate it had. Throws on a value out of
 * range. */
export function dedupChange(p: DedupPool, f: DedupForm): { req: DedupChange; cli: string } | null {
  const cmd = `pool set --pool ${p.id}`;
  const now = dedupForm(p);
  const rate = whole(f.rateMib, "Rate (MiB/s)", ...RATE_MIB);
  if (!f.on) {
    const req: DedupChange = { dedup: false };
    const args = [`${cmd} --dedup off`];
    if (String(rate) !== now.rateMib) {
      req.dedupRateMib = rate;
      args.push(`--dedup-rate ${rate}`);
    }
    if (!dedupOn(p) && args.length === 1) return null;
    return { req, cli: args.join(" ") };
  }
  const cold = whole(f.coldAfter, "Cold after (seconds)", 0, 4294967295);
  const every = whole(f.everyHours, "Round (hours)", ...ROUND_HOURS);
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

/** What an undo asks of `UndoDedup`, and the hsctl command that does the
 * same. A rate typed is the whole pool's budget, copies counted (D566,
 * D567); left empty, the cluster's default, 64 MiB/s a device. Throws on
 * a rate out of range. */
export function undoRequest(p: DedupPool, rateMib: string): { req: { pool: number; rateMib?: number }; cli: string } {
  const cli = `pool dedup undo --pool ${p.id}`;
  if (rateMib.trim() === "") return { req: { pool: p.id }, cli };
  const rate = whole(rateMib, "Rate (MiB/s)", ...RATE_MIB);
  return { req: { pool: p.id, rateMib: rate }, cli: `${cli} --rate ${rate}` };
}
