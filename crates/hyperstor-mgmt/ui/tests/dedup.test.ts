// The Pools page's dedup (D564): what a pool's state and savings read
// as, what its settings dialog sends, and when an undo may start and at
// what rate, and when a sweep may be started now.
import { describe, expect, test } from "bun:test";
import { backlogText, bytesText, catchingUp, dedupChange, dedupForm, dedupSettings, leftText, savedCell, sweepBlocked, undoBlocked, undoRequest, type DedupPool } from "../src/dedup";

const pool = (on: boolean, measured?: [bigint, bigint], more: Partial<DedupPool> = {}): DedupPool => ({
  id: 1,
  dedupColdAfter: on ? 60 : undefined,
  dedupEveryHours: on ? 24 : undefined,
  dedupRateMib: on ? 64 : undefined,
  dedupReferencedBytes: measured?.[0],
  dedupContentBytes: measured?.[1],
  dedupSweep: measured ? 7n : undefined,
  ...more,
});

describe("dedup", () => {
  test("bytes read as hsctl's", () => {
    expect(bytesText(0n)).toBe("0 B");
    expect(bytesText(1023n)).toBe("1023 B");
    expect(bytesText(1536n << 10n)).toBe("1.5 MiB");
    expect(bytesText(3n << 40n)).toBe("3.0 TiB");
  });

  test("savings show as hsctl's, not 0 before a sweep measured them", () => {
    expect(savedCell(pool(true))).toBe("not measured yet: the next sweep measures it");
    expect(savedCell(pool(true, [3n << 20n, 1n << 20n]))).toBe(
      "saved 2.0 MiB (3.0 MiB referenced in 1.0 MiB of content objects) at sweep 7",
    );
    // Off: only while content objects are left.
    expect(savedCell(pool(false, [0n, 1n << 20n]))).toBe("saved 0 B (0 B referenced in 1.0 MiB of content objects) at sweep 7");
    expect(savedCell(pool(false, [0n, 0n]))).toBeNull();
    expect(savedCell(pool(false))).toBeNull();
  });

  test("a pool's settings show while dedup is on", () => {
    expect(dedupSettings(pool(true))).toBe("cold after 60 s, every 24 h, 64 MiB/s a device");
    expect(dedupSettings(pool(false))).toBeNull();
    // Off with a rate kept (D570): what its sweeps write at, as hsctl's.
    expect(dedupSettings(pool(false, undefined, { dedupRateMib: 8 }))).toBe("sweeps at 8 MiB/s a device");
  });

  test("off keeps a rate: the dialog shows it and sends one only when changed (D570)", () => {
    const kept = pool(false, [0n, 1n << 20n], { dedupRateMib: 32 });
    expect(dedupForm(kept).rateMib).toBe("32");
    expect(dedupChange(kept, dedupForm(kept))).toBeNull();
    expect(dedupChange(kept, { ...dedupForm(kept), rateMib: "8" })).toEqual({
      req: { dedup: false, dedupRateMib: 8 },
      cli: "pool set --pool 1 --dedup off --dedup-rate 8",
    });
    // Turning on starts from the kept rate, as the map service does.
    expect(dedupChange(kept, { ...dedupForm(kept), on: true })).toEqual({ req: { dedup: true }, cli: "pool set --pool 1 --dedup on" });
    // Off from on: the rate unsaid keeps it; a new one goes with off.
    const on = pool(true);
    expect(dedupChange(on, { ...dedupForm(on), on: false, rateMib: "4" })).toEqual({
      req: { dedup: false, dedupRateMib: 4 },
      cli: "pool set --pool 1 --dedup off --dedup-rate 4",
    });
    expect(() => dedupChange(kept, { ...dedupForm(kept), rateMib: "0" })).toThrow(/a whole number from 1 to 1024/);
  });

  test("the settings dialog sends what changed, as hsctl pool set", () => {
    const off = pool(false);
    // Opened on an off pool: the defaults; on alone keeps them.
    expect(dedupForm(off)).toEqual({ on: false, coldAfter: "86400", everyHours: "24", rateMib: "64" });
    expect(dedupChange(off, dedupForm(off))).toBeNull();
    expect(dedupChange(off, { ...dedupForm(off), on: true })).toEqual({
      req: { dedup: true },
      cli: "pool set --pool 1 --dedup on",
    });
    expect(dedupChange(off, { on: true, coldAfter: "0", everyHours: "48", rateMib: "128" })).toEqual({
      req: { dedup: true, dedupColdAfter: 0, dedupEveryHours: 48, dedupRateMib: 128 },
      cli: "pool set --pool 1 --dedup on --cold-after 0 --dedup-every 48 --dedup-rate 128",
    });
    const on = pool(true);
    expect(dedupChange(on, dedupForm(on))).toBeNull();
    expect(dedupChange(on, { ...dedupForm(on), rateMib: "256" })).toEqual({
      req: { dedup: true, dedupRateMib: 256 },
      cli: "pool set --pool 1 --dedup on --dedup-rate 256",
    });
    expect(dedupChange(on, { ...dedupForm(on), on: false })).toEqual({ req: { dedup: false }, cli: "pool set --pool 1 --dedup off" });
  });

  test("a round and a rate out of range are refused before they are sent", () => {
    const f = { on: true, coldAfter: "60", everyHours: "24", rateMib: "64" };
    for (const [k, v] of [
      ["everyHours", "0"],
      ["everyHours", "721"],
      ["rateMib", "0"],
      ["rateMib", "1025"],
      ["coldAfter", "-1"],
      ["coldAfter", "1.5"],
      ["coldAfter", ""],
    ])
      expect(() => dedupChange(pool(false), { ...f, [k]: v })).toThrow(/a whole number from/);
    expect(dedupChange(pool(false), { ...f, everyHours: "720", rateMib: "1024" })?.req).toEqual({
      dedup: true,
      dedupColdAfter: 60,
      dedupEveryHours: 720,
      dedupRateMib: 1024,
    });
    expect(dedupChange(pool(false), { ...f, everyHours: "1", rateMib: "8" })?.req.dedupRateMib).toBe(8);
    // The floor is 1 MiB/s (D566).
    expect(dedupChange(pool(false), { ...f, rateMib: "1" })?.req.dedupRateMib).toBe(1);
  });

  test("what the passes still have to read, as hsctl's (D589)", () => {
    const at = (t: bigint) => `T${t}`;
    expect(backlogText(pool(true), at)).toBeNull();
    const caughtUp = pool(true, undefined, { dedupBacklogBytes: 0n });
    expect([backlogText(caughtUp, at), catchingUp(caughtUp)]).toEqual(["caught up", false]);
    const p = pool(true, undefined, { dedupBacklogBytes: 3n << 30n, dedupBacklogRate: 64n << 20n, dedupBacklogSecs: 11100n, dedupBacklogSince: 7n });
    expect(catchingUp(p)).toBe(true);
    expect(backlogText(p, at)).toBe("catching up: 3.0 GiB to read, about 3 h 5 min left at 64.0 MiB/s, since T7");
    expect([45, 60, 61, 3600, 187200].map(leftText)).toEqual(["45 s", "1 min", "2 min", "1 h 0 min", "2 d 4 h"]);
  });

  test("an undo waits for dedup off", () => {
    expect(undoBlocked(pool(true))).toMatch(/turn it off first/);
    expect(undoBlocked(pool(false, [1n, 1n]))).toBeNull();
    expect(undoBlocked(pool(false, undefined, { id: 0 }))).toMatch(/\.meta/);
  });

  test("a sweep starts now with dedup on, or off while content objects are left (D571)", () => {
    expect(sweepBlocked(pool(true))).toBeNull();
    expect(sweepBlocked(pool(false, [0n, 1n << 20n]))).toBeNull();
    expect(sweepBlocked(pool(false, [0n, 0n]))).toMatch(/nothing to sweep/);
    expect(sweepBlocked(pool(false))).toMatch(/nothing to sweep/);
    expect(sweepBlocked(pool(true, undefined, { id: 0 }))).toMatch(/\.meta/);
  });

  test("an undo's rate is the pool's budget, or the default when empty (D566, D567)", () => {
    const p = pool(false, [1n, 1n]);
    expect(undoRequest(p, "")).toEqual({ req: { pool: 1 }, cli: "pool dedup undo --pool 1" });
    expect(undoRequest(p, " 1 ")).toEqual({ req: { pool: 1, rateMib: 1 }, cli: "pool dedup undo --pool 1 --rate 1" });
    expect(undoRequest(p, "1024").req.rateMib).toBe(1024);
    for (const v of ["0", "1025", "2.5", "x"]) expect(() => undoRequest(p, v)).toThrow(/a whole number from 1 to 1024/);
  });
});
