// The Pools page's dedup (D564): what a pool's state and savings read
// as, what its settings dialog sends, and when an undo may start.
import { describe, expect, test } from "bun:test";
import { bytesText, dedupChange, dedupForm, dedupSettings, savedCell, undoBlocked, type DedupPool } from "../src/dedup";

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
  });

  test("an undo waits for dedup off", () => {
    expect(undoBlocked(pool(true))).toMatch(/turn it off first/);
    expect(undoBlocked(pool(false, [1n, 1n]))).toBeNull();
    expect(undoBlocked(pool(false, undefined, { id: 0 }))).toMatch(/\.meta/);
  });
});
