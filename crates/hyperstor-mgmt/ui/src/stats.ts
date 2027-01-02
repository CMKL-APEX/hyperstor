// Percentiles of what the pages show: of service-time buckets, and of plain
// values.

/** Upper bounds of the service-time buckets, µs; the last is slower. */
export const BUCKETS_US = [16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536];

/** The time under which a share `q` of I/Os completed. */
export function quantile(buckets: number[], max: number, q: number): number {
  const n = buckets.reduce((a, b) => a + b, 0);
  if (!n) return 0;
  const want = Math.max(1, Math.ceil(n * q));
  let seen = 0;
  for (let i = 0; i < buckets.length; i++) {
    seen += buckets[i];
    if (seen >= want) return Math.min(BUCKETS_US[i] ?? max, Math.max(max, 1));
  }
  return max;
}

/** The value a share `q` of `values` are at or under (nearest rank); 0 for
 * none. */
export function percentile(values: number[], q: number): number {
  if (!values.length) return 0;
  const s = [...values].sort((a, b) => a - b);
  return s[Math.max(1, Math.ceil(s.length * q)) - 1];
}
