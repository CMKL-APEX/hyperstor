import { expect, test } from "bun:test";
import { percentile, quantile } from "../src/stats";

test("a percentile is the value that share of them are at or under", () => {
  expect(percentile([], 0.75)).toBe(0);
  expect(percentile([7], 0.75)).toBe(7);
  // Unsorted, and by value: 100 after 20, not before.
  expect(percentile([100, 3, 20, 10], 0.75)).toBe(20);
  expect(percentile([100, 3, 20, 10], 0.99)).toBe(100);
});

test("p75 and p99 of service-time buckets", () => {
  const b = new Array(14).fill(0);
  expect(quantile(b, 0, 0.75)).toBe(0);
  b[2] = 80; // at most 64 µs
  b[7] = 20; // at most 2048 µs
  expect(quantile(b, 2000, 0.75)).toBe(64);
  expect(quantile(b, 2000, 0.99)).toBe(2000);
});
