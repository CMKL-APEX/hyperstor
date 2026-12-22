// Writes `bun test`'s results (its JUnit report, test-results/junit.xml)
// as `cargo test` prints them, to test-results/cargo.log, so
// scripts/tracking.py checks the UI's unit tests with the rest:
// `ui::<describe>::<title in snake case>`, as e2e/cargo-reporter.ts does
// for the browser's. Run after `bun test --reporter=junit
// --reporter-outfile=test-results/junit.xml`.
import { readFileSync, writeFileSync } from "node:fs";

const snake = (s: string) =>
  s
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_|_$/g, "");
const text = (s: string) =>
  s.replace(/&apos;/g, "'").replace(/&quot;/g, '"').replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&amp;/g, "&");

const xml = readFileSync("test-results/junit.xml", "utf8");
const lines = ["     Running tests/*.test.ts (ui/deps/ui-0)"];
for (const m of xml.matchAll(/<testcase name="([^"]*)" classname="([^"]*)"[^>]*?(?:\/>|>([\s\S]*?)<\/testcase>)/g)) {
  const [, name, group, body = ""] = m;
  const status = /<(failure|error)\b/.test(body) ? "FAILED" : /<skipped\b/.test(body) ? "ignored" : "ok";
  lines.push(`test ${[group, name].map((x) => snake(text(x))).join("::")} ... ${status}`);
}
writeFileSync("test-results/cargo.log", lines.join("\n") + "\n");
console.log(`${lines.length - 1} test(s) to test-results/cargo.log`);
