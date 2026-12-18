// Splits the cluster spec files across CI shards by how long they take.
//
// Usage:
//   E2E_SUITE=cluster npx vitest list --filesOnly --config vitest.config.ts \
//     | node scripts/shard-files.mjs <shard> <count>        -> that shard's files
//   node scripts/shard-files.mjs --update <vitest-json>...   -> rewrite shard-timings.json
//
// vitest's own --shard splits by file COUNT, which put the slowest concurrent
// file and the slowest exclusive file on one runner (346 s against 45 s on
// another). This places files longest-first on whichever shard finishes
// soonest, with a shard's finish time modelled the way the suite runs:
// concurrent files share WORKERS lanes (vitest.config.ts maxWorkers), so they
// cost the longest lane; exclusive files run one at a time afterwards, so they
// add up. A file with no timing yet counts as DEFAULT_SECONDS.

import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const E2E = join(dirname(fileURLToPath(import.meta.url)), "..");
const TIMINGS = join(E2E, "shard-timings.json");
const DEFAULT_SECONDS = 30;
const WORKERS = 8; // vitest.config.ts maxWorkers

function timings() {
  try {
    return JSON.parse(readFileSync(TIMINGS, "utf8"));
  } catch {
    return {};
  }
}

/** `vitest list --filesOnly` lines: "[concurrent] specs/x.e2e.ts". */
export function parseList(text) {
  return text
    .split("\n")
    .map((l) => l.replace(/\x1b\[[0-9;]*m/g, "").trim().match(/^\[(concurrent|exclusive)\]\s+(\S+)$/))
    .filter(Boolean)
    .map((m) => ({ project: m[1], file: m[2] }));
}

export function plan(files, count, seconds = timings()) {
  const shards = Array.from({ length: count }, () => ({ lanes: Array(WORKERS).fill(0), exclusive: 0, files: [] }));
  const cost = (s) => Math.max(...s.lanes) + s.exclusive;
  const secs = (f) => seconds[f.file] ?? DEFAULT_SECONDS;
  const sorted = [...files].sort((a, b) => secs(b) - secs(a) || a.file.localeCompare(b.file));
  for (const f of sorted) {
    const t = secs(f);
    const after = (s) => {
      if (f.project === "exclusive") return cost(s) + t;
      const lanes = [...s.lanes].sort((a, b) => a - b);
      lanes[0] += t;
      return Math.max(...lanes) + s.exclusive;
    };
    const target = shards.reduce((best, s) => (after(s) < after(best) ? s : best));
    if (f.project === "exclusive") target.exclusive += t;
    else target.lanes[target.lanes.indexOf(Math.min(...target.lanes))] += t;
    target.files.push(f.file);
  }
  return shards.map((s) => ({ files: s.files, cost: cost(s) }));
}

/** Per-file durations (seconds) out of vitest JSON reports. */
export function durationsFrom(reports) {
  const out = {};
  for (const report of reports) {
    for (const r of report.testResults ?? []) {
      // Keyed from specs/ on: the report holds the runner's absolute paths.
      const file = r.name.match(/(?:^|\/)(specs\/.+)$/)?.[1] ?? relative(E2E, r.name);
      const ms = (r.endTime ?? 0) - (r.startTime ?? 0);
      if (ms > 0) out[file] = Math.round(ms / 100) / 10;
    }
  }
  return out;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const args = process.argv.slice(2);
  if (args[0] === "--update") {
    const merged = { ...timings(), ...durationsFrom(args.slice(1).map((f) => JSON.parse(readFileSync(f, "utf8")))) };
    const sorted = Object.fromEntries(Object.entries(merged).sort(([a], [b]) => a.localeCompare(b)));
    writeFileSync(TIMINGS, JSON.stringify(sorted, null, 2) + "\n");
    console.log(`updated ${relative(process.cwd(), TIMINGS)} (${Object.keys(sorted).length} files)`);
  } else {
    const [shard, count] = args.map(Number);
    if (!(shard >= 1 && shard <= count)) throw new Error("usage: shard-files.mjs <shard> <count> < vitest-list-output");
    const shards = plan(parseList(readFileSync(0, "utf8")), count);
    for (const [i, s] of shards.entries()) console.error(`shard ${i + 1}: ~${Math.round(s.cost)}s  ${s.files.join(" ")}`);
    console.log(shards[shard - 1].files.join("\n"));
  }
}
