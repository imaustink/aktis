// helm-map-v1alpha2.mjs rewrites only the kinds v1alpha2 still has: a removed
// kind (LocalTool, MCPTool) mapped to v1alpha2 would make Helm fail with
// "no matches for kind", so these prove it is left on v1alpha1.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { mapManifest, mapRelease } from "./helm-map-v1alpha2.mjs";

const MANIFEST = [
  "---",
  "# Source: community-components/templates/agent.yaml",
  "apiVersion: core.aktis.ai/v1alpha1",
  "kind: Agent",
  "metadata:",
  "  name: researcher",
  "  labels:",
  "    app: x",
  "spec:",
  "  note: core.aktis.ai/v1alpha1 in a value stays",
  "---",
  "# Source: community-components/templates/localtool.yaml",
  'apiVersion: "core.aktis.ai/v1alpha1"',
  "kind: LocalTool",
  "metadata:",
  "  name: grep",
  "---",
  "apiVersion: core.aktis.ai/v1alpha1",
  "kind: MCPTool",
  "metadata:",
  "  name: search",
  "---",
  "apiVersion: v1",
  "kind: ConfigMap",
  "metadata:",
  "  name: cm",
  "",
].join("\n");

test("maps an Agent and leaves LocalTool and MCPTool on v1alpha1", () => {
  const r = mapManifest(MANIFEST);
  assert.equal(r.mapped, 1);
  assert.deepEqual(r.skipped, [
    { kind: "LocalTool", name: "grep" },
    { kind: "MCPTool", name: "search" },
  ]);
  const lines = r.manifest.split("\n");
  assert.equal(lines[2], "apiVersion: core.aktis.ai/v1alpha2");
  assert.equal(lines[9], "  note: core.aktis.ai/v1alpha1 in a value stays");
  assert.equal(lines[12], 'apiVersion: "core.aktis.ai/v1alpha1"');
  assert.equal(lines[17], "apiVersion: core.aktis.ai/v1alpha1");
  assert.equal(r.manifest.length, MANIFEST.length);
});

test("is idempotent", () => {
  const once = mapManifest(MANIFEST).manifest;
  const twice = mapManifest(once);
  assert.equal(twice.mapped, 0);
  assert.equal(twice.manifest, once);
});

test("maps hook manifests too and tolerates a release without them", () => {
  const r = mapRelease({
    name: "cc",
    manifest: MANIFEST,
    hooks: [{ name: "h", manifest: "apiVersion: core.aktis.ai/v1alpha1\nkind: Tool\nmetadata:\n  name: t\n" }],
  });
  assert.equal(r.mapped, 2);
  assert.match(r.release.hooks[0].manifest, /^apiVersion: core\.aktis\.ai\/v1alpha2$/m);
  assert.equal(mapRelease({ name: "empty" }).mapped, 0);
});

test("CLI prints the count, warns per skipped document, writes the release", () => {
  const dir = mkdtempSync(join(tmpdir(), "helm-map-"));
  try {
    const inPath = join(dir, "in.json");
    const outPath = join(dir, "out.json");
    writeFileSync(inPath, JSON.stringify({ name: "cc", manifest: MANIFEST, version: 3 }));
    const script = join(dirname(fileURLToPath(import.meta.url)), "helm-map-v1alpha2.mjs");
    const res = spawnSync(process.execPath, [script, inPath, outPath], { encoding: "utf8" });
    assert.equal(res.status, 0, res.stderr);
    assert.equal(res.stdout.trim(), "1");
    assert.match(res.stderr, /left LocalTool grep on core\.aktis\.ai\/v1alpha1/);
    assert.match(res.stderr, /left MCPTool search on core\.aktis\.ai\/v1alpha1/);
    const out = JSON.parse(readFileSync(outPath, "utf8"));
    assert.equal(out.version, 3);
    assert.match(out.manifest, /kind: LocalTool/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
