// helm-map-v1alpha2.mjs — the manifest rewrite behind helm-map-v1alpha2.sh.
//
//   node scripts/helm-map-v1alpha2.mjs <release.json> <out.json>
//
// Reads a decoded Helm release (JSON), rewrites `apiVersion:
// core.aktis.ai/v1alpha1` to v1alpha2 per YAML document in its manifest and
// hook manifests, and writes the result to <out.json>. Prints the number of
// documents mapped on stdout and a warning on stderr for each one it skipped.
//
// Only the top-level apiVersion of a document whose kind exists in v1alpha2 is
// rewritten. LocalTool and MCPTool are gone in v1alpha2, so no apiVersion
// could make Helm map them again: the document is left as it is and named in a
// warning. A release that still has one has to be uninstalled instead, as the
// cutover does for community-components (docs/crds.md "Upgrading to v1alpha2").

import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const REMOVED_KINDS = new Set(["LocalTool", "MCPTool"]);

const SEPARATOR = /^---(\s|$)/;
const API_VERSION = /^apiVersion:\s*(["']?)core\.aktis\.ai\/v1alpha1\1\s*$/;
const KIND = /^kind:\s*["']?([A-Za-z0-9]+)/;
const NAME = /^\s+name:\s*["']?([^"'\s]+)/;

function docMeta(lines) {
  let kind = "";
  let name = "";
  let inMetadata = false;
  for (const line of lines) {
    const k = KIND.exec(line);
    if (k) kind = k[1];
    if (/^metadata:\s*$/.test(line)) {
      inMetadata = true;
      continue;
    }
    if (inMetadata) {
      if (/^\S/.test(line)) inMetadata = false;
      else if (!name) {
        const n = NAME.exec(line);
        if (n) name = n[1];
      }
    }
  }
  return { kind, name };
}

// mapManifest rewrites one multi-document manifest string.
export function mapManifest(manifest) {
  if (typeof manifest !== "string" || manifest === "") {
    return { manifest: manifest ?? "", mapped: 0, skipped: [] };
  }
  const lines = manifest.split("\n");
  const out = [];
  let doc = [];
  let mapped = 0;
  const skipped = [];

  const flush = () => {
    const idx = doc.findIndex((l) => API_VERSION.test(l));
    if (idx >= 0) {
      const { kind, name } = docMeta(doc);
      if (REMOVED_KINDS.has(kind)) {
        skipped.push({ kind, name });
      } else {
        doc[idx] = doc[idx].replace("core.aktis.ai/v1alpha1", "core.aktis.ai/v1alpha2");
        mapped++;
      }
    }
    out.push(...doc);
    doc = [];
  };

  for (const line of lines) {
    if (SEPARATOR.test(line)) {
      flush();
      out.push(line);
    } else {
      doc.push(line);
    }
  }
  flush();
  return { manifest: out.join("\n"), mapped, skipped };
}

// mapRelease rewrites a decoded Helm release object without mutating it.
export function mapRelease(release) {
  const next = { ...release };
  let mapped = 0;
  const skipped = [];
  const one = (m) => {
    const r = mapManifest(m);
    mapped += r.mapped;
    skipped.push(...r.skipped);
    return r.manifest;
  };
  if (typeof release.manifest === "string") next.manifest = one(release.manifest);
  if (Array.isArray(release.hooks)) {
    next.hooks = release.hooks.map((h) =>
      h && typeof h.manifest === "string" ? { ...h, manifest: one(h.manifest) } : h,
    );
  }
  return { release: next, mapped, skipped };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [inPath, outPath] = process.argv.slice(2);
  if (!inPath || !outPath) {
    console.error("usage: node scripts/helm-map-v1alpha2.mjs <release.json> <out.json>");
    process.exit(2);
  }
  const { release, mapped, skipped } = mapRelease(JSON.parse(readFileSync(inPath, "utf8")));
  for (const s of skipped) {
    console.error(
      `  ! left ${s.kind}${s.name ? ` ${s.name}` : ""} on core.aktis.ai/v1alpha1: the kind is gone in v1alpha2, so Helm can't map it; uninstall this release instead (docs/crds.md "Upgrading to v1alpha2")`,
    );
  }
  writeFileSync(outPath, JSON.stringify(release));
  console.log(String(mapped));
}
