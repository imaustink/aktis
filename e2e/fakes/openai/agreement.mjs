// How often the fake decides what the real model decided, per schema, over
// recordings made by e2e/scripts/record-openai.sh.
//
// Usage:  node e2e/fakes/openai/agreement.mjs [recordings/chat.jsonl] [--json]
//
// Each recorded request is replayed through the CURRENT policy, so this
// measures today's fake against yesterday's real model. Only the DECISION is
// compared (which candidate, which action, which tool, a boolean), never free
// text, which no two models -- or two runs of one -- word alike.

import { readFileSync } from "node:fs";
import { answer } from "./policy.mjs";

/** The part of an answer that is a decision, per schema. */
export function decision(schemaName, value) {
  if (value == null || typeof value !== "object") return null;
  switch (schemaName) {
    case "needs_capability":
      return String(value.needs_capability);
    case "skill_fit":
    case "tool_fit":
      return String(value.fits);
    case "select_skill":
      return value.skill_id || "(none)";
    case "select_delegate":
      return value.kind === "none" || !value.id ? "(none)" : `${value.kind}:${value.id}`;
    case "plan_action":
      return value.action === "call_tool" ? `call_tool:${value.tool_id}` : value.action;
    case "plan_agent_action":
      return value.action === "call_tool" ? `call_tool:${value.tool_id}` : value.action === "delegate" ? `delegate:${value.agent_id}` : value.action;
    case "extract_repository":
      return `${value.owner}/${value.name}`;
    default:
      return null; // compose_response, plain text: nothing to compare
  }
}

export async function agreement(recordings, similarity) {
  const bySchema = new Map();
  for (const r of recordings) {
    if (r.kind !== "chat" || r.status !== 200 || !r.schemaName || r.content == null) continue;
    let real;
    try {
      real = decision(r.schemaName, JSON.parse(r.content));
    } catch {
      continue;
    }
    if (real == null) continue;
    const format = r.request.response_format?.json_schema;
    let fake;
    try {
      fake = decision(r.schemaName, (await answer({ schemaName: r.schemaName, schema: format?.schema, messages: r.request.messages, similarity })).value);
    } catch (err) {
      fake = `error: ${err.message}`;
    }
    const s = bySchema.get(r.schemaName) ?? { total: 0, agree: 0, disagreements: [] };
    s.total++;
    if (fake === real) s.agree++;
    else s.disagreements.push({ real, fake, request: excerpt(r.request.messages) });
    bySchema.set(r.schemaName, s);
  }
  return Object.fromEntries(bySchema);
}

function excerpt(messages) {
  const user = [...(messages ?? [])].reverse().find((m) => m.role === "user");
  const text = typeof user?.content === "string" ? user.content : "";
  return text.replace(/\s+/g, " ").slice(0, 160);
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const args = process.argv.slice(2);
  const file = args.find((a) => !a.startsWith("--")) ?? new URL("./recordings/chat.jsonl", import.meta.url).pathname;
  const lines = readFileSync(file, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l));
  const { embed } = await import("./embed.mjs");
  const similarity = async (q, texts) => {
    const [qv, ...vs] = await embed([q, ...texts], 384);
    return vs.map((v) => v.reduce((sum, x, i) => sum + x * qv[i], 0));
  };
  const result = await agreement(lines, similarity);
  if (args.includes("--json")) {
    console.log(JSON.stringify(result, null, 2));
  } else {
    console.log("fake-openai vs. the recorded model, by decision:");
    for (const [schema, s] of Object.entries(result)) {
      console.log(`  ${schema.padEnd(20)} ${String(s.agree).padStart(4)}/${String(s.total).padEnd(4)} ${((100 * s.agree) / s.total).toFixed(0)}%`);
      for (const d of s.disagreements.slice(0, 5)) console.log(`      real=${d.real} fake=${d.fake}  ${d.request}`);
    }
  }
}
