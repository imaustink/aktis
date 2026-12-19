// The fake model's decisions. Pure: no I/O, no dependencies, no clock, so the
// same request always gets the same answer and the unit specs run it directly.
//
// Every model call the engine makes is a structured completion with a NAMED
// schema (orchestrator/engines/temporal/internal/temporal/activities), plus
// plain completions for conversational turns. Each schema gets a policy here
// that reads the same prompt the real model reads.
//
// Two sources of behaviour, in this order:
//
//  1. DIRECTIVES. A fixture the suite owns (a Skill under e2e/manifests, an
//     Agent the chart renders only for e2e) can script its model outright in
//     an HTML comment the real model ignores:
//
//       <!-- fake-openai: {"plan": [ {"if": {...}, "then": {...}}, ... ]} -->
//
//     The first rule whose `if` holds decides. See directiveAction.
//
//  2. HEURISTICS, for everything the product ships (catalog skills, tools and
//     agents): "the request names it", else relevance -- an even blend of
//     semantic similarity (the same local model that serves /embeddings) and
//     lexical overlap. Neither alone separates the suite's cases: similarity
//     ranks "roll back a deploy" toward a code agent, overlap misses
//     paraphrase. Checked against recordings of the real model
//     (e2e/fakes/openai/recordings), which report where the two disagree.
//
// `similarity(query, texts)` is injected (cosine per text); without it the
// blend degrades to overlap alone, which is what the pure unit cases use.

const STOP = new Set(
  (
    "a an the and or but of to in on for with from by at is are was were be been this that these those it its as " +
    "into onto your you me my i we our us use using what which who whom does do did say says about can could would " +
    "should will shall please tell give show find get make let there here then than when where how why all any some " +
    "one two new just also only not no yes ok okay up out over under via per each every more most other such"
  ).split(" "),
);

export function stem(word) {
  for (const suffix of ["ing", "ies", "ed", "es", "s"]) {
    if (word.length - suffix.length >= 3 && word.endsWith(suffix)) {
      return suffix === "ies" ? word.slice(0, -3) + "y" : word.slice(0, -suffix.length);
    }
  }
  return word;
}

export function tokens(text) {
  return (String(text).toLowerCase().match(/[a-z0-9]+/g) ?? [])
    .filter((w) => w.length > 2 && !STOP.has(w))
    .map(stem);
}

/** Whether `request` names `id`: the id itself, or its last segment, as words. */
export function names(request, id) {
  if (!id) return false;
  const hay = ` ${String(request).toLowerCase().replace(/[^a-z0-9]+/g, " ")} `;
  const forms = new Set([id, id.split(/[:/]/).pop()]);
  for (const form of forms) {
    const words = String(form).toLowerCase().replace(/[^a-z0-9]+/g, " ").trim();
    if (words.length >= 3 && hay.includes(` ${words} `)) return true;
  }
  return false;
}

function candidateText(c) {
  return `${c.id}: ${c.description ?? ""}${c.when ? ` ${c.when}` : ""}`;
}

/** The share of the request's content words found in the candidate. */
export function overlap(request, candidate) {
  const want = new Set(tokens(request));
  if (want.size === 0) return 0;
  const have = new Set(tokens(candidateText(candidate)));
  let hit = 0;
  for (const w of want) if (have.has(w)) hit++;
  return hit / want.size;
}

/** The score below which a candidate is "superficial word overlap". */
export const FIT_THRESHOLD = 0.15;

/**
 * Each candidate's relevance to the request: 2 when the request names it,
 * else the mean of semantic similarity and lexical overlap.
 */
export async function relevance(request, candidates, similarity) {
  const sims = similarity && candidates.length ? await similarity(request, candidates.map(candidateText)) : null;
  return candidates.map((c, i) => {
    if (names(request, c.id)) return 2;
    const lex = overlap(request, c);
    return sims ? (sims[i] + lex) / 2 : lex;
  });
}

async function best(request, candidates, similarity) {
  const scores = await relevance(request, candidates, similarity);
  let top = -1;
  scores.forEach((score, i) => {
    if (score >= FIT_THRESHOLD && (top < 0 || score > scores[top])) top = i;
  });
  return top < 0 ? null : candidates[top];
}

async function fits(request, candidate, similarity) {
  const [score] = await relevance(request, [candidate], similarity);
  return score >= FIT_THRESHOLD;
}

// --- prompt parsing --------------------------------------------------------

export function messageText(message) {
  const c = message?.content;
  if (typeof c === "string") return c;
  if (Array.isArray(c)) return c.filter((p) => p?.type === "text").map((p) => p.text).join("\n");
  return "";
}

function between(text, start, end) {
  const i = text.indexOf(start);
  if (i < 0) return "";
  const from = i + start.length;
  const j = end ? text.indexOf(end, from) : -1;
  return (j < 0 ? text.slice(from) : text.slice(from, j)).trim();
}

/**
 * Candidate lists, as the engine renders them:
 *   - id: X                       (select_skill, plan_action, plan_agent_action)
 *   - kind: skill, id: X          (select_delegate)
 *     description: ...
 *     when to delegate: ...       (agents, optional)
 *     input: ... / json_schema: ...
 */
export function parseCandidates(block) {
  const out = [];
  let cur = null;
  for (const line of String(block).split("\n")) {
    const head = line.match(/^- (?:kind: (\w+), )?id: (.*)$/);
    if (head) {
      cur = { kind: head[1] ?? "", id: head[2].trim(), description: "" };
      out.push(cur);
      continue;
    }
    const field = line.match(/^ {2}(description|when to delegate|input|json_schema): (.*)$/);
    if (cur && field) {
      const key = { description: "description", "when to delegate": "when", input: "input", json_schema: "schema" }[field[1]];
      cur[key] = field[2];
    }
  }
  return out;
}

/** "- id(input) succeeded: result" / "FAILED: error", results may span lines. */
export function parseSteps(block, toolIds) {
  if (!block) return [];
  const ids = [...toolIds].sort((a, b) => b.length - a.length).map(escape);
  if (ids.length === 0) return [];
  const head = new RegExp(`^- (${ids.join("|")})\\(([\\s\\S]*?)\\) (succeeded|FAILED): `, "gm");
  const marks = [...block.matchAll(head)];
  return marks.map((m, i) => {
    const end = i + 1 < marks.length ? marks[i + 1].index : block.length;
    const body = block.slice(m.index + m[0].length, end).replace(/\n$/, "");
    return { toolId: m[1], input: m[2], ok: m[3] === "succeeded", result: m[3] === "succeeded" ? body : "", error: m[3] === "FAILED" ? body : "" };
  });
}

function escape(s) {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** A `<!-- fake-openai: {...} -->` directive, if the text carries one. */
export function parseDirective(text) {
  const m = String(text).match(/<!--\s*fake-openai:\s*([\s\S]*?)-->/);
  if (!m) return null;
  try {
    return JSON.parse(m[1]);
  } catch (err) {
    throw new Error(`fake-openai directive is not JSON: ${err.message}`);
  }
}

// --- templating (directives) -----------------------------------------------

/**
 * `{{request}}`, `{{result}}`, and `{{request:/re/}}` / `{{result:/re/}}` for
 * the first capture group (or the whole match) of a regex over either.
 */
export function render(template, ctx) {
  if (typeof template !== "string") {
    if (Array.isArray(template)) return template.map((t) => render(t, ctx));
    if (template && typeof template === "object") {
      return Object.fromEntries(Object.entries(template).map(([k, v]) => [k, render(v, ctx)]));
    }
    return template;
  }
  return template.replace(/\{\{(request|result)(?::\/((?:\\\/|[^/])*)\/([a-z]*))?\}\}/g, (_, src, re, flags) => {
    const text = src === "request" ? ctx.request : ctx.lastResult;
    if (!re) return text;
    const m = String(text).match(new RegExp(re.replace(/\\\//g, "/"), flags));
    if (!m) throw new Error(`fake-openai directive: /${re}/ does not match the ${src}`);
    return m[1] ?? m[0];
  });
}

function holds(cond = {}, ctx) {
  if (cond.steps !== undefined) {
    if (cond.steps === 0 && ctx.steps.length !== 0) return false;
    if (cond.steps === "any" && ctx.steps.length === 0) return false;
  }
  if (cond.last && (!ctx.steps.length || (cond.last === "succeeded") !== ctx.steps.at(-1).ok)) return false;
  if (cond.hasTool && !ctx.toolIds.has(cond.hasTool)) return false;
  if (cond.noTool && ctx.toolIds.has(cond.noTool)) return false;
  if (cond.requestMatches && !new RegExp(cond.requestMatches, "i").test(ctx.request)) return false;
  return true;
}

/** The first matching rule's action, rendered; null when no rule matches. */
export function directiveAction(directive, ctx) {
  for (const rule of directive?.plan ?? []) {
    if (!holds(rule.if, ctx)) continue;
    const then = rule.then ?? {};
    if (then.call) {
      const input = render(then.input ?? "{{request}}", ctx);
      return { action: "call_tool", toolId: then.call, toolInput: typeof input === "string" ? input : JSON.stringify(input) };
    }
    if (then.respond !== undefined) return { action: "respond", text: render(then.respond, ctx) };
    if (then.finish) return { action: "finish", text: render(then.finish === true ? "{{result}}" : then.finish, ctx) };
  }
  return null;
}

// --- answers ---------------------------------------------------------------

/** A written answer from what the turn gathered: the results, quoted. */
export function synthesize(request, steps) {
  const ok = steps.filter((s) => s.ok && s.result.trim());
  if (ok.length > 0) {
    return `Here is what I found for "${firstLine(request)}":\n\n${ok.map((s) => s.result.trim()).join("\n\n")}`;
  }
  const failed = steps.filter((s) => !s.ok);
  if (failed.length > 0) {
    return `I could not complete that: ${failed.at(-1).toolId} failed (${firstLine(failed.at(-1).error)}).`;
  }
  return `I don't have a tool for "${firstLine(request)}", so I can't do that here.`;
}

function firstLine(s) {
  return String(s).trim().split("\n")[0].slice(0, 200);
}

/** A tool's input: a JSON object for a caller tool (from its schema), else the request. */
export function toolInput(tool, request) {
  if (!tool.schema) return request;
  let schema;
  try {
    schema = JSON.parse(tool.schema);
  } catch {
    return JSON.stringify({ query: request });
  }
  const props = schema?.properties ?? {};
  const keys = schema?.required?.length ? schema.required : Object.keys(props).slice(0, 1);
  const out = {};
  for (const key of keys) {
    const type = props[key]?.type;
    out[key] = type === "number" || type === "integer" ? 1 : type === "boolean" ? false : request;
  }
  return JSON.stringify(out);
}

const SMALL_TALK = /^\s*(hi|hello|hey|yo|thanks|thank you|cheers|good (morning|afternoon|evening)|how are you)\b[\s\S]{0,40}$/i;

/**
 * The answer for one request.
 *
 * @param {{ schemaName: string|null, schema: object|null, messages: object[],
 *           similarity?: (query: string, texts: string[]) => Promise<number[]> }} req
 * @returns {Promise<{ value: object|string, decidedBy: string }>}
 */
export async function answer({ schemaName, schema, messages, similarity }) {
  const system = messageText(messages.find((m) => m.role === "system"));
  const user = messageText([...messages].reverse().find((m) => m.role === "user"));

  switch (schemaName) {
    case null:
    case undefined:
      return { value: plainReply(system, user), decidedBy: "plain" };

    case "needs_capability":
      return { value: { needs_capability: !SMALL_TALK.test(user) }, decidedBy: "heuristic" };

    case "skill_fit": {
      const skill = { id: between(user, "name: ", "\n"), description: between(user, "description: ", "\n</skill>") };
      const message = between(user, "<message>\n", "\n</message>");
      return { value: { fits: await fits(message, skill, similarity) }, decidedBy: "heuristic" };
    }

    case "tool_fit": {
      const tool = { id: between(user, "id: ", "\n"), description: between(user, "description: ", "\n</tool>") };
      const request = between(user, "<request>\n", "\n</request>");
      return { value: { fits: await fits(request, tool, similarity) }, decidedBy: "heuristic" };
    }

    case "select_skill": {
      const request = between(user, "Request:\n", "\n\nCandidate skills:");
      const pick = await best(request, parseCandidates(between(user, "Candidate skills:\n")), similarity);
      return { value: { skill_id: pick?.id ?? "" }, decidedBy: "heuristic" };
    }

    case "select_delegate": {
      const request = between(user, "Request:\n", "\n\nCandidates:");
      const candidates = parseCandidates(between(user, "Candidates:\n"));
      // Named outright wins; otherwise the best fit, and on a tie the
      // engine's stated preference: skill, then tool, then agent.
      const rank = { skill: 0, tool: 1, agent: 2 };
      const scores = await relevance(request, candidates, similarity);
      const scored = candidates
        .map((c, i) => ({ c, score: scores[i] }))
        .filter((s) => s.score >= FIT_THRESHOLD)
        .sort((a, b) => b.score - a.score || rank[a.c.kind] - rank[b.c.kind]);
      const pick = scored[0]?.c;
      return { value: { kind: pick?.kind ?? "none", id: pick?.id ?? "" }, decidedBy: "heuristic" };
    }

    case "plan_action":
      return planAction(system, user, schema, similarity);

    case "plan_agent_action":
      return planAgentAction(system, user, similarity);

    case "compose_response":
      return { value: { prefix: "", suffix: "" }, decidedBy: "heuristic" };

    case "extract_repository":
      return { value: extractRepository(user), decidedBy: "heuristic" };

    default:
      throw new NoPolicyError(schemaName);
  }
}

export class NoPolicyError extends Error {
  constructor(schemaName) {
    super(
      `fake-openai has no policy for schema "${schemaName}". Add one to e2e/fakes/openai/policy.mjs ` +
        `(the engine's prompt for it is in orchestrator/engines/temporal/internal/temporal/activities).`,
    );
    this.schemaName = schemaName;
  }
}

function plainReply(system, user) {
  const directive = parseDirective(system);
  if (directive?.reply) return render(directive.reply, { request: user, lastResult: "" });
  if (SMALL_TALK.test(user)) return "Hello! What can I help you with?";
  return `You asked: "${firstLine(user)}". I can answer that directly, but I have nothing further to add here.`;
}

const PLANNER_MARK = "\n\n---\nYou are the action planner";

async function planAction(system, user, schema, similarity) {
  const respondOnly = schema?.properties?.action?.enum?.length === 1;
  const skillMarkdown = system.includes(PLANNER_MARK) ? system.slice(0, system.indexOf(PLANNER_MARK)) : "";
  const callerToolRequired = system.includes("The caller has requested that a tool be called on this turn");

  const request = between(user, "User request:\n", "\n\nAvailable tools:");
  const tools = parseCandidates(between(user, "Available tools:\n", "\n<caller_supplied_tools>") || between(user, "Available tools:\n", "\nSteps taken this turn:"));
  const callerTools = parseCandidates(between(user, "<caller_supplied_tools>\n", "</caller_supplied_tools>"));
  const all = [...callerTools, ...tools];
  const toolIds = new Set(all.map((t) => t.id));
  const steps = parseSteps(between(user, "\nSteps taken this turn:\n"), toolIds);
  const ctx = { request, steps, toolIds, lastResult: steps.at(-1)?.result ?? "" };

  const plan = (a, decidedBy) => ({
    value: {
      action: a.action,
      tool_id: a.toolId ?? "",
      tool_input: a.toolInput ?? "",
      response: a.text ?? "",
      tool_instance_key: "",
    },
    decidedBy,
  });

  const directive = parseDirective(skillMarkdown);
  if (directive) {
    const a = directiveAction(directive, ctx);
    if (a && !(respondOnly && a.action !== "respond")) return plan(a, "directive");
    if (respondOnly) return plan({ action: "respond", text: synthesize(request, steps) }, "directive");
  }

  if (respondOnly || steps.length > 0) {
    return plan({ action: "respond", text: synthesize(request, steps) }, "heuristic");
  }

  // First step. A caller who asked for a tool call gets one of theirs; a
  // skill's own tools are what its workflow runs, so a selected skill calls
  // its best (or only) tool; otherwise a tool must fit the request itself.
  let pick = null;
  if (callerToolRequired && callerTools.length) pick = (await best(request, callerTools, similarity)) ?? callerTools[0];
  if (!pick && skillMarkdown.trim() && tools.length) pick = (await best(request, tools, similarity)) ?? tools[0];
  if (!pick) pick = await best(request, all, similarity);
  if (!pick) return plan({ action: "respond", text: synthesize(request, steps) }, "heuristic");
  return plan({ action: "call_tool", toolId: pick.id, toolInput: toolInput(pick, request) }, "heuristic");
}

const AGENT_MARK = "\n\n---\nYou are an autonomous agent";

async function planAgentAction(system, user, similarity) {
  const agentPrompt = system.includes(AGENT_MARK) ? system.slice(0, system.indexOf(AGENT_MARK)) : "";
  const goal = between(user, "Goal:\n", "\n\n").trim() || between(user, "Goal:\n");
  const tools = parseCandidates(between(user, "Available tools:\n", "\n\n"));
  const toolIds = new Set(tools.map((t) => t.id));
  const steps = parseSteps(between(user, "\nSteps taken:\n"), toolIds);
  const ctx = { request: goal, steps, toolIds, lastResult: steps.at(-1)?.result ?? "" };

  const plan = (a, decidedBy) => ({
    value: {
      action: a.action,
      tool_id: a.toolId ?? "",
      tool_input: a.toolInput ?? "",
      question: a.question ?? "",
      agent_id: a.agentId ?? "",
      goal: a.goal ?? "",
      message: a.text ?? "",
    },
    decidedBy,
  });

  const directive = parseDirective(agentPrompt);
  if (directive) {
    const a = directiveAction(directive, ctx);
    if (a) return plan(a.action === "respond" ? { ...a, action: "finish" } : a, "directive");
  }
  if (steps.length === 0 && tools.length) {
    const pick = (await best(goal, tools, similarity)) ?? tools[0];
    return plan({ action: "call_tool", toolId: pick.id, toolInput: toolInput(pick, goal) }, "heuristic");
  }
  return plan({ action: "finish", text: synthesize(goal, steps) }, "heuristic");
}

/**
 * The repository a request names, by the engine's own rules: owner/name, a
 * URL (the engine matches those itself before asking), or "the X repo".
 * A path with a file extension or more than one slash is not a repository.
 */
export function extractRepository(request) {
  const text = String(request);
  for (const m of text.matchAll(/(?<![\w./-])([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)(?![\w/-])/g)) {
    const [, owner, name] = m;
    if (/\.[a-z]{1,5}$/i.test(name) || owner.includes(".")) continue;
    return { owner, name: name.replace(/\.git$/, "") };
  }
  const named = text.match(/\b(?:the\s+)?([A-Za-z0-9_.-]+)\s+(?:repo|repository)\b/i) ?? text.match(/\b(?:repo|repository)\s+(?:called\s+|named\s+)?`?([A-Za-z0-9_.-]+)`?/i);
  if (named && !STOP.has(named[1].toLowerCase()) && !/^(this|that|my|our|your|a|an)$/i.test(named[1])) {
    return { owner: "", name: named[1] };
  }
  return { owner: "", name: "" };
}
