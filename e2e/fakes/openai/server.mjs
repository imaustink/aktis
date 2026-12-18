// fake-openai: the OpenAI API the e2e stack talks to instead of the real one.
//
// Serves the two endpoints the engine uses, POST /v1/chat/completions and
// POST /v1/embeddings, in one of two modes (FAKE_OPENAI_MODE):
//
//   replay (default)  Answers itself. Chat answers come from policy.mjs and
//                     are validated against the schema the request sent;
//                     embeddings come from a local model (embed.mjs). Needs
//                     no key and makes no outbound connection.
//   record            Forwards every call to the real API with OPENAI_API_KEY
//                     and keeps the exchange, plus what the policy WOULD have
//                     answered, for GET /_e2e/recordings. That is the sample
//                     data the fidelity spec holds the policy to.
//
// Test-facing endpoints, all under /_e2e:
//   GET  /_e2e/requests?after=N&wait=MS&schema=S   the call log from seq N on;
//        with `wait`, held open until a matching entry arrives (long-poll), so
//        a spec waits on the event rather than polling for it.
//   GET  /_e2e/recordings                          record mode's exchanges (JSONL)
//   GET  /healthz                                  ready once the model has loaded

import http from "node:http";
import { answer, NoPolicyError } from "./policy.mjs";
import { validate } from "./schema.mjs";

const MODE = process.env.FAKE_OPENAI_MODE ?? "replay";
const UPSTREAM = (process.env.UPSTREAM_BASE_URL ?? "https://api.openai.com/v1").replace(/\/$/, "");
const KEY = process.env.OPENAI_API_KEY ?? "";
const DIMS = Number(process.env.EMBED_DIMS ?? 1536);
const PORT = Number(process.env.PORT ?? 8080);
const LOG_LIMIT = 5000;

if (MODE !== "replay" && MODE !== "record") throw new Error(`FAKE_OPENAI_MODE must be replay or record, not ${MODE}`);
if (MODE === "record" && (!KEY || KEY.startsWith("e2e-"))) {
  throw new Error("record mode forwards to the real API and needs a real OPENAI_API_KEY");
}

// The model serves /embeddings in replay mode, and the policy's relevance
// scores in both (record mode keeps what the policy would have answered).
let embedder = null;
let ready = false;
{
  import("./embed.mjs")
    .then(async (m) => {
      await m.loadModel();
      embedder = m;
      ready = true;
      console.log("fake-openai: embedding model loaded");
    })
    .catch((err) => {
      console.error(`fake-openai: embedding model failed to load: ${err.stack ?? err}`);
      process.exit(1);
    });
}

// --- the call log, and waiters on it --------------------------------------

let seq = 0;
const log = [];
const recordings = [];
const waiters = new Set();

function remember(entry) {
  entry.seq = ++seq;
  entry.at = new Date().toISOString();
  log.push(entry);
  if (log.length > LOG_LIMIT) log.splice(0, log.length - LOG_LIMIT);
  for (const w of [...waiters]) w(entry);
  return entry;
}

function matching(after, schema) {
  return log.filter((e) => e.seq > after && (!schema || e.schemaName === schema));
}

// --- helpers ---------------------------------------------------------------

function send(res, status, body) {
  res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
}

function openaiError(res, status, message, type) {
  send(res, status, { error: { message, type, param: null, code: null } });
}

async function readJSON(req) {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  return JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
}

function roughTokens(s) {
  return Math.ceil(String(s).length / 4);
}

function excerpt(messages) {
  const user = [...(messages ?? [])].reverse().find((m) => m.role === "user");
  const text = typeof user?.content === "string" ? user.content : JSON.stringify(user?.content ?? "");
  return text.slice(0, 400);
}

async function upstream(path, body) {
  const res = await fetch(`${UPSTREAM}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", authorization: `Bearer ${KEY}` },
    body: JSON.stringify(body),
  });
  return { status: res.status, json: await res.json() };
}

async function similarity(query, texts) {
  const [q, ...vs] = await embedder.embed([query, ...texts], 384);
  return vs.map((v) => v.reduce((sum, x, i) => sum + x * q[i], 0));
}

function f32base64(vector) {
  return Buffer.from(new Float32Array(vector).buffer).toString("base64");
}

// --- endpoints -------------------------------------------------------------

async function chat(req, res) {
  const body = await readJSON(req);
  const format = body.response_format?.json_schema;
  const schemaName = format?.name ?? null;
  const schema = format?.schema ?? null;

  // What the policy decides, in both modes: replay serves it, record keeps it
  // next to the real answer.
  let decided = null;
  let policyError = null;
  try {
    decided = await answer({ schemaName, schema, messages: body.messages ?? [], similarity });
  } catch (err) {
    policyError = err;
  }

  if (MODE === "record") {
    const up = await upstream("/chat/completions", body);
    const choice = up.json?.choices?.[0];
    recordings.push({
      kind: "chat",
      schemaName,
      request: body,
      status: up.status,
      content: choice?.message?.content ?? null,
      refusal: choice?.message?.refusal ?? null,
      finishReason: choice?.finish_reason ?? null,
      policy: decided ? { value: decided.value, decidedBy: decided.decidedBy } : { error: String(policyError?.message) },
    });
    remember({ kind: "chat", schemaName, decidedBy: "upstream", status: up.status, request: excerpt(body.messages), answer: choice?.message?.content ?? null });
    return send(res, up.status, up.json);
  }

  if (policyError) {
    remember({ kind: "chat", schemaName, decidedBy: "error", status: 500, request: excerpt(body.messages), error: policyError.message });
    const type = policyError instanceof NoPolicyError ? "fake_openai_no_policy" : "fake_openai_policy_error";
    return openaiError(res, 500, policyError.message, type);
  }

  let content = decided.value;
  if (schemaName) {
    const problems = validate(schema, decided.value);
    if (problems.length > 0) {
      const message = `fake-openai's answer for "${schemaName}" breaks the schema the engine sent: ${problems.join("; ")}`;
      remember({ kind: "chat", schemaName, decidedBy: "error", status: 500, request: excerpt(body.messages), error: message });
      return openaiError(res, 500, message, "fake_openai_schema_mismatch");
    }
    content = JSON.stringify(decided.value);
  }

  const entry = remember({ kind: "chat", schemaName, decidedBy: decided.decidedBy, status: 200, request: excerpt(body.messages), answer: content });
  const promptTokens = roughTokens(JSON.stringify(body.messages ?? []));
  send(res, 200, {
    id: `chatcmpl-fake-${entry.seq}`,
    object: "chat.completion",
    created: Math.floor(Date.now() / 1000),
    model: body.model ?? "fake-openai",
    choices: [{ index: 0, message: { role: "assistant", content, refusal: null }, finish_reason: "stop" }],
    usage: { prompt_tokens: promptTokens, completion_tokens: roughTokens(content), total_tokens: promptTokens + roughTokens(content) },
  });
}

async function embeddings(req, res) {
  const body = await readJSON(req);
  const inputs = Array.isArray(body.input) ? body.input : [body.input];
  if (inputs.some((i) => typeof i !== "string")) {
    return openaiError(res, 400, "fake-openai accepts string inputs only", "invalid_request_error");
  }

  if (MODE === "record") {
    const up = await upstream("/embeddings", body);
    recordings.push({
      kind: "embeddings",
      model: body.model ?? null,
      status: up.status,
      inputs,
      vectors: (up.json?.data ?? []).map((d) => f32base64(d.embedding)),
    });
    remember({ kind: "embeddings", schemaName: null, decidedBy: "upstream", status: up.status, count: inputs.length });
    return send(res, up.status, up.json);
  }

  const vectors = await embedder.embed(inputs, Number(body.dimensions ?? DIMS));
  remember({ kind: "embeddings", schemaName: null, decidedBy: "model", status: 200, count: inputs.length });
  const tokens = inputs.reduce((n, s) => n + roughTokens(s), 0);
  send(res, 200, {
    object: "list",
    data: vectors.map((embedding, index) => ({ object: "embedding", index, embedding })),
    model: body.model ?? "fake-openai-embed",
    usage: { prompt_tokens: tokens, total_tokens: tokens },
  });
}

function changes(url, res) {
  const after = Number(url.searchParams.get("after") ?? 0);
  const wait = Math.min(Number(url.searchParams.get("wait") ?? 0), 50_000);
  if (seq > after || wait <= 0) return send(res, 200, { seq });
  const wake = () => {
    clearTimeout(timer);
    waiters.delete(wake);
    send(res, 200, { seq });
  };
  const timer = setTimeout(wake, wait);
  waiters.add(wake);
  res.on("close", () => {
    clearTimeout(timer);
    waiters.delete(wake);
  });
}

function requests(url, res) {
  const after = Number(url.searchParams.get("after") ?? 0);
  const wait = Math.min(Number(url.searchParams.get("wait") ?? 0), 120_000);
  const schema = url.searchParams.get("schema");
  const found = matching(after, schema);
  if (found.length > 0 || wait <= 0) return send(res, 200, { seq, entries: found });

  const done = (entries) => {
    clearTimeout(timer);
    waiters.delete(waiter);
    send(res, 200, { seq, entries });
  };
  const waiter = (entry) => {
    if (entry.seq > after && (!schema || entry.schemaName === schema)) done(matching(after, schema));
  };
  const timer = setTimeout(() => done([]), wait);
  waiters.add(waiter);
  res.on("close", () => {
    clearTimeout(timer);
    waiters.delete(waiter);
  });
}

http
  .createServer(async (req, res) => {
    const url = new URL(req.url, "http://fake-openai");
    const path = url.pathname.replace(/^\/v1(?=\/)/, "");
    try {
      if (req.method === "GET" && path === "/healthz") return send(res, ready ? 200 : 503, { ready, mode: MODE });
      if (req.method === "GET" && path === "/_e2e/requests") return requests(url, res);
      // The same long-poll as fake-github's and fake-sink's, for the change feed.
      if (req.method === "GET" && path === "/_e2e/changes") return changes(url, res);
      if (req.method === "GET" && path === "/_e2e/recordings") {
        res.writeHead(200, { "content-type": "application/x-ndjson" });
        return res.end(recordings.map((r) => JSON.stringify(r)).join("\n") + (recordings.length ? "\n" : ""));
      }
      if (!ready) return openaiError(res, 503, "fake-openai is still loading its embedding model", "server_error");
      if (req.method === "POST" && path === "/chat/completions") return await chat(req, res);
      if (req.method === "POST" && path === "/embeddings") return await embeddings(req, res);
      openaiError(res, 404, `fake-openai does not serve ${req.method} ${url.pathname}`, "invalid_request_error");
    } catch (err) {
      console.error(err);
      if (!res.headersSent) openaiError(res, 500, `fake-openai: ${err.message}`, "server_error");
    }
  })
  .listen(PORT, () => console.log(`fake-openai listening on ${PORT} (${MODE})`));
