import { config } from "./config.js";
import { FromNotAllowedError, sendEmail } from "./execute.js";
import { InputError, parseInput } from "./input.js";
import { JmapClient, JmapError } from "./jmap/client.js";
import { createSink, JobEmitter } from "./messaging/index.js";
import type { ErrorCode } from "./schema.js";
import { clip } from "./security/redact.js";

/** Process exit codes, so the parent agent can branch on failure class. */
const EXIT = {
  general: 1,
  usage: 2,
  invalidInput: 3,
  jmapError: 4,
  auth: 5,
  transient: 6,
} as const;

class PipelineError extends Error {
  constructor(
    readonly code: ErrorCode,
    readonly exitCode: number,
    message: string,
  ) {
    super(message);
  }
}

function fail(code: ErrorCode, exitCode: number, message: string): never {
  throw new PipelineError(code, exitCode, clip(message, 2000));
}

async function run(emitter: JobEmitter, rawInput: string): Promise<void> {
  await emitter.progress("validate");

  if (!config.token) {
    fail(
      "usage",
      EXIT.usage,
      "FASTMAIL_TOKEN is not set: the calling user's delegated Fastmail token is injected per-invocation via secretEnv. Link Fastmail on the Connections page.",
    );
  }

  let input;
  try {
    input = parseInput(rawInput);
  } catch (err) {
    if (err instanceof InputError) fail("invalid_input", EXIT.invalidInput, err.message);
    throw err;
  }

  const client = new JmapClient({
    sessionUrl: config.sessionUrl,
    token: config.token,
    allowedApiHosts: config.allowedApiHosts,
    fetchTimeoutMs: config.fetchTimeoutMs,
  });

  let result: string;
  try {
    result = await sendEmail(client, input, (stage, message) =>
      emitter.progress(stage, message ? { message } : {}),
    );
  } catch (err) {
    if (err instanceof FromNotAllowedError) fail("invalid_input", EXIT.invalidInput, err.message);
    if (err instanceof JmapError) {
      switch (err.kind) {
        case "auth":
          fail("auth", EXIT.auth, err.message);
        case "transient":
          fail("transient", EXIT.transient, err.message);
        default:
          fail("jmap_error", EXIT.jmapError, err.message);
      }
    }
    throw err;
  }

  await emitter.succeeded(result);
}

async function main(): Promise<void> {
  const sink = createSink(config);
  const emitter = new JobEmitter(config.jobId, sink);
  const rawInput = process.argv[2];

  try {
    if (!rawInput || rawInput.trim() === "") {
      fail(
        "usage",
        EXIT.usage,
        'Usage: fastmail-send \'<json-input>\' (e.g. {"action":"draft","to":["a@example.com"],"subject":"Hi","body":"Hello"})',
      );
    }
    await emitter.accepted(clip(rawInput, 500));
    await run(emitter, rawInput);
    await emitter.close();
  } catch (err) {
    const { code, exitCode, message } = toPipelineError(err);
    process.stderr.write(`${message}\n`);
    try {
      await emitter.failed(code, message);
      await emitter.close();
    } catch {
      // The event stream is best-effort on the failure path; the exit code
      // remains the authoritative backstop.
    }
    process.exit(exitCode);
  }
}

function toPipelineError(err: unknown): { code: ErrorCode; exitCode: number; message: string } {
  if (err instanceof PipelineError) {
    return { code: err.code, exitCode: err.exitCode, message: err.message };
  }
  return {
    code: "general",
    exitCode: EXIT.general,
    message: clip(`Unexpected error: ${(err as Error).message}`, 2000),
  };
}

void main();
