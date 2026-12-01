import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { loadConfig, NatsChannel, type AgentChannel } from "@aktis/agent-runtime";
import type { AgentDownMessage, AgentUpMessage } from "@aktis/messaging";
import { buildOpencodeConfig, buildPrompt, isReadOnly } from "./opencode.js";
import {
  createSession,
  forwardRequest,
  narrateOpencodeEvent,
  sendMessage,
  startOpencodeServer,
  subscribeEvents,
  type OpencodeAuth,
  type OpencodeServerHandle,
} from "./opencode-server.js";
import {
  appendCoAuthorTrailer,
  countCommitsSince,
  discoverResult,
  ensureDir,
  findRepoDir,
  formatPrFooter,
  isHeadOnRemote,
  resolveGitIdentity,
  runCommand,
  setupGitAuth,
} from "./git.js";
import { closingLine, ensureClosingReference, parseClosesIssue } from "./closingRef.js";
import {
  clearCoordination,
  clearPlan,
  clearVerdict,
  collectOutcome,
  reportedOutcome,
  type ReportedOutcome,
  COORDINATE_FILE_ENV,
  installVerdictCommand,
  PLAN_FILE_ENV,
  VERDICT_FILE_ENV,
  type SweOutcome,
} from "./outcome.js";
import { extractContinuationToken } from "./continuation.js";
import { decodeSweContinuation, encodeSweContinuation, type SweMarker } from "./marker.js";
import { loadToolConfig } from "./config.js";
import {
  AuthorizationError,
  finalizeDelegatedWrite,
  identityModeOf,
  IdentityModeError,
  resolveDelegatedToken,
  resolveUndelegatedToken,
} from "./identityDelegation.js";
import { clip } from "./security/redact.js";
import { settleAfterVerdict } from "./reviewSettle.js";
import { draftAfterWrite, finishStackAfterVerdict } from "./phases.js";

const toolConfig = loadToolConfig();

/** Distributive Omit so each union variant keeps its own fields (a plain Omit over a union keeps only common keys). */
type WithoutEnvelope<T> = T extends unknown ? Omit<T, "agent_run_id" | "seq" | "ts"> : never;

const OPENCODE_PORT = 4096;

interface TurnOutcome {
  reply: string;
  nextMarker: SweMarker | null;
  succeeded: boolean;
  /** Runner-observed facts for chained triggers (docs/adr/0052 §2); set on a succeeded turn. */
  outcome?: SweOutcome;
}

interface TurnContext {
  serverBaseUrl: string;
  auth: OpencodeAuth;
  sessionId: string;
  childEnv: NodeJS.ProcessEnv;
  apiHost: string;
  token: string;
  delegating: boolean;
  attribution: { githubLogin: string; githubId?: number } | null;
  turnStartedAt: number;
  readOnly: boolean;
  /** Which structured outcome the run reports (outcome.ts reportedOutcome; docs/adr/0055). */
  report: ReportedOutcome | null;
  /** The run's structured params (AgentRun.spec.params; ADR 0048). */
  params: Readonly<Record<string, string>>;
  /** Runner-owned file `aktis-verdict` writes to (outcome.ts). */
  verdictFile: string;
  /** Runner-owned file `aktis-coordinate` writes to (outcome.ts, docs/adr/0055). */
  coordinateFile: string;
  /** Runner-owned file `aktis-plan` writes to (outcome.ts, phased work). */
  planFile: string;
  signal: AbortSignal;
}

/**
 * Runs one turn against the already-running opencode session: clones/checks
 * out the target repo (first turn of a continuation only -- later turns
 * reuse the same on-disk clone, since the Pod itself now persists across
 * turns instead of restarting per turn), sends the instruction, and applies
 * the same post-processing as before ADR 0026 (PR discovery, identity-
 * delegation finalize/revoke, co-author trailer, continuation marker).
 */
async function runTurn(ctx: TurnContext, instruction: string, marker: SweMarker | null, isFirstTurn: boolean): Promise<TurnOutcome> {
  if (isFirstTurn && marker?.repo) {
    const repoName = marker.repo.split("/")[1];
    const dest = `${toolConfig.workdir}/${repoName}`;
    const cloneResult = await runCommand("git", ["clone", `https://${ctx.apiHost}/${marker.repo}.git`, dest], {
      env: ctx.childEnv,
      signal: ctx.signal,
    });
    if (cloneResult.code === 0 && marker.branch) {
      await runCommand("git", ["-C", dest, "checkout", marker.branch], { env: ctx.childEnv, signal: ctx.signal });
    }
  }

  let priorHeadSha: string | null = null;
  const repoDirBeforeTurn = await findRepoDir(toolConfig.workdir);
  if (repoDirBeforeTurn) {
    const headRes = await runCommand("git", ["-C", repoDirBeforeTurn, "rev-parse", "HEAD"], {
      env: ctx.childEnv,
      signal: ctx.signal,
    });
    if (headRes.code === 0) priorHeadSha = headRes.stdout.trim();
  }

  // Only the FIRST turn gets the full framing prompt (workflow rules,
  // environment description, continuation context) -- opencode already has
  // that context in the session's own history for every turn after.
  const promptText = isFirstTurn ? buildPrompt(instruction, marker, ctx.report) : instruction;
  // Whatever is in the verdict file after the turn was written during THIS
  // turn, never left over from an earlier one.
  await clearVerdict(ctx.verdictFile);
  await clearCoordination(ctx.coordinateFile);
  await clearPlan(ctx.planFile);
  const result = await sendMessage(ctx.serverBaseUrl, ctx.sessionId, promptText, ctx.auth, ctx.signal);

  if (result.failed) {
    return {
      reply: `The coding agent reported an error${result.failureDetail ? `: ${clip(result.failureDetail, 800)}` : ""}`,
      nextMarker: marker,
      succeeded: false,
    };
  }

  const summary = clip(result.finalMessage ?? "The coding agent finished without a summary.", 4000);
  const repoDir = await findRepoDir(toolConfig.workdir);
  const discovered = repoDir ? await discoverResult(repoDir, ctx.childEnv, ctx.signal) : null;

  if (!discovered?.repo || !discovered.branch) {
    // A read-only turn legitimately leaves no pushable branch (a coordination
    // run, docs/adr/0055, may never clone at all), and may still have recorded
    // a verdict or coordination decision, so it succeeds and carries its
    // outcome -- as in claude-code-swe-agent. A change turn that produced
    // nothing pushable failed.
    if (ctx.readOnly) {
      return {
        reply: clip(summary, 1500),
        nextMarker: marker,
        succeeded: true,
        outcome: await collectOutcome({
          discovered: null,
          madeNewCommits: false,
          report: ctx.report,
          verdictFile: ctx.verdictFile,
          coordinateFile: ctx.coordinateFile,
          planFile: ctx.planFile,
        }),
      };
    }
    return {
      reply: `The agent produced no pushable repository or pull request. Details: ${clip(summary, 1200)}`,
      nextMarker: marker,
      succeeded: false,
    };
  }

  let headSha: string | null = null;
  const headResAfter = await runCommand("git", ["-C", repoDir!, "rev-parse", "HEAD"], {
    env: ctx.childEnv,
    signal: ctx.signal,
  });
  if (headResAfter.code === 0) headSha = headResAfter.stdout.trim();
  // With a prior HEAD, any movement is new work. Without one (the repo was
  // cloned during this turn), only commits dated inside the turn count -- a
  // clone that just checked out an existing PR branch made none.
  const madeNewCommits =
    priorHeadSha !== null
      ? headSha !== null && headSha !== priorHeadSha
      : (await countCommitsSince(repoDir!, ctx.turnStartedAt, ctx.childEnv, ctx.signal)) > 0;

  if (ctx.delegating && ctx.attribution) {
    if (!marker?.repo) {
      const outcome = await finalizeDelegatedWrite({
        token: ctx.token,
        attribution: ctx.attribution,
        repo: discovered.repo,
        githubApiUrl: toolConfig.githubApiUrl,
        turnStartedAt: ctx.turnStartedAt,
      });
      if (outcome.kind === "revoke") {
        if (discovered.pr) {
          await runCommand(
            "gh",
            [
              "pr",
              "close",
              discovered.pr,
              "--repo",
              discovered.repo,
              "--comment",
              "Closed automatically: the initiating user does not have write access to this repository.",
            ],
            { env: ctx.childEnv, signal: ctx.signal },
          );
        }
        return {
          reply: `⚠️ This operation touched \`${discovered.repo}\`, which you don't have write access to (${outcome.reason}). The resulting change has been closed rather than reported as complete.`,
          nextMarker: marker,
          succeeded: false,
        };
      }
    }

    await appendCoAuthorTrailer(
      repoDir!,
      ctx.childEnv,
      { login: ctx.attribution.githubLogin, id: ctx.attribution.githubId },
      priorHeadSha,
    );
  }

  // Link the PR to the issue that triggered this run (issue-triage
  // EventTrigger's `closesIssue` param), so merging it closes the issue.
  // Runner-owned rather than prompted; a failure is reported, not fatal.
  let closingNote = "";
  const closesIssue = parseClosesIssue(ctx.params);
  if (!ctx.readOnly && closesIssue && discovered.pr) {
    const linked = await ensureClosingReference({
      prRepo: discovered.repo,
      pr: discovered.pr,
      issue: closesIssue,
      env: ctx.childEnv,
      signal: ctx.signal,
    });
    if (typeof linked === "object") {
      console.error(`[opencode-swe-agent] could not link PR to ${closesIssue.repo}#${closesIssue.number}: ${linked.error}`);
      closingNote = `\n⚠️ Couldn't add \`${closingLine(closesIssue, discovered.repo)}\` to the pull request, so merging it won't close the issue automatically.`;
    } else if (linked === "added") {
      console.error(`[opencode-swe-agent] added closing reference to ${closesIssue.repo}#${closesIssue.number}`);
    }
  }

  // Phased work: every phase but the last (`draft=true`) must end as a draft
  // PR (phases.ts). Runner-owned, after the turn, with the turn's own token;
  // it never undrafts.
  await draftAfterWrite({
    readOnly: ctx.readOnly,
    params: ctx.params,
    repo: discovered.repo,
    pr: discovered.pr,
    env: ctx.childEnv,
    signal: ctx.signal,
  });

  const nextMarker: SweMarker = {
    repo: discovered.repo,
    branch: discovered.branch,
    pr: discovered.pr,
    session: marker?.session ?? ctx.sessionId,
  };

  // Footer only when this turn pushed new commits; never on a read-only turn
  // (e.g. "ai-review", which checks out the PR branch but cannot push).
  const prLine = formatPrFooter({
    readOnly: ctx.readOnly,
    madeNewCommits,
    discovered,
    turnStartedAt: ctx.turnStartedAt,
    markerHadPr: Boolean(marker?.pr),
  });

  // The outcome's madeNewCommits (docs/adr/0052 §2) is what chained triggers
  // route on: factory-review re-reviews a fix run only when it is true. So it
  // means the new commits REACHED a remote, not just that HEAD moved -- a fix
  // whose push failed (e.g. no permission on a fork's branch) left the PR
  // unchanged and must hand off rather than re-review.
  const pushedNewCommits = !ctx.readOnly && madeNewCommits && (await isHeadOnRemote(repoDir!, ctx.childEnv, ctx.signal));

  const turnOutcome = await collectOutcome({
    discovered,
    madeNewCommits: pushedNewCommits,
    report: ctx.report,
    verdictFile: ctx.verdictFile,
    coordinateFile: ctx.coordinateFile,
    planFile: ctx.planFile,
  });
  // A `ready` review leaves the PR mergeable: its earlier change requests are
  // dismissed and its open threads resolved (reviewSettle.ts), with the turn's
  // own token (opencode has no read/write split and no gh shim).
  // A `ready` review of a stack's last phase also finishes the stack
  // (phases.ts): the earlier phases' draft PRs are marked ready and the issue
  // gets the merge order.
  if (ctx.readOnly) {
    await settleAfterVerdict({
      outcome: turnOutcome,
      repo: discovered.repo,
      turnStartedAt: ctx.turnStartedAt,
      env: ctx.childEnv,
      signal: ctx.signal,
    });
    await finishStackAfterVerdict({
      outcome: turnOutcome,
      repo: discovered.repo,
      params: ctx.params,
      env: ctx.childEnv,
      signal: ctx.signal,
    });
  }

  return {
    reply: `${clip(summary, 1500)}${prLine}${closingNote}`,
    nextMarker,
    succeeded: true,
    outcome: turnOutcome,
  };
}

/**
 * Agent entry point (ADR 0026). Bypasses `runAgent()` -- its contract is
 * deliberately "one goal in, one reply out, then exit," which every other
 * agent relies on unchanged; generalizing it just for this one agent would
 * ripple everywhere. Instead this drives the lower-level primitives
 * `runAgent` itself is built on (`loadConfig()` + `NatsChannel`) directly, so
 * the process can stay resident: spawn a long-lived `opencode serve`
 * (loopback-only), run the initial goal, publish the exact same final
 * `reply`/continuation-token contract as before this ADR, then -- instead of
 * exiting -- stay up for a bounded idle window, tunneling a live viewer's
 * `opencode_request`s straight into the local server and forwarding its
 * `/event` SSE stream out as `opencode_event`s.
 */
async function main(): Promise<void> {
  const runtimeConfig = loadConfig();
  const channel: AgentChannel = await NatsChannel.connect(runtimeConfig);

  let seq = 0;
  // Plain `Omit` over a union collapses to only the common keys -- this
  // distributive form (matching `framework/agent-runtime`'s own internal
  // `WithoutEnvelope`) keeps each variant's own fields intact.
  const publishUp = (msg: WithoutEnvelope<AgentUpMessage>): Promise<void> =>
    channel.publishUp({
      ...msg,
      agent_run_id: runtimeConfig.runId,
      seq: seq++,
      ts: new Date().toISOString(),
    } as AgentUpMessage);

  const abort = new AbortController();
  let server: OpencodeServerHandle | undefined;
  let idleTimer: ReturnType<typeof setTimeout> | undefined;
  let ended = false;

  const endSession = async (reason: string): Promise<void> => {
    if (ended) return;
    ended = true;
    if (idleTimer) clearTimeout(idleTimer);
    abort.abort(new Error(reason));
    await publishUp({ type: "session_ended", reason }).catch(() => {});
    server?.kill();
    await channel.close();
    process.exit(0);
  };

  const scheduleIdleShutdown = (): void => {
    if (idleTimer) clearTimeout(idleTimer);
    const liveUntil = new Date(Date.now() + toolConfig.liveIdleTimeoutMs).toISOString();
    void publishUp({ type: "session_idle", liveUntil });
    idleTimer = setTimeout(() => void endSession("idle timeout"), toolConfig.liveIdleTimeoutMs);
  };

  channel.onDown((msg: AgentDownMessage) => {
    switch (msg.type) {
      case "opencode_request":
        if (!server) {
          void publishUp({ type: "opencode_response", requestId: msg.requestId, status: 503, body: { error: "opencode server not ready" } });
          return;
        }
        // Any live-viewer activity resets the idle clock (only meaningful
        // once we've actually gone idle; harmless no-op before that).
        if (idleTimer) scheduleIdleShutdown();
        forwardRequest(server.baseUrl, { method: msg.method, path: msg.path, body: msg.body }, server.auth)
          .then((res) => publishUp({ type: "opencode_response", requestId: msg.requestId, status: res.status, body: res.body }))
          .catch((err) =>
            publishUp({
              type: "opencode_response",
              requestId: msg.requestId,
              status: 502,
              body: { error: err instanceof Error ? err.message : String(err) },
            }),
          );
        return;
      case "cancel":
        void endSession(msg.reason ?? "cancelled");
        return;
      case "prompt":
      case "signal":
        // This agent never calls ask() (no pending-answer HITL), and once a
        // final reply is sent the orchestrator no longer considers this run
        // "active" for ordinary conversational routing -- a live viewer's
        // follow-up prompt arrives as `opencode_request`, not `prompt`. Any
        // `prompt` here is therefore unexpected; drop it (same discipline as
        // `framework/agent-runtime`'s own `onDown` handler).
        return;
    }
  });

  await publishUp({ type: "ready" });

  try {
    const anthropicApiKey = toolConfig.anthropicApiKey;
    if (!anthropicApiKey) {
      throw new Error("ANTHROPIC_API_KEY is required — inject via secretEnv/secretKeyRef on the Agent CR");
    }

    await ensureDir(toolConfig.homeDir);
    await ensureDir(toolConfig.workdir);

    await publishUp({ type: "progress", message: "Authenticating…", stage: "authenticate" });

    const { token: continuationToken, text: instruction } = extractContinuationToken(runtimeConfig.goal);
    const marker = decodeSweContinuation(continuationToken);
    if (!instruction.trim()) {
      throw new Error("Goal must not be empty after removing any continuation marker");
    }

    // Read-only comes from the structured AgentRun.spec.readOnly field
    // (AGENT_READ_ONLY -> runtimeConfig.readOnly, ADR 0048), NEVER from the
    // goal text. Drives the opencode bash deny list (buildOpencodeConfig) and
    // a read-only GitHub token (the token resolvers), so the run cannot push
    // or open a PR.
    const readOnly = isReadOnly(runtimeConfig);
    // Which structured outcome this run reports (docs/adr/0055): from
    // AgentRun.spec.readOnly / spec.outcome alone, never from the goal text.
    const report = reportedOutcome({ readOnly, ...(runtimeConfig.outcome ? { outcome: runtimeConfig.outcome } : {}) });
    if (readOnly) {
      await publishUp({ type: "progress", message: "Read-only run: enforcing (no push / PR create / merge)", stage: "authenticate" });
    }

    const turnStartedAt = Date.now();
    const apiHost = new URL(toolConfig.githubApiUrl).host === "api.github.com" ? "github.com" : new URL(toolConfig.githubApiUrl).host;

    // The engine decided the identity this run acts as (docs/adr/0049). Fail
    // before any work when it can't be honoured, rather than quietly running
    // with a different credential than the one the operator chose.
    let mode: ReturnType<typeof identityModeOf>;
    try {
      mode = identityModeOf(toolConfig);
      if (mode === "delegated" && readOnly) {
        // The engine narrows a read-only caller-mode run to agent mode; one
        // still arriving as delegated would hold a user token that can write.
        throw new IdentityModeError("a read-only run can't act fully as the caller (AGENT_IDENTITY_MODE=delegated)");
      }
    } catch (err) {
      if (err instanceof IdentityModeError) {
        await publishUp({ type: "reply", message: `I couldn't start: ${err.message}`, final: true });
        await endSession("misconfigured");
        return;
      }
      throw err;
    }
    // hybrid: verify the human's access, write as the App (one App token here;
    // opencode has no read/write split). delegated: the human's own token for
    // everything, so commits and the PR are theirs. agent: the agent's own
    // credential, exactly the pre-existing non-delegating behaviour.
    const delegating = mode === "hybrid";
    let token: string;
    let attribution: { githubLogin: string; githubId?: number } | null = null;
    if (mode === "delegated") {
      token = toolConfig.githubToken;
    } else if (delegating) {
      try {
        const resolved = await resolveDelegatedToken(toolConfig, marker?.repo ?? null, readOnly, turnStartedAt);
        token = resolved.token;
        attribution = resolved.attribution;
      } catch (err) {
        if (err instanceof AuthorizationError) {
          await publishUp({
            type: "reply",
            message: `You don't have write access to \`${marker?.repo}\`: ${err.message}`,
            final: true,
          });
          await endSession("unauthorized");
          return;
        }
        throw err;
      }
    } else {
      // Non-delegating (webhook) turn. Pass readOnly so a read-only run on this
      // path -- the usual review path -- mints a read-only (contents:read)
      // App token scoped to the target repo. Without it a review could mutate
      // the repo through `gh api --method PUT/PATCH/POST`, which the opencode
      // deny list does not catch. Other runs keep their prior credential.
      token = await resolveUndelegatedToken(toolConfig, readOnly);
    }

    const xdgConfigHome = `${toolConfig.homeDir}/.config`;
    const xdgDataHome = `${toolConfig.homeDir}/.local/share`;

    const childEnv: NodeJS.ProcessEnv = {
      ...process.env,
      HOME: toolConfig.homeDir,
      XDG_CONFIG_HOME: xdgConfigHome,
      XDG_DATA_HOME: xdgDataHome,
      ANTHROPIC_API_KEY: anthropicApiKey,
      GH_TOKEN: token,
      GITHUB_TOKEN: token,
      GIT_TERMINAL_PROMPT: "0",
    };
    // `aktis-verdict` (docs/adr/0052 §2): how a review records its decision in
    // a runner-owned file. Set before `opencode serve` starts, since its bash
    // tool inherits the server's environment. On PATH for every run, but only
    // a read-only run's prompt mentions it and only its outcome reports it.
    const verdict = await installVerdictCommand({ homeDir: toolConfig.homeDir });
    childEnv.PATH = `${verdict.binDir}:${childEnv.PATH ?? ""}`;
    childEnv[VERDICT_FILE_ENV] = verdict.verdictFile;
    // `aktis-coordinate` (docs/adr/0055): the factory coordinator's decision,
    // installed and reported the same way -- prompted for and reported only
    // when AgentRun.spec.outcome is "coordination" (outcome.ts reportedOutcome).
    childEnv[COORDINATE_FILE_ENV] = verdict.coordinateFile;
    // `aktis-plan` (phased work): the planner's phase count, the same way --
    // prompted for and reported only when AgentRun.spec.outcome is "plan".
    childEnv[PLAN_FILE_ENV] = verdict.planFile;

    const opencodeConfigDir = join(xdgConfigHome, "opencode");
    await mkdir(opencodeConfigDir, { recursive: true });
    await writeFile(
      join(opencodeConfigDir, "opencode.json"),
      JSON.stringify(
        buildOpencodeConfig({
          model: toolConfig.model,
          readOnly,
          // AI SDK spans record text, so only a content-cleared run gets them.
          aiSdkSpans: runtimeConfig.telemetry?.captureContent === true,
        }),
        null,
        2,
      ),
    );

    const identity =
      delegating && toolConfig.githubAppSlug
        ? {
            name: `${toolConfig.githubAppSlug}[bot]`,
            email: `${toolConfig.githubAppId}+${toolConfig.githubAppSlug}[bot]@users.noreply.github.com`,
          }
        : ((await resolveGitIdentity(childEnv, abort.signal)) ?? {
            name: "opencode-swe",
            email: "opencode-swe@users.noreply.github.com",
          });
    await setupGitAuth({ homeDir: toolConfig.homeDir, token, apiHost, identity });

    await publishUp({ type: "progress", message: "Starting opencode…" });
    server = startOpencodeServer({ port: OPENCODE_PORT, cwd: toolConfig.workdir, env: childEnv });
    await server.waitForHealth();

    const session = await createSession(server.baseUrl, server.auth);
    // Forward every local opencode event onto NATS for a live viewer (ADR
    // 0026), AND narrate text-delta/tool-call events as ordinary `progress`
    // messages so the ordinary (non-live-page) chat streaming path keeps
    // seeing the agent's real narrative as it works -- fire-and-forget,
    // never awaited; never load-bearing for the reply/prompt contract below.
    void subscribeEvents(
      server.baseUrl,
      server.auth,
      (event) => {
        void publishUp({ type: "opencode_event", event });
        const narrated = narrateOpencodeEvent(event);
        if (narrated) void publishUp({ type: "progress", message: clip(narrated.message, 500), stage: narrated.stage });
      },
      abort.signal,
    );

    await publishUp({ type: "progress", message: "Running coding agent…", stage: "agent" });
    const outcome = await runTurn(
      {
        serverBaseUrl: server.baseUrl,
        auth: server.auth,
        sessionId: session.id,
        childEnv,
        apiHost,
        token,
        delegating,
        attribution,
        turnStartedAt,
        readOnly,
        report,
        params: runtimeConfig.params,
        verdictFile: verdict.verdictFile,
        coordinateFile: verdict.coordinateFile,
        planFile: verdict.planFile,
        signal: abort.signal,
      },
      instruction,
      marker,
      true,
    );

    if (!outcome.succeeded) {
      await publishUp({ type: "failed", code: "agent_error", message: outcome.reply });
      await endSession("turn failed");
      return;
    }

    await publishUp({
      type: "reply",
      message: outcome.reply,
      final: true,
      result: outcome.nextMarker ? encodeSweContinuation(outcome.nextMarker) : undefined,
      ...(outcome.outcome ? { outcome: outcome.outcome } : {}),
    });

    // Stay resident instead of exiting immediately -- a live viewer can keep
    // tunneling `opencode_request`s into this same session until the idle
    // window (reset by any such activity) elapses.
    scheduleIdleShutdown();
  } catch (err) {
    if (!ended) {
      await publishUp({ type: "failed", code: "agent_error", message: err instanceof Error ? err.message : String(err) }).catch(() => {});
      await endSession("startup error");
    }
  }
}

void main();
