import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { AgentFailure, runAgent, type AgentReply, type AgentSession } from "@aktis/agent-runtime";
import { buildOpencodeConfig, buildPrompt, isReadOnly } from "./opencode.js";
import {
  createSession,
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
import { startHeartbeat } from "./heartbeat.js";

const toolConfig = loadToolConfig();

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
 * out the target repo (on the first turn, when continuing earlier work),
 * sends the instruction, and applies the post-processing (PR discovery,
 * identity-delegation finalize/revoke, co-author trailer, continuation
 * marker).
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
 * Agent entry point, on the runtime's plain `runAgent()` contract (one goal
 * in, one reply out, then exit; docs/adr/0064 §3). Spawns a loopback-only
 * `opencode serve` for the run, runs the goal as one turn against it, narrates
 * opencode's event stream as `progress`, and returns the final reply with the
 * continuation token. The runtime holds that reply until the gateway has it.
 */
async function handler(session: AgentSession): Promise<AgentReply> {
  const anthropicApiKey = toolConfig.anthropicApiKey;
  if (!anthropicApiKey) {
    throw new Error("ANTHROPIC_API_KEY is required — inject via secretEnv/secretKeyRef on the Agent CR");
  }

  await ensureDir(toolConfig.homeDir);
  await ensureDir(toolConfig.workdir);

  await session.progress("Authenticating…", { stage: "authenticate" });

  const { token: continuationToken, text: instruction } = extractContinuationToken(session.goal);
  const marker = decodeSweContinuation(continuationToken);
  if (!instruction.trim()) {
    throw new Error("Goal must not be empty after removing any continuation marker");
  }

  // Read-only comes from the structured AgentRun.spec.readOnly field
  // (config.readOnly -> session.readOnly, ADR 0048), NEVER from the goal
  // text. Drives the opencode bash deny list (buildOpencodeConfig) and a
  // read-only GitHub token (the token resolvers), so the run cannot push or
  // open a PR.
  const readOnly = isReadOnly(session);
  // Which structured outcome this run reports (docs/adr/0055): from
  // AgentRun.spec.readOnly / spec.outcome alone, never from the goal text.
  const report = reportedOutcome({ readOnly, ...(session.outcome ? { outcome: session.outcome } : {}) });
  if (readOnly) {
    await session.progress("Read-only run: enforcing (no push / PR create / merge)", { stage: "authenticate" });
  }

  const turnStartedAt = Date.now();
  const apiHost = new URL(toolConfig.githubApiUrl).host === "api.github.com" ? "github.com" : new URL(toolConfig.githubApiUrl).host;

  // The engine decided the identity this run acts as (docs/adr/0049). Fail
  // before any work when it can't be honoured, rather than quietly running
  // with a different credential than the one the operator chose.
  let mode: ReturnType<typeof identityModeOf>;
  try {
    mode = identityModeOf(toolConfig, session.identityMode);
    if (mode === "delegated" && readOnly) {
      // The engine narrows a read-only caller-mode run to agent mode; one
      // still arriving as delegated would hold a user token that can write.
      throw new IdentityModeError("a read-only run can't act fully as the caller (identityMode delegated)");
    }
  } catch (err) {
    if (err instanceof IdentityModeError) return { message: `I couldn't start: ${err.message}` };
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
        return { message: `You don't have write access to \`${marker?.repo}\`: ${err.message}` };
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

  // The run's config names the model; OPENCODE_MODEL is the fallback.
  const model = session.model
    ? session.model.provider
      ? `${session.model.provider}/${session.model.model}`
      : session.model.model
    : toolConfig.model;
  const opencodeConfigDir = join(xdgConfigHome, "opencode");
  await mkdir(opencodeConfigDir, { recursive: true });
  await writeFile(
    join(opencodeConfigDir, "opencode.json"),
    JSON.stringify(
      buildOpencodeConfig({
        model,
        readOnly,
        // AI SDK spans record text, so only a content-cleared run gets them.
        aiSdkSpans: session.telemetry?.captureContent === true,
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
      : ((await resolveGitIdentity(childEnv, session.signal)) ?? {
          name: "opencode-swe",
          email: "opencode-swe@users.noreply.github.com",
        });
  await setupGitAuth({ homeDir: toolConfig.homeDir, token, apiHost, identity });

  await session.progress("Starting opencode…");
  const server: OpencodeServerHandle = startOpencodeServer({ port: OPENCODE_PORT, cwd: toolConfig.workdir, env: childEnv });
  // Stops the event subscription when the turn is over (or the run is cancelled).
  const events = new AbortController();
  const stopEvents = (): void => events.abort();
  session.signal.addEventListener("abort", stopEvents, { once: true });
  // Only some opencode events are narrated; without this a long quiet tool
  // call would trip the workflow's silence timeout mid-work.
  const heartbeat = startHeartbeat((message) => void session.progress(message, { stage: "agent" }));
  try {
    await server.waitForHealth();

    const opencodeSession = await createSession(server.baseUrl, server.auth);
    // Narrate text-delta/tool-call events as ordinary `progress` messages so
    // the chat streaming path sees the agent's real narrative as it works --
    // fire-and-forget, never awaited; never load-bearing for the reply.
    void subscribeEvents(
      server.baseUrl,
      server.auth,
      (event) => {
        const narrated = narrateOpencodeEvent(event);
        if (!narrated) return;
        heartbeat.touch();
        void session.progress(clip(narrated.message, 500), { stage: narrated.stage }).catch(() => {});
      },
      events.signal,
    );

    await session.progress("Running coding agent…", { stage: "agent" });
    const outcome = await runTurn(
      {
        serverBaseUrl: server.baseUrl,
        auth: server.auth,
        sessionId: opencodeSession.id,
        childEnv,
        apiHost,
        token,
        delegating,
        attribution,
        turnStartedAt,
        readOnly,
        report,
        params: session.params,
        verdictFile: verdict.verdictFile,
        coordinateFile: verdict.coordinateFile,
        planFile: verdict.planFile,
        signal: session.signal,
      },
      instruction,
      marker,
      true,
    );

    if (!outcome.succeeded) throw new AgentFailure("agent_error", outcome.reply);

    return {
      message: outcome.reply,
      result: outcome.nextMarker ? encodeSweContinuation(outcome.nextMarker) : undefined,
      ...(outcome.outcome ? { outcome: outcome.outcome } : {}),
    };
  } finally {
    heartbeat.stop();
    session.signal.removeEventListener("abort", stopEvents);
    events.abort();
    server.kill();
  }
}

void runAgent(handler);
