import { existsSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { AgentFailure, runAgent, type AgentReply, type AgentSession } from "@aktis/agent-runtime";
import { buildClaudeSettings, buildPrompt, isReadOnly } from "./claude.js";
import { runClaudeTurn, runClaudeTurnRemoteControlled } from "./claude-runner.js";
import {
  appendCoAuthorTrailer,
  countCommitsSince,
  discoverResult,
  ensureChangeDeliverable,
  ensureDir,
  ensurePullRequest,
  findRepoDir,
  formatPrFooter,
  isHeadOnRemote,
  resolveGitIdentity,
  runCommand,
  setupGitAuth,
} from "./git.js";
import { extractContinuationToken } from "./continuation.js";
import { decodeSweContinuation, encodeSweContinuation, type SweMarker } from "./marker.js";
import { loadToolConfig } from "./config.js";
import { claudeCodeTelemetryEnv } from "./telemetry.js";
import { createCredentialsWritebackWatcher, credentialExpiry } from "./credentialsWriteback.js";
import {
  AuthorizationError,
  finalizeDelegatedWrite,
  identityModeOf,
  IdentityModeError,
  resolveDelegatedToken,
  resolveUndelegatedToken,
} from "./identityDelegation.js";
import { GH_READ_TOKEN_ENV, GH_WRITE_TOKEN_ENV, installGhShim } from "./ghShim.js";
import { clip } from "./security/redact.js";
import { settleAfterVerdict } from "./reviewSettle.js";
import { draftAfterWrite, finishStackAfterVerdict } from "./phases.js";
import { installMountedSkills, listInstalledSkills, splitSkillInvocation } from "./skills.js";
import { parseAwsProfiles, writeAwsConfig } from "./awsConfig.js";
import { closingLine, ensureClosingReference, parseClosesIssue } from "./closingRef.js";
import {
  clearCoordination,
  clearPlan,
  clearVerdict,
  collectOutcome,
  reportedOutcome,
  COORDINATE_FILE_ENV,
  installVerdictCommand,
  PLAN_FILE_ENV,
  VERDICT_FILE_ENV,
} from "./outcome.js";

const toolConfig = loadToolConfig();
const awsProfiles = parseAwsProfiles(toolConfig.awsProfiles);

/**
 * Agent entry point. Uses the plain `runAgent()` contract (one goal in, one
 * reply out, then exit) -- unlike opencode-swe-agent (ADR 0026), there is no
 * long-lived local server for this agent to keep resident and tunnel: each
 * AgentRun is a single `claude -p` invocation. Multi-turn continuity across
 * separate AgentRuns comes entirely from re-cloning the repo/branch and
 * re-framing the task with the saved PR context (see marker.ts/claude.ts).
 */
async function handler(session: AgentSession): Promise<AgentReply> {
  // Remote Control authenticates from the seeded ~/.claude/.credentials.json
  // full login instead of an env credential (see the childEnv block below),
  // so neither of these is required in that mode.
  if (!toolConfig.remoteControlEnabled && !toolConfig.anthropicApiKey && !toolConfig.claudeCodeOAuthToken) {
    throw new Error(
      "Either ANTHROPIC_API_KEY or CLAUDE_CODE_OAUTH_TOKEN is required — inject via secretEnv/secretKeyRef on the Agent CR",
    );
  }

  await ensureDir(toolConfig.homeDir);
  await ensureDir(toolConfig.workdir);
  await installMountedSkills(toolConfig.skillsSourceDir, toolConfig.homeDir);
  if (awsProfiles.rejected.length > 0) {
    console.error(`[claude-code-swe-agent] ignoring invalid SWE_AWS_PROFILES entries: ${JSON.stringify(awsProfiles.rejected)}`);
  }
  await writeAwsConfig({ homeDir: toolConfig.homeDir, profiles: awsProfiles.profiles, region: toolConfig.awsRegion });
  const installedSkills = await listInstalledSkills(toolConfig.homeDir);

  if (toolConfig.remoteControlEnabled) {
    // A separate Go/Helm phase's init container is responsible for seeding
    // the credentials file before the Job container starts (see config.ts's
    // `homeDir`/`remoteControlEnabled` docs) -- its absence here is logged,
    // not thrown, both because that phase's exact seeding behavior can't be
    // verified from this app, and because `claude --remote-control` itself is
    // the actual authority on whether the run can proceed; failing fast here
    // on a wrong guess would be worse than letting it fail with a real error.
    const credentialsPath = join(toolConfig.homeDir, ".claude", ".credentials.json");
    if (!existsSync(credentialsPath)) {
      console.error(
        `[claude-code-swe-agent] CLAUDE_REMOTE_CONTROL is enabled but no credentials file was found at ${credentialsPath} -- ` +
          "the Remote Control turn will likely fail to authenticate unless the init container seeds it before this point.",
      );
    }
    // State the expiry of the credential this run was handed, so "was it
    // already dead when we injected it?" is answerable from the log instead of
    // being reconstructed from when a comment appeared. Expiry only -- never
    // any token material.
    if (toolConfig.loginCredentialsJson) {
      const expiry = credentialExpiry(toolConfig.loginCredentialsJson);
      const relative = expiry ? `${Math.round((Date.parse(expiry) - Date.now()) / 60_000)} min from now` : "unknown";
      console.error(`[claude-code-swe-agent] seeded Remote Control credential expires ${expiry ?? "unknown"} (${relative})`);
    }

    // `claude --bg` combined with bypassPermissions refuses to start
    // ("requires accepting the disclaimer first") unless
    // ~/.claude/settings.json has `skipDangerousModePermissionPrompt: true`
    // ON DISK -- confirmed empirically (diffing a real interactive
    // acceptance in a throwaway pod on this same image) that the CLI's `-p`/
    // `--bg` `--settings` flag does NOT satisfy this specific check; only
    // the literal on-disk file does. Written directly here (not via the
    // credentials-seeding init container) since this is a fixed,
    // account-independent value -- no per-user credential involved.
    const settingsPath = join(toolConfig.homeDir, ".claude", "settings.json");
    await ensureDir(join(toolConfig.homeDir, ".claude"));
    let existingSettings: Record<string, unknown> = {};
    try {
      existingSettings = JSON.parse(await readFile(settingsPath, "utf8"));
    } catch {
      // No existing settings.json (the common case) or it's not valid JSON
      // -- either way, start fresh rather than fail the turn over this.
    }
    await writeFile(
      settingsPath,
      JSON.stringify({ ...existingSettings, skipDangerousModePermissionPrompt: true }, null, 2),
    );
  }

  await session.progress("Authenticating…", { stage: "authenticate" });

  const { token: continuationToken, text: goalText } = extractContinuationToken(session.goal);
  const marker = decodeSweContinuation(continuationToken);
  const { skill, instruction } = splitSkillInvocation(goalText, installedSkills);
  if (!instruction.trim()) {
    throw new Error("Goal must not be empty after removing any continuation marker");
  }

  // Read-only comes from the structured AgentRun.spec.readOnly field
  // (session.readOnly, ADR 0048) and NEVER from the goal text. It drives
  // code-level guards below: the CLI permission deny list
  // (buildClaudeSettings), a read-only GitHub token (the readOnly arg to the
  // token resolvers), and skipping the runner-owned push/PR creation.
  const readOnly = isReadOnly(session);
  // Which structured outcome this run reports (docs/adr/0055): from
  // AgentRun.spec.readOnly / spec.outcome alone, never from the goal text.
  const report = reportedOutcome({ readOnly, ...(session.outcome ? { outcome: session.outcome } : {}) });
  if (readOnly) {
    console.error("[claude-code-swe-agent] read-only run: enforcing (deny push/PR create/merge, read-only token)");
  }

  const turnStartedAt = Date.now();
  const apiHost =
    new URL(toolConfig.githubApiUrl).host === "api.github.com" ? "github.com" : new URL(toolConfig.githubApiUrl).host;

  // The engine decided the identity this run acts as (docs/adr/0049). Fail
  // before any work when it can't be honoured, rather than quietly running
  // with a different credential than the one the operator chose.
  let mode: ReturnType<typeof identityModeOf>;
  try {
    mode = identityModeOf(toolConfig);
  } catch (err) {
    if (err instanceof IdentityModeError) return { message: `I couldn't start: ${err.message}` };
    throw err;
  }
  if (mode === "delegated" && readOnly) {
    // The engine narrows a read-only caller-mode run to agent mode; a run
    // that still arrives as delegated would hold a user token that can
    // write. Fail closed rather than rest read-only on the deny list alone.
    return { message: "I couldn't start: a read-only run can't act fully as the caller (AGENT_IDENTITY_MODE=delegated)." };
  }
  console.error(`[identity] mode=${mode}${readOnly ? " (read-only)" : ""}`);
  // hybrid: two credentials (docs/adr/0041) -- reads run as the human who
  // asked, writes as the App. delegated: the human's token for both, so
  // commits and the PR are theirs. agent: the agent's own credential for both,
  // which is exactly the pre-existing single-token behaviour.
  const delegating = mode === "hybrid";
  let readToken: string;
  let writeToken: string;
  let attribution: { githubLogin: string; githubId?: number } | null = null;
  if (mode === "delegated") {
    readToken = writeToken = toolConfig.githubToken;
  } else if (delegating) {
    try {
      const resolved = await resolveDelegatedToken(toolConfig, marker?.repo ?? null, readOnly, turnStartedAt);
      readToken = resolved.readToken;
      writeToken = resolved.writeToken;
      attribution = resolved.attribution;
    } catch (err) {
      if (err instanceof AuthorizationError) {
        return { message: `You don't have write access to \`${marker?.repo}\`: ${err.message}` };
      }
      throw err;
    }
  } else {
    readToken = writeToken = await resolveUndelegatedToken(toolConfig, readOnly);
  }

  const childEnv: NodeJS.ProcessEnv = {
    ...process.env,
    HOME: toolConfig.homeDir,
    // The read credential is the default for anything that reads GH_TOKEN
    // directly. `gh` itself goes through the shim below, which overrides this
    // per invocation; this value is what a non-delegating run always used.
    GH_TOKEN: readToken,
    GITHUB_TOKEN: readToken,
    GIT_TERMINAL_PROMPT: "0",
    // The CLI's own spans join the turn's trace (docs/adr/0050 §3c).
    ...claudeCodeTelemetryEnv(session.telemetry),
  };
  // `aktis-verdict` (docs/adr/0052 §2): how a review records its decision in a
  // runner-owned file. On PATH for every run -- the gh shim below shares the
  // same bin directory -- but only a read-only run's prompt mentions it and
  // only a read-only run's outcome reports it.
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
  if (delegating) {
    const shim = await installGhShim({ homeDir: toolConfig.homeDir });
    if (shim) {
      childEnv.PATH = `${shim.binDir}:${childEnv.PATH ?? ""}`;
      childEnv[GH_READ_TOKEN_ENV] = readToken;
      childEnv[GH_WRITE_TOKEN_ENV] = writeToken;
    } else {
      // Not fatal, but it means every `gh` call -- including `pr create` --
      // runs on the read credential, so PR creation will fail rather than
      // quietly running with the App's wider access. Said out loud because
      // the symptom (a permissions error on push/PR) points nowhere near it.
      console.error(
        "[identity-delegation] could not install the gh credential shim; gh will run entirely on the read token, " +
          "so writes performed through gh (e.g. `gh pr create`) will fail",
      );
    }
  }
  // Model-credential selection.
  //
  // Remote Control is the exception and MUST come first: it refuses to
  // establish a session when the CLI is authenticated via
  // CLAUDE_CODE_OAUTH_TOKEN or ANTHROPIC_API_KEY ("these tokens can only make
  // model requests"), and an env credential takes precedence over the
  // on-disk ~/.claude/.credentials.json. So when remote control is enabled we
  // deliberately inject NEITHER -- forcing the CLI to use the full-login
  // credentials.json the init container seeded (its `user:inference` scope
  // covers model calls too). Confirmed empirically: with CLAUDE_CODE_OAUTH_TOKEN
  // present the bridge silently never registers (task still runs, but no URL);
  // with it absent the bridge registers and the claude.ai/code URL appears.
  //
  // Otherwise (one-shot `-p` path): the CLI prefers CLAUDE_CODE_OAUTH_TOKEN
  // over ANTHROPIC_API_KEY when both are set; drop the API key when an OAuth
  // token is present so there's no ambiguity about which credential is in
  // effect.
  if (toolConfig.remoteControlEnabled) {
    delete childEnv.CLAUDE_CODE_OAUTH_TOKEN;
    delete childEnv.ANTHROPIC_API_KEY;
  } else if (toolConfig.claudeCodeOAuthToken) {
    childEnv.CLAUDE_CODE_OAUTH_TOKEN = toolConfig.claudeCodeOAuthToken;
    delete childEnv.ANTHROPIC_API_KEY;
  } else {
    childEnv.ANTHROPIC_API_KEY = toolConfig.anthropicApiKey;
  }

  const identity =
    delegating && toolConfig.githubAppSlug
      ? {
          name: `${toolConfig.githubAppSlug}[bot]`,
          email: `${toolConfig.githubAppId}+${toolConfig.githubAppSlug}[bot]@users.noreply.github.com`,
        }
      : ((await resolveGitIdentity(childEnv, session.signal)) ?? {
          name: "claude-code-swe",
          email: "claude-code-swe@users.noreply.github.com",
        });
  await setupGitAuth({ homeDir: toolConfig.homeDir, token: readToken, pushToken: writeToken, apiHost, identity });

  if (marker?.repo) {
    const repoName = marker.repo.split("/")[1];
    const dest = `${toolConfig.workdir}/${repoName}`;
    const cloneResult = await runCommand("git", ["clone", `https://${apiHost}/${marker.repo}.git`, dest], {
      env: childEnv,
      signal: session.signal,
    });
    if (cloneResult.code === 0 && marker.branch) {
      await runCommand("git", ["-C", dest, "checkout", marker.branch], { env: childEnv, signal: session.signal });
    }
  }

  let priorHeadSha: string | null = null;
  const repoDirBeforeTurn = await findRepoDir(toolConfig.workdir);
  if (repoDirBeforeTurn) {
    const headRes = await runCommand("git", ["-C", repoDirBeforeTurn, "rev-parse", "HEAD"], {
      env: childEnv,
      signal: session.signal,
    });
    if (headRes.code === 0) priorHeadSha = headRes.stdout.trim();
  }

  await session.progress("Running Claude Code…", { stage: "agent" });
  const prompt = buildPrompt(instruction, marker, skill, awsProfiles.profiles, toolConfig.kubeInCluster, report);
  const runOpts = {
    cwd: toolConfig.workdir,
    env: childEnv,
    settings: buildClaudeSettings(readOnly),
    model: toolConfig.model || undefined,
    signal: session.signal,
    onProgress: (message: string, stage: string) => void session.progress(clip(message, 500), { stage }),
  };
  // Persist any credential refresh DURING the turn, not only after it. The
  // refresh rotates the stored refresh token, so a refresh this pod fails to
  // report kills the link outright -- see ./credentialsWriteback.ts. Started
  // before the turn so a pod killed mid-turn has already reported whatever the
  // CLI refreshed seconds into it.
  const writebackWatcher = createCredentialsWritebackWatcher({
    homeDir: toolConfig.homeDir,
    url: toolConfig.credentialsWritebackUrl,
    token: toolConfig.credentialsWritebackToken,
    seeded: toolConfig.loginCredentialsJson,
  });
  writebackWatcher.start();

  // Cleared right before the turn, so whatever is in the file afterwards was
  // written during THIS turn, never left over from an earlier one.
  await clearVerdict(verdict.verdictFile);
  await clearCoordination(verdict.coordinateFile);
  await clearPlan(verdict.planFile);

  const outcome = toolConfig.remoteControlEnabled
    ? await runClaudeTurnRemoteControlled(prompt, {
        ...runOpts,
        runId: session.runId,
        ...(toolConfig.remoteControlIdleTimeoutMs ? { idleTimeoutMs: toolConfig.remoteControlIdleTimeoutMs } : {}),
        ...(toolConfig.remoteControlIdleStatusGraceMs ? { idleStatusGraceMs: toolConfig.remoteControlIdleStatusGraceMs } : {}),
        ...(toolConfig.remoteControlWaitingTimeoutMs ? { waitingTimeoutMs: toolConfig.remoteControlWaitingTimeoutMs } : {}),
        ...(toolConfig.remoteControlMaxWaitMs ? { maxWaitMs: toolConfig.remoteControlMaxWaitMs } : {}),
      })
    : await runClaudeTurn(prompt, runOpts);

  // Runs on every outcome, including a failed one: the CLI may well have
  // refreshed its credential before whatever went wrong, and that refresh
  // invalidated the stored copy either way (see ./credentialsWriteback.ts).
  // Retried internally, so a gateway mid-rollout does not cost the link.
  const writeback = await writebackWatcher.stop();
  if (writeback !== "disabled" && writeback !== "unchanged") {
    console.error(`[claude-code-swe-agent] credential write-back: ${writeback}`);
  }

  if (outcome.failed) {
    const detail = outcome.failureDetail ?? "Claude Code reported an error";
    if (outcome.authError) {
      // A coded failure, not a plain Error: this is the one agent failure the
      // orchestrator can actually recover from (docs/adr/0027's re-auth path
      // -- invalidate the stale stored credential, then prompt the user to
      // re-link on the next trigger), and it can only do that if it can tell
      // this apart from an ordinary task failure. The code says WHICH stored
      // credential to drop: Remote Control authenticates from the
      // `claude-remote` login blob, every other mode from the `claude`
      // setup-token, and dropping the wrong one leaves the bad credential in
      // place to fail again.
      throw new AgentFailure(
        toolConfig.remoteControlEnabled ? "claude_remote_auth_expired" : "claude_auth_expired",
        `Claude Code's credentials look expired or invalid: ${clip(detail, 800)}`,
      );
    }
    throw new Error(`The coding agent reported an error: ${clip(detail, 800)}`);
  }

  const summary = clip(outcome.finalMessage ?? "Claude Code finished without a summary.", 4000);
  const repoDir = await findRepoDir(toolConfig.workdir);

  // FIX (deterministic deliverable): on a CHANGE turn the runner itself commits
  // any dirty tree and pushes the feature branch, so producing pushable work no
  // longer depends on the model remembering to run the right git commands. A
  // read-only turn publishes nothing and is skipped (its token is read-only anyway).
  if (!readOnly && repoDir) {
    const published = await ensureChangeDeliverable(repoDir, childEnv, session.signal);
    if (published.committed || published.pushed) {
      console.error(
        `[claude-code-swe-agent] runner-owned deliverable: committed=${published.committed} pushed=${published.pushed} branch=${published.branch ?? "?"}`,
      );
    }
  }

  const discovered = repoDir ? await discoverResult(repoDir, childEnv, session.signal) : null;

  if (!discovered?.repo || !discovered.branch) {
    // A CHANGE turn that produced no pushable repository/branch delivered
    // nothing; report a failure rather than a success with a note (the latter
    // hid turns that did nothing -- the model simply "forgot"). A read-only turn
    // legitimately produces no pushable branch, so there it stays a plain reply.
    if (!readOnly) {
      throw new Error(`The coding agent produced no pushable repository or branch. Details: ${clip(summary, 1200)}`);
    }
    // A review that didn't leave a clone behind may still have posted its
    // review and recorded a verdict, so the outcome travels with this reply.
    return {
      message: `The agent produced no pushable repository or pull request. Details: ${clip(summary, 1200)}`,
      outcome: await collectOutcome({
        discovered: null,
        madeNewCommits: false,
        report,
        verdictFile: verdict.verdictFile,
        coordinateFile: verdict.coordinateFile,
        planFile: verdict.planFile,
      }),
    };
  }

  let headSha: string | null = null;
  const headResAfter = await runCommand("git", ["-C", repoDir!, "rev-parse", "HEAD"], {
    env: childEnv,
    signal: session.signal,
  });
  if (headResAfter.code === 0) headSha = headResAfter.stdout.trim();
  // "Did this turn commit pushable work?" When we captured a prior HEAD (the
  // repo existed before the turn -- a continuation, including read-only
  // turns), diff against it: an unchanged HEAD means no new commits. When we
  // did NOT (priorHeadSha === null -- the repo was cloned DURING the turn, as
  // on a first, marker-less chat turn), a non-null HEAD is just the clone's
  // base commit and is NOT evidence of new work. Neither is HEAD being ahead
  // of origin/HEAD: a `gh pr checkout` of an existing PR branch puts HEAD
  // there without committing anything (imaustink/aktis#343). So only commits
  // dated inside this turn (countCommitsSince) count as new work.
  const madeNewCommits =
    priorHeadSha !== null
      ? headSha !== null && headSha !== priorHeadSha
      : (await countCommitsSince(repoDir!, turnStartedAt, childEnv, session.signal)) > 0;

  // FIX (deterministic deliverable): on a CHANGE turn that produced commits but
  // no open PR, the runner opens one itself rather than warning the user that
  // the model forgot. Done BEFORE the delegating revoke check below so that, if
  // the user turns out to lack access, there is a PR to close. A read-only turn
  // never reaches here with commits (its token is read-only).
  if (!readOnly && madeNewCommits && !discovered.pr) {
    const pr = await ensurePullRequest(discovered.repo, discovered.branch, childEnv, session.signal);
    if (pr) {
      discovered.pr = pr.number;
      discovered.prUrl = pr.url;
      discovered.prCreatedAt = pr.createdAt;
    }
  }

  if (delegating && attribution) {
    // A verified target repository needs no post-flight: the write token was
    // scoped to it before the run started, so there is nothing else the run
    // could have written to that would need granting or revoking.
    if (!marker?.repo && !toolConfig.targetRepository) {
      const outcome2 = await finalizeDelegatedWrite({
        // The App credential: this step reads repo metadata and may GRANT the
        // user access, neither of which the user's own token can do.
        token: writeToken,
        attribution,
        repo: discovered.repo,
        githubApiUrl: toolConfig.githubApiUrl,
        turnStartedAt,
      });
      if (outcome2.kind === "revoke") {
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
            { env: childEnv, signal: session.signal },
          );
        }
        return {
          message: `⚠️ This operation touched \`${discovered.repo}\`, which you don't have write access to (${outcome2.reason}). The resulting change has been closed rather than reported as complete.`,
        };
      }
    }

    await appendCoAuthorTrailer(
      repoDir!,
      childEnv,
      { login: attribution.githubLogin, id: attribution.githubId },
      priorHeadSha,
    );
  }

  // FIX (honest failure): a CHANGE turn that produced neither new commits nor a
  // pull request delivered nothing. Report it as a failure rather than a success
  // carrying a "no open pull request was found" warning (which read as done).
  // A read-only turn makes no commits by design and is exempt.
  if (!readOnly && !madeNewCommits && !discovered.pr) {
    throw new Error(
      `The coding agent finished without producing any commits or a pull request. Details: ${clip(summary, 1200)}`,
    );
  }

  // Link the PR to the issue that triggered this run (issue-triage
  // EventTrigger's `closesIssue` param), so merging it closes the issue.
  // Runner-owned rather than prompted: the model only sometimes wrote a
  // closing keyword. A failure here doesn't fail the turn -- the PR is
  // real work -- but it is reported rather than silently dropped.
  let closingNote = "";
  const closesIssue = parseClosesIssue(session.params);
  if (!readOnly && closesIssue && discovered.pr) {
    const linked = await ensureClosingReference({
      prRepo: discovered.repo,
      pr: discovered.pr,
      issue: closesIssue,
      env: childEnv,
      signal: session.signal,
    });
    if (typeof linked === "object") {
      console.error(`[claude-code-swe-agent] could not link PR to ${closesIssue.repo}#${closesIssue.number}: ${linked.error}`);
      closingNote = `\n⚠️ Couldn't add \`${closingLine(closesIssue, discovered.repo)}\` to the pull request, so merging it won't close the issue automatically.`;
    } else if (linked === "added") {
      console.error(`[claude-code-swe-agent] added closing reference to ${closesIssue.repo}#${closesIssue.number}`);
    }
  }

  // Phased work: every phase but the last (`draft=true`) must end as a draft
  // PR (phases.ts). Runner-owned, after the turn; it never undrafts. Writes a
  // PR, so it runs with the write credential and the gh shim off PATH (the
  // shim sends GraphQL to the read token).
  await draftAfterWrite({
    readOnly,
    params: session.params,
    repo: discovered.repo,
    pr: discovered.pr,
    env: { ...childEnv, PATH: process.env.PATH, GH_TOKEN: writeToken, GITHUB_TOKEN: writeToken },
    signal: session.signal,
  });

  const nextMarker: SweMarker = {
    repo: discovered.repo,
    branch: discovered.branch,
    pr: discovered.pr,
    session: marker?.session ?? randomUUID(),
  };

  // Footer only when this turn pushed new commits; never on a read-only turn
  // (e.g. "ai-review", which checks out the PR branch but cannot push).
  const prLine = formatPrFooter({
    readOnly,
    madeNewCommits,
    discovered,
    turnStartedAt,
    markerHadPr: Boolean(marker?.pr),
  });

  // The outcome's madeNewCommits (docs/adr/0052 §2) is what chained triggers
  // route on: factory-review re-reviews a fix run only when it is true. So it
  // means the new commits REACHED a remote, not just that HEAD moved -- a fix
  // whose push failed (e.g. no permission on a fork's branch) left the PR
  // unchanged and must hand off rather than re-review.
  const pushedNewCommits = !readOnly && madeNewCommits && (await isHeadOnRemote(repoDir!, childEnv, session.signal));

  // Runner-observed facts for chained triggers (docs/adr/0052 §2).
  const turnOutcome = await collectOutcome({
    discovered,
    madeNewCommits: pushedNewCommits,
    report,
    verdictFile: verdict.verdictFile,
    coordinateFile: verdict.coordinateFile,
    planFile: verdict.planFile,
  });
  // A `ready` review leaves the PR mergeable: its earlier change requests are
  // dismissed and its open threads resolved (reviewSettle.ts). The review was
  // posted with the write credential (`gh pr review` is a shim write rule), so
  // settle with that one, and with the shim off PATH: it sends GraphQL to the
  // read token.
  // A `ready` review of a stack's last phase also finishes the stack
  // (phases.ts): the earlier phases' draft PRs are marked ready and the issue
  // gets the merge order, with the same credential.
  if (readOnly) {
    const reviewEnv = { ...childEnv, PATH: process.env.PATH, GH_TOKEN: writeToken, GITHUB_TOKEN: writeToken };
    await settleAfterVerdict({
      outcome: turnOutcome,
      repo: discovered.repo,
      turnStartedAt,
      env: reviewEnv,
      signal: session.signal,
    });
    await finishStackAfterVerdict({
      outcome: turnOutcome,
      repo: discovered.repo,
      params: session.params,
      env: reviewEnv,
      signal: session.signal,
    });
  }

  return {
    message: `${clip(summary, 1500)}${prLine}${closingNote}`,
    result: encodeSweContinuation(nextMarker),
    outcome: turnOutcome,
  };
}

void runAgent(handler);
