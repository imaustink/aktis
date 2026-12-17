import { randomUUID } from "node:crypto";
import { AgentFailure, type AgentReply, type AgentSession } from "@aktis/agent-runtime";
import type { CodingAgent } from "./codingAgent.js";
import { parseAwsProfiles, writeAwsConfig } from "./awsConfig.js";
import { trustEgressCAForChromium } from "./browserTrust.js";
import { closingLine, ensureClosingReference, parseClosesIssue } from "./closingRef.js";
import { extractContinuationToken } from "./continuation.js";
import { GH_READ_TOKEN_ENV, GH_WRITE_TOKEN_ENV, installGhShim } from "./ghShim.js";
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
import { isReadOnly } from "./guardrails.js";
import {
  AuthorizationError,
  finalizeDelegatedWrite,
  identityModeOf,
  IdentityModeError,
  RepositoryScopeError,
  resolveDelegatedToken,
  resolveUndelegatedToken,
} from "./identityDelegation.js";
import { decodeSweContinuation, encodeSweContinuation, type SweMarker } from "./marker.js";
import {
  clearCoordination,
  clearPlan,
  clearVerdict,
  collectOutcome,
  COORDINATE_FILE_ENV,
  installVerdictCommand,
  PLAN_FILE_ENV,
  reportedOutcome,
  VERDICT_FILE_ENV,
} from "./outcome.js";
import { draftAfterWrite, finishStackAfterVerdict } from "./phases.js";
import { buildSweTurnPrompt } from "./prompt.js";
import { settleAfterVerdict } from "./reviewSettle.js";
import { clip } from "./security/redact.js";
import { loadSweSettings, type SweSettings } from "./settings.js";

export interface SweWorkflowOptions {
  /** Inject settings (tests); default reads env plus `session.runtimeOptions`. */
  settings?: SweSettings;
}

/**
 * The SWE workflow (`runtimeOptions.workflow: swe`): one coding task on a
 * GitHub repository, end to end, with everything that must not depend on
 * the model done by this code (copilot-instructions: deterministic core):
 *
 * - credentials for the identity mode the engine chose (docs/adr/0049),
 *   with a read/write split and the gh shim on a hybrid run (ADR 0041) and a
 *   read-only token on a read-only run (ADR 0048);
 * - re-cloning the continued repo/branch (docs/adr/0017, marker.ts);
 * - after the turn: commit and push leftover work, open the PR if the model
 *   didn't, revoke a delegated write the caller had no access for, link the
 *   triggering issue, draft or finish phased PRs, settle a ready review, and
 *   report the outcome (docs/adr/0052, 0055) and the continuation token.
 *
 * The CLI runs exactly one turn, through `agent`. Its persona and working
 * rules are the template's system prompt, which the runtime gave the CLI.
 */
export async function runSweWorkflow(
  session: AgentSession,
  agent: CodingAgent,
  opts: SweWorkflowOptions = {},
): Promise<AgentReply> {
  const settings = opts.settings ?? loadSweSettings(session.runtimeOptions);
  const log = (message: string): void => console.error(`[${agent.id}] ${message}`);

  await ensureDir(settings.homeDir);
  await ensureDir(settings.workdir);
  await trustEgressCAForChromium({ homeDir: settings.homeDir, log });
  const awsProfiles = parseAwsProfiles(settings.awsProfiles);
  if (awsProfiles.rejected.length > 0) {
    log(`ignoring invalid AWS profile names: ${JSON.stringify(awsProfiles.rejected)}`);
  }
  await writeAwsConfig({ homeDir: settings.homeDir, profiles: awsProfiles.profiles, region: settings.awsRegion });

  // Read-only comes from the structured AgentRun.spec.readOnly field
  // (session.readOnly, ADR 0048), NEVER from the goal text. It drives the
  // CLI deny list (the agent's permission config), a read-only GitHub token,
  // and skipping the runner-owned push/PR creation.
  const readOnly = isReadOnly(session);
  await agent.prepare?.({ homeDir: settings.homeDir, workdir: settings.workdir, readOnly });

  await session.progress("Authenticating…", { stage: "authenticate" });

  const { token: continuationToken, text: goalText } = extractContinuationToken(session.goal);
  const marker = decodeSweContinuation(continuationToken);
  const split = agent.splitSkillInvocation?.(goalText) ?? { prefix: "", instruction: goalText };
  if (!split.instruction.trim() && !split.prefix) {
    throw new Error("Goal must not be empty after removing any continuation marker");
  }

  // Which structured outcome this run reports (docs/adr/0055): from
  // AgentRun.spec.readOnly / spec.outcome alone, never from the goal text.
  const report = reportedOutcome({ readOnly, ...(session.outcome ? { outcome: session.outcome } : {}) });
  if (readOnly) log("read-only run: enforcing (deny push/PR create/merge, read-only token)");

  const turnStartedAt = Date.now();
  const apiUrlHost = new URL(settings.githubApiUrl).host;
  const apiHost = apiUrlHost === "api.github.com" ? "github.com" : apiUrlHost;

  // The engine decided the identity this run acts as (docs/adr/0049). Fail
  // before any work when it can't be honoured, rather than quietly running
  // with a different credential than the one the operator chose.
  let mode: ReturnType<typeof identityModeOf>;
  try {
    mode = identityModeOf(settings, session.identityMode);
  } catch (err) {
    if (err instanceof IdentityModeError) return { message: `I couldn't start: ${err.message}` };
    throw err;
  }
  if (mode === "delegated" && readOnly) {
    // The engine narrows a read-only caller-mode run to agent mode; a run
    // that still arrives as delegated would hold a user token that can
    // write. Fail closed rather than rest read-only on the deny list alone.
    return { message: "I couldn't start: a read-only run can't act fully as the caller (identityMode delegated)." };
  }
  log(`identity mode=${mode}${readOnly ? " (read-only)" : ""}`);
  // hybrid: two credentials (docs/adr/0041) -- reads run as the human who
  // asked, writes as the App. delegated: the human's token for both, so
  // commits and the PR are theirs. agent: the agent's own credential for both.
  const delegating = mode === "hybrid";
  let readToken: string;
  let writeToken: string;
  let attribution: { githubLogin: string; githubId?: number } | null = null;
  if (mode === "delegated") {
    readToken = writeToken = settings.githubToken;
  } else if (delegating) {
    try {
      const resolved = await resolveDelegatedToken(settings, marker?.repo ?? null, readOnly, turnStartedAt);
      readToken = resolved.readToken;
      writeToken = resolved.writeToken;
      attribution = resolved.attribution;
    } catch (err) {
      if (err instanceof RepositoryScopeError) {
        return { message: `I couldn't continue in \`${err.repo}\`: ${err.message}. Start a new task for \`${err.repo}\` instead of continuing this one.` };
      }
      if (err instanceof AuthorizationError) {
        return { message: `You don't have write access to \`${marker?.repo}\`: ${err.message}` };
      }
      throw err;
    }
  } else {
    readToken = writeToken = await resolveUndelegatedToken(settings, readOnly);
  }

  const childEnv: NodeJS.ProcessEnv = {
    ...process.env,
    HOME: settings.homeDir,
    // The read credential is the default for anything that reads GH_TOKEN
    // directly. `gh` itself goes through the shim below on a hybrid run,
    // which picks the credential per invocation.
    GH_TOKEN: readToken,
    GITHUB_TOKEN: readToken,
    GIT_TERMINAL_PROMPT: "0",
  };
  // `aktis-verdict`, `aktis-coordinate`, `aktis-plan` (docs/adr/0052 §2,
  // 0055, phased work): how a run records a decision in a runner-owned file.
  // On PATH for every run, but only prompted for and reported when the run's
  // structured outcome asks for it (outcome.ts reportedOutcome).
  const verdict = await installVerdictCommand({ homeDir: settings.homeDir });
  childEnv.PATH = `${verdict.binDir}:${childEnv.PATH ?? ""}`;
  childEnv[VERDICT_FILE_ENV] = verdict.verdictFile;
  childEnv[COORDINATE_FILE_ENV] = verdict.coordinateFile;
  childEnv[PLAN_FILE_ENV] = verdict.planFile;
  if (delegating) {
    const shim = await installGhShim({ homeDir: settings.homeDir });
    if (shim) {
      childEnv.PATH = `${shim.binDir}:${childEnv.PATH ?? ""}`;
      childEnv[GH_READ_TOKEN_ENV] = readToken;
      childEnv[GH_WRITE_TOKEN_ENV] = writeToken;
    } else {
      // Not fatal, but every `gh` call -- including `pr create` -- then runs
      // on the read credential, so PR creation fails rather than quietly
      // running with the App's wider access.
      console.error(
        "[identity-delegation] could not install the gh credential shim; gh will run entirely on the read token, " +
          "so writes performed through gh (e.g. `gh pr create`) will fail",
      );
    }
  }
  // Housekeeping that writes PRs runs with the write credential and the gh
  // shim off PATH (the shim sends GraphQL to the read token).
  const writeEnv: NodeJS.ProcessEnv = { ...childEnv, PATH: process.env.PATH, GH_TOKEN: writeToken, GITHUB_TOKEN: writeToken };

  const identity =
    delegating && settings.githubAppSlug
      ? {
          name: `${settings.githubAppSlug}[bot]`,
          email: `${settings.githubAppId}+${settings.githubAppSlug}[bot]@users.noreply.github.com`,
        }
      : ((await resolveGitIdentity(childEnv, session.signal)) ?? {
          name: `${agent.id}-swe`,
          email: `${agent.id}-swe@users.noreply.github.com`,
        });
  await setupGitAuth({ homeDir: settings.homeDir, token: readToken, pushToken: writeToken, apiHost, identity });

  if (marker?.repo) {
    const repoName = marker.repo.split("/")[1];
    const dest = `${settings.workdir}/${repoName}`;
    const cloneResult = await runCommand("git", ["clone", `https://${apiHost}/${marker.repo}.git`, dest], {
      env: childEnv,
      signal: session.signal,
    });
    if (cloneResult.code === 0 && marker.branch) {
      await runCommand("git", ["-C", dest, "checkout", marker.branch], { env: childEnv, signal: session.signal });
    }
  }

  let priorHeadSha: string | null = null;
  const repoDirBeforeTurn = await findRepoDir(settings.workdir);
  if (repoDirBeforeTurn) {
    const headRes = await runCommand("git", ["-C", repoDirBeforeTurn, "rev-parse", "HEAD"], {
      env: childEnv,
      signal: session.signal,
    });
    if (headRes.code === 0) priorHeadSha = headRes.stdout.trim();
  }

  const prompt =
    split.prefix +
    buildSweTurnPrompt({
      instruction: split.instruction,
      marker,
      report,
      awsProfiles: awsProfiles.profiles,
      kubeInCluster: settings.kubeInCluster,
      readOnly,
    });

  // Cleared right before the turn, so whatever is in the files afterwards was
  // written during THIS turn.
  await clearVerdict(verdict.verdictFile);
  await clearCoordination(verdict.coordinateFile);
  await clearPlan(verdict.planFile);

  await session.progress(`Running ${agent.name}…`, { stage: "agent" });
  let result;
  try {
    result = await agent.runTurn(prompt, {
      cwd: settings.workdir,
      env: childEnv,
      readOnly,
      signal: session.signal,
      onProgress: (message, stage) => void session.progress(clip(message, 500), { stage }),
    });
  } finally {
    await agent.close?.();
  }

  if (result.failed) {
    const detail = result.failureDetail ?? `${agent.name} reported an error`;
    if (result.failureCode) throw new AgentFailure(result.failureCode, clip(detail, 800));
    throw new Error(`The coding agent reported an error: ${clip(detail, 800)}`);
  }

  const summary = clip(result.finalMessage ?? `${agent.name} finished without a summary.`, 4000);
  const repoDir = await findRepoDir(settings.workdir);

  // Deterministic deliverable: on a CHANGE turn the runner itself commits any
  // dirty tree and pushes the feature branch, so pushable work doesn't depend
  // on the model remembering the right git commands. A read-only turn
  // publishes nothing (its token is read-only anyway).
  if (!readOnly && repoDir) {
    const published = await ensureChangeDeliverable(repoDir, childEnv, session.signal);
    if (published.committed || published.pushed) {
      log(`runner-owned deliverable: committed=${published.committed} pushed=${published.pushed} branch=${published.branch ?? "?"}`);
    }
  }

  const discovered = repoDir ? await discoverResult(repoDir, childEnv, session.signal) : null;

  if (!discovered?.repo || !discovered.branch) {
    // A CHANGE turn that produced no pushable repository/branch delivered
    // nothing: a failure, not a success with a note. A read-only turn
    // legitimately produces none (a coordination run may never clone), and
    // may still have recorded a verdict, so its outcome travels with the reply.
    if (!readOnly) {
      throw new Error(`The coding agent produced no pushable repository or branch. Details: ${clip(summary, 1200)}`);
    }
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
  // With a prior HEAD (the repo existed before the turn), any movement is new
  // work. Without one (cloned during the turn), HEAD is the clone's base and
  // a `gh pr checkout` puts HEAD on an existing branch without committing, so
  // only commits dated inside this turn count (imaustink/aktis#343).
  const madeNewCommits =
    priorHeadSha !== null
      ? headSha !== null && headSha !== priorHeadSha
      : (await countCommitsSince(repoDir!, turnStartedAt, childEnv, session.signal)) > 0;

  // Deterministic deliverable: a CHANGE turn with commits but no open PR gets
  // one from the runner. Before the revoke check below, so a caller without
  // access leaves a PR to close.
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
    // scoped to it before the run started.
    if (!marker?.repo && !settings.targetRepository) {
      const finalized = await finalizeDelegatedWrite({
        // The App credential: this step reads repo metadata and may GRANT the
        // user access, neither of which the user's own token can do.
        token: writeToken,
        attribution,
        repo: discovered.repo,
        githubApiUrl: settings.githubApiUrl,
        turnStartedAt,
      });
      if (finalized.kind === "revoke") {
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
          message: `⚠️ This operation touched \`${discovered.repo}\`, which you don't have write access to (${finalized.reason}). The resulting change has been closed rather than reported as complete.`,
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

  // Honest failure: a CHANGE turn with neither new commits nor a pull request
  // delivered nothing. A read-only turn makes no commits by design.
  if (!readOnly && !madeNewCommits && !discovered.pr) {
    throw new Error(
      `The coding agent finished without producing any commits or a pull request. Details: ${clip(summary, 1200)}`,
    );
  }

  // Link the PR to the issue that triggered this run (the `closesIssue`
  // param), so merging it closes the issue. Runner-owned; a failure is
  // reported, not fatal.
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
      log(`could not link PR to ${closesIssue.repo}#${closesIssue.number}: ${linked.error}`);
      closingNote = `\n⚠️ Couldn't add \`${closingLine(closesIssue, discovered.repo)}\` to the pull request, so merging it won't close the issue automatically.`;
    } else if (linked === "added") {
      log(`added closing reference to ${closesIssue.repo}#${closesIssue.number}`);
    }
  }

  // Phased work: every phase but the last (`draft=true`) ends as a draft PR.
  await draftAfterWrite({
    readOnly,
    params: session.params,
    repo: discovered.repo,
    pr: discovered.pr,
    env: writeEnv,
    signal: session.signal,
  });

  const nextMarker: SweMarker = {
    repo: discovered.repo,
    branch: discovered.branch,
    pr: discovered.pr,
    session: marker?.session ?? randomUUID(),
  };

  // Footer only when this turn pushed new commits; never on a read-only turn.
  const prLine = formatPrFooter({
    readOnly,
    madeNewCommits,
    discovered,
    turnStartedAt,
    markerHadPr: Boolean(marker?.pr),
  });

  // The outcome's madeNewCommits (docs/adr/0052 §2) means the new commits
  // REACHED a remote: a fix whose push failed left the PR unchanged and must
  // hand off rather than be re-reviewed.
  const pushedNewCommits = !readOnly && madeNewCommits && (await isHeadOnRemote(repoDir!, childEnv, session.signal));

  const turnOutcome = await collectOutcome({
    discovered,
    madeNewCommits: pushedNewCommits,
    report,
    verdictFile: verdict.verdictFile,
    coordinateFile: verdict.coordinateFile,
    planFile: verdict.planFile,
  });
  // A `ready` review leaves the PR mergeable (reviewSettle.ts), and a `ready`
  // review of a stack's last phase finishes the stack (phases.ts), both with
  // the write credential.
  if (readOnly) {
    await settleAfterVerdict({
      outcome: turnOutcome,
      repo: discovered.repo,
      turnStartedAt,
      env: writeEnv,
      signal: session.signal,
    });
    await finishStackAfterVerdict({
      outcome: turnOutcome,
      repo: discovered.repo,
      params: session.params,
      env: writeEnv,
      signal: session.signal,
    });
  }

  return {
    message: `${clip(summary, 1500)}${prLine}${closingNote}`,
    result: encodeSweContinuation(nextMarker),
    outcome: turnOutcome,
  };
}
