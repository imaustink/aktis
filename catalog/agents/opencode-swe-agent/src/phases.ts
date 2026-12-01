import { runCommand, type CommandResult } from "./git.js";
import { MAX_PLAN_PHASES, prNumber, type SweOutcome } from "./outcome.js";

/**
 * Phased work: an issue the planner (`aktis-plan`, outcome.ts) split into K
 * phases is implemented as a stack of K pull requests, one after another.
 * The factory triggers pass the routing facts as run params
 * (AgentRun.spec.params); this module is the runner's deterministic half:
 *
 * - **Draft enforcement** (write runs). `draft=true` marks every phase but the
 *   last: the PR the turn ends with must be a draft, so nobody merges an
 *   unfinished stack and it doesn't read as ready work. The runner converts
 *   it after the turn rather than asking the model to open it as one. It
 *   never undrafts anything.
 * - **Stack finish** (after a `ready` review of the last phase). With
 *   `stack` (the earlier phases' PR numbers, bottom first), `phase` and
 *   `phases` naming the last phase, the whole stack is marked ready for
 *   review and one comment on the issue (`issue` in `repository`) states the
 *   merge order.
 *
 * Done by the runner, not the prompt (core behavior is deterministic). Every
 * step is best-effort: it logs and never throws, so housekeeping can't fail a
 * turn whose real work already happened.
 *
 * Kept identical between claude-code-swe-agent and opencode-swe-agent.
 */

/** Runs `gh` with the given arguments. */
export type Gh = (args: string[]) => Promise<CommandResult>;

/** Hidden marker on the stack-finish comment, so a re-run doesn't post it twice. */
export const STACK_FINISH_MARKER = "<!-- aktis-stack-finish -->";

const CONVERT_TO_DRAFT_MUTATION = `mutation($id: ID!) {
  convertPullRequestToDraft(input: { pullRequestId: $id }) { pullRequest { id } }
}`;

const MARK_READY_MUTATION = `mutation($id: ID!) {
  markPullRequestReadyForReview(input: { pullRequestId: $id }) { pullRequest { id } }
}`;

const POSITIVE_INT = /^[1-9][0-9]*$/;
const REPO = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;

/** A positive integer param, or null when absent or anything else. */
function intParam(raw: string | undefined): number | null {
  if (raw === undefined || !POSITIVE_INT.test(raw.trim())) return null;
  return prNumber(raw);
}

/** True only when the run's `draft` param is exactly "true". */
export function wantsDraft(params: Readonly<Record<string, string>>): boolean {
  return params.draft === "true";
}

/**
 * The `stack` param: comma-separated PR numbers of the earlier phases,
 * bottom first. Null -- the param is ignored entirely -- when it is absent,
 * empty, longer than a plan can be, or has any entry that isn't a positive
 * integer (surrounding spaces are allowed).
 */
export function parseStack(raw: string | undefined): number[] | null {
  if (raw === undefined || raw.trim() === "") return null;
  const entries = raw.split(",").map((e) => e.trim());
  if (entries.length > MAX_PLAN_PHASES) return null;
  const numbers: number[] = [];
  for (const e of entries) {
    const n = POSITIVE_INT.test(e) ? prNumber(e) : null;
    if (n === null) return null;
    numbers.push(n);
  }
  return numbers;
}

export interface StackFinish {
  /** The earlier phases' PRs, bottom first. */
  stack: number[];
  phase: number;
  phases: number;
  /** The issue to comment on, or null when `issue` is absent or invalid. */
  issue: number | null;
  /** `repository` when it is a valid owner/name, else null (the PR's repo is used). */
  issueRepo: string | null;
}

/**
 * What to finish, from the run's params: null unless `stack` is valid and
 * non-empty and `phase` equals `phases` (both positive integers), i.e. this
 * run reviewed the last phase of a stack.
 */
export function parseStackFinish(params: Readonly<Record<string, string>>): StackFinish | null {
  const stack = parseStack(params.stack);
  const phase = intParam(params.phase);
  const phases = intParam(params.phases);
  if (!stack || phase === null || phases === null || phase !== phases) return null;
  const repo = (params.repository ?? "").trim();
  return { stack, phase, phases, issue: intParam(params.issue), issueRepo: REPO.test(repo) ? repo : null };
}

interface PrState {
  id: string;
  isDraft: boolean;
  state: string;
}

async function viewPr(gh: Gh, repo: string, pr: number): Promise<PrState> {
  const res = await gh(["pr", "view", String(pr), "--repo", repo, "--json", "id,isDraft,state"]);
  if (res.code !== 0) throw new Error(`gh pr view failed: ${res.stderr.trim().slice(0, 300)}`);
  const parsed = JSON.parse(res.stdout) as Partial<PrState>;
  if (typeof parsed.id !== "string" || typeof parsed.isDraft !== "boolean" || typeof parsed.state !== "string") {
    throw new Error("gh pr view returned an unexpected shape");
  }
  return { id: parsed.id, isDraft: parsed.isDraft, state: parsed.state };
}

async function mutate(gh: Gh, query: string, id: string): Promise<void> {
  const res = await gh(["api", "graphql", "-f", `query=${query}`, "-f", `id=${id}`]);
  if (res.code !== 0) throw new Error(res.stderr.trim().slice(0, 300) || `exit ${res.code}`);
}

export type DraftResult = "converted" | "already-draft" | "not-open";

/** Makes an open PR a draft. Throws on failure. */
export async function ensureDraft(opts: { repo: string; pr: number; gh: Gh }): Promise<DraftResult> {
  const view = await viewPr(opts.gh, opts.repo, opts.pr);
  if (view.state !== "OPEN") return "not-open";
  if (view.isDraft) return "already-draft";
  await mutate(opts.gh, CONVERT_TO_DRAFT_MUTATION, view.id);
  return "converted";
}

export type ReadyResult = "marked" | "not-draft" | "not-open";

/** Marks an open draft PR ready for review. Throws on failure. */
export async function markReady(opts: { repo: string; pr: number; gh: Gh }): Promise<ReadyResult> {
  const view = await viewPr(opts.gh, opts.repo, opts.pr);
  if (view.state !== "OPEN") return "not-open";
  if (!view.isDraft) return "not-draft";
  await mutate(opts.gh, MARK_READY_MUTATION, view.id);
  return "marked";
}

/** The stack-finish comment: merge order bottom first, ending with the PR that closes the issue. */
export function stackFinishComment(opts: { prRepo: string; issueRepo: string; order: number[] }): string {
  const sameRepo = opts.prRepo.toLowerCase() === opts.issueRepo.toLowerCase();
  const ref = (n: number) => `${sameRepo ? "" : opts.prRepo}#${n}`;
  const last = opts.order[opts.order.length - 1]!;
  return [
    STACK_FINISH_MARKER,
    `All ${opts.order.length} phases of this issue have been reviewed and are ready for review by a human. ` +
      `Merge the pull requests in this order, bottom of the stack first:`,
    ``,
    ...opts.order.map((n, i) => `${i + 1}. ${ref(n)}`),
    ``,
    `Each pull request is built on the one before it, so merge each one only after the one before it has merged. ` +
      `Before merging each one, check that its base is now the default branch: GitHub retargets it automatically only when the previous pull request's branch is deleted on merge; otherwise change the base yourself, or the merge lands on the old phase branch instead of the default branch. ` +
      `The last one, ${ref(last)}, closes this issue once it merges into the default branch.`,
    ``,
    `If the first one, ${ref(opts.order[0]!)}, is based on another issue's pull request (the factory stacks work on an open pull request it depends on), merge that pull request first, and only then retarget ${ref(opts.order[0]!)}: retargeting it earlier brings that pull request's unmerged commits along with it.`,
  ].join("\n");
}

/** True when the issue already carries a stack-finish comment. Throws when the comments can't be read. */
async function hasFinishComment(gh: Gh, repo: string, issue: number): Promise<boolean> {
  const res = await gh(["api", "--paginate", `repos/${repo}/issues/${issue}/comments`, "--jq", ".[].body"]);
  if (res.code !== 0) throw new Error(`reading comments failed: ${res.stderr.trim().slice(0, 300)}`);
  return res.stdout.includes(STACK_FINISH_MARKER);
}

export interface FinishResult {
  /** The PRs in merge order (the stack, then the current PR). */
  order: number[];
  marked: number[];
  skipped: number[];
  comment: "posted" | "exists" | "no-issue";
  failures: string[];
}

/**
 * Marks every PR of the finished stack ready for review (skipping ones that
 * are already not drafts, or closed) and posts the merge-order comment once.
 * Each step is attempted on its own and a failure is collected, never thrown.
 */
export async function finishStack(opts: { prRepo: string; pr: number; finish: StackFinish; gh: Gh }): Promise<FinishResult> {
  const order = [...opts.finish.stack.filter((n) => n !== opts.pr), opts.pr];
  const result: FinishResult = { order, marked: [], skipped: [], comment: "no-issue", failures: [] };
  for (const n of order) {
    try {
      if ((await markReady({ repo: opts.prRepo, pr: n, gh: opts.gh })) === "marked") result.marked.push(n);
      else result.skipped.push(n);
    } catch (err) {
      result.failures.push(`mark ready #${n}: ${(err as Error).message}`);
    }
  }
  if (opts.finish.issue === null) return result;
  const issueRepo = opts.finish.issueRepo ?? opts.prRepo;
  try {
    if (await hasFinishComment(opts.gh, issueRepo, opts.finish.issue)) {
      result.comment = "exists";
      return result;
    }
  } catch (err) {
    // Can't tell; post anyway: a missing merge order is worse than a repeat.
    result.failures.push(`${issueRepo}#${opts.finish.issue}: ${(err as Error).message}`);
  }
  const body = stackFinishComment({ prRepo: opts.prRepo, issueRepo, order });
  const res = await opts.gh(["api", `repos/${issueRepo}/issues/${opts.finish.issue}/comments`, "-f", `body=${body}`]);
  if (res.code === 0) result.comment = "posted";
  else result.failures.push(`comment on ${issueRepo}#${opts.finish.issue}: ${res.stderr.trim().slice(0, 300)}`);
  return result;
}

/**
 * The runner's hook after a write turn: when the run params say `draft=true`
 * and the turn ended with a PR, make sure it is a draft. Best-effort, never
 * throws. `env` must carry a credential that can write pull requests and
 * must not route GraphQL to a read-only token (claude-code: the write token,
 * gh shim off PATH).
 */
export async function draftAfterWrite(opts: {
  readOnly: boolean;
  params: Readonly<Record<string, string>>;
  repo: string | null | undefined;
  pr: string | null | undefined;
  env: NodeJS.ProcessEnv;
  signal?: AbortSignal;
  log?: (line: string) => void;
}): Promise<void> {
  const log = opts.log ?? ((line: string) => console.error(line));
  if (opts.readOnly || !wantsDraft(opts.params) || !opts.repo) return;
  const pr = prNumber(opts.pr);
  if (pr === null) return;
  const target = `${opts.repo}#${pr}`;
  try {
    const result = await ensureDraft({
      repo: opts.repo,
      pr,
      gh: (args) => runCommand("gh", args, { env: opts.env, signal: opts.signal }),
    });
    log(`[phase-draft] ${target}: ${result}`);
  } catch (err) {
    log(`[phase-draft] ${target}: could not make it a draft: ${(err as Error).message}`);
  }
}

/**
 * The runner's hook after a review turn, next to settleAfterVerdict: when the
 * recorded verdict is `ready`, the outcome names the PR, and the params name
 * the last phase of a stack ({@link parseStackFinish}), finish the stack.
 * Best-effort, never throws. `env` as for settleAfterVerdict: the credential
 * that posted the review (pull_requests + issues write), gh shim off PATH.
 */
export async function finishStackAfterVerdict(opts: {
  outcome: SweOutcome;
  repo: string | null | undefined;
  params: Readonly<Record<string, string>>;
  env: NodeJS.ProcessEnv;
  signal?: AbortSignal;
  log?: (line: string) => void;
}): Promise<void> {
  const log = opts.log ?? ((line: string) => console.error(line));
  if (opts.outcome.verdict !== "ready" || !opts.outcome.pullRequest || !opts.repo) return;
  const finish = parseStackFinish(opts.params);
  if (!finish) return;
  const target = `${opts.repo}#${opts.outcome.pullRequest.number}`;
  try {
    const result = await finishStack({
      prRepo: opts.repo,
      pr: opts.outcome.pullRequest.number,
      finish,
      gh: (args) => runCommand("gh", args, { env: opts.env, signal: opts.signal }),
    });
    log(
      `[stack-finish] ${target}: phase ${finish.phase}/${finish.phases} order=${result.order.join(",")} ` +
        `marked=${result.marked.join(",") || "-"} skipped=${result.skipped.join(",") || "-"} ` +
        `comment=${result.comment} failures=${result.failures.length}`,
    );
    for (const f of result.failures) log(`[stack-finish] ${target}: ${f}`);
  } catch (err) {
    log(`[stack-finish] ${target}: skipped: ${(err as Error).message}`);
  }
}
