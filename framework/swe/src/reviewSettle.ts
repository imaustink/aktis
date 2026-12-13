import { runCommand, type CommandResult } from "./git.js";
import type { SweOutcome } from "./outcome.js";

/**
 * Settles a pull request after a review recorded `aktis-verdict ready`
 * (docs/adr/0052 §2), so a PR handed to a human as ready doesn't still look
 * unmergeable because of the review loop's own leftovers:
 *
 * - The reviewer's earlier `CHANGES_REQUESTED` reviews are dismissed. GitHub
 *   keeps a reviewer's change request until that reviewer approves or the
 *   review is dismissed, and a later "ready" review is usually a plain
 *   comment, so without this the PR stays "Changes requested".
 * - The review threads that reviewer started and that are still open are
 *   resolved: comments a fix run addressed but didn't resolve, and the
 *   non-blocking comments a ready review may carry. The review's summary
 *   names those, and resolved threads stay readable on the PR.
 *
 * Done by the runner, not the prompt: whether the PR is left mergeable must
 * not depend on the model remembering to clean up (core behavior is
 * deterministic). The verdict file is the authority. A verdict of anything
 * other than `ready` touches nothing.
 *
 * "The reviewer" is whoever posted this turn's review, read from GitHub, so
 * the App bot and a delegated human reviewer are both handled without
 * configuration. Threads or reviews by anyone else are never touched, and if
 * the reviews posted during the turn have more than one author the PR is
 * left as it is.
 */

/** Runs `gh` with the given arguments. */
export type Gh = (args: string[]) => Promise<CommandResult>;

export interface ReviewSnapshot {
  reviews: { id: string; state: string; submittedAt: string | null; author: string | null }[];
  threads: { id: string; isResolved: boolean; author: string | null }[];
}

export interface SettlePlan {
  reviewer: string;
  /** Node ids of the reviewer's CHANGES_REQUESTED reviews. */
  dismiss: string[];
  /** Node ids of the reviewer's unresolved review threads. */
  resolve: string[];
}

export interface SettleResult extends SettlePlan {
  failures: string[];
}

/** How far before the turn's start a review still counts as this turn's (pod vs GitHub clock). */
export const SETTLE_CLOCK_SKEW_MS = 2 * 60_000;

/** First 100 reviews and threads: far more than one PR's review loop produces. */
const SNAPSHOT_QUERY = `query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      reviews(last: 100) { nodes { id state submittedAt author { login } } }
      reviewThreads(first: 100) { nodes { id isResolved comments(first: 1) { nodes { author { login } } } } }
    }
  }
}`;

const DISMISS_MUTATION = `mutation($id: ID!, $message: String!) {
  dismissPullRequestReview(input: { pullRequestReviewId: $id, message: $message }) { pullRequestReview { id } }
}`;

const RESOLVE_MUTATION = `mutation($id: ID!) {
  resolveReviewThread(input: { threadId: $id }) { thread { id } }
}`;

export const DISMISS_MESSAGE =
  "Superseded: the latest automated review of this pull request found no blocking issues.";

/** Decides what to settle. Null when this turn's reviewer can't be identified unambiguously. */
export function planSettle(snapshot: ReviewSnapshot, turnStartedAt: number): SettlePlan | null {
  const since = turnStartedAt - SETTLE_CLOCK_SKEW_MS;
  const authors = new Set(
    snapshot.reviews
      .filter((r) => r.author && r.submittedAt && Date.parse(r.submittedAt) >= since)
      .map((r) => r.author as string),
  );
  if (authors.size !== 1) return null;
  const [reviewer] = [...authors] as [string];
  return {
    reviewer,
    dismiss: snapshot.reviews.filter((r) => r.author === reviewer && r.state === "CHANGES_REQUESTED").map((r) => r.id),
    resolve: snapshot.threads.filter((t) => !t.isResolved && t.author === reviewer).map((t) => t.id),
  };
}

/** Parses the snapshot query's response; throws on anything unexpected. */
export function parseSnapshot(stdout: string): ReviewSnapshot {
  type Login = { login?: string } | null;
  const data = JSON.parse(stdout) as {
    data?: {
      repository?: {
        pullRequest?: {
          reviews?: { nodes?: { id: string; state: string; submittedAt: string | null; author: Login }[] };
          reviewThreads?: { nodes?: { id: string; isResolved: boolean; comments?: { nodes?: { author: Login }[] } }[] };
        } | null;
      } | null;
    };
  };
  const pr = data.data?.repository?.pullRequest;
  if (!pr) throw new Error("no pull request in the response");
  return {
    reviews: (pr.reviews?.nodes ?? []).map((r) => ({
      id: r.id,
      state: r.state,
      submittedAt: r.submittedAt,
      author: r.author?.login ?? null,
    })),
    threads: (pr.reviewThreads?.nodes ?? []).map((t) => ({
      id: t.id,
      isResolved: t.isResolved,
      author: t.comments?.nodes?.[0]?.author?.login ?? null,
    })),
  };
}

/**
 * Reads the PR's reviews and threads, then dismisses and resolves per
 * {@link planSettle}. Each mutation is attempted on its own, and a failure is
 * collected rather than thrown. Throws only if the snapshot can't be read.
 */
export async function settleReadyReview(opts: {
  repo: string;
  pr: number;
  turnStartedAt: number;
  gh: Gh;
}): Promise<SettleResult | null> {
  const [owner, name] = opts.repo.split("/");
  if (!owner || !name) throw new Error(`not an owner/name repository: ${opts.repo}`);
  const read = await opts.gh([
    "api", "graphql",
    "-f", `query=${SNAPSHOT_QUERY}`,
    "-f", `owner=${owner}`,
    "-f", `name=${name}`,
    "-F", `number=${opts.pr}`,
  ]);
  if (read.code !== 0) throw new Error(`reading reviews failed: ${read.stderr.trim()}`);
  const plan = planSettle(parseSnapshot(read.stdout), opts.turnStartedAt);
  if (!plan) return null;

  const failures: string[] = [];
  for (const id of plan.dismiss) {
    const res = await opts.gh(["api", "graphql", "-f", `query=${DISMISS_MUTATION}`, "-f", `id=${id}`, "-f", `message=${DISMISS_MESSAGE}`]);
    if (res.code !== 0) failures.push(`dismiss ${id}: ${res.stderr.trim()}`);
  }
  for (const id of plan.resolve) {
    const res = await opts.gh(["api", "graphql", "-f", `query=${RESOLVE_MUTATION}`, "-f", `id=${id}`]);
    if (res.code !== 0) failures.push(`resolve ${id}: ${res.stderr.trim()}`);
  }
  return { ...plan, failures };
}

/**
 * The runner's hook: after a review turn, settle the PR if, and only if, the
 * recorded verdict is `ready` and the outcome names the PR. Best-effort and
 * never throws, so housekeeping can't fail a review that already posted.
 *
 * `env` must carry the credential that posted the review as GH_TOKEN and must
 * not put the delegation `gh` shim on PATH: the shim sends GraphQL to the read
 * token, which can't dismiss or resolve.
 */
export async function settleAfterVerdict(opts: {
  outcome: SweOutcome;
  repo: string | null | undefined;
  turnStartedAt: number;
  env: NodeJS.ProcessEnv;
  signal?: AbortSignal;
  log?: (line: string) => void;
}): Promise<void> {
  const log = opts.log ?? ((line: string) => console.error(line));
  if (opts.outcome.verdict !== "ready" || !opts.outcome.pullRequest || !opts.repo) return;
  const target = `${opts.repo}#${opts.outcome.pullRequest.number}`;
  try {
    const result = await settleReadyReview({
      repo: opts.repo,
      pr: opts.outcome.pullRequest.number,
      turnStartedAt: opts.turnStartedAt,
      gh: (args) => runCommand("gh", args, { env: opts.env, signal: opts.signal }),
    });
    if (!result) {
      log(`[review-settle] ${target}: left as is (this turn's reviewer is not unambiguous)`);
      return;
    }
    log(
      `[review-settle] ${target}: reviewer=${result.reviewer} dismissed=${result.dismiss.length} ` +
        `resolved=${result.resolve.length} failures=${result.failures.length}`,
    );
    for (const f of result.failures) log(`[review-settle] ${target}: ${f}`);
  } catch (err) {
    log(`[review-settle] ${target}: skipped: ${(err as Error).message}`);
  }
}
