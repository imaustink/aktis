import type { Envelope, JsonValue } from "@aktis/event-triggers";
import type { PullRequestState } from "../github-client.js";
import type { AcceptedTrigger, OrchestratorInvokeResult } from "../orchestrator-client.js";
import type { SenderClaims } from "../sender-assertion.js";
import type { ChecksReading } from "./checks.js";

/**
 * The data the event-run workflows (docs/adr/0057) carry, and the pure rules
 * they apply. Everything here is plain JSON and pure functions: the workflow
 * sandbox imports this module, so it must not touch Node, the network or the
 * clock.
 */

/** A GitHub issue or pull request. */
export interface IssueRef {
  owner: string;
  repo: string;
  number: number;
}

export const refKey = (r: IssueRef): string => `${r.owner}/${r.repo}#${r.number}`.toLowerCase();

/** `owner/name`, each a GitHub-legal segment -- what lands in a REST path. */
export const REPOSITORY = /^([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)$/;

/** The login a `conflicts.author` search qualifier acts as on GitHub: `app/<slug>` is `<slug>[bot]`. */
export function actorLogin(author: string): string {
  return author.startsWith("app/") ? `${author.slice(4)}[bot]` : author;
}

/** A positive integer from a string param (params arrive in their §4 string form). */
export function positiveInt(value: string | undefined): number | undefined {
  if (typeof value !== "string" || !/^[1-9][0-9]*$/.test(value.trim())) return undefined;
  const n = Number(value.trim());
  return Number.isSafeInteger(n) ? n : undefined;
}

/**
 * The chain a run belongs to (docs/adr/0052 §1), carried in every run event's
 * `body.chain`. A webhook/cron delivery starts one at depth 0; each run event
 * is one deeper.
 */
export interface RunChain {
  /** The id of the envelope that started the chain. */
  id: string;
  depth: number;
  /**
   * How many new segments the chain has started (`onComplete.newSegment`):
   * each restarts `depth` at 1. Absent until the first one -- read as 0.
   */
  segments?: number;
  /** Completed runs per trigger name in this chain. */
  counts: Record<string, number>;
  /** The verified human who started it. Absent for a sourceless sender (cron, a webhook without `sender`), which cannot emit. */
  origin?: { login: string; accountId?: string; repository: string };
}

const isCount = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0;

/**
 * Reads back a run event's `body.chain`. The gateway wrote it, and a run
 * source has no HTTP route, but the engine round-trips it, so it is checked
 * rather than trusted: an unreadable chain stops emission (fail closed) rather
 * than restarting at depth 0, which would defeat the depth cap.
 */
export function parseChain(raw: unknown): RunChain | undefined {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return undefined;
  const c = raw as Record<string, unknown>;
  if (typeof c.id !== "string" || !c.id || !isCount(c.depth)) return undefined;
  // Like depth: a bad segment count would otherwise reset the segment cap.
  if (c.segments !== undefined && !isCount(c.segments)) return undefined;
  if (typeof c.counts !== "object" || c.counts === null || Array.isArray(c.counts)) return undefined;
  const counts: Record<string, number> = {};
  for (const [name, n] of Object.entries(c.counts)) {
    if (!isCount(n)) return undefined;
    counts[name] = n;
  }
  let origin: RunChain["origin"];
  if (c.origin !== undefined) {
    const o = c.origin as Record<string, unknown> | null;
    if (typeof o !== "object" || o === null || typeof o.login !== "string" || !o.login || typeof o.repository !== "string") return undefined;
    if (o.accountId !== undefined && typeof o.accountId !== "string") return undefined;
    origin = { login: o.login, ...(o.accountId ? { accountId: o.accountId } : {}), repository: o.repository };
  }
  return { id: c.id, depth: c.depth, ...(c.segments !== undefined ? { segments: c.segments } : {}), counts, ...(origin ? { origin } : {}) };
}

/**
 * The chain an accepted envelope belongs to. A run event carries it in its
 * body; anything else starts a new one, whose origin is the delivery's
 * VERIFIED sender -- `sender` is only ever set for a login the source's
 * provider resolved.
 */
export function chainOf(envelope: Envelope, sender: SenderClaims | undefined): RunChain | undefined {
  if (envelope.kind === "run") return parseChain((envelope.body as Record<string, JsonValue> | null)?.chain);
  return {
    id: envelope.id,
    depth: 0,
    counts: {},
    ...(sender?.login
      ? { origin: { login: sender.login, ...(sender.accountId ? { accountId: sender.accountId } : {}), repository: envelope.repository } }
      : {}),
  };
}

/** The validated `reply.github` of an accepted trigger, with its repository split. */
export interface GithubReplyTarget {
  owner: string;
  repo: string;
  issueNumber: number;
  ack?: string;
  sessionPage?: boolean;
  result?: boolean;
  removeLabel?: string;
  /** Applied at acceptance (docs/adr/0052 §3); only non-empty strings survive validation. */
  addLabels?: string[];
  assignees?: string[];
}

/** The non-empty strings of a rendered list; anything else would only earn a 422 from GitHub. */
function nonEmptyStrings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === "string" && v.trim() !== "") : [];
}

/**
 * `reply.github` from the orchestrator, validated. An unusable one is treated
 * as absent (it would only produce 404s against a garbage path); `problem`
 * says why, for the caller to log.
 */
export function githubReplyTarget(trigger: AcceptedTrigger): { target?: GithubReplyTarget; problem?: string } {
  const gh = trigger.reply?.github;
  if (!gh) return {};
  const repoMatch = typeof gh.repository === "string" ? REPOSITORY.exec(gh.repository) : null;
  const issueNumber = gh.issueNumber;
  if (!repoMatch || typeof issueNumber !== "number" || !Number.isSafeInteger(issueNumber) || issueNumber <= 0) {
    return {
      problem: `trigger ${trigger.name}: reply.github ignored (repository ${JSON.stringify(gh.repository)} / issueNumber ${JSON.stringify(issueNumber)} unusable)`,
    };
  }
  const addLabels = nonEmptyStrings(gh.addLabels);
  const assignees = nonEmptyStrings(gh.assignees);
  return {
    target: {
      owner: repoMatch[1] as string,
      repo: repoMatch[2] as string,
      issueNumber,
      ...(gh.ack ? { ack: gh.ack } : {}),
      ...(gh.sessionPage ? { sessionPage: true } : {}),
      ...(gh.result ? { result: true } : {}),
      ...(gh.removeLabel ? { removeLabel: gh.removeLabel } : {}),
      ...(addLabels.length ? { addLabels } : {}),
      ...(assignees.length ? { assignees } : {}),
    },
  };
}

/** How a run ended, for its completion event. */
export interface FinishedRun {
  status: OrchestratorInvokeResult["status"];
  outcome?: Record<string, unknown>;
}

/**
 * How publishing a run event ended: accepted, and its run started; accepted,
 * but its run could not be started ("accepted-not-started": final, since a
 * second publish would be a second acceptance, and no run will release a
 * queue it was to hold); accepted and started, but published onto an empty
 * `inFlight` board, so its run does not hold the queue ("accepted-queue-free",
 * docs/adr/0055 §3); delivered but not accepted (or stopped by a gate) --
 * final; or "failed", a transport failure worth retrying.
 */
export type EmitRunEventResult = "accepted" | "accepted-not-started" | "accepted-queue-free" | "not-accepted" | "failed";

/** A serialize queue (docs/adr/0055 §2) and who holds it. */
export interface QueueHold {
  queue: string;
  /** The held-event workflow that took the queue; the run it started releases it under the same name. */
  holder: string;
}

/** Workflow settings, fixed when a run starts so a replay never reads config. */
export interface RunSettings {
  /** How often a held `waitUntilClosed` event re-reads its issues (docs/adr/0055 §2). */
  heldEventCheckMs: number;
  /** The first wait before re-publishing a completion the orchestrator could not take; it doubles, to 15 minutes. */
  publishRetryMs: number;
  /**
   * How long a completion keeps being retried after its first failed
   * publish. "failed" covers an unreachable orchestrator, but also permanent
   * errors, so retrying must end: long enough to ride out an outage, short
   * enough that a poison event stops calling the orchestrator.
   */
  publishRetryWindowMs: number;
  /** How long polling one turn may take: the gateway's poll budget (GATEWAY_POLL_TIMEOUT_MS), plus slack. */
  turnTimeoutMs: number;
  /** How long an identity-link wait may take: GATEWAY_RESUME_WAIT_MS, plus slack. */
  linkWaitTimeoutMs: number;
  /**
   * How long a serialize queue waits, after its holder's publish ended with
   * an unknown outcome, for the run that publish may have started to claim
   * the queue (docs/adr/0055 §2). Unclaimed by then, the queue moves on. It
   * outlasts the emit attempt that may still be running past its timeout
   * (EMIT_TIMEOUT_MS) plus the run's start retries.
   */
  queueClaimGraceMs: number;
  /**
   * How often a held `waitForChecks` event re-reads its PR's checks
   * (GATEWAY_CHECKS_POLL_INTERVAL_MS). Optional only because workflows
   * started before it existed carry settings without it.
   */
  checksPollMs?: number;
  /** How long zero checks on a PR's head is read as "CI has not registered yet" (3 minutes; shorter only in tests). */
  checksGraceMs?: number;
}

export const DEFAULT_RUN_SETTINGS: RunSettings = {
  heldEventCheckMs: 5 * 60 * 1000,
  turnTimeoutMs: 15 * 60 * 1000 + 10 * 60 * 1000,
  linkWaitTimeoutMs: 10 * 60 * 1000 + 10 * 60 * 1000,
  publishRetryMs: 30_000,
  publishRetryWindowMs: 24 * 60 * 60 * 1000,
  // EMIT_TIMEOUT_MS (10 minutes) plus five.
  queueClaimGraceMs: 15 * 60 * 1000,
  checksPollMs: 60 * 1000,
  checksGraceMs: 3 * 60 * 1000,
};

/** The longest wait between two publishes of one completion (the backoff doubles up to this). */
export const PUBLISH_RETRY_MAX_MS = 15 * 60 * 1000;
/** How long one publish (an emit activity) may take; it is never retried (workflows.ts). */
export const EMIT_TIMEOUT_MS = 10 * 60 * 1000;

/** A conflict mark outlives any plausible gap between a conflict and the next base move. */
export const CONFLICT_MARK_TTL_MS = 30 * 24 * 60 * 60 * 1000;

/** Attempts at polling one turn, each up to `turnTimeoutMs`. */
export const TURN_ATTEMPTS = 10;
/** Attempts at one identity-link wait, each up to `linkWaitTimeoutMs`. */
export const LINK_ATTEMPTS = 3;
/** How long a run keeps retrying its label removal. */
export const LABEL_RETRY_MS = 60 * 60 * 1000;

/**
 * How long a serialize queue waits for its holder to release before passing
 * it over (docs/adr/0055 §2). It must outlast any holder that is still alive,
 * or two runs from one queue overlap, so it is the worst case of both holders
 * back to back -- the held event publishing (retried for
 * `publishRetryWindowMs`), then the run that publish started: two turns
 * (before and after an identity link) at every poll retry, the link wait, the
 * hour of label retries, and its own completion's publish -- plus an hour for
 * the short steps in between. Only a holder that is gone (terminated) ever
 * reaches it: a held event whose publish started no run releases the queue
 * itself, or -- when it cannot know -- hands it off, and the queue then
 * waits only `queueClaimGraceMs` for a run to claim it.
 */
export function queueHoldTimeoutMs(s: RunSettings): number {
  const publishMs = s.publishRetryWindowMs + PUBLISH_RETRY_MAX_MS + EMIT_TIMEOUT_MS;
  const runMs = 2 * TURN_ATTEMPTS * s.turnTimeoutMs + LINK_ATTEMPTS * s.linkWaitTimeoutMs + LABEL_RETRY_MS;
  return 2 * publishMs + runMs + 60 * 60 * 1000;
}

/** One accepted event, as `eventRun` receives it. */
export interface EventRunInput {
  /** The invocation the orchestrator accepted the event as; the workflow id derives from it. */
  invocationId: string;
  envelope: Envelope;
  sender?: SenderClaims;
  trigger: AcceptedTrigger;
  traceparent?: string;
  /** The serialize queue this run holds (docs/adr/0055 §2), released once it has finished. */
  holdsQueue?: QueueHold;
  /**
   * A run started before this gateway ran runs on Temporal, handed over from
   * the old in-flight store (legacy-drain.ts): its acceptance side effects
   * already happened, and these say which finishing steps did too.
   */
  resumed?: {
    ackComment?: { id: number; body: string };
    remoteControlPosted?: boolean;
    resultPosted?: boolean;
    emitted?: boolean;
  };
  settings: RunSettings;
}

/** A finished run whose completion event is still to be published. */
export interface CompletedRun {
  envelope: Envelope;
  sender?: SenderClaims;
  trigger: AcceptedTrigger;
  finished: FinishedRun;
  traceparent?: string;
}

/**
 * Which holds a completion waits on (docs/adr/0055 §2). Neither set: publish
 * now (every hold was unusable, or already released).
 */
export interface HoldPlan {
  waitFor?: IssueRef;
  /** The held run's own issue: closing it abandons the wait. */
  parkedOn?: IssueRef;
  /** `serialize`: `<group>:<key>`. */
  queue?: string;
  /** `waitFor` was open when held: the chain's depth restarts when it is published. */
  blocked?: boolean;
  /**
   * `onComplete.waitForChecks`: held (after `waitFor`, before the queue)
   * until the checks on this PR's current head finish, it closes, or
   * `timeoutMs` passes; published with `body.checks`.
   */
  waitForChecks?: { pr: IssueRef; timeoutMs: number };
}

/** Where a `waitForChecks` hold has got to, carried across continue-as-new. */
export interface ChecksProgress {
  /** Workflow time the checks hold started. */
  startedAt: number;
  /** The head commit last read, and when it was first seen. */
  headSha?: string;
  headSince?: number;
  /** The last successful read. */
  last?: ChecksReading;
}

/** A held completion, as `heldRunEvent` receives it. */
export interface HeldRunEventInput extends HoldPlan {
  completed: CompletedRun;
  settings: RunSettings;
  /** Set once the hold has reached its checks wait (so `waitFor` is behind it): a continued-as-new run resumes there. */
  checksProgress?: ChecksProgress;
}

/** What `heldRunEvent` records in its memo, so a new hold can see what is already waiting on what. */
export interface HeldMemo {
  parkedOn?: string;
  waitFor?: string;
}

/** One pull request the conflict sweep found conflicting with its base (docs/adr/0055 §1). */
export interface ConflictCandidate {
  owner: string;
  repo: string;
  pr: PullRequestState;
  assignee: { login: string; accountId?: string };
  /** Once per (source, PR, base commit). */
  markKey: string;
}

/**
 * Workflow ids: one per invocation, held event, queue and conflicts source,
 * each under its task queue -- so two releases sharing a Temporal namespace
 * never share a queue or a sweep.
 */
export const workflowIds = {
  eventRun: (taskQueue: string, invocationId: string) => `${taskQueue}/event-run:${invocationId}`,
  heldRunEvent: (taskQueue: string, id: string) => `${taskQueue}/held-run-event:${id}`,
  runQueue: (taskQueue: string, queue: string) => `${taskQueue}/run-queue:${queue}`,
  conflictSweep: (taskQueue: string, source: string) => `${taskQueue}/conflict-sweep:${source}`,
  /**
   * One per subject, so two replicas refreshing one Claude credential share a
   * run (claude-auth/workflows.ts). The subject is URI-encoded: it is any
   * string the orchestrator keys credentials by, and must not be able to
   * collide with another subject's id or carry a separator.
   */
  claudeCredentialRefresh: (taskQueue: string, subject: string) => `${taskQueue}/claude-credential-refresh:${encodeURIComponent(subject)}`,
  claudeCredentialSweep: (taskQueue: string) => `${taskQueue}/claude-credential-sweep`,
};
