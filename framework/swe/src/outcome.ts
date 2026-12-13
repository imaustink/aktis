/**
 * The run's structured outcome (docs/adr/0052 §2): the facts a chained
 * EventTrigger routes on -- which pull request the turn ended with, whether it
 * pushed new work, and, on a read-only review, the model's verdict.
 *
 * Built by the runner from what it observed, never parsed from the model's
 * prose. The one judgment call in it, the review verdict, is still the
 * model's, but it is RECORDED deterministically: the model runs
 * `aktis-verdict <value>` (a command the runner puts on PATH for the turn),
 * which writes to a runner-owned file, and the runner validates that file
 * against a fixed enum afterwards. Anything else -- no call, a garbled value,
 * a value left over from an earlier turn -- becomes "none", which triggers
 * route to a human rather than back into a fix loop.
 *
 * The factory coordinator (docs/adr/0055) records its decision the same way:
 * a read-only run whose structured `AgentRun.spec.outcome` is `coordination`
 * (the run config's `outcome`, from the trigger's `target.outcome`) is told to record it
 * with `aktis-coordinate` instead of a verdict, and reports `coordination` --
 * `proceed`, `wait <N>` or `stack <N>`, validated against a strict pattern, or
 * `none` when nothing valid was recorded (triggers treat that like proceed).
 * Which outcome a run reports comes from that field alone, never from the
 * prompt, so no text in an issue or pull request can switch it.
 *
 * The factory planner (phased work) is a third such mode: spec.outcome `plan`
 * tells the run to record how many phases -- stacked pull requests -- the
 * issue needs with `aktis-plan <K>` (1..{@link MAX_PLAN_PHASES}), and it
 * reports `plan: { phases: K }`, or `plan: {}` when nothing valid was
 * recorded (triggers treat that as one phase).
 */
import { chmod, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";

/** The verdicts the model may record. Single source for the CLI and the parser. */
const REPOSITORY_RE = /^[A-Za-z0-9-]+\/[A-Za-z0-9._-]+$/;

export const VERDICTS = ["changes-requested", "ready"] as const;
export type Verdict = (typeof VERDICTS)[number];
/** What the outcome carries: a recorded verdict, or "none" when there wasn't a valid one. */
export type OutcomeVerdict = Verdict | "none";

/** Env var naming the runner-owned file `aktis-verdict` writes to. */
export const VERDICT_FILE_ENV = "AKTIS_VERDICT_FILE";
export const VERDICT_COMMAND = "aktis-verdict";

/**
 * Appended to a read-only run's prompt. Fixed text, so the command names in it
 * always match {@link VERDICTS}.
 *
 * `changes-requested` starts another automated fix-and-review round, so the bar
 * is a blocking issue, not any comment. Without it, reviewers asked for a new
 * round over hardening ideas and doc completeness, and chains hit the fix cap.
 */
export const VERDICT_PROMPT_SECTION = [
  `## Review verdict`,
  `After posting your review, record your decision exactly once by running one of:`,
  `- \`${VERDICT_COMMAND} changes-requested\` -- the review raised at least one blocking issue, so the pull request must not merge until it is fixed.`,
  `- \`${VERDICT_COMMAND} ready\` -- no blocking issues. Non-blocking comments don't change this: a human reads them at the final review.`,
  `Requesting changes starts another automated fix-and-review round, so request them only for a blocking issue.`,
].join("\n");

/** The coordination decisions the model may record (docs/adr/0055). */
export const COORDINATE_DECISIONS = ["proceed", "wait", "stack"] as const;
export type CoordinateDecision = (typeof COORDINATE_DECISIONS)[number];
/** Env var naming the runner-owned file `aktis-coordinate` writes to. */
export const COORDINATE_FILE_ENV = "AKTIS_COORDINATE_FILE";
export const COORDINATE_COMMAND = "aktis-coordinate";

/** What the outcome carries for a coordination run. `number` only for wait/stack. */
export type OutcomeCoordination = { decision: CoordinateDecision | "none"; number?: number };

/**
 * Appended to a coordination run's prompt in place of
 * {@link VERDICT_PROMPT_SECTION}. Fixed text, so it always matches the
 * command's grammar.
 */
export const COORDINATE_PROMPT_SECTION = [
  `## Coordination decision`,
  `When you have decided, record it exactly once by running one of:`,
  `- \`${COORDINATE_COMMAND} proceed\` -- start the work now.`,
  `- \`${COORDINATE_COMMAND} wait <number>\` -- hold it until that open pull request or issue is merged or closed.`,
  `- \`${COORDINATE_COMMAND} stack <number>\` -- build it on top of that open pull request's branch.`,
].join("\n");

/** The most phases (stacked pull requests) a plan may record. */
export const MAX_PLAN_PHASES = 5;
/** Env var naming the runner-owned file `aktis-plan` writes to. */
export const PLAN_FILE_ENV = "AKTIS_PLAN_FILE";
export const PLAN_COMMAND = "aktis-plan";

/** What the outcome carries for a plan run: `phases` only when a valid value was recorded. */
export type OutcomePlan = { phases?: number };

/**
 * Appended to a plan run's prompt in place of {@link VERDICT_PROMPT_SECTION}.
 * Fixed text, so it always matches the command's grammar.
 */
export const PLAN_PROMPT_SECTION = [
  `## Phase plan`,
  `When you have decided, record it exactly once by running \`${PLAN_COMMAND} <K>\`, where K is a whole number from 1 to ${MAX_PLAN_PHASES}:`,
  `- \`${PLAN_COMMAND} 1\` -- the issue is done as one pull request.`,
  `- \`${PLAN_COMMAND} <K>\` with K from 2 to ${MAX_PLAN_PHASES} -- the issue is too large for one reviewable pull request and will be implemented as K stacked pull requests, in order, each one reviewed before the next one starts.`,
  `Choose more than one phase only when a single pull request would be too large to review well. At most ${MAX_PLAN_PHASES}.`,
].join("\n");

/** Which structured outcome a run reports (docs/adr/0055). */
export type ReportedOutcome = "verdict" | "coordination" | "plan";

/**
 * The outcome this run reports, from its structured fields alone
 * (AgentRun.spec.readOnly / spec.outcome): none for a write run; for a
 * read-only run, `coordination` or `plan` when spec.outcome says so, else a
 * verdict.
 */
export function reportedOutcome(run: { readOnly: boolean; outcome?: string }): ReportedOutcome | null {
  if (!run.readOnly) return null;
  if (run.outcome === "coordination") return "coordination";
  if (run.outcome === "plan") return "plan";
  return "verdict";
}

/** The prompt section that tells the model how to record `report`; none for a write run. */
export function outcomePromptSection(report: ReportedOutcome | null): string | null {
  if (report === "verdict") return VERDICT_PROMPT_SECTION;
  if (report === "coordination") return COORDINATE_PROMPT_SECTION;
  if (report === "plan") return PLAN_PROMPT_SECTION;
  return null;
}

/** Type alias (not an interface) so it is assignable to AgentReply.outcome's Record. */
export type SweOutcome = {
  /**
   * "owner/name" the turn worked in. The engine pins the agent's next
   * (continuation) episode to it as the run's target repository, which is
   * what scopes that run's GitHub App credential to it.
   */
  repository?: string;
  pullRequest?: { number: number; url: string };
  madeNewCommits: boolean;
  verdict?: OutcomeVerdict;
  coordination?: OutcomeCoordination;
  plan?: OutcomePlan;
};

/**
 * Source of the `aktis-verdict` command. POSIX sh rather than node so it has
 * no module-format or Node-version dependency. The accepted values are
 * rendered from {@link VERDICTS}, so the command and {@link readVerdict} can't
 * drift. Anything but exactly one valid argument exits non-zero and writes
 * nothing, so the model sees the mistake and can retry.
 */
export function renderVerdictCommand(): string {
  return (
    `#!/bin/sh\n` +
    `# Generated by the SWE agent runner (src/outcome.ts). Records a review\n` +
    `# verdict in the runner-owned file named by $${VERDICT_FILE_ENV}.\n` +
    `usage() { echo "usage: ${VERDICT_COMMAND} ${VERDICTS.join("|")}" >&2; exit 2; }\n` +
    `[ "$#" -eq 1 ] || usage\n` +
    `case "$1" in\n` +
    `  ${VERDICTS.join("|")}) ;;\n` +
    `  *) usage ;;\n` +
    `esac\n` +
    `if [ -z "$${VERDICT_FILE_ENV}" ]; then echo "${VERDICT_COMMAND}: ${VERDICT_FILE_ENV} is not set" >&2; exit 1; fi\n` +
    `printf '%s\\n' "$1" > "$${VERDICT_FILE_ENV}" || exit 1\n` +
    `echo "${VERDICT_COMMAND}: recorded $1"\n`
  );
}

/**
 * Writes `aktis-verdict` into `<homeDir>/bin` (the caller prepends that to the
 * child's PATH and sets {@link VERDICT_FILE_ENV} to `verdictFile`). The file
 * lives under the home directory, not the repo, so recording a verdict works
 * on a read-only run and never shows up as a change in the working tree. The
 * caller clears it with {@link clearVerdict} right before each turn.
 */
export async function installVerdictCommand(
  opts: { homeDir: string },
): Promise<{ binDir: string; verdictFile: string; coordinateFile: string; planFile: string }> {
  const binDir = join(opts.homeDir, "bin");
  await mkdir(binDir, { recursive: true });
  const commands: Array<[string, string]> = [
    [VERDICT_COMMAND, renderVerdictCommand()],
    [COORDINATE_COMMAND, renderCoordinateCommand()],
    [PLAN_COMMAND, renderPlanCommand()],
  ];
  for (const [name, source] of commands) {
    const commandPath = join(binDir, name);
    await writeFile(commandPath, source, { mode: 0o755 });
    await chmod(commandPath, 0o755);
  }
  const stateDir = join(opts.homeDir, ".aktis");
  await mkdir(stateDir, { recursive: true });
  return {
    binDir,
    verdictFile: join(stateDir, "verdict"),
    coordinateFile: join(stateDir, "coordinate"),
    planFile: join(stateDir, "plan"),
  };
}

/**
 * Source of the `aktis-plan` command: exactly one argument, a whole number
 * from 1 to {@link MAX_PLAN_PHASES} (rendered from the constant, so the
 * command and {@link readPlan} can't drift). Anything else exits non-zero and
 * writes nothing, so the model sees the mistake and can retry.
 */
export function renderPlanCommand(): string {
  const values = Array.from({ length: MAX_PLAN_PHASES }, (_, i) => String(i + 1)).join("|");
  return (
    `#!/bin/sh\n` +
    `# Generated by the SWE agent runner (src/outcome.ts). Records how many\n` +
    `# phases (stacked pull requests) an issue needs in the runner-owned file\n` +
    `# named by $${PLAN_FILE_ENV}.\n` +
    `usage() { echo "usage: ${PLAN_COMMAND} <phases: 1-${MAX_PLAN_PHASES}>" >&2; exit 2; }\n` +
    `[ "$#" -eq 1 ] || usage\n` +
    `case "$1" in\n` +
    `  ${values}) ;;\n` +
    `  *) usage ;;\n` +
    `esac\n` +
    `if [ -z "$${PLAN_FILE_ENV}" ]; then echo "${PLAN_COMMAND}: ${PLAN_FILE_ENV} is not set" >&2; exit 1; fi\n` +
    `printf '%s\\n' "$1" > "$${PLAN_FILE_ENV}" || exit 1\n` +
    `echo "${PLAN_COMMAND}: recorded $1"\n`
  );
}

/** Removes the plan file at the start of every turn (see {@link clearVerdict}). */
export async function clearPlan(planFile: string): Promise<void> {
  await rm(planFile, { force: true });
}

/** The recorded plan, or `{}` when the file is missing or holds anything but 1..{@link MAX_PLAN_PHASES}. */
export async function readPlan(planFile: string): Promise<OutcomePlan> {
  let raw: string;
  try {
    raw = await readFile(planFile, "utf8");
  } catch {
    return {};
  }
  const phases = prNumber(raw);
  return phases !== null && phases <= MAX_PLAN_PHASES ? { phases } : {};
}

/**
 * Source of the `aktis-coordinate` command: `proceed`, `wait <N>` or
 * `stack <N>` (N a positive integer; one leading `#` is stripped). Anything
 * else exits non-zero and writes nothing, so the model sees the mistake.
 */
export function renderCoordinateCommand(): string {
  return (
    `#!/bin/sh\n` +
    `# Generated by the SWE agent runner (src/outcome.ts). Records a factory\n` +
    `# coordination decision in the runner-owned file named by $${COORDINATE_FILE_ENV}.\n` +
    `usage() { echo "usage: ${COORDINATE_COMMAND} proceed | wait <number> | stack <number>" >&2; exit 2; }\n` +
    `case "$1" in\n` +
    `  proceed) [ "$#" -eq 1 ] || usage; value="proceed" ;;\n` +
    `  wait|stack)\n` +
    `    [ "$#" -eq 2 ] || usage\n` +
    `    n="\${2#\\#}"\n` +
    `    case "$n" in ''|0*|*[!0-9]*) usage ;; esac\n` +
    `    value="$1 $n" ;;\n` +
    `  *) usage ;;\n` +
    `esac\n` +
    `if [ -z "$${COORDINATE_FILE_ENV}" ]; then echo "${COORDINATE_COMMAND}: ${COORDINATE_FILE_ENV} is not set" >&2; exit 1; fi\n` +
    `printf '%s\\n' "$value" > "$${COORDINATE_FILE_ENV}" || exit 1\n` +
    `echo "${COORDINATE_COMMAND}: recorded $value"\n`
  );
}

/** Removes the coordination file at the start of every turn (see {@link clearVerdict}). */
export async function clearCoordination(coordinateFile: string): Promise<void> {
  await rm(coordinateFile, { force: true });
}

const COORDINATION_LINE = /^(?:(proceed)|(wait|stack) ([1-9][0-9]*))$/;

/** The recorded coordination decision, or `{decision: "none"}` when the file is missing or holds anything else. */
export async function readCoordination(coordinateFile: string): Promise<OutcomeCoordination> {
  let raw: string;
  try {
    raw = await readFile(coordinateFile, "utf8");
  } catch {
    return { decision: "none" };
  }
  const m = COORDINATION_LINE.exec(raw.trim());
  if (!m) return { decision: "none" };
  if (m[1]) return { decision: "proceed" };
  const number = prNumber(m[3]);
  if (number === null) return { decision: "none" };
  return { decision: m[2] as "wait" | "stack", number };
}

/**
 * Removes the verdict file. Called at the start of every turn so a verdict a
 * previous turn recorded can't be reported as this turn's.
 */
export async function clearVerdict(verdictFile: string): Promise<void> {
  await rm(verdictFile, { force: true });
}

/** The recorded verdict, or "none" when the file is missing or holds anything outside {@link VERDICTS}. */
export async function readVerdict(verdictFile: string): Promise<OutcomeVerdict> {
  let raw: string;
  try {
    raw = await readFile(verdictFile, "utf8");
  } catch {
    return "none";
  }
  const value = raw.trim();
  return (VERDICTS as readonly string[]).includes(value) ? (value as Verdict) : "none";
}

/**
 * The PR number as an integer. Discovery hands it over as a string (it's also
 * a `gh` argument); triggers compare it as a JSON number, so anything that
 * isn't a plain positive integer is dropped rather than sent as NaN or text.
 */
export function prNumber(pr: string | number | null | undefined): number | null {
  if (pr === null || pr === undefined) return null;
  const s = String(pr).trim();
  if (!/^[1-9][0-9]*$/.test(s)) return null;
  const n = Number(s);
  return Number.isSafeInteger(n) ? n : null;
}

/**
 * Builds the outcome. `pullRequest` only when the runner discovered an open PR
 * with a usable number and URL. `verdict` only when given, which the caller
 * does only on read-only runs (see {@link collectOutcome}).
 */
export function buildOutcome(opts: {
  discovered: { repo?: string | null; pr: string | null; prUrl: string | null } | null;
  madeNewCommits: boolean;
  verdict?: OutcomeVerdict;
  coordination?: OutcomeCoordination;
  plan?: OutcomePlan;
}): SweOutcome {
  const outcome: SweOutcome = { madeNewCommits: opts.madeNewCommits };
  const repo = opts.discovered?.repo;
  if (repo && REPOSITORY_RE.test(repo)) outcome.repository = repo;
  const number = prNumber(opts.discovered?.pr);
  const url = opts.discovered?.prUrl;
  if (number !== null && url) outcome.pullRequest = { number, url };
  if (opts.verdict !== undefined) outcome.verdict = opts.verdict;
  if (opts.coordination !== undefined) outcome.coordination = opts.coordination;
  if (opts.plan !== undefined) outcome.plan = opts.plan;
  return outcome;
}

/**
 * The end-of-turn outcome. `report` ({@link reportedOutcome}) decides which
 * runner-owned file is read: a verdict run reports only `verdict`, a
 * coordination run only `coordination`, a plan run only `plan`, and a write
 * run none of them -- whatever command the model actually ran. The runner
 * always passes `planFile`; a plan run without one reports `plan: {}`.
 */
export async function collectOutcome(opts: {
  discovered: { repo?: string | null; pr: string | null; prUrl: string | null } | null;
  madeNewCommits: boolean;
  report: ReportedOutcome | null;
  verdictFile: string;
  coordinateFile: string;
  planFile?: string;
}): Promise<SweOutcome> {
  let extra: { verdict?: OutcomeVerdict; coordination?: OutcomeCoordination; plan?: OutcomePlan } = {};
  if (opts.report === "plan") {
    extra = { plan: opts.planFile ? await readPlan(opts.planFile) : {} };
  } else if (opts.report === "coordination") {
    extra = { coordination: await readCoordination(opts.coordinateFile) };
  } else if (opts.report === "verdict") {
    extra = { verdict: await readVerdict(opts.verdictFile) };
  }
  return buildOutcome({ discovered: opts.discovered, madeNewCommits: opts.madeNewCommits, ...extra });
}
