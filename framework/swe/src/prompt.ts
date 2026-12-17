import type { SweMarker } from "./marker.js";
import { outcomePromptSection, type ReportedOutcome } from "./outcome.js";

export interface SweTurnPromptInput {
  /** The caller's instruction, embedded as data. */
  instruction: string;
  /** The saved repo/branch/PR when continuing earlier work. */
  marker: SweMarker | null;
  /** The structured outcome this run reports (outcome.ts reportedOutcome). */
  report?: ReportedOutcome | null;
  /** Declared AWS CLI profiles (awsConfig.ts), each backed by the pod's own credentials. */
  awsProfiles?: readonly string[];
  /** The pod's ServiceAccount can read the cluster it runs in. */
  kubeInCluster?: boolean;
  /** The run is read-only: it reviews or answers, and publishes nothing. */
  readOnly?: boolean;
}

/**
 * The SWE workflow's turn prompt: code-owned scaffolding only. It carries the
 * facts this run's code knows and the model can't: the task (as data), the
 * repository being continued, what the pod is actually set up with, what the
 * runner does after the turn, and how to record a structured outcome. The
 * agent's persona and working rules are not here: they are the template's
 * system prompt (`session.systemPrompt`), which the runtime hands its CLI.
 */
export function buildSweTurnPrompt(input: SweTurnPromptInput): string {
  const { instruction, marker } = input;
  const context = marker
    ? `You are CONTINUING work on an existing pull request.\n` +
      `- Repository: ${marker.repo}\n` +
      `- Branch: ${marker.branch}\n` +
      (marker.pr ? `- Pull request: #${marker.pr}\n` : ``) +
      `Clone the repository into the current directory (if not already present), check out that branch, and continue.`
    : `If the task needs an existing repository, clone it into the current directory. ` +
      `If it needs a NEW repository, create it with \`gh repo create\` (a private repo unless told otherwise) and clone it.`;

  const profiles = input.awsProfiles ?? [];
  const environment = [
    `git and gh are authenticated for this run.`,
    profiles.length > 0
      ? `These AWS CLI profiles are declared, and every one of them uses this pod's own credentials: ${profiles.map((p) => `\`${p}\``).join(", ")}. A \`--profile\` with one of those names works as written; for any other name, drop the \`--profile\`.`
      : `No AWS CLI profiles are declared: drop any \`--profile\`; aws uses this pod's default credential chain, if it has one.`,
    input.kubeInCluster
      ? `kubectl is already connected to the Kubernetes cluster this pod runs in, as this pod's ServiceAccount: read-only (get/list/watch, plus pod logs), and Secrets are never readable. For any other cluster, write its kubeconfig to a separate file outside the repository (e.g. \`$HOME/.kube/other\`) and pass \`--kubeconfig\`; don't write \`$HOME/.kube/config\` or change \`KUBECONFIG\`, which can replace the connection to this cluster.`
      : `kubectl has no preconfigured cluster.`,
  ].join(" ");

  const runner = input.readOnly
    ? [
        `- This run is read-only: pushing and opening, merging or editing pull requests are blocked, and its GitHub token cannot write code.`,
        `- You get exactly one turn; this process exits when you reply. Nothing will wake it up later.`,
      ]
    : [
        `- You get exactly one turn; this process exits when you reply. Nothing will wake it up later, so don't defer work to a CI run or a later check: finish now and state anything still pending as a caveat.`,
        `- Work on a feature branch, never the default branch. If you leave uncommitted changes or an unpushed branch, the runner commits and pushes them, and opens a pull request if none is open. Do not merge it.`,
      ];

  const outcomeSection = outcomePromptSection(input.report ?? null);
  return [
    `## Task`,
    instruction.trim(),
    ``,
    `## Repository context`,
    context,
    ``,
    `## This environment`,
    environment,
    ``,
    `## How this run works`,
    ...runner,
    `- When finished, reply with a short summary of what you did and the pull request URL, if any.`,
    ...(outcomeSection ? [``, outcomeSection] : []),
  ].join("\n");
}
