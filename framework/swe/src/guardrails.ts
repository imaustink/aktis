/**
 * Shell-command guardrails every coding-CLI runtime enforces, as command
 * prefixes. Each runtime turns them into its CLI's own deny rules (Claude
 * Code: `Bash(<prefix>:*)` in `permissions.deny`; opencode: `<prefix>*` bash
 * globs set to `deny`). An explicit deny holds even though the runtimes run
 * fully non-interactive, so this is the reliable lever for "no irreversible
 * actions". Not configurable by the caller. Defense in depth: the GitHub
 * token's permissions and server-side branch protection are the other layers
 * (docs/security.md).
 */
export const DENY_COMMAND_PREFIXES: readonly string[] = [
  "git push --force",
  "git push -f",
  "git push --force-with-lease",
  "git push --force-if-includes",
  "git reset --hard",
  "git branch -D",
  "git update-ref -d",
  "rm -rf",
  "gh repo delete",
  "gh api -X DELETE",
  "gh api --method DELETE",
];

/**
 * Extra prefixes denied on a read-only run (`session.readOnly`, ADR 0048),
 * on top of {@link DENY_COMMAND_PREFIXES}. A read-only run (typically a
 * review) may still read the repo and post its findings (`gh pr review`,
 * `gh api ... /reviews`, `gh pr comment`), but must not push or open, merge
 * or alter a pull request. `git push` denies every push, not just the force
 * variants.
 */
export const READ_ONLY_DENY_COMMAND_PREFIXES: readonly string[] = [
  "git push",
  "gh pr create",
  "gh pr merge",
  "gh pr close",
  "gh pr reopen",
  "gh pr ready",
  "gh pr edit",
];

/** The prefixes a run denies: the base set, plus the read-only set when `readOnly`. */
export function deniedCommandPrefixes(readOnly: boolean): string[] {
  return readOnly ? [...DENY_COMMAND_PREFIXES, ...READ_ONLY_DENY_COMMAND_PREFIXES] : [...DENY_COMMAND_PREFIXES];
}

/**
 * True when this run is code-enforced read-only. Comes ONLY from the
 * structured `AgentRun.spec.readOnly` field (`session.readOnly`, ADR 0048),
 * never from the goal text, which carries attacker-influenced event content.
 * Strict `=== true`.
 */
export function isReadOnly(session: { readOnly: boolean }): boolean {
  return session.readOnly === true;
}
