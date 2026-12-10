import { cp, mkdir, readdir, stat } from "node:fs/promises";
import { basename, join } from "node:path";
import type { SkillSpec } from "@aktis/agent-runtime";

/**
 * Copies the run's skills (`session.skills`: a name and the absolute path of
 * a read-only directory the orchestrator mounted, ADR 0051 / 0065 §3) into
 * `$HOME/.claude/skills`, where the Claude Code CLI looks for user skills.
 * Copied rather than mounted there directly: a mount nested in the tmp
 * emptyDir would leave `~/.claude` root-owned and unwritable.
 *
 * A ConfigMap volume exposes each key as a symlink into a hidden `..data`
 * directory (the kubelet's atomic-writer layout), so the copy dereferences
 * links and skips the `..*` bookkeeping entries. Returns the names copied; a
 * skill whose directory is missing is skipped with a log line, and a name
 * that is not a plain directory name is refused.
 */
export async function installMountedSkills(skills: readonly SkillSpec[], homeDir: string): Promise<string[]> {
  const dest = join(homeDir, ".claude", "skills");
  const installed: string[] = [];
  for (const skill of skills) {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(skill.name)) {
      console.error(`[claude-code-swe-agent] skipping skill with an invalid name: ${JSON.stringify(skill.name)}`);
      continue;
    }
    try {
      if (!(await stat(skill.path)).isDirectory()) throw new Error("not a directory");
    } catch {
      console.error(`[claude-code-swe-agent] skipping skill ${skill.name}: ${skill.path} is not a directory`);
      continue;
    }
    await mkdir(dest, { recursive: true });
    await cp(skill.path, join(dest, skill.name), {
      recursive: true,
      dereference: true,
      force: true,
      filter: (src) => !basename(src).startsWith(".."),
    });
    installed.push(skill.name);
  }
  return installed;
}

/**
 * Names of the Claude Code skills installed under `$HOME/.claude/skills`
 * (by installMountedSkills above, or baked into the image); a missing
 * directory just means none.
 */
export async function listInstalledSkills(homeDir: string): Promise<string[]> {
  try {
    const entries = await readdir(join(homeDir, ".claude", "skills"), { withFileTypes: true });
    return entries.filter((entry) => entry.isDirectory()).map((entry) => entry.name);
  } catch {
    return [];
  }
}

/**
 * Splits a leading `/<skill>` invocation off the caller's instruction when it
 * names an installed skill. The CLI only expands a slash command at the very
 * start of the prompt -- confirmed empirically on the pinned CLI: the same
 * `/skill` under buildPrompt's `## Task` heading is plain text, and a skill
 * with `disable-model-invocation: true` (e.g. `implement`) then can't be
 * reached at all. Anything else -- no slash, or a slash naming something not
 * installed (a path, a typo) -- is left untouched.
 */
export function splitSkillInvocation(
  instruction: string,
  installed: readonly string[],
): { skill: string | null; instruction: string } {
  const match = /^\/([A-Za-z0-9_-]+)(?:\s+|$)/.exec(instruction.trimStart());
  const skill = match?.[1];
  if (!match || !skill || !installed.includes(skill)) return { skill: null, instruction };
  return { skill, instruction: instruction.trimStart().slice(match[0].length) };
}
