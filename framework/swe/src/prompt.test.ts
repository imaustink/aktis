import { describe, expect, it } from "vitest";
import { buildSweTurnPrompt } from "./prompt.js";
import { deniedCommandPrefixes, DENY_COMMAND_PREFIXES } from "./guardrails.js";

describe("buildSweTurnPrompt", () => {
  it("embeds the task and, for a new task, how to find the repository", () => {
    const p = buildSweTurnPrompt({ instruction: "  add a /health endpoint  ", marker: null });
    expect(p).toMatch(/^## Task\nadd a \/health endpoint\n/);
    expect(p).toContain("gh repo create");
    expect(p).toContain("the runner commits and pushes them");
    expect(p).not.toContain("aktis-verdict");
  });

  it("pins a continuation to its repository, branch and PR", () => {
    const p = buildSweTurnPrompt({ instruction: "x", marker: { repo: "o/r", branch: "b", pr: "9", session: "s" } });
    expect(p).toContain("- Repository: o/r\n- Branch: b\n- Pull request: #9");
  });

  it("states the pod's AWS profiles and in-cluster kubectl only when it has them", () => {
    const bare = buildSweTurnPrompt({ instruction: "x", marker: null });
    expect(bare).toContain("No AWS CLI profiles are declared");
    expect(bare).toContain("kubectl has no preconfigured cluster");
    const set = buildSweTurnPrompt({ instruction: "x", marker: null, awsProfiles: ["prod"], kubeInCluster: true });
    expect(set).toContain("`prod`");
    expect(set).toContain("kubectl is already connected to the Kubernetes cluster this pod runs in");
  });

  it("adds the outcome section for a review", () => {
    const p = buildSweTurnPrompt({ instruction: "x", marker: null, report: "verdict", readOnly: true });
    expect(p).toContain("aktis-verdict");
    expect(p).toContain("This run is read-only");
  });

  it("carries no persona or rules of its own: those are the template's", () => {
    expect(buildSweTurnPrompt({ instruction: "x", marker: null })).not.toMatch(/You are an autonomous/);
  });
});

describe("deniedCommandPrefixes", () => {
  it("adds the read-only set only on a read-only run", () => {
    expect(deniedCommandPrefixes(false)).toEqual([...DENY_COMMAND_PREFIXES]);
    expect(deniedCommandPrefixes(true)).toContain("git push");
    expect(deniedCommandPrefixes(false)).not.toContain("git push");
  });
});
