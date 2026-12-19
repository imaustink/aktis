import { afterAll, beforeAll, describe, it } from "vitest";
import { startFakeImage, type FakeProvider } from "../support/fake-provider.js";
import { runGoTests } from "../support/go-test.js";

/**
 * The fake OpenAI (e2e/fakes/openai), driven by the REAL engine activities.
 *
 * Every planner, gate and selector in the cluster suite talks to this fake.
 * It answers by reading the prompts those activities build, so a reworded
 * prompt it can no longer parse would make the cluster specs fail as turns
 * that "went nowhere" -- or, worse, pass on a default. The Go tests
 * `TestE2EFakeOpenAI*` (internal/temporal/activities) call the real
 * activities against the fake started from its own files, and hold the
 * fixture skills' directives (e2e/manifests) to it as well.
 *
 * Needs no cluster and no credentials; needs `go` on PATH and the fake's
 * dependencies installed (`npm ci --no-workspaces --prefix e2e/fakes/openai`).
 */

let fake: FakeProvider;

beforeAll(async () => {
  fake = await startFakeImage("openai");
}, 120_000);

afterAll(() => fake?.stop());

const goTest = (name: string) =>
  runGoTests({
    module: "orchestrator/engines/temporal",
    pkg: "./internal/temporal/activities",
    pattern: `^${name}$`,
    mustPass: [name],
    env: { FAKE_OPENAI_ORIGIN: fake.origin },
  });

describe("the fake OpenAI, driven by the real activities", () => {
  it("gates: needs-capability, tool fit, skill fit", () => goTest("TestE2EFakeOpenAIGates"), 300_000);
  it("selects a skill, an agent, a tool, or none", () => goTest("TestE2EFakeOpenAISelection"), 300_000);
  it("extracts only a repository the request names", () => goTest("TestE2EFakeOpenAIRepository"), 300_000);
  it("plans: a skill's tool first, then an answer carrying its result", () => goTest("TestE2EFakeOpenAIPlanning"), 300_000);
  it("follows the fixture skills' directives", () => goTest("TestE2EFakeOpenAIFixtureDirectives"), 300_000);
  it("embeds at the engine's width, with real semantics", () => goTest("TestE2EFakeOpenAIEmbeddings"), 300_000);
});
