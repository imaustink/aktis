import { afterAll, beforeAll, describe, it } from "vitest";
import { startFake, type FakeProvider } from "../support/fake-provider.js";
import { runGoTestsAsync } from "../support/go-test.js";

/**
 * The fake Confluence, driven by the REAL Confluence driver.
 *
 * Every cluster spec that indexes a corpus rests on this fake answering what
 * the driver actually asks. If it does not, those specs still pass — against a
 * fiction — and report a working pipeline while the real one is broken. A stub
 * nobody has checked against its original is worse than no stub, because it
 * manufactures confidence.
 *
 * So this extracts the server out of the manifest the cluster deploys, runs
 * it, and points the production driver at it. The driver is Go now
 * (connection-broker's port, docs/adr/0063): the assertions live in
 * `internal/broker/drivers/confluence/fidelity_e2e_test.go`, which skips
 * unless E2E_FAKE_CONFLUENCE_ORIGIN arrives, and this spec supplies the one
 * thing only it can — the running fake — through `go test`
 * (support/go-test.ts). Needs no cluster and no credentials, which is why it
 * runs in CI beside the contract spec: a fake that has drifted from the driver
 * should fail in seconds on a laptop rather than turn a cluster suite green
 * over nothing.
 *
 * It also pins the security-relevant half of the fixture. Page 102 is visible
 * to the service credential and to one user and not the other, which is what
 * makes "indexed but not readable by this caller" — the case ADR 0040 exists
 * for — expressible at all.
 */

let fake: FakeProvider;

// Runs the manifest's own `server.js`, not a copy (support/fake-provider.ts),
// on a free port: it used to take 8080, where any local port-forward answered
// its health check instead.
beforeAll(async () => {
  fake = await startFake("fake-confluence.yaml");
});

afterAll(() => fake?.stop());

/**
 * One Go test per block below; each runs its cases as subtests, and a failing
 * subtest fails its parent. `mustPass` makes a SKIP (the origin not arriving)
 * read as a failure rather than as a green run that checked nothing.
 */
const goFidelity = (test: string) =>
  runGoTestsAsync({
    module: "orchestrator/engines/temporal",
    pkg: "./internal/broker/drivers/confluence",
    pattern: `^${test}$`,
    mustPass: [test],
    env: { E2E_FAKE_CONFLUENCE_ORIGIN: fake.origin },
  });

describe("the Go Confluence driver against the manifest's fake", () => {
  // Lists both Alpha pages (ingestion ignores permissions), fetches prose with
  // macro configuration stripped, cites the SITE rather than the API host,
  // mirrors 102's restriction, and refuses a page outside the corpus's space.
  it("ingests on the service credential", () => goFidelity("TestE2EFakeConfluenceIngestion"), 300_000);

  // Allows 101 for the limited user, refuses 102 to them though it IS indexed,
  // allows 102 for the full user, and refuses the service credential.
  it("probes as the asking user", () => goFidelity("TestE2EFakeConfluenceProbe"), 300_000);

  // Bounded to the corpus's space AND by the caller; highlight sentinels
  // stripped; the structured query stays inside the space too.
  it("searches live, bounded by space and caller", () => goFidelity("TestE2EFakeConfluenceSearch"), 300_000);

  // Reads a visible page, reads OUTSIDE the corpus scope (bounded only by
  // identity), and still refuses a page the caller cannot see.
  it("serves the user read face", () => goFidelity("TestE2EFakeConfluenceUserRead"), 300_000);
});
