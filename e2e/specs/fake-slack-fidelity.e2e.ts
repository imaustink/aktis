import { afterAll, beforeAll, describe, it } from "vitest";
import { startFake, type FakeProvider } from "../support/fake-provider.js";
import { runGoTests } from "../support/go-test.js";

/**
 * The fake Slack, driven by the REAL Slack driver.
 *
 * Same contract as the Confluence fidelity spec: the cluster specs rest on
 * this fake answering what the driver asks, and a fake that has drifted makes
 * them pass against a fiction.
 *
 * It also closes three gaps nothing else in this suite could reach:
 *
 *   AUTO-JOIN — the one WRITE any driver performs. #eng refuses the bot with
 *   `not_in_channel` until it joins, so the lazy recovery is asserted by its
 *   effect rather than by a flag.
 *
 *   A SECOND IDENTITY — every other deny path here is only as tested as the
 *   single account that existed. Two user tokens differ in what they can see,
 *   so "withheld from this caller" is distinguishable from "broken for
 *   everyone".
 *
 *   TOKEN TYPE — search.messages refuses a bot token outright, which is why
 *   live lookup is user-token-only by Slack's design rather than by scope.
 *
 * The driver is Go (internal/broker/drivers/slack, docs/adr/0063), so this
 * spec runs the fake out of the manifest the cluster deploys and the Go tests
 * `TestE2EFakeSlack*` drive the real driver against it (FAKE_SLACK_ORIGIN).
 * They reset the fake and read its `/_e2e/joined` record themselves. Each must
 * PASS; one that skips because the origin did not arrive fails here.
 *
 * Needs no cluster and no credentials; needs `go` on PATH.
 */

let fake: FakeProvider;

beforeAll(async () => {
  fake = await startFake("fake-slack.yaml");
});

afterAll(() => fake?.stop());

/**
 * One Go test, against the fake. The fake is its own process, so a blocking
 * `go test` cannot starve it. The tests share one fake and reset it, so they
 * run one at a time (vitest runs a file's tests sequentially).
 */
const goTest = (name: string) =>
  runGoTests({
    module: "orchestrator/engines/temporal",
    pkg: "./internal/broker/drivers/slack",
    pattern: `^${name}$`,
    mustPass: [name],
    env: { FAKE_SLACK_ORIGIN: fake.origin },
  });

describe("the fake Slack, driven by the real driver", () => {
  // Thread parents rather than every message; a thread assembled into one
  // document with its join event left out; author ids resolved to names; a
  // thread in another channel refused.
  it("ingests: thread parents, whole threads, names, and the channel bound", () => {
    goTest("TestE2EFakeSlackIngestion");
  }, 300_000);

  // Joins a channel it was refused (and the fake records the join); never
  // joins when the Connection did not opt in; never joins on a caller's probe.
  it("auto-joins only when the Connection asks, and never on a probe", () => {
    goTest("TestE2EFakeSlackAutoJoin");
  }, 300_000);

  // A caller in the channel is allowed; one who is not is refused, though the
  // corpus indexed it; the same channel is allowed for a caller who can see
  // it; the service credential is refused outright.
  it("probes per caller, with two identities", () => {
    goTest("TestE2EFakeSlackProbe");
  }, 300_000);

  // Bot tokens cannot search; a search is bounded to the corpus's channel
  // (asserted on the permalink and the text, which the driver cannot relabel)
  // even for a caller who can see the other channel; hits cite
  // `<channel>/<ts>`, which the read face takes.
  it("bounds live lookup to the corpus's channel and the caller", () => {
    goTest("TestE2EFakeSlackLiveLookup");
  }, 300_000);
});
