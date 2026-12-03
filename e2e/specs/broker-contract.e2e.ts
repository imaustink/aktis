import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

import { runGoTests } from "../support/go-test.js";

/**
 * The connection-broker's routes, against the clients that call them.
 *
 * The broker and its clients — the corpus-sync worker's `HTTPSource`
 * (docs/adr/0059) and the Temporal engine's `internal/corpus` package, the
 * only retrieval client since docs/adr/0053 — agree on nothing but a
 * convention. That agreement has broken twice, both times silently, both
 * times in a release that looked complete:
 *
 *   - The sync worker's client asked for `/connections/:name/resources` after
 *     ADR 0043 moved data to `/corpora/`. Every sync request 404'd, so the
 *     write path could not list or fetch anything at all.
 *   - The retrieval prober asked for `/connections/:name/probe` for the same
 *     reason, and read the 404 as a DENIAL, so retrieval answered "No passages
 *     matched" — indistinguishable from an empty corpus.
 *
 * Both survived a full unit suite, because the unit tests asserted the URL each
 * client BUILT. The broker is now Go too (internal/broker, docs/adr/0063), so
 * the two halves meet in one module and the agreement is checked IN-PROCESS:
 * the broker's own tests drive corpus-sync's real `HTTPSource` against the
 * real server, and request every route the engine calls the way it calls them.
 * This spec does not re-implement those checks. It runs them by name and
 * requires each to PASS, so deleting or renaming one turns this red rather
 * than quietly dropping the coverage this spec exists for.
 *
 * Like `rbac-parity`, this needs NO cluster and NO credentials — the drivers
 * are fakes and the question is purely whether the two halves of this repo
 * agree. It should turn red in seconds on a laptop rather than after a deploy,
 * which is why it runs in CI while the cluster specs do not. Needs `go` on PATH.
 */

const MODULE = "orchestrator/engines/temporal";

describe("the broker serves the routes its Go clients call", () => {
  // TestCorpusSyncReadsThisBroker: corpus-sync's HTTPSource lists and fetches
  // through the real server, and a wrong sync token reads as the worker's
  // misconfiguration, never as "the resource is inaccessible".
  //
  // TestBrokerServer: probes spend the CALLER's token rather than the
  // corpus's; a missing corpus is 404, never the 403 that means a denial;
  // documents are read as the caller, without the scope; a sync worker is
  // refused the user-read routes, and so is the orchestrator with no caller
  // to act as.
  //
  // TestLiveSearch: search runs with the caller's token, bounded by the
  // corpus scope, never reaches the ingestion credential, and is refused to
  // an orchestrator with no caller.
  it("in-process, against corpus-sync's real client", () => {
    runGoTests({
      module: MODULE,
      pkg: "./internal/broker/server",
      pattern: "^(TestCorpusSyncReadsThisBroker|TestBrokerServer|TestLiveSearch)$",
      mustPass: ["TestCorpusSyncReadsThisBroker", "TestBrokerServer", "TestLiveSearch"],
    });
  }, 300_000);
});

/**
 * Webhook delivery, end to end through the real server and the REAL Slack
 * driver's signature check.
 *
 * The only entry point a STRANGER can reach: it is authenticated by the
 * provider's signature rather than by any token of ours, so the signature is
 * the whole boundary between the internet and a broker that spends a client's
 * credential on demand.
 *
 * The fan-out is the other half. A provider signs and delivers per
 * integration, so one delivery reaches however many Corpora cover what
 * changed (ADR 0043 §4) — and must never reach a Corpus on a different
 * Connection, even when the channel id happens to match. The broker's own
 * TestWebhookFanOut covers that routing with a stand-in parser; this is the
 * one place the real Slack verification sits in front of it.
 */
describe("webhook delivery", () => {
  // Fans one delivery out to every Corpus covering the channel and never
  // across Connections; leaves other channels' Corpora alone; refuses a forged
  // signature, a replayed delivery and a body re-serialised after signing
  // (401, nothing scheduled); answers a URL-verification handshake and an
  // event about an unindexed channel with 200, not acted; refuses a
  // Connection with no signing secret.
  it("verifies Slack's signature and fans out by Connection and channel", () => {
    runGoTests({
      module: MODULE,
      pkg: "./internal/broker/drivers/slack",
      pattern: "^TestWebhookDeliveryThroughBroker$",
      mustPass: ["TestWebhookDeliveryThroughBroker"],
    });
  }, 300_000);
});

/**
 * The Go engine's prober paths, read from source.
 *
 * Crude on purpose. The alternative to checking the string is not checking it,
 * and this exact string is what broke: `internal/corpus/broker.go` is the
 * retrieval prober and has to agree with the broker's routes, with nothing
 * between them but a convention nobody is reminded of.
 */
describe("the Go engine addresses the same routes", () => {
  const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
  const brokerGo = readFileSync(
    join(repoRoot, "orchestrator/engines/temporal/internal/corpus/broker.go"),
    "utf8",
  );

  it("probes /corpora/, not /connections/", () => {
    expect(brokerGo).toContain('"/corpora/"');
    // `/connections/` is webhooks only, and the Go prober never delivers one.
    expect(brokerGo).not.toContain('"/connections/"');
  });

  it("treats only 403 as a denial", () => {
    // StatusNotFound appearing beside StatusForbidden is how the silent drain
    // was written the first time.
    const denialLine = brokerGo
      .split("\n")
      .find((line) => line.includes("StatusForbidden"));
    expect(denialLine).toBeDefined();
    expect(denialLine).not.toContain("StatusNotFound");
  });
});
