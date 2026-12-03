import { afterAll, beforeAll, describe, it } from "vitest";
import { startFake, type FakeProvider } from "../support/fake-provider.js";
import { runGoTests } from "../support/go-test.js";

/**
 * The fake Drive, driven by the REAL Drive driver.
 *
 * Every behaviour pinned here was found broken against a live Drive, and each
 * failed the same way: the corpus quietly held less than it claimed, with
 * nothing anywhere reporting a problem.
 *
 *   - listing one level while the corpus is recursive (two of two nested
 *     documents missing)
 *   - skipping every shortcut, of which a real Drive had 54, all pointing at
 *     ordinary Docs
 *   - keying a shortcut on its own version, which never changes when the
 *     target is edited
 *   - dropping PDFs entirely
 *
 * The driver is Go (internal/broker/drivers/gdrive, docs/adr/0063), so this
 * spec runs the fake out of the manifest the cluster deploys and the Go tests
 * `TestE2EFakeGDrive*` drive the real driver against it (FAKE_GDRIVE_ORIGIN).
 * Each must PASS; one that skips because the origin did not arrive fails here.
 *
 * Needs no cluster and no credentials; needs `go` on PATH, and for the PDF
 * check poppler's `pdftotext` (the broker image's extractor: `brew install
 * poppler` / `apt-get install poppler-utils`).
 */

let fake: FakeProvider;

beforeAll(async () => {
  fake = await startFake("fake-gdrive.yaml");
});

afterAll(() => fake?.stop());

/** One Go test, against the fake (its own process, so blocking is harmless). */
const goTest = (name: string) =>
  runGoTests({
    module: "orchestrator/engines/temporal",
    pkg: "./internal/broker/drivers/gdrive",
    pattern: `^${name}$`,
    mustPass: [name],
    env: { FAKE_GDRIVE_ORIGIN: fake.origin },
  });

describe("the fake Drive, driven by the real driver", () => {
  // Reaches a file in a SUBFOLDER; indexes a shortcut to a document under the
  // SHORTCUT's id with the TARGET's version; skips a shortcut to something
  // unindexable; leaves another folder's files alone.
  it("lists recursively, shortcuts followed and keyed correctly", () => {
    goTest("TestE2EFakeGDriveListing");
  }, 300_000);

  // Exports a Google-native document; reads a shortcut's TARGET; refuses a
  // file outside the corpus's folder (the parent walk, since the query
  // cannot express it).
  it("fetches exports and shortcut targets, inside the folder only", () => {
    goTest("TestE2EFakeGDriveFetching");
  }, 300_000);

  // The one path with a parser behind it, and silently dropped before it
  // existed: a REAL PDF through pdftotext. The phrase alone proves nothing (a
  // raw download contains it too), so the test also requires the PDF
  // structure to be gone. Fails, rather than skips, without pdftotext.
  it("extracts text from a PDF", () => {
    goTest("TestE2EFakeGDrivePDF");
  }, 300_000);

  // A file this caller can open is allowed; one they cannot is refused though
  // the corpus indexed it; the same file is allowed for a caller who can; the
  // service credential is refused outright.
  it("probes per caller, with two identities", () => {
    goTest("TestE2EFakeGDriveProbe");
  }, 300_000);

  // Bounded to the corpus's folder ("deploys" is in another client's folder
  // too); reaches a nested file the query alone cannot express; bounded by
  // the caller as well as the folder.
  it("bounds live lookup to the folder tree and the caller", () => {
    goTest("TestE2EFakeGDriveLiveLookup");
  }, 300_000);

  // Reads OUTSIDE the corpus scope, bounded only by identity (docs/adr/0040),
  // and still refuses a file the caller cannot open.
  it("reads as the user, bounded by identity rather than scope", () => {
    goTest("TestE2EFakeGDriveUserRead");
  }, 300_000);
});
