import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { runCommand, setupGitAuth } from "./git.js";
import {
  AuthorizationError,
  identityModeOf,
  RepositoryScopeError,
  isEgressPlaceholder,
  resolveDelegatedToken,
  resolveUndelegatedToken,
} from "./identityDelegation.js";
import type { SweSettings } from "./settings.js";

// Behind the egress proxy (docs/adr/0065 §5) the pod's credentials are
// placeholders the proxy swaps for real values. These pin that the SWE flow
// presents them instead of minting or embedding real tokens.

const APP = "aktis-placeholder-githubapp-a503108330782586";
const USER = "aktis-placeholder-idp-github";

function config(over: Partial<SweSettings> = {}): SweSettings {
  return {
    githubToken: USER,
    githubAppId: "1",
    githubAppPrivateKey: APP,
    githubAppInstallationId: "2",
    githubApiUrl: "https://api.github.com",
    actorLogin: "alice",
    targetRepository: "",
    ...over,
  } as SweSettings;
}

const originalFetch = globalThis.fetch;
afterEach(() => {
  globalThis.fetch = originalFetch;
});

function denyFetch(): void {
  globalThis.fetch = (async (url: RequestInfo | URL) => {
    throw new Error(`unexpected fetch: ${String(url)}`);
  }) as typeof fetch;
}

describe("egress placeholders", () => {
  it("recognises placeholders by prefix", () => {
    expect(isEgressPlaceholder(APP)).toBe(true);
    expect(isEgressPlaceholder("ghs_real")).toBe(false);
    expect(isEgressPlaceholder(undefined)).toBe(false);
  });

  it("still counts a placeholder App key as App credentials", () => {
    expect(identityModeOf(config(), undefined)).toBe("hybrid");
  });

  it("presents the App placeholder on an undelegated run instead of minting", async () => {
    denyFetch();
    expect(await resolveUndelegatedToken(config({ githubToken: "", targetRepository: "acme/widgets" }), true)).toBe(APP);
  });

  it("splits reads (user placeholder) from writes (App placeholder) without minting", async () => {
    denyFetch();
    const tokens = await resolveDelegatedToken(config({ targetRepository: "acme/widgets" }), null);
    expect(tokens).toEqual({ readToken: USER, writeToken: APP, attribution: { githubLogin: "alice" } });
  });

  it("checks a continuation's write access on the user's placeholder", async () => {
    const seen: string[] = [];
    globalThis.fetch = (async (url: RequestInfo | URL, init?: RequestInit) => {
      seen.push(`${String(url)} ${new Headers(init?.headers).get("authorization")}`);
      return new Response(JSON.stringify({ permission: "read" }), { status: 200 });
    }) as typeof fetch;
    const pinned = config({ targetRepository: "acme/widgets" });
    await expect(resolveDelegatedToken(pinned, "acme/widgets")).rejects.toBeInstanceOf(AuthorizationError);
    expect(seen).toEqual([`https://api.github.com/repos/acme/widgets/collaborators/alice/permission Bearer ${USER}`]);

    globalThis.fetch = (async () => new Response(JSON.stringify({ permission: "write" }), { status: 200 })) as typeof fetch;
    const tokens = await resolveDelegatedToken(pinned, "acme/widgets");
    expect(tokens.readToken).toBe(USER);
    expect(tokens.writeToken).toBe(APP);
  });

  it("refuses a continuation the proxy's App token wouldn't be scoped to", async () => {
    // Without a target repository the proxy mints an installation-wide token;
    // with another one, a token for that repository. Either way: no write
    // token for this continuation, and no call made.
    denyFetch();
    for (const targetRepository of ["", "acme/other"]) {
      const err = await resolveDelegatedToken(config({ targetRepository }), "acme/widgets").catch((e: unknown) => e);
      expect(err).toBeInstanceOf(RepositoryScopeError);
      expect((err as RepositoryScopeError).repo).toBe("acme/widgets");
    }
    // Case differences in owner/name are the same repository.
    globalThis.fetch = (async () => new Response(JSON.stringify({ permission: "admin" }), { status: 200 })) as typeof fetch;
    await expect(resolveDelegatedToken(config({ targetRepository: "Acme/Widgets" }), "acme/widgets")).resolves.toMatchObject({ writeToken: APP });
  });
});

// Real git: the proxy answers an unauthenticated request with the default
// credential, so placeholders must be sent up front. Pin that git resolves
// the per-credential extraHeader for fetch and push URLs.
describe("setupGitAuth with placeholders", () => {
  let home: string;
  beforeAll(async () => {
    home = mkdtempSync(join(tmpdir(), "gitproxy-"));
    mkdirSync(join(home, "repo"));
    await setupGitAuth({
      homeDir: home,
      token: USER,
      pushToken: APP,
      apiHost: "github.com",
      identity: { name: "agent[bot]", email: "1+agent[bot]@users.noreply.github.com" },
    });
  });
  afterAll(() => rmSync(home, { recursive: true, force: true }));

  const basic = (t: string) => `Authorization: Basic ${Buffer.from(`x-access-token:${t}`).toString("base64")}`;

  it("puts no credential in the URL and sends each placeholder as a header", async () => {
    const env = { ...process.env, HOME: home };
    const repo = join(home, "repo");
    await runCommand("git", ["-C", repo, "init"], { env });
    await runCommand("git", ["-C", repo, "remote", "add", "origin", "https://github.com/acme/widgets.git"], { env });
    const fetchUrl = (await runCommand("git", ["-C", repo, "ls-remote", "--get-url", "origin"], { env })).stdout.trim();
    const pushUrl = (await runCommand("git", ["-C", repo, "remote", "get-url", "--push", "origin"], { env })).stdout.trim();
    expect(fetchUrl).toBe("https://aktis-read@github.com/acme/widgets.git");
    expect(pushUrl).toBe("https://aktis-write@github.com/acme/widgets.git");

    const header = async (url: string) =>
      (await runCommand("git", ["config", "--get-urlmatch", "http.extraHeader", url], { env })).stdout.trim();
    expect(await header(fetchUrl)).toBe(basic(USER));
    expect(await header(pushUrl)).toBe(basic(APP));
  });
});
