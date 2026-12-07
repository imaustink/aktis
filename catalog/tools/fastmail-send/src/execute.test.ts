import { describe, expect, it, vi } from "vitest";
import { FromNotAllowedError, buildSubmitCalls, selectIdentity, sendEmail, type Identity } from "./execute.js";
import { parseInput } from "./input.js";
import { JmapClient, JmapError, type Invocation } from "./jmap/client.js";

const SESSION_URL = "https://api.fastmail.com/jmap/session";
const API_URL = "https://api.fastmail.com/jmap/api/";

const IDENTITIES: Identity[] = [
  { id: "i-alias", name: "Alias", email: "alias@example.com" },
  { id: "i-wild", name: "Wild", email: "*@example.org" },
  { id: "i-main", name: "Me Myself", email: "me@example.com" },
];
const MAILBOXES = [
  { id: "mb-inbox", name: "Inbox", role: "inbox" },
  { id: "mb-drafts", name: "Drafts", role: "drafts" },
  { id: "mb-sent", name: "Sent", role: "sent" },
];

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

interface FakeOpts {
  capabilities?: string[];
  mailboxes?: typeof MAILBOXES;
  submit?: (calls: Invocation[]) => Response;
}

/** A fake Fastmail: session, then lookup, then submit. Records every POST body. */
function fakeFastmail(opts: FakeOpts = {}) {
  const posts: { using: string[]; methodCalls: Invocation[] }[] = [];
  const caps = opts.capabilities ?? [
    "urn:ietf:params:jmap:core",
    "urn:ietf:params:jmap:mail",
    "urn:ietf:params:jmap:submission",
  ];
  const fetchImpl = vi.fn(async (url: string, init: RequestInit) => {
    if (init.method === "GET") {
      return json({
        apiUrl: API_URL,
        username: "me@example.com",
        capabilities: Object.fromEntries(caps.map((c) => [c, {}])),
        primaryAccounts: { "urn:ietf:params:jmap:mail": "u-mail", "urn:ietf:params:jmap:submission": "u1" },
      });
    }
    expect(url).toBe(API_URL);
    const body = JSON.parse(String(init.body)) as { using: string[]; methodCalls: Invocation[] };
    posts.push(body);
    if (body.methodCalls[0]![0] === "Identity/get") {
      return json({
        methodResponses: [
          ["Identity/get", { accountId: "u1", list: IDENTITIES }, "identities"],
          ["Mailbox/get", { accountId: "u1", list: opts.mailboxes ?? MAILBOXES }, "mailboxes"],
        ],
      });
    }
    if (opts.submit) return opts.submit(body.methodCalls);
    const responses: Invocation[] = [["Email/set", { created: { d1: { id: "M123" } } }, "email"]];
    if (body.methodCalls.length > 1) {
      responses.push(["EmailSubmission/set", { created: { s1: { id: "S456" } } }, "submit"]);
      responses.push(["Email/set", { updated: { M123: null } }, "submit"]);
    }
    return json({ methodResponses: responses });
  });
  const client = new JmapClient(
    { sessionUrl: SESSION_URL, token: "tok-secret", allowedApiHosts: [], fetchTimeoutMs: 5000 },
    fetchImpl as unknown as typeof fetch,
  );
  return { client, posts, fetchImpl };
}

const input = (o: Record<string, unknown>) =>
  parseInput(JSON.stringify({ to: ["Ann <ann@example.net>"], subject: "Hello", body: "Hi Ann", ...o }));

describe("selectIdentity", () => {
  it("defaults to the identity matching the session username", () => {
    expect(selectIdentity(IDENTITIES, "ME@example.com").id).toBe("i-main");
  });

  it("falls back to the first concrete identity", () => {
    expect(selectIdentity(IDENTITIES, "other@example.com").id).toBe("i-alias");
  });

  it("matches an explicit from case-insensitively", () => {
    expect(selectIdentity(IDENTITIES, "me@example.com", "Alias@Example.com").id).toBe("i-alias");
  });

  it("rejects a from that is not one of the user's identities (including wildcard matches)", () => {
    expect(() => selectIdentity(IDENTITIES, "me@example.com", "ceo@bigcorp.com")).toThrow(FromNotAllowedError);
    expect(() => selectIdentity(IDENTITIES, "me@example.com", "x@example.org")).toThrow(/Allowed: alias@example.com, me@example.com/);
  });

  it("errors when there is no usable identity", () => {
    expect(() => selectIdentity([IDENTITIES[1]!], "me@example.com")).toThrow(JmapError);
  });
});

describe("buildSubmitCalls", () => {
  const identity = IDENTITIES[2]!;

  it("builds Email/set + EmailSubmission/set with the Drafts->Sent patch for send", () => {
    const calls = buildSubmitCalls({
      accountId: "u1",
      input: input({ cc: ["c@example.net"], bcc: ["b@example.net"], inReplyTo: "<orig@example.net>" }),
      identity,
      draftsId: "mb-drafts",
      sentId: "mb-sent",
    });
    expect(calls).toHaveLength(2);
    const [emailName, emailArgs, emailCallId] = calls[0]!;
    expect(emailName).toBe("Email/set");
    expect(emailCallId).toBe("email");
    expect(emailArgs).toEqual({
      accountId: "u1",
      create: {
        d1: {
          mailboxIds: { "mb-drafts": true },
          keywords: { $draft: true, $seen: true },
          from: [{ name: "Me Myself", email: "me@example.com" }],
          to: [{ name: "Ann", email: "ann@example.net" }],
          cc: [{ name: null, email: "c@example.net" }],
          bcc: [{ name: null, email: "b@example.net" }],
          subject: "Hello",
          bodyValues: { text: { value: "Hi Ann" } },
          textBody: [{ partId: "text", type: "text/plain" }],
          inReplyTo: ["orig@example.net"],
          references: ["orig@example.net"],
        },
      },
    });
    expect(calls[1]).toEqual([
      "EmailSubmission/set",
      {
        accountId: "u1",
        create: { s1: { identityId: "i-main", emailId: "#d1" } },
        onSuccessUpdateEmail: {
          "#s1": { "mailboxIds/mb-drafts": null, "mailboxIds/mb-sent": true, "keywords/$draft": null },
        },
      },
      "submit",
    ]);
  });

  it("adds an htmlBody part when html is given", () => {
    const [call] = buildSubmitCalls({
      accountId: "u1",
      input: input({ action: "draft", html: "<p>Hi</p>" }),
      identity,
      draftsId: "mb-drafts",
      sentId: "mb-sent",
    });
    const d1 = (call![1].create as Record<string, Record<string, unknown>>).d1!;
    expect(d1.bodyValues).toEqual({ text: { value: "Hi Ann" }, html: { value: "<p>Hi</p>" } });
    expect(d1.htmlBody).toEqual([{ partId: "html", type: "text/html" }]);
  });

  it("only creates the Email for a draft (no submission)", () => {
    const calls = buildSubmitCalls({ accountId: "u1", input: input({ action: "draft" }), identity, draftsId: "mb-drafts", sentId: "mb-sent" });
    expect(calls.map((c) => c[0])).toEqual(["Email/set"]);
  });

  it("without a Sent mailbox only clears $draft (the Email must keep a mailbox)", () => {
    const calls = buildSubmitCalls({ accountId: "u1", input: input({}), identity, draftsId: "mb-drafts", sentId: undefined });
    expect((calls[1]![1].onSuccessUpdateEmail as Record<string, unknown>)["#s1"]).toEqual({ "keywords/$draft": null });
  });

  it("refuses a draft when there is no Drafts mailbox", () => {
    expect(() =>
      buildSubmitCalls({ accountId: "u1", input: input({ action: "draft" }), identity, draftsId: undefined, sentId: "mb-sent" }),
    ).toThrow(/no Drafts mailbox/);
  });
});

describe("sendEmail", () => {
  it("sends: looks up identities/mailboxes, then submits in one request", async () => {
    const { client, posts } = fakeFastmail();
    const md = await sendEmail(client, input({ cc: ["c@example.net"] }));
    expect(posts).toHaveLength(2);
    expect(posts[0]!.using).toEqual([
      "urn:ietf:params:jmap:core",
      "urn:ietf:params:jmap:mail",
      "urn:ietf:params:jmap:submission",
    ]);
    expect(posts[0]!.methodCalls).toEqual([
      ["Identity/get", { accountId: "u1" }, "identities"],
      ["Mailbox/get", { accountId: "u1", properties: ["id", "name", "role"] }, "mailboxes"],
    ]);
    expect(posts[1]!.methodCalls.map((c) => c[0])).toEqual(["Email/set", "EmailSubmission/set"]);
    expect(md).toContain('Sent "Hello" to ann@example.net (cc: c@example.net) from me@example.com.');
    expect(md).toContain("`M123`");
    expect(md).toContain("`S456`");
    expect(md).not.toContain("tok-secret");
  });

  it("drafts: saves without submitting", async () => {
    const { client, posts } = fakeFastmail();
    const md = await sendEmail(client, input({ action: "draft", from: "alias@example.com" }));
    expect(posts[1]!.methodCalls.map((c) => c[0])).toEqual(["Email/set"]);
    expect(md).toMatch(/^Saved draft "Hello" to ann@example.net from alias@example.com\. It was NOT sent\./);
  });

  it("rejects a from outside the user's identities before anything is created", async () => {
    const { client, posts } = fakeFastmail();
    await expect(sendEmail(client, input({ from: "boss@example.com" }))).rejects.toBeInstanceOf(FromNotAllowedError);
    expect(posts).toHaveLength(1);
  });

  it("requires the submission capability on the token", async () => {
    const { client } = fakeFastmail({ capabilities: ["urn:ietf:params:jmap:core", "urn:ietf:params:jmap:mail"] });
    await expect(sendEmail(client, input({}))).rejects.toMatchObject({ kind: "auth" });
  });

  it("surfaces Email/set notCreated", async () => {
    const { client } = fakeFastmail({
      submit: () =>
        json({
          methodResponses: [
            ["Email/set", { notCreated: { d1: { type: "tooLarge", description: "max 50MB" } } }, "email"],
            ["EmailSubmission/set", { notCreated: { s1: { type: "invalidProperties" } } }, "submit"],
          ],
        }),
    });
    await expect(sendEmail(client, input({}))).rejects.toThrow(/did not create the message: tooLarge -- the message is too large -- max 50MB/);
  });

  it("surfaces EmailSubmission/set notCreated and says the message is left in Drafts", async () => {
    const { client } = fakeFastmail({
      submit: () =>
        json({
          methodResponses: [
            ["Email/set", { created: { d1: { id: "M9" } } }, "email"],
            ["EmailSubmission/set", { notCreated: { s1: { type: "invalidRecipients", invalidRecipients: ["ann@example.net"] } } }, "submit"],
          ],
        }),
    });
    const err = await sendEmail(client, input({})).catch((e: unknown) => e);
    expect(err).toMatchObject({ kind: "jmap_error" });
    expect((err as Error).message).toMatch(/did not send.*invalidRecipients.*rejected: ann@example.net.*left in Drafts \(email id M9\)/);
  });

  it("maps a rateLimit SetError to transient", async () => {
    const { client } = fakeFastmail({
      submit: () =>
        json({
          methodResponses: [
            ["Email/set", { created: { d1: { id: "M9" } } }, "email"],
            ["EmailSubmission/set", { notCreated: { s1: { type: "rateLimit" } } }, "submit"],
          ],
        }),
    });
    await expect(sendEmail(client, input({}))).rejects.toMatchObject({ kind: "transient" });
  });

  it("surfaces a method-level error", async () => {
    const { client } = fakeFastmail({
      submit: () => json({ methodResponses: [["error", { type: "invalidArguments", description: "bad" }, "email"]] }),
    });
    await expect(sendEmail(client, input({}))).rejects.toThrow(/Email\/set failed with JMAP error "invalidArguments": bad/);
  });

  it("warns that a transient failure during send may have sent anyway", async () => {
    const { client } = fakeFastmail({ submit: () => new Response("", { status: 503 }) });
    await expect(sendEmail(client, input({}))).rejects.toThrow(/may or may not have been sent/);
  });

  it("notes when the post-send move to Sent failed", async () => {
    const { client } = fakeFastmail({
      submit: () =>
        json({
          methodResponses: [
            ["Email/set", { created: { d1: { id: "M1" } } }, "email"],
            ["EmailSubmission/set", { created: { s1: { id: "S1" } } }, "submit"],
            ["Email/set", { notUpdated: { M1: { type: "invalidProperties" } } }, "submit"],
          ],
        }),
    });
    await expect(sendEmail(client, input({}))).resolves.toMatch(/could not move it from Drafts to Sent/);
  });

  it("maps a 401 on the session to auth", async () => {
    const { client, fetchImpl } = fakeFastmail();
    fetchImpl.mockResolvedValueOnce(new Response("", { status: 401 }));
    await expect(sendEmail(client, input({}))).rejects.toMatchObject({ kind: "auth" });
  });
});
