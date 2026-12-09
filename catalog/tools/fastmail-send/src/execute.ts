import {
  CAP_CORE,
  CAP_MAIL,
  CAP_SUBMISSION,
  JmapError,
  responseFor,
  type Invocation,
  type JmapClient,
} from "./jmap/client.js";
import type { Address, SendInput } from "./schema.js";

const USING = [CAP_CORE, CAP_MAIL, CAP_SUBMISSION];

/** Raised when `from` is not one of the caller's own identities -- an `invalid_input` failure. */
export class FromNotAllowedError extends Error {}

export interface Identity {
  id: string;
  name: string;
  email: string;
}

export interface Mailbox {
  id: string;
  name: string;
  role: string | null;
}

/** Hook so index.ts can emit `progress` events between JMAP round trips. */
export type ProgressFn = (stage: "session" | "lookup" | "submit", message?: string) => Promise<void>;

/**
 * Picks the sending identity. An explicit `from` must match one of the
 * caller's own JMAP Identities exactly (case-insensitive) -- never an
 * arbitrary From. Without one: the identity whose email is the session's
 * username, else the first non-wildcard identity. Wildcard identities
 * (`*@domain`) are never selected: they don't name a concrete address.
 */
export function selectIdentity(identities: Identity[], username: string, from?: string): Identity {
  const concrete = identities.filter((i) => typeof i.email === "string" && !i.email.includes("*"));
  if (from !== undefined) {
    const want = from.toLowerCase();
    const hit = concrete.find((i) => i.email.toLowerCase() === want);
    if (!hit) {
      const known = concrete.map((i) => i.email).join(", ") || "(none)";
      throw new FromNotAllowedError(
        `from "${from}" is not one of your Fastmail sending identities. Allowed: ${known}`,
      );
    }
    return hit;
  }
  const user = username.toLowerCase();
  const chosen = concrete.find((i) => i.email.toLowerCase() === user) ?? concrete[0];
  if (!chosen) {
    throw new JmapError("jmap_error", "Your Fastmail account has no sending identity (Identity/get returned none)");
  }
  return chosen;
}

function toEmailAddresses(list: Address[] | undefined): { name: string | null; email: string }[] | undefined {
  if (!list || list.length === 0) return undefined;
  return list.map((a) => ({ name: a.name, email: a.email }));
}

/** Strips the angle brackets: JMAP's inReplyTo/references are `asMessageIds` (RFC 8621 §4.1.2.3). */
function messageId(raw: string): string {
  return raw.slice(1, -1);
}

/**
 * Builds the single step-2 request: Email/set creating the message in Drafts
 * and, for "send", EmailSubmission/set submitting it in the same round trip.
 * On successful submission `onSuccessUpdateEmail` moves it from Drafts to Sent
 * and clears `$draft`; if the account has no Sent (or no Drafts) mailbox it
 * only clears `$draft` and leaves the mailbox alone, because an Email must
 * stay in at least one mailbox.
 */
export function buildSubmitCalls(args: {
  accountId: string;
  input: SendInput;
  identity: Identity;
  draftsId: string | undefined;
  sentId: string | undefined;
}): Invocation[] {
  const { accountId, input, identity, draftsId, sentId } = args;
  const send = input.action === "send";
  const homeMailbox = draftsId ?? (send ? sentId : undefined);
  if (!homeMailbox) {
    throw new JmapError(
      "jmap_error",
      send
        ? "Your Fastmail account has neither a Drafts nor a Sent mailbox to store the message in"
        : "Your Fastmail account has no Drafts mailbox (role \"drafts\")",
    );
  }

  const email: Record<string, unknown> = {
    mailboxIds: { [homeMailbox]: true },
    keywords: { $draft: true, $seen: true },
    from: [{ name: identity.name || null, email: identity.email }],
    to: toEmailAddresses(input.to),
    subject: input.subject,
    bodyValues: {
      text: { value: input.body },
      ...(input.html !== undefined ? { html: { value: input.html } } : {}),
    },
    textBody: [{ partId: "text", type: "text/plain" }],
  };
  const cc = toEmailAddresses(input.cc);
  const bcc = toEmailAddresses(input.bcc);
  if (cc) email.cc = cc;
  if (bcc) email.bcc = bcc;
  if (input.html !== undefined) email.htmlBody = [{ partId: "html", type: "text/html" }];
  if (input.inReplyTo !== undefined) {
    email.inReplyTo = [messageId(input.inReplyTo)];
    email.references = [messageId(input.inReplyTo)];
  }

  const calls: Invocation[] = [["Email/set", { accountId, create: { d1: email } }, "email"]];
  if (send) {
    const patch: Record<string, unknown> = { "keywords/$draft": null };
    if (draftsId && sentId && draftsId !== sentId) {
      patch[`mailboxIds/${draftsId}`] = null;
      patch[`mailboxIds/${sentId}`] = true;
    }
    calls.push([
      "EmailSubmission/set",
      {
        accountId,
        create: { s1: { identityId: identity.id, emailId: "#d1" } },
        onSuccessUpdateEmail: { "#s1": patch },
      },
      "submit",
    ]);
  }
  return calls;
}

interface SetError {
  type?: string;
  description?: string;
  properties?: string[];
  invalidRecipients?: string[];
}

/** Human hints for the SetError types RFC 8620/8621 define for these two methods. */
const SET_ERROR_HINTS: Record<string, string> = {
  forbiddenFrom: "Fastmail refused the From address for this identity",
  forbiddenMailFrom: "Fastmail refused the envelope sender",
  forbiddenToSend: "this Fastmail account is not currently permitted to send (it may be over a sending limit)",
  invalidRecipients: "one or more recipient addresses were rejected",
  noRecipients: "the message has no recipients",
  tooManyRecipients: "too many recipients",
  tooLarge: "the message is too large",
  invalidEmail: "Fastmail rejected the message as invalid",
  invalidProperties: "Fastmail rejected some message properties",
  rateLimit: "Fastmail is rate-limiting sends; try again later",
  overQuota: "the Fastmail account is over its storage quota",
};

function describeSetError(err: SetError): string {
  const type = err.type ?? "unknown";
  const parts = [`${type}`];
  const hint = SET_ERROR_HINTS[type];
  if (hint) parts.push(hint);
  if (err.description) parts.push(err.description);
  if (err.invalidRecipients?.length) parts.push(`rejected: ${err.invalidRecipients.join(", ")}`);
  if (err.properties?.length) parts.push(`properties: ${err.properties.join(", ")}`);
  return parts.join(" -- ");
}

function setErrorKind(err: SetError): "transient" | "jmap_error" {
  return err.type === "rateLimit" ? "transient" : "jmap_error";
}

function createdId(args: Record<string, unknown>, key: string): string | undefined {
  const created = args.created as Record<string, { id?: unknown }> | null | undefined;
  const id = created?.[key]?.id;
  return typeof id === "string" ? id : undefined;
}

function notCreated(args: Record<string, unknown>, key: string): SetError | undefined {
  const nc = args.notCreated as Record<string, SetError> | null | undefined;
  return nc?.[key] ?? undefined;
}

function list(addresses: Address[] | undefined): string {
  return (addresses ?? []).map((a) => a.email).join(", ");
}

/**
 * Runs the whole send/draft flow -- session, identity + mailbox lookup, then
 * one Email/set (+ EmailSubmission/set) request -- and returns the Markdown
 * the tool reports as its `succeeded` result. Never includes the token.
 */
export async function sendEmail(
  client: JmapClient,
  input: SendInput,
  progress: ProgressFn = async () => {},
): Promise<string> {
  await progress("session");
  const session = await client.getSession();
  for (const cap of [CAP_MAIL, CAP_SUBMISSION]) {
    if (!(cap in session.capabilities)) {
      throw new JmapError(
        "auth",
        `The linked Fastmail token does not grant ${cap}. Re-link Fastmail on the Connections page and allow mail and sending access.`,
      );
    }
  }
  const accountId = session.primaryAccounts[CAP_SUBMISSION] ?? session.primaryAccounts[CAP_MAIL];
  if (!accountId) {
    throw new JmapError("auth", "The Fastmail session has no primary mail/submission account for this token.");
  }

  await progress("lookup", "identities and mailboxes");
  const lookup = await client.call(
    session.apiUrl,
    USING,
    [
      ["Identity/get", { accountId }, "identities"],
      ["Mailbox/get", { accountId, properties: ["id", "name", "role"] }, "mailboxes"],
    ],
    "lookup",
  );
  const identities = (responseFor(lookup, "identities", "Identity/get").list ?? []) as Identity[];
  const mailboxes = (responseFor(lookup, "mailboxes", "Mailbox/get").list ?? []) as Mailbox[];
  const identity = selectIdentity(identities, session.username, input.from);
  const draftsId = mailboxes.find((m) => m.role === "drafts")?.id;
  const sentId = mailboxes.find((m) => m.role === "sent")?.id;

  const send = input.action === "send";
  await progress("submit", send ? "sending" : "saving draft");
  const calls = buildSubmitCalls({ accountId, input, identity, draftsId, sentId });
  let responses: Invocation[];
  try {
    responses = await client.call(session.apiUrl, USING, calls, "submit");
  } catch (err) {
    if (send && err instanceof JmapError && err.kind === "transient") {
      // The request may have reached Fastmail; a blind retry could double-send.
      throw new JmapError(
        "transient",
        `${err.message} The message may or may not have been sent -- check the Sent folder before retrying.`,
        err.status,
      );
    }
    throw err;
  }

  const emailArgs = responseFor(responses, "email", "Email/set");
  const emailErr = notCreated(emailArgs, "d1");
  if (emailErr) {
    throw new JmapError(setErrorKind(emailErr), `Fastmail did not create the message: ${describeSetError(emailErr)}`);
  }
  const emailId = createdId(emailArgs, "d1");
  if (!emailId) {
    throw new JmapError("jmap_error", "Fastmail's Email/set response did not report the created message");
  }

  const fromLabel = identity.email;
  const recipients = [
    `to ${list(input.to)}`,
    input.cc?.length ? `cc: ${list(input.cc)}` : "",
    input.bcc?.length ? `bcc: ${list(input.bcc)}` : "",
  ].filter(Boolean);
  const recipientText = recipients.length > 1 ? `${recipients[0]} (${recipients.slice(1).join("; ")})` : recipients[0];

  if (!send) {
    return [
      `Saved draft "${input.subject}" ${recipientText} from ${fromLabel}. It was NOT sent.`,
      "",
      `- Email id: \`${emailId}\``,
    ].join("\n");
  }

  const subArgs = responseFor(responses, "submit", "EmailSubmission/set");
  const subErr = notCreated(subArgs, "s1");
  if (subErr) {
    throw new JmapError(
      setErrorKind(subErr),
      `Fastmail did not send the message: ${describeSetError(subErr)}. It was left in Drafts (email id ${emailId}).`,
    );
  }
  const submissionId = createdId(subArgs, "s1");
  if (!submissionId) {
    throw new JmapError("jmap_error", "Fastmail's EmailSubmission/set response did not report the submission");
  }

  const lines = [
    `Sent "${input.subject}" ${recipientText} from ${fromLabel}.`,
    "",
    `- Email id: \`${emailId}\``,
    `- Submission id: \`${submissionId}\``,
  ];
  // The implicit Email/set from onSuccessUpdateEmail shares the submission's callId.
  const moved = responses.find((r) => r[0] === "Email/set" && r[2] === "submit");
  const notUpdated = moved?.[1]?.notUpdated as Record<string, SetError> | null | undefined;
  if (notUpdated && Object.keys(notUpdated).length > 0) {
    lines.push("", "Note: the message was sent, but Fastmail could not move it from Drafts to Sent.");
  }
  return lines.join("\n");
}
