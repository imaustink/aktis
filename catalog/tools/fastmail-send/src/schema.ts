import { z } from "zod";

/**
 * Pipeline stages surfaced in `progress` events (see docs/messaging.md).
 */
export type Stage = "validate" | "session" | "lookup" | "submit";

/**
 * Failure taxonomy for `failed` events. Mirrors the process exit codes in
 * index.ts so the parent orchestrator can branch on failure class regardless
 * of which transport delivered the event.
 *  - `usage`         -- no/blank input, or missing config (no FASTMAIL_TOKEN).
 *  - `invalid_input` -- the JSON input did not match the schema, or `from` is
 *                       not one of the caller's own sending identities.
 *  - `auth`          -- Fastmail rejected the token (401/403) or it lacks the
 *                       JMAP mail/submission scopes. The user should re-link
 *                       Fastmail on the Connections page.
 *  - `jmap_error`    -- Fastmail refused the request (a JMAP method error or a
 *                       SetError such as forbiddenFrom / invalidRecipients).
 *  - `transient`     -- 429, 5xx, rate limit, timeout or network failure.
 *  - `general`       -- anything else (unexpected error).
 */
export type ErrorCode = "usage" | "invalid_input" | "auth" | "jmap_error" | "transient" | "general";

/** A parsed mailbox: an RFC 5322 addr-spec plus an optional display name. */
export interface Address {
  name: string | null;
  email: string;
}

export const MAX_RECIPIENTS = 50;
export const MAX_SUBJECT_CHARS = 998;
export const MAX_BODY_BYTES = 200 * 1024;
export const MAX_HTML_BYTES = 500 * 1024;

// ─── Address syntax ───────────────────────────────────────────────────────────

/** Any C0 control (CR, LF, NUL, ...) or DEL. Rejected anywhere in a header value. */
const CONTROL = /[\u0000-\u001f\u007f]/;
/** Like CONTROL, but TAB is allowed (it is legal folding whitespace in a Subject). */
const CONTROL_EXCEPT_TAB = /[\u0000-\u0008\u000a-\u001f\u007f]/;

// RFC 5322 dot-atom local part (no quoted-string local parts: they are vanishingly
// rare and a common smuggling vector) and an LDH hostname with a TLD of letters
// (or an xn-- IDN TLD). No IP-literal domains.
const LOCAL_PART = /^[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+(\.[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+)*$/;
const DOMAIN = /^([A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+([A-Za-z]{2,63}|xn--[A-Za-z0-9-]{1,59})$/;

/** True when `s` is a plain addr-spec this tool will accept (`local@domain`). */
export function isEmailAddress(s: string): boolean {
  if (s.length > 254 || CONTROL.test(s)) return false;
  const at = s.lastIndexOf("@");
  if (at <= 0 || at === s.length - 1) return false;
  const local = s.slice(0, at);
  const domain = s.slice(at + 1);
  return local.length <= 64 && LOCAL_PART.test(local) && DOMAIN.test(domain);
}

/**
 * Parses `addr@example.com` or `Display Name <addr@example.com>` (the name may
 * be double-quoted). Returns null on anything else. Display names may not
 * contain `<`, `>`, `"`, `\` or control characters, so a name can never smuggle
 * a second address or a header break.
 */
export function parseAddress(raw: string): Address | null {
  if (CONTROL.test(raw)) return null;
  const s = raw.trim();
  const angle = /^(.*?)\s*<([^<>]+)>$/.exec(s);
  if (!angle) {
    return isEmailAddress(s) ? { name: null, email: s } : null;
  }
  let name = angle[1]!.trim();
  const email = angle[2]!.trim();
  if (!isEmailAddress(email)) return null;
  if (name.length >= 2 && name.startsWith('"') && name.endsWith('"')) {
    name = name.slice(1, -1).trim();
  }
  if (/[<>"\\]/.test(name) || name.length > 200) return null;
  return { name: name === "" ? null : name, email };
}

const addressString = z
  .string()
  .max(512)
  .transform((s, ctx) => {
    const parsed = parseAddress(s);
    if (!parsed) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: `not a valid email address (use "addr@example.com" or "Name <addr@example.com>", no line breaks): ${JSON.stringify(s.slice(0, 80))}`,
      });
      return z.NEVER;
    }
    return parsed;
  });

const addressList = z.array(addressString).max(MAX_RECIPIENTS);

function byteLength(max: number, label: string) {
  return z
    .string()
    .refine((s) => Buffer.byteLength(s, "utf8") <= max, `${label} must be at most ${max} bytes`);
}

// ─── Input ────────────────────────────────────────────────────────────────────

/**
 * The tool's single JSON input. `.strict()` everywhere: an unknown key is an
 * error, not silently ignored, so a caller can never think it set (say) a
 * `replyTo` or `headers` that this tool does not support.
 */
export const SendInputSchema = z
  .object({
    /** "send" (default) submits the message; "draft" only saves it to Drafts. */
    action: z.enum(["send", "draft"]).default("send"),
    to: addressList.min(1, "to must list at least one recipient"),
    cc: addressList.optional(),
    bcc: addressList.optional(),
    subject: z
      .string()
      .min(1, "subject must not be empty")
      .max(MAX_SUBJECT_CHARS)
      .refine((s) => !CONTROL_EXCEPT_TAB.test(s), "subject must not contain line breaks or control characters"),
    /** Plain-text body. */
    body: byteLength(MAX_BODY_BYTES, "body"),
    /** Optional HTML alternative; when present the message is multipart/alternative. */
    html: byteLength(MAX_HTML_BYTES, "html").optional(),
    /** Must be one of the caller's own Fastmail sending identities (checked against Identity/get). */
    from: z
      .string()
      .max(254)
      .refine(isEmailAddress, "from must be a plain email address (addr@example.com)")
      .optional(),
    /** Message-ID being replied to, angle brackets included, e.g. "<abc@example.com>". */
    inReplyTo: z
      .string()
      .max(MAX_SUBJECT_CHARS)
      .regex(/^<[^<>\s@]+@[^<>\s@]+>$/, 'inReplyTo must be a Message-ID like "<id@example.com>"')
      .optional(),
  })
  .strict()
  .superRefine((v, ctx) => {
    const total = v.to.length + (v.cc?.length ?? 0) + (v.bcc?.length ?? 0);
    if (total > MAX_RECIPIENTS) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: `at most ${MAX_RECIPIENTS} recipients in total across to/cc/bcc (got ${total})`,
      });
    }
  });

export type SendInput = z.output<typeof SendInputSchema>;
