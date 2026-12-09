/**
 * Best-effort redaction for anything that might be surfaced in progress/error
 * messages. Fastmail's error text could echo back part of a request (and an
 * OAuth bearer token has no reliable prefix to key on), so generic
 * `Bearer`/`token ` credential patterns and Fastmail API-token-shaped strings
 * (`fmu1-...`) are stripped before anything leaves this process -- same
 * discipline as every other tool in this repo (docs/security.md, "Secret
 * handling").
 */
const SECRET_PATTERNS: RegExp[] = [
  /Bearer\s+[A-Za-z0-9._~+/-]{16,}=*/gi,
  /token\s+[A-Za-z0-9._~+/-]{16,}=*/gi,
  /\bfm[a-z]\d-[A-Za-z0-9-]{16,}/g,
];

export function redact(input: string): string {
  let out = input;
  for (const pattern of SECRET_PATTERNS) {
    out = out.replace(pattern, "[REDACTED]");
  }
  return out;
}

/** Redact, then truncate a string for safe logging. */
export function clip(input: string, max = 4000): string {
  const redacted = redact(input);
  return redacted.length > max ? `${redacted.slice(0, max)}…` : redacted;
}
