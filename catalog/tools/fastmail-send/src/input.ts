import { z } from "zod";
import { SendInputSchema, type SendInput } from "./schema.js";

/** Raised when the input isn't a valid send/draft request. Carries a user-facing message. */
export class InputError extends Error {}

function formatZodError(err: z.ZodError): string {
  return err.issues
    .map((i) => {
      const path = i.path.join(".");
      return path ? `${path}: ${i.message}` : i.message;
    })
    .join("; ");
}

/**
 * Parses and validates the tool's single-string JSON input. Throws
 * {@link InputError} with an actionable message on anything malformed, so
 * index.ts can surface it as a clean `invalid_input` failure.
 */
export function parseInput(raw: string): SendInput {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new InputError(
      'Input must be a JSON object, e.g. {"to":["a@example.com"],"subject":"Hi","body":"Hello"}',
    );
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new InputError("Input must be a JSON object");
  }
  const result = SendInputSchema.safeParse(parsed);
  if (!result.success) {
    throw new InputError(`Invalid input: ${formatZodError(result.error)}`);
  }
  return result.data;
}
