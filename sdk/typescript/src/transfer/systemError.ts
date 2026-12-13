/**
 * The system's error text for a text's `<cause>`, as the C library writes it
 * for the errno with its first letter lowercased, never the runtime's own
 * message.
 */

import { constants } from "node:os";

import { nativeFileFunctions } from "../native.js";

const ERRNOS = constants.errno as unknown as Record<string, number | undefined>;

/**
 * Returns the lowercased C library text for an errno, or undefined when the
 * error carries no errno.
 */
export function systemCause(error: unknown): string | undefined {
  const errno = errnoOf(error);
  return errno === undefined ? undefined : causeForErrno(errno);
}

/** errnoOf returns the positive errno an error carries, if any. */
function errnoOf(error: unknown): number | undefined {
  if (typeof error !== "object" || error === null) {
    return undefined;
  }
  const value = error as { errno?: unknown; code?: unknown };
  if (typeof value.errno === "number" && Number.isInteger(value.errno)) {
    return Math.abs(value.errno);
  }
  if (typeof value.code === "string") {
    const named = ERRNOS[value.code];
    if (typeof named === "number") {
      return named;
    }
  }
  return undefined;
}

/** causeForErrno returns the lowercased C library text for an errno. */
export function causeForErrno(errno: number): string {
  const files = nativeFileFunctions;
  const text = files === undefined ? "" : files.strerror(errno);
  if (text === "") {
    return `errno ${errno}`;
  }
  return text.charAt(0).toLowerCase() + text.slice(1);
}
