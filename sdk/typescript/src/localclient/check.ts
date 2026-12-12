/**
 * The account check: whether an effective uid may answer a Broker's local
 * socket.
 */

import { closeSync } from "node:fs";

import { BrokerUnavailableError } from "../errors.js";
import { connectChecked, type PeerCredentials } from "../native.js";
import { mismatchText, peerAccountText } from "./texts.js";

/** The kind of Broker a target names. */
export type Kind = "user" | "system";

/** What a connection to a candidate socket found. */
export type ProbeOutcome = "ok" | "missing" | "refused" | "denied" | "other" | "wrong_peer";

/** The outcome of one probe and, when it connected, the uid that answered. */
export interface ProbeInfo {
  /** What the connection found. */
  outcome: ProbeOutcome;
  /** The answering uid; set only for `ok` and `wrong_peer`. */
  peerUid?: number;
}

/** A selection probe is bounded at one second. */
export const PROBE_TIMEOUT_MS = 1000;

/**
 * Returns the error for an account that may not serve the socket of `kind`, or
 * undefined when it may. A user socket needs `callerEuid`; a system socket
 * needs uid 0.
 */
export function checkAccount(
  kind: Kind,
  path: string,
  uid: number,
  callerEuid: number,
): BrokerUnavailableError | undefined {
  const allowed = kind === "system" ? uid === 0 : uid === callerEuid;
  if (allowed) {
    return undefined;
  }
  return new BrokerUnavailableError("unavailable", mismatchText(kind, path, uid, callerEuid));
}

/**
 * Returns the error for a connected socket answered by an account other than
 * `callerEuid` or root, or undefined when it may serve. The same check applies
 * to a user and a system target.
 */
export function checkConnectionAccount(
  path: string,
  uid: number,
  callerEuid: number,
): BrokerUnavailableError | undefined {
  if (uid === callerEuid || uid === 0) {
    return undefined;
  }
  return new BrokerUnavailableError("unavailable", peerAccountText(path, uid, callerEuid));
}

/** Maps a connect error, whose `code` is the errno name, to a probe outcome. */
export function classifyConnectError(err: unknown): ProbeOutcome {
  const code = (err as { code?: unknown }).code;
  switch (code) {
    case "ENOENT":
    case "ENOTDIR":
      return "missing";
    case "ECONNREFUSED":
    case "ENOTSOCK":
      return "refused";
    case "EACCES":
    case "EPERM":
      return "denied";
    default:
      return "other";
  }
}

/** Connects `path` within `timeoutMs`; a seam for tests. */
export type Connect = (path: string, timeoutMs: number) => Promise<PeerCredentials>;

/**
 * Connects `path` within the probe bound, checks the answering account for
 * `kind`, and closes the descriptor without writing. It never rejects.
 */
export async function probePath(
  path: string,
  kind: Kind,
  callerEuid: number,
  connect: Connect = connectChecked,
): Promise<ProbeInfo> {
  let credentials: PeerCredentials;
  try {
    credentials = await connect(path, PROBE_TIMEOUT_MS);
  } catch (err) {
    return { outcome: classifyConnectError(err) };
  }
  try {
    const failure = checkAccount(kind, path, credentials.uid, callerEuid);
    return failure === undefined
      ? { outcome: "ok", peerUid: credentials.uid }
      : { outcome: "wrong_peer", peerUid: credentials.uid };
  } finally {
    try {
      closeSync(credentials.fd);
    } catch {
      // A descriptor that is already closed needs no second close.
    }
  }
}
