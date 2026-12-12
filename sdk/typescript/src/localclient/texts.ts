/**
 * The texts the TypeScript SDK's Broker selection and connection produce.
 */

import type { Kind } from "./check.js";

/** The text when no Broker answers for this account. */
export const NO_BROKER =
  "no Broker is available for this account; if a system Broker is installed on this host, " +
  "ask the administrator to start it. Otherwise start a user Broker with `peers-broker " +
  "install`, or run `peers-broker run` in a terminal.";

/** The text of a Broker that answered the socket but closed the handshake. */
export const BROKER_REFUSED_CONNECTION =
  "the Broker is running but refused this connection; this account or the whole host may " +
  "have reached its connection limit, so retry shortly.";

/** The text of a connection that ended without the Broker's error detail. */
export const LOOP_LOST_TEXT = "the connection to the Broker was lost; reconnecting";

const SYSTEM_BROKER_UNAVAILABLE_NON_ROOT =
  "the system Broker is unavailable; ask the administrator to start it";

const SYSTEM_BROKER_UNAVAILABLE_ROOT =
  "the system Broker is unavailable; start it with `peers-broker start`";

/** The sentence for a failed attempt at this account's Broker. */
export function unavailable(reason: string): string {
  return `the Broker is unavailable: ${reason}; retrying in the background.`;
}

/** The sentence for a system Broker that cannot be reached. */
export function systemBrokerUnavailable(isRoot: boolean): string {
  return isRoot ? SYSTEM_BROKER_UNAVAILABLE_ROOT : SYSTEM_BROKER_UNAVAILABLE_NON_ROOT;
}

/** The sentence for a system socket whose call failed although it answered. */
export function systemBrokerUnresponsive(reason: string, caller: string): string {
  return (
    `the system Broker is running but is not answering: ${reason}; ${caller} retries in ` +
    "the background, and if this persists, ask the administrator to check it."
  );
}

/** The sentence for a system socket the probe could not reach. */
export function systemBrokerUnreachable(path: string, reason: string, caller: string): string {
  return `cannot reach the system Broker at ${path}: ${reason}; ${caller} retries in the background.`;
}

/** The sentence naming both local protocol versions after a mismatch. */
export function versionMismatchDetail(
  brokerVersion: number,
  caller: string,
  version: number,
): string {
  if (brokerVersion !== 0) {
    return (
      `the running Broker speaks local protocol version ${brokerVersion}; ${caller} ` +
      `speaks version ${version}`
    );
  }
  return (
    `the running Broker speaks a different local protocol version; ${caller} speaks ` +
    `version ${version}`
  );
}

/** What to restart after a version mismatch, by the target's kind. */
export function loopRemedy(kind: Kind, caller: string): string {
  if (kind === "system") {
    return (
      "ask the administrator to restart the Broker system service with the same peers " +
      `version as ${caller}; ${caller} reconnects by itself`
    );
  }
  return (
    `restart the Broker of this account with the same peers version as ${caller}, either ` +
    "with `peers-broker install` or by running `peers-broker run` in a terminal; " +
    `${caller} reconnects by itself`
  );
}

/** The path-and-uid sentence for a socket answered by the wrong account. */
export function mismatchText(
  kind: Kind,
  path: string,
  uid: number,
  callerEuid: number,
): string {
  if (kind === "system") {
    return `the system Broker socket ${path} is served by uid ${uid}, not root`;
  }
  return `the user Broker socket ${path} is served by uid ${uid}, not this account (${callerEuid})`;
}

/** The detail for a socket answered at selection by an account that may not serve it. */
export function selectionMismatch(
  kind: Kind,
  path: string,
  uid: number,
  callerEuid: number,
): string {
  const text = mismatchText(kind, path, uid, callerEuid);
  return kind === "system" ? `${text}; ${NO_BROKER}` : text;
}

/** The path-and-uid sentence for a connected socket answered by another account. */
export function peerAccountText(path: string, uid: number, callerEuid: number): string {
  return (
    `the Broker socket ${path} is served by uid ${uid}, not this account (${callerEuid}) or root`
  );
}

/** The sentence for a connected socket whose peer credentials could not be read. */
export function peerCredentialsText(path: string, cause: string): string {
  return `cannot read the peer credentials of ${path}: ${cause}`;
}
