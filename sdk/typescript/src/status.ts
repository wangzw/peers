/**
 * The SDK's phase, status, outcome and direction values, the error codes, and
 * their conversions to and from the local interface's enums.
 */

import {
  AgentStatus,
  DeliveryOutcome,
  ErrorCode,
  NotRegisteredReason,
  RelayFailureReason,
} from "./gen/pkg/peers/localpb/local_pb.js";

/** What a handler decided about a delivery. */
export type Outcome = "accepted" | "not_accepted" | "uncertain";

/** The phase of one agent. */
export type Phase = "connecting" | "waiting" | "registered" | "refused" | "closed";

/** An agent's reported status; `"unset"` declares no status at all. */
export type Status = "unset" | "unknown" | "idle" | "busy" | "waiting" | "shell";

/** Whether a record describes a delivery or a send. */
export type Direction = "incoming" | "outgoing";

/**
 * The number of each local interface error code, named as the matching
 * `<CodeName>Error` class is.
 */
export const Code = {
  Unspecified: 0,
  InvalidArgument: 1,
  TooLarge: 2,
  NotFound: 3,
  Ambiguous: 4,
  NotVisible: 5,
  PeerUnreachable: 6,
  InboxUnwritable: 7,
  DeliveryUnknown: 8,
  PairingRejected: 9,
  PermissionDenied: 11,
  NotRegistered: 12,
  VersionMismatch: 13,
  QuotaExceeded: 14,
  Internal: 15,
  BrokerOffline: 18,
  BrokerDegraded: 19,
  RelayFailed: 20,
  ConnectionLost: 21,
  Refused: 22,
  Busy: 23,
} as const;

/**
 * Returns the members of a generated enum as a map from each number to its
 * name, lowercased, ignoring the reverse entries TypeScript enums carry.
 */
function enumNames(values: object): ReadonlyMap<number, string> {
  const names = new Map<number, string>();
  for (const [name, value] of Object.entries(values)) {
    if (typeof value === "number") {
      names.set(value, name.toLowerCase());
    }
  }
  return names;
}

const codeNames = enumNames(ErrorCode);
const notRegisteredReasonNames = enumNames(NotRegisteredReason);
const relayFailureReasonNames = enumNames(RelayFailureReason);

/**
 * Returns a code's name as the local interface spells it after `ERROR_CODE_`,
 * lowercased, or its decimal number when no error code has it.
 */
export function codeName(code: number): string {
  return codeNames.get(code) ?? String(code);
}

/**
 * Returns the status a wire status names: an absent value is `"unset"` and
 * `AGENT_STATUS_UNSPECIFIED` or a number with no status is `"unknown"`.
 */
export function statusFromProto(value: number | undefined): Status {
  switch (value) {
    case undefined:
      return "unset";
    case AgentStatus.IDLE:
      return "idle";
    case AgentStatus.BUSY:
      return "busy";
    case AgentStatus.WAITING:
      return "waiting";
    case AgentStatus.SHELL:
      return "shell";
    default:
      return "unknown";
  }
}

/**
 * Returns the wire status a status stated at registration carries, or
 * `undefined` for `"unset"`, which states none.
 */
export function registrationStatus(status: Status): AgentStatus | undefined {
  return status === "unset" ? undefined : reportStatus(status);
}

/**
 * Returns the wire status a status a program reports carries; `"unset"` and
 * `"unknown"` both report `AGENT_STATUS_UNSPECIFIED`.
 */
export function reportStatus(status: Status): AgentStatus {
  switch (status) {
    case "idle":
      return AgentStatus.IDLE;
    case "busy":
      return AgentStatus.BUSY;
    case "waiting":
      return AgentStatus.WAITING;
    case "shell":
      return AgentStatus.SHELL;
    default:
      return AgentStatus.UNSPECIFIED;
  }
}

/** Returns the wire value of a handler's outcome; an unknown outcome is uncertain. */
export function outcomeToProto(outcome: Outcome): DeliveryOutcome {
  switch (outcome) {
    case "accepted":
      return DeliveryOutcome.ACCEPTED;
    case "not_accepted":
      return DeliveryOutcome.NOT_ACCEPTED;
    default:
      return DeliveryOutcome.UNCERTAIN;
  }
}

/**
 * Returns a `not_registered` reason as the local interface spells it after
 * `NOT_REGISTERED_REASON_`, lowercased; unspecified is empty and an unknown
 * number renders as its decimal value.
 */
export function reasonName(value: number): string {
  if (value === NotRegisteredReason.UNSPECIFIED) {
    return "";
  }
  return notRegisteredReasonNames.get(value) ?? String(value);
}

/**
 * Returns a relay failure reason as the local interface spells it after
 * `RELAY_FAILURE_REASON_`, lowercased; unspecified is empty and an unknown
 * number renders as its decimal value.
 */
export function relayReasonName(value: number): string {
  if (value === RelayFailureReason.UNSPECIFIED) {
    return "";
  }
  return relayFailureReasonNames.get(value) ?? String(value);
}
