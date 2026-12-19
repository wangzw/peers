/**
 * The SDK's error classes, the texts the SDK produces itself, and the
 * conversion of a Broker refusal to the class of its code.
 */

import { ConnectError } from "@connectrpc/connect";

import {
  ErrorCode,
  ErrorDetailSchema,
  type ErrorDetail,
} from "./gen/pkg/peers/localpb/local_pb.js";
import { Code, codeName, relayReasonName } from "./status.js";

/** The stable identifier string text of the name rule. */
export const STABLE_ID_TEXT =
  "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters";

/** The text of a session id that fails its form check. */
export const SESSION_ID_TEXT =
  "the session id must be 1 to 256 bytes of UTF-8 without control or format characters";

/** The text of an earlier session id that fails its form check. */
export const EARLIER_SESSION_ID_TEXT =
  "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters";

/** The text of a remembered session id that fails its form check. */
export const REMEMBERED_SESSION_ID_TEXT =
  "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters";

/** The text of a session report whose process id or start time is not positive. */
export const SESSION_PROCESS_TEXT =
  "the session report must give a positive process id and start time";

/** The text of a session report naming another process than the agent's own. */
export const SESSION_SAME_PROCESS_TEXT =
  "every registration of this agent must report the same process";

/** The text of registering with its session and a non-empty topic list. */
export const SESSION_TOPICS_TEXT =
  "an agent registered with its session takes its topics from the Broker; give it no topics to join";

/** The text of registering with session memory and without its session. */
export const SESSION_MEMORY_TEXT =
  "an agent registered without its session takes no session memory";

/** The text of a failed session callback, completed with its cause. */
export const SESSION_FAILED_TEXT = "the session report could not be made: {cause}";

/** The text of reporting a session on an agent registered without one. */
export const REPORT_SESSION_PLAIN_TEXT = "this agent was registered without its session";

/** The text of a registration attempted through a closed client. */
export const CLIENT_CLOSED_TEXT = "the client is closed";

/** The text of a store failure while the agent's topics load, completed with the cause. */
export const LOADING_TOPICS_TEXT = "loading the agent's topics: {cause}";

/** The text of the refusal every typed operation gives while unregistered. */
export const NOT_REGISTERED_TEXT = "the agent is not registered with the Broker";

/** The text of a topic call that names no topic and has no default topic. */
export const NO_DEFAULT_TOPIC_TEXT = "this agent has no default topic; pass a topic name";

/** The text of a topic send whose topic name is empty. */
export const EMPTY_TOPIC_NAME_TEXT = "the topic name must not be empty";

/** The text of a call that sends nothing because its signal was already aborted. */
export const SEND_NOT_MADE_TEXT = "the send was not made: {cause}";

/** The text of a listing that sends nothing because its signal was already aborted. */
export const LISTING_NOT_MADE_TEXT = "the listing was not made: {cause}";

/** The text of a send the SDK cannot know the fate of, completed with the cause. */
export const DELIVERY_UNKNOWN_TEXT =
  "the send ended without the Broker's answer, so the message may already have been delivered: {cause}";

/** The text of a Broker that answers registration as unimplemented. */
export const OLDER_BROKER_TEXT =
  "the running Broker is an older peers than this adapter; restart it with the installed peers";

/** The delivery report detail of a delivery queued past its time limit. */
export const REPORT_WAITED_TEXT = "waited past its time limit";

/** The delivery report detail of a handler that did not settle at its deadline. */
export const REPORT_TIME_LIMIT_TEXT = "time limit reached";

/** The delivery report detail of a handler that threw. */
export const REPORT_PANICKED_TEXT = "handler panicked";

/** The delivery report detail of a delivery dropped while the agent closed. */
export const REPORT_CLOSING_TEXT = "closing";

/** The base of every error the SDK produces itself. */
export class PeersError extends Error {}

/** A name the envelope rule refuses; `rule` names the first failed rule. */
export class InvalidNameError extends PeersError {
  /** The rule the name failed, as a phrase completing "the name ...". */
  readonly rule: string;

  constructor(rule: string) {
    super(`the name ${rule}`);
    this.rule = rule;
  }
}

/** Why a Broker returned no connection. */
export type UnavailablePhase = "no_broker" | "unavailable" | "rejected" | "version_mismatch";

/**
 * The Broker could not be reached, or speaks another local protocol version.
 * Its message is `detail`, followed by ". To fix it, " and `remedy` when there
 * is one.
 */
export class BrokerUnavailableError extends PeersError {
  readonly phase: UnavailablePhase;
  /** What is wrong, for the program's user. */
  readonly detail: string;
  /** What to do about it, for the program's user; empty when nothing applies. */
  readonly remedy: string;

  constructor(phase: UnavailablePhase, detail: string, remedy = "") {
    super(remedy === "" ? detail : `${detail}. To fix it, ${remedy}`);
    this.phase = phase;
    this.detail = detail;
    this.remedy = remedy;
  }
}

/** The fields of one Broker refusal. */
export interface BrokerErrorFields {
  /** The number of the local interface error code. */
  code: number;
  /** The Broker's `not_registered` reason; empty otherwise. */
  reason?: string;
  /** The Broker's own text. */
  text?: string;
  /** The fingerprint of the Broker that produced the error, in hexadecimal. */
  broker?: string;
  /** The relay failure reason, set only for `relay_failed`. */
  relayReason?: string;
}

/**
 * One Broker refusal. Its message is `<code name>: <text>`, and `text` is the
 * Broker's own text.
 */
export class BrokerError extends PeersError {
  readonly code: number;
  readonly reason: string;
  readonly text: string;
  readonly broker: string;
  readonly relayReason: string;

  constructor(fields: BrokerErrorFields) {
    const text = fields.text ?? "";
    super(`${codeName(fields.code)}: ${text}`);
    this.code = fields.code;
    this.reason = fields.reason ?? "";
    this.text = text;
    this.broker = fields.broker ?? "";
    this.relayReason = fields.relayReason ?? "";
  }
}

/** A refusal of code `unspecified`. */
export class UnspecifiedError extends BrokerError {}

/** A refusal of code `invalid_argument`. */
export class InvalidArgumentError extends BrokerError {}

/** A refusal of code `too_large`. */
export class TooLargeError extends BrokerError {}

/** A refusal of code `not_found`. */
export class NotFoundError extends BrokerError {}

/** A refusal of code `ambiguous`. */
export class AmbiguousError extends BrokerError {}

/** A refusal of code `not_visible`. */
export class NotVisibleError extends BrokerError {}

/** A refusal of code `peer_unreachable`. */
export class PeerUnreachableError extends BrokerError {}

/** A refusal of code `inbox_unwritable`. */
export class InboxUnwritableError extends BrokerError {}

/** A refusal of code `pairing_rejected`. */
export class PairingRejectedError extends BrokerError {}

/** A refusal of code `permission_denied`. */
export class PermissionDeniedError extends BrokerError {}

/** A refusal of code `not_registered`. */
export class NotRegisteredError extends BrokerError {}

/**
 * An incompatible local interface version, from the Broker or from Hello.
 * `unavailable` is the connector's error when the mismatch came from Hello,
 * whose text is then this error's message, as the Go SDK reports it.
 */
export class VersionMismatchError extends BrokerError {
  readonly unavailable?: BrokerUnavailableError;

  constructor(fields: BrokerErrorFields & { unavailable?: BrokerUnavailableError }) {
    super(fields);
    this.unavailable = fields.unavailable;
    if (fields.unavailable !== undefined) {
      this.message = fields.unavailable.message;
    }
  }
}

/** A refusal of code `quota_exceeded`. */
export class QuotaExceededError extends BrokerError {}

/** A refusal of code `internal`. */
export class InternalError extends BrokerError {}

/** A refusal of code `broker_offline`. */
export class BrokerOfflineError extends BrokerError {}

/** A refusal of code `broker_degraded`. */
export class BrokerDegradedError extends BrokerError {}

/** A refusal of code `relay_failed`. */
export class RelayFailedError extends BrokerError {}

/** A refusal of code `connection_lost`. */
export class ConnectionLostError extends BrokerError {}

/** A refusal of code `refused`. */
export class RefusedError extends BrokerError {}

/** A refusal of code `busy`. */
export class BusyError extends BrokerError {}

/**
 * A send that ended without the Broker's answer, or the Broker's refusal of
 * code `delivery_unknown`. `brokerAnswered` is false for the former, whose
 * message is the contract's delivery-unknown text without a code name.
 */
export class DeliveryUnknownError extends BrokerError {
  readonly brokerAnswered: boolean;

  constructor(fields: BrokerErrorFields & { brokerAnswered: boolean }) {
    super(fields);
    this.brokerAnswered = fields.brokerAnswered;
    if (!fields.brokerAnswered) {
      this.message = fields.text ?? "";
    }
  }
}

/** The class of each code the SDK knows; `delivery_unknown` is built separately. */
const brokerErrorClasses: ReadonlyMap<number, new (fields: BrokerErrorFields) => BrokerError> =
  new Map([
    [Code.Unspecified, UnspecifiedError],
    [Code.InvalidArgument, InvalidArgumentError],
    [Code.TooLarge, TooLargeError],
    [Code.NotFound, NotFoundError],
    [Code.Ambiguous, AmbiguousError],
    [Code.NotVisible, NotVisibleError],
    [Code.PeerUnreachable, PeerUnreachableError],
    [Code.InboxUnwritable, InboxUnwritableError],
    [Code.PairingRejected, PairingRejectedError],
    [Code.PermissionDenied, PermissionDeniedError],
    [Code.NotRegistered, NotRegisteredError],
    [Code.VersionMismatch, VersionMismatchError],
    [Code.QuotaExceeded, QuotaExceededError],
    [Code.Internal, InternalError],
    [Code.BrokerOffline, BrokerOfflineError],
    [Code.BrokerDegraded, BrokerDegradedError],
    [Code.RelayFailed, RelayFailedError],
    [Code.ConnectionLost, ConnectionLostError],
    [Code.Refused, RefusedError],
    [Code.Busy, BusyError],
  ]);

/**
 * Returns the Broker error of one wire detail, with the class of its code, or
 * a plain BrokerError when no class has that code.
 */
function brokerErrorFromDetail(detail: ErrorDetail): BrokerError {
  const code = detail.code;
  const fields: BrokerErrorFields = {
    code,
    text: detail.message,
    broker: Buffer.from(detail.originatingBrokerFingerprint).toString("hex"),
    relayReason: code === ErrorCode.RELAY_FAILED ? relayReasonName(detail.relayReason) : "",
  };
  if (code === ErrorCode.DELIVERY_UNKNOWN) {
    return new DeliveryUnknownError({ ...fields, brokerAnswered: true });
  }
  const type = brokerErrorClasses.get(code);
  return type === undefined ? new BrokerError(fields) : new type(fields);
}

/**
 * Returns the BrokerError of the ErrorDetail carried in a ConnectError's
 * details, and every other value unchanged.
 */
export function brokerErrorFrom(err: unknown): unknown {
  if (!(err instanceof ConnectError)) {
    return err;
  }
  const [detail] = err.findDetails(ErrorDetailSchema);
  return detail === undefined ? err : brokerErrorFromDetail(detail);
}

/** Returns the refusal every typed operation gives while no registration is in effect. */
export function notRegistered(): NotRegisteredError {
  return new NotRegisteredError({ code: Code.NotRegistered, text: NOT_REGISTERED_TEXT });
}

/**
 * Returns the delivery-unknown error for a send the SDK cannot know the fate
 * of; `cause` completes the contract's text.
 */
export function deliveryUnknown(cause: string): DeliveryUnknownError {
  return new DeliveryUnknownError({
    code: Code.DeliveryUnknown,
    text: DELIVERY_UNKNOWN_TEXT.replace("{cause}", () => cause),
    brokerAnswered: false,
  });
}
