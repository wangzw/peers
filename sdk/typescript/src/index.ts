import { createRequire } from "node:module";

export { Client } from "./client.js";
export type { ClientOptions } from "./client.js";
export { Agent } from "./agent.js";
export type {
  AgentFilter,
  AgentInfo,
  AgentList,
  AgentOptions,
  FileEvent,
  FileEventKind,
  FileHandler,
  FileOffer,
  PublicTopic,
  SendResult,
  State,
  TopicList,
  Transfer,
  TransferList,
  TransferState,
} from "./agent.js";
export type { Handler, Message } from "./delivery.js";
export type { CallOptions, Logger, Topic } from "./topics.js";
export type { SessionReport, SessionValue } from "./session.js";
export type { Record, Store } from "./store.js";
export { Code } from "./status.js";
export type { Direction, Outcome, Phase, Status } from "./status.js";
export {
  AmbiguousError,
  BrokerDegradedError,
  BrokerError,
  BrokerOfflineError,
  BrokerUnavailableError,
  BusyError,
  ConnectionLostError,
  DeliveryUnknownError,
  InboxUnwritableError,
  InternalError,
  InvalidArgumentError,
  InvalidNameError,
  NotFoundError,
  NotRegisteredError,
  NotVisibleError,
  PairingRejectedError,
  PeersError,
  PeerUnreachableError,
  PermissionDeniedError,
  QuotaExceededError,
  RefusedError,
  RelayFailedError,
  TooLargeError,
  UnspecifiedError,
  VersionMismatchError,
} from "./errors.js";
export type { UnavailablePhase } from "./errors.js";
export { checkName } from "./names.js";

const requireJson = createRequire(import.meta.url);
const manifest = requireJson("../package.json") as { version: string };

/** The package version, read from package.json at run time. */
export const version: string = manifest.version;
