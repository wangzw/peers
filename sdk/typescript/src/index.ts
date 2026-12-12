import { createRequire } from "node:module";

export { Code } from "./status.js";
export type { Direction, Outcome, Phase, Status } from "./status.js";
export {
  AmbiguousError,
  BrokerDegradedError,
  BrokerError,
  BrokerOfflineError,
  BrokerUnavailableError,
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
