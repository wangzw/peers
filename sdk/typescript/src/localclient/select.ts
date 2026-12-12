/**
 * The Broker selection order: a user Broker of this account when one answers,
 * otherwise the system Broker when this account may use it.
 */

import { dirname, join } from "node:path";

import { BrokerUnavailableError } from "../errors.js";
import { accountLockHeld } from "../native.js";
import { probePath, type Kind, type ProbeInfo } from "./check.js";
import {
  defaultLstat,
  realPaths,
  runGetconf,
  socketPath,
  userSocketCandidates,
  type Lstat,
  type Paths,
  type RunGetconf,
} from "./runtimeDir.js";
import { NO_BROKER, selectionMismatch, unavailable } from "./texts.js";

/** A selected Broker socket and its kind. */
export interface Target {
  /** The local socket path. */
  path: string;
  /** The kind of Broker the socket belongs to. */
  kind: Kind;
}

/** The waits before the probes that retry a refused system socket. */
export const SYSTEM_RETRY_WAITS_MS: readonly number[] = [250, 500, 1000, 2000, 4000];

/** How long a refused system socket is retried in all. */
export const SYSTEM_RETRY_DEADLINE_MS = 10000;

/** Probes one candidate socket and reads the answering account. */
export type Probe = (path: string, kind: Kind, euid: number) => Promise<ProbeInfo>;

/** Waits `ms` milliseconds, ending at once when `signal` aborts. */
export type Sleep = (ms: number, signal?: AbortSignal) => Promise<void>;

/** Reports whether the account lock in `runtimeDir` is held by this account. */
export type LockHeld = (runtimeDir: string, euid: number) => boolean;

/** The seams a selection reads; the defaults are the real host's functions. */
export interface SelectOptions {
  /** The caller's effective uid, which the connector passes from `process.geteuid()`. */
  euid: number;
  /** Ends the selection when it aborts; it rejects with the signal's reason. */
  signal?: AbortSignal;
  /** The platform whose default paths are read. */
  platform?: NodeJS.Platform;
  /** The platform's fixed paths; defaults to the real ones. */
  paths?: Paths;
  /** Reads a path's metadata without following a symbolic link. */
  lstat?: Lstat;
  /** Asks macOS for the per-user temporary directory. */
  getconf?: RunGetconf;
  /** Probes one candidate socket. */
  probe?: Probe;
  /** Waits before a retry. */
  sleep?: Sleep;
  /** Reports whether the account lock in a runtime directory is held. */
  lockHeld?: LockHeld;
}

/**
 * Returns the first target of the selection order that holds. It rejects with a
 * `BrokerUnavailableError` when no Broker answers, when this account may not
 * connect to the system socket, or when a socket is answered by an account that
 * may not serve it.
 */
export async function select(options: SelectOptions): Promise<Target> {
  try {
    return await findTarget(options);
  } catch (err) {
    if (options.signal?.aborted === true) {
      throw options.signal.reason;
    }
    if (err instanceof BrokerUnavailableError) {
      throw err;
    }
    const cause = err instanceof Error ? err.message : String(err);
    throw new BrokerUnavailableError("unavailable", unavailable(cause));
  }
}

/** Settles as `promise` does, rejecting with `signal.reason` when it aborts. */
function abortable<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (signal === undefined) {
    return promise;
  }
  if (signal.aborted) {
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => {
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

async function findTarget(options: SelectOptions): Promise<Target> {
  const euid = options.euid;
  const signal = options.signal;
  const platform = options.platform ?? process.platform;
  const paths = options.paths ?? realPaths(platform, options.getconf ?? runGetconf);
  const lstat = options.lstat ?? defaultLstat;
  const probe = options.probe ?? ((path, kind, caller) => probePath(path, kind, caller));
  const sleep = options.sleep ?? defaultSleep;
  const lockHeld = options.lockHeld ?? defaultLockHeld;

  const sockets = await abortable(userSocketCandidates(euid, paths, lstat), signal);
  const usable: string[] = [];
  let wrong: { path: string; uid: number } | undefined;
  for (const path of sockets) {
    const info = await abortable(probe(path, "user", euid), signal);
    if (info.outcome === "ok") {
      usable.push(path);
    } else if (info.outcome === "wrong_peer" && wrong === undefined) {
      wrong = { path, uid: info.peerUid ?? 0 };
    }
  }
  if (usable.length > 0) {
    return { path: liveUserSocket(usable, euid, lockHeld), kind: "user" };
  }
  if (wrong !== undefined) {
    throw new BrokerUnavailableError(
      "unavailable",
      selectionMismatch("user", wrong.path, wrong.uid, euid),
    );
  }
  if (euid === 0) {
    throw noBroker();
  }
  const systemSocket = socketPath(paths.systemRuntimeDir());
  if (await probeSystemWithRetry(probe, sleep, systemSocket, euid, signal)) {
    return { path: systemSocket, kind: "system" };
  }
  throw noBroker();
}

function liveUserSocket(paths: string[], euid: number, lockHeld: LockHeld): string {
  if (paths.length === 1) {
    return paths[0]!;
  }
  const held = paths.filter((path) => lockHeld(dirname(path), euid));
  return held.length === 1 ? held[0]! : paths[0]!;
}

async function probeSystemWithRetry(
  probe: Probe,
  sleep: Sleep,
  path: string,
  euid: number,
  signal: AbortSignal | undefined,
): Promise<boolean> {
  const first = await abortable(probe(path, "system", euid), signal);
  switch (first.outcome) {
    case "ok":
      return true;
    case "wrong_peer":
      throw systemMismatch(path, first.peerUid ?? 0, euid);
    case "denied":
      throw noBroker();
    case "refused":
      break;
    default:
      return false;
  }

  let waited = 0;
  for (const delay of SYSTEM_RETRY_WAITS_MS) {
    await abortable(sleep(delay, signal), signal);
    waited += delay;
    const info = await abortable(probe(path, "system", euid), signal);
    if (info.outcome === "ok") {
      return true;
    }
    if (info.outcome === "wrong_peer") {
      throw systemMismatch(path, info.peerUid ?? 0, euid);
    }
  }
  const rest = SYSTEM_RETRY_DEADLINE_MS - waited;
  if (rest > 0) {
    await abortable(sleep(rest, signal), signal);
    const info = await abortable(probe(path, "system", euid), signal);
    if (info.outcome === "ok") {
      return true;
    }
    if (info.outcome === "wrong_peer") {
      throw systemMismatch(path, info.peerUid ?? 0, euid);
    }
  }
  return false;
}

function systemMismatch(path: string, uid: number, euid: number): BrokerUnavailableError {
  return new BrokerUnavailableError("unavailable", selectionMismatch("system", path, uid, euid));
}

function noBroker(): BrokerUnavailableError {
  return new BrokerUnavailableError("no_broker", NO_BROKER);
}

function defaultSleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal === undefined) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
  if (signal.aborted) {
    return Promise.reject(signal.reason);
  }
  return new Promise((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

function defaultLockHeld(runtimeDir: string, euid: number): boolean {
  return accountLockHeld(join(runtimeDir, "broker.lock"), euid);
}
