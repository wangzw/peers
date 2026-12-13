/**
 * The peers native addon: it connects a Unix socket with close-on-exec, reads
 * the credentials of the process answering it, and reports whether an account
 * lock is held.
 */

import { createRequire } from "node:module";
import { dirname } from "node:path";
import { fileURLToPath } from "node:url";

/** The credentials of the process answering a Unix socket. */
export interface PeerCredentials {
  /** The descriptor of the connected socket; child processes do not inherit it. */
  fd: number;
  /** The uid of the process at the other end of the socket. */
  uid: number;
  /** The `cr_version` macOS reports, `XUCRED_VERSION`; absent on Linux. */
  version?: number;
}

/** The functions the addon exports. */
export interface NativeAddon {
  /**
   * Connects `path` within `timeoutMs`, then calls `callback` with the peer's
   * credentials or with an error whose `code` is the errno name.
   */
  connectChecked(
    path: string,
    timeoutMs: number,
    callback: (error: Error | null | undefined, credentials?: PeerCredentials) => void,
  ): void;
  /**
   * Returns whether another process holds an exclusive `flock` on `path`, which
   * must be a regular file owned by `euid` and not a symbolic link.
   */
  accountLockHeld(path: string, euid: number): boolean;
  /** Returns whether `fd` carries close-on-exec in its descriptor flags. */
  descriptorCloseOnExec(fd: number): boolean;
}

/** The host facts `loadNative` refuses on and the loader it finds the addon with. */
export interface LoadFacts {
  platform: string;
  arch: string;
  /** The glibc version the host reports; undefined when Linux runs musl. */
  glibcVersion?: string;
  /** Loads the built addon; defaults to `node-gyp-build` over the package root. */
  load?: () => unknown;
}

const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));

function defaultLoad(): unknown {
  return createRequire(import.meta.url)("node-gyp-build")(packageRoot);
}

/**
 * Returns the addon for the host `facts` describe. It throws, naming the reason,
 * on a platform other than Linux and macOS, on an architecture other than x64
 * and arm64, on Linux without glibc, and when no addon is built for the host.
 */
export function loadNative(facts: LoadFacts): NativeAddon {
  const host = `${facts.platform}-${facts.arch}`;
  if (facts.platform !== "linux" && facts.platform !== "darwin") {
    throw new Error(`@wangzw85/peers runs on Linux and macOS, not ${facts.platform}`);
  }
  if (facts.arch !== "x64" && facts.arch !== "arm64") {
    throw new Error(`@wangzw85/peers supports the x64 and arm64 architectures, not ${facts.arch}`);
  }
  if (facts.platform === "linux" && facts.glibcVersion === undefined) {
    throw new Error(`@wangzw85/peers needs glibc on Linux, and this Linux runs musl (${host})`);
  }
  try {
    return (facts.load ?? defaultLoad)() as NativeAddon;
  } catch (cause) {
    const reason = cause instanceof Error ? cause.message : String(cause);
    throw new Error(`@wangzw85/peers has no native addon for ${host}: ${reason}`, { cause });
  }
}

interface ProcessReport {
  excludeNetwork: boolean;
  getReport(): { header?: { glibcVersionRuntime?: string } };
}

function glibcVersion(): string | undefined {
  const source = process.report as unknown as ProcessReport | undefined;
  if (source === undefined) {
    return undefined;
  }
  // Without this flag, the report resolves the names of the process's open
  // network handles synchronously, which can block the event loop for seconds
  // when a program imports the SDK after opening connections.
  const previous = source.excludeNetwork;
  source.excludeNetwork = true;
  try {
    const report = source.getReport();
    return report.header?.glibcVersionRuntime;
  } finally {
    source.excludeNetwork = previous;
  }
}

const addon: NativeAddon = loadNative({
  platform: process.platform,
  arch: process.arch,
  glibcVersion: process.platform === "linux" ? glibcVersion() : undefined,
});

/**
 * Connects a Unix socket at `path` within `timeoutMs` and resolves with the
 * credentials of the process answering it. It rejects with an error whose
 * `code` is the errno name when the connection fails.
 */
export function connectChecked(path: string, timeoutMs: number): Promise<PeerCredentials> {
  return new Promise((resolve, reject) => {
    addon.connectChecked(path, timeoutMs, (error, credentials) => {
      if (error) {
        reject(error);
      } else if (credentials === undefined) {
        reject(new Error("@wangzw85/peers: the native addon returned no credentials"));
      } else {
        resolve(credentials);
      }
    });
  });
}

/**
 * Returns whether another process holds the account lock at `path`, which must
 * be a regular file owned by `euid` and not a symbolic link.
 */
export function accountLockHeld(path: string, euid: number): boolean {
  return addon.accountLockHeld(path, euid);
}

/** Returns whether `fd` carries close-on-exec in its descriptor flags. */
export function descriptorCloseOnExec(fd: number): boolean {
  return addon.descriptorCloseOnExec(fd);
}
