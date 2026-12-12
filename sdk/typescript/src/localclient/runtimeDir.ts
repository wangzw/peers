/**
 * The runtime directory and local socket paths the Broker selection reads.
 */

import { execFile } from "node:child_process";
import { lstatSync, type Stats } from "node:fs";
import { join } from "node:path";

/** Asking getconf for the per-user temporary directory is bounded at five seconds. */
export const GETCONF_TIMEOUT_MS = 5000;

/** Reads the metadata of `path` without following a symbolic link. */
export type Lstat = (path: string) => Stats;

/** Asks macOS for the per-user temporary directory within `timeoutMs`. */
export type RunGetconf = (timeoutMs: number) => Promise<string>;

/** The platform's fixed paths; a test supplies its own to drive a temporary tree. */
export interface Paths {
  /** The account's runtime directory before the fallback rule. */
  preferredRuntimeDir(euid: number): string;
  /** The system Broker's runtime directory. */
  systemRuntimeDir(): string;
  /** The per-account base whose `peers` child is the fallback runtime directory. */
  fallbackBase(euid: number): Promise<string>;
}

const fallbackBaseCache = new Map<number, string>();

/** Reads a path's metadata without following a symbolic link. */
export const defaultLstat: Lstat = (path) => lstatSync(path);

/** Forgets the cached getconf answers; a test calls this to isolate its host state. */
export function resetFallbackCache(): void {
  fallbackBaseCache.clear();
}

/** The system Broker's runtime directory. */
export function systemRuntimeDir(platform: NodeJS.Platform): string {
  return platform === "darwin" ? "/var/run/peers" : "/run/peers";
}

/** The account's runtime directory before the fallback rule. */
export function preferredRuntimeDir(euid: number, platform: NodeJS.Platform): string {
  return euid === 0 ? systemRuntimeDir(platform) : `/tmp/peers-${euid}`;
}

/** The local socket inside a runtime directory. */
export function socketPath(directory: string): string {
  return join(directory, "broker.sock");
}

/** Whether another account has taken `path`; a path that does not exist is not occupied. */
export function runtimeDirOccupied(path: string, euid: number, lstat: Lstat = defaultLstat): boolean {
  let info: Stats;
  try {
    info = lstat(path);
  } catch {
    return false;
  }
  if (info.isSymbolicLink() || !info.isDirectory()) {
    return true;
  }
  return info.uid !== euid;
}

/** Whether `base` may hold the fallback runtime directory: an owned, private directory. */
export function fallbackBaseUsable(base: string, euid: number, lstat: Lstat = defaultLstat): boolean {
  let info: Stats;
  try {
    info = lstat(base);
  } catch {
    return false;
  }
  if (info.isSymbolicLink() || !info.isDirectory()) {
    return false;
  }
  if (info.uid !== euid) {
    return false;
  }
  return (info.mode & 0o077) === 0;
}

/** Asks macOS for the per-user temporary directory within `timeoutMs`. */
export function runGetconf(timeoutMs: number): Promise<string> {
  return new Promise((resolve, reject) => {
    execFile(
      "/usr/bin/getconf",
      ["DARWIN_USER_TEMP_DIR"],
      { timeout: timeoutMs, encoding: "utf8" },
      (error, stdout) => {
        if (error) {
          reject(error);
          return;
        }
        const directory = stdout.trim();
        if (directory === "") {
          reject(new Error("getconf returned an empty per-user temporary directory"));
          return;
        }
        resolve(directory);
      },
    );
  });
}

/**
 * The per-account base whose `peers` child is the fallback runtime directory. A
 * successful getconf answer is kept for the process; a failure is not.
 */
export async function fallbackBase(
  euid: number,
  platform: NodeJS.Platform,
  getconf: RunGetconf = runGetconf,
): Promise<string> {
  if (platform !== "darwin") {
    return `/run/user/${euid}`;
  }
  const cached = fallbackBaseCache.get(euid);
  if (cached !== undefined) {
    return cached;
  }
  const directory = await getconf(GETCONF_TIMEOUT_MS);
  fallbackBaseCache.set(euid, directory);
  return directory;
}

/** The real platform's fixed paths. */
export function realPaths(
  platform: NodeJS.Platform,
  getconf: RunGetconf = runGetconf,
): Paths {
  return {
    preferredRuntimeDir: (euid) => preferredRuntimeDir(euid, platform),
    systemRuntimeDir: () => systemRuntimeDir(platform),
    fallbackBase: (euid) => fallbackBase(euid, platform, getconf),
  };
}

/** The account's runtime directory after the fallback rule. */
export async function runtimeDir(
  euid: number,
  paths: Paths,
  lstat: Lstat = defaultLstat,
): Promise<string> {
  const preferred = paths.preferredRuntimeDir(euid);
  if (euid === 0 || !runtimeDirOccupied(preferred, euid, lstat)) {
    return preferred;
  }
  let base: string;
  try {
    base = await paths.fallbackBase(euid);
  } catch {
    return preferred;
  }
  return fallbackBaseUsable(base, euid, lstat) ? join(base, "peers") : preferred;
}

/** The runtime directories to try, in the order the location rule names them. */
export async function runtimeDirCandidates(
  euid: number,
  paths: Paths,
  lstat: Lstat = defaultLstat,
): Promise<string[]> {
  const directories = [await runtimeDir(euid, paths, lstat)];
  if (euid === 0) {
    return directories;
  }
  const preferred = paths.preferredRuntimeDir(euid);
  if (!directories.includes(preferred)) {
    directories.push(preferred);
  }
  try {
    const fallback = join(await paths.fallbackBase(euid), "peers");
    if (!directories.includes(fallback)) {
      directories.push(fallback);
    }
  } catch {
    return directories;
  }
  return directories;
}

/** The user Broker socket paths a selection probes. */
export async function userSocketCandidates(
  euid: number,
  paths: Paths,
  lstat: Lstat = defaultLstat,
): Promise<string[]> {
  const directories = await runtimeDirCandidates(euid, paths, lstat);
  return directories.map(socketPath);
}
