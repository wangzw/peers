/**
 * The never-send check of the sending engine: whether a file's given path, its
 * directory-resolved path, its resolved path, or another hard link of it falls
 * under a never-send entry. It is the counterpart of the Go engine's check in
 * OpenSource.
 */

import { lstatSync, readFileSync, readdirSync, realpathSync } from "node:fs";
import { homedir, userInfo } from "node:os";
import { isAbsolute, join } from "node:path";

import type { Logger } from "../topics.js";
import { isWithin, utf8 } from "./bytes.js";

/** The most regular files the hard-link walk visits. */
export const HARD_LINK_WALK_BOUND = 10_000;

/** One account the account database lists. */
export interface AccountHome {
  /** The account's name. */
  name: string;
  /** The account's home directory. */
  home: string;
}

/** How a test replaces the account database listing, the /Users listing and the effective uid. */
export interface NeverSendOptions {
  /** The effective uid; defaults to the process's. */
  euid?: number;
  /** Lists the account database; defaults to the system's. */
  listAccounts?: () => AccountHome[];
  /** Lists the home directories under /Users; defaults to reading them on macOS. */
  listUserHomes?: () => AccountHome[];
  /** The platform whose home-directory rule applies; defaults to the process's. */
  platform?: NodeJS.Platform;
}

/** An entry of the expanded list, the entry as the policy configured it, and whether its links are resolved. */
export interface ExpandedEntry {
  /** The entry as configured. */
  configured: string;
  /** The entry with a leading `~/` expanded. */
  path: string;
  /** Whether the entry's symbolic links are resolved before it is compared. */
  resolve: boolean;
}

/** The entry that covered a file and the path that hit it. */
export interface NeverSendHit {
  /** The entry as the policy configured it. */
  entry: string;
  /** The path that lay under the entry. */
  path: Buffer;
}

/**
 * Returns the never-send entry the given paths fall under, and the path that
 * hit it, or undefined. It is the leg the engine runs before the path length
 * check and before it opens the file: the given path as written and with its
 * directory components resolved.
 */
export function neverSendGiven(
  entries: ExpandedEntry[],
  paths: Uint8Array[],
  insensitive: boolean,
): NeverSendHit | undefined {
  return matchPaths(entries, paths, insensitive);
}

/**
 * Returns the never-send entry the opened file falls under, and the path that
 * hit it, or undefined. `realPath` is the pinned descriptor's path; another
 * hard link under an entry is checked too.
 */
export function neverSendEntry(
  entries: ExpandedEntry[],
  realPath: Uint8Array,
  dev: bigint,
  ino: bigint,
  nlink: number,
  insensitive: boolean,
  log: Logger,
): NeverSendHit | undefined {
  const match = matchPaths(entries, [realPath], insensitive);
  if (match !== undefined) {
    return match;
  }
  if (nlink > 1) {
    return hardLinkMatch(entries, dev, ino, log);
  }
  return undefined;
}

/** matchPaths returns the first path that matches any entry, as Go's matchAny does. */
function matchPaths(
  entries: ExpandedEntry[],
  paths: Uint8Array[],
  insensitive: boolean,
): NeverSendHit | undefined {
  for (const path of paths) {
    for (const entry of entries) {
      const candidates = [utf8(entry.path)];
      if (entry.resolve) {
        candidates.push(resolveEntry(entry.path));
      }
      for (const candidate of candidates) {
        if (isWithin(path, candidate, insensitive)) {
          return { entry: entry.configured, path: Buffer.from(path) };
        }
      }
    }
  }
  return undefined;
}

/**
 * expandPolicyEntries expands each `~/` entry to every account's home. The
 * `~/` entries come first, then the others, each in list order; an entry a
 * root process expands inside another account's home is not resolved.
 */
export function expandPolicyEntries(
  configured: string[],
  options: NeverSendOptions = {},
): ExpandedEntry[] {
  if (configured.length === 0) {
    return [];
  }
  const euid = options.euid ?? process.geteuid?.() ?? 0;
  const homes =
    euid === 0 ? homeDirs(options).map((account) => account.home) : [adapterHome()];
  const homeEntries: ExpandedEntry[] = [];
  const otherEntries: ExpandedEntry[] = [];
  for (const entry of configured) {
    if (entry.startsWith("~/")) {
      const rest = entry.slice(2);
      // A home of "/" would make the entry cover nearly every path.
      for (const home of homes.filter((home) => home !== "/")) {
        homeEntries.push({
          configured: entry,
          path: joinUncleaned(home, rest),
          resolve: euid !== 0,
        });
      }
    } else {
      otherEntries.push({ configured: entry, path: entry, resolve: true });
    }
  }
  return [...homeEntries, ...otherEntries];
}

/**
 * adapterHome is the adapter account's home: $HOME when it is set and
 * absolute, otherwise the account database's entry for the effective uid.
 */
export function adapterHome(): string {
  // Node's homedir reads $HOME on POSIX; a relative or empty value falls back
  // to the account database's entry for the effective uid.
  const home = homedir();
  if (home !== "" && isAbsolute(home)) {
    return home;
  }
  return userInfo().homedir;
}

/** joinUncleaned joins a relative value to a base without lexical cleaning. */
function joinUncleaned(base: string, value: string): string {
  if (base === "" || base.endsWith("/")) {
    return base + value;
  }
  return `${base}/${value}`;
}

/**
 * homeDirs lists the accounts whose home a `~/` entry covers: the account
 * database, and on macOS every directory directly under /Users other than
 * Shared.
 */
function homeDirs(options: NeverSendOptions): AccountHome[] {
  const accounts = (options.listAccounts ?? systemAccounts)();
  const platform = options.platform ?? process.platform;
  if (platform !== "darwin") {
    return accounts;
  }
  return [...accounts, ...(options.listUserHomes ?? usersHomes)()];
}

/** usersHomes lists the directories directly under /Users other than Shared. */
function usersHomes(): AccountHome[] {
  return readdirSync("/Users", { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && entry.name !== "Shared")
    .map((entry) => ({ name: entry.name, home: join("/Users", entry.name) }));
}

/** systemAccounts lists the accounts of /etc/passwd; a failed read is an error, never a fallback. */
function systemAccounts(): AccountHome[] {
  const text = readFileSync("/etc/passwd", "utf8");
  const accounts: AccountHome[] = [];
  for (const line of text.split("\n")) {
    const fields = line.split(":");
    const name = fields[0];
    const home = fields[5];
    if (name !== undefined && name !== "" && home !== undefined && home !== "") {
      accounts.push({ name, home });
    }
  }
  return accounts;
}

/** resolveEntry resolves every link in an entry path, keeping its bytes when it cannot. */
export function resolveEntry(entry: string): Buffer {
  try {
    return realpathSync(entry, { encoding: "buffer" });
  } catch {
    return utf8(entry);
  }
}

/** lstatOrUndefined returns the status of the path, or undefined when it cannot read it. */
function lstatOrUndefined(path: string | Buffer): import("node:fs").BigIntStats | undefined {
  try {
    return lstatSync(path, { bigint: true });
  } catch {
    return undefined;
  }
}

/**
 * hardLinkMatch walks the entries depth first, each directory's entries in
 * ascending byte order, for a regular file on the source's device with the
 * same device and inode.
 */
function hardLinkMatch(
  entries: ExpandedEntry[],
  dev: bigint,
  ino: bigint,
  log: Logger,
): NeverSendHit | undefined {
  let visited = 0;
  let truncated = false;
  let matched: NeverSendHit | undefined;
  const visit = (full: Buffer, configured: string, inoSeen: bigint): void => {
    if (visited >= HARD_LINK_WALK_BOUND) {
      truncated = true;
      return;
    }
    visited++;
    if (inoSeen === ino) {
      matched = { entry: configured, path: Buffer.from(full) };
    }
  };
  const walk = (path: Buffer, configured: string): void => {
    if (matched !== undefined || truncated) {
      return;
    }
    const status = lstatOrUndefined(path);
    if (status === undefined || status.dev !== dev) {
      return;
    }
    if (status.isSymbolicLink()) {
      return;
    }
    if (status.isFile()) {
      visit(path, configured, status.ino);
      return;
    }
    if (!status.isDirectory()) {
      return;
    }
    let names: Buffer[];
    try {
      names = readdirSync(path, { encoding: "buffer" });
    } catch {
      return;
    }
    names.sort((left, right) => Buffer.compare(left, right));
    for (const name of names) {
      walk(Buffer.concat([path, Buffer.from("/"), name]), configured);
    }
  };
  for (const entry of entries) {
    walk(entry.resolve ? resolveEntry(entry.path) : utf8(entry.path), entry.configured);
    if (matched !== undefined) {
      return matched;
    }
    if (truncated) {
      break;
    }
  }
  if (truncated) {
    log.warn("the never-send hard-link check stopped at its bound", {
      bound: HARD_LINK_WALK_BOUND,
    });
  }
  return undefined;
}
