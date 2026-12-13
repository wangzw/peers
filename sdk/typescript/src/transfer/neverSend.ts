/**
 * The never-send check of the sending engine: whether a file's given path, its
 * resolved path, or another hard link of it falls under a never-send entry.
 * It is the counterpart of the Go engine's check in OpenSource.
 */

import { lstatSync, readFileSync, readdirSync, realpathSync, statSync } from "node:fs";
import { homedir, userInfo } from "node:os";
import { basename, dirname, join } from "node:path";

import type { Logger } from "../topics.js";
import { isWithin, replaceInvalid, utf8 } from "./bytes.js";
import type { Policy } from "./policy.js";

/** The most regular files the hard-link walk visits. */
export const HARD_LINK_WALK_BOUND = 10_000;

/** One account the account database lists. */
export interface AccountHome {
  /** The account's name. */
  name: string;
  /** The account's home directory. */
  home: string;
}

/** How a test replaces the account database listing and the effective uid. */
export interface NeverSendOptions {
  /** The effective uid; defaults to the process's. */
  euid?: number;
  /** Lists the account database; defaults to the system's. */
  listAccounts?: () => AccountHome[];
}

/** An entry of the expanded list and the entry as the policy configured it. */
interface ExpandedEntry {
  configured: string;
  path: string;
}

/**
 * Returns the never-send entry that covers the file, as the policy configured
 * it, or undefined when none does.
 */
export function neverSendEntry(
  policy: Policy,
  path: Uint8Array,
  realPath: Uint8Array,
  dev: bigint,
  ino: bigint,
  nlink: number,
  log: Logger,
  options: NeverSendOptions = {},
): string | undefined {
  const insensitive = volumeIsCaseInsensitive(dirname(replaceInvalid(realPath)));
  const entries = expandPolicyEntries(policy.neverSend, options);
  for (const entry of entries) {
    for (const candidate of [utf8(entry.path), resolveEntry(entry.path)]) {
      if (isWithin(path, candidate, insensitive) || isWithin(realPath, candidate, insensitive)) {
        return entry.configured;
      }
    }
  }
  if (nlink > 1) {
    return hardLinkMatch(entries, dev, ino, log);
  }
  return undefined;
}

/** expandEntries expands each `~/` entry to every account's home. */
function expandEntries(policy: Policy, options: NeverSendOptions): ExpandedEntry[] {
  const euid = options.euid ?? process.geteuid?.() ?? 0;
  const homes =
    euid === 0
      ? (options.listAccounts ?? systemAccounts)().map((account) => account.home)
      : [homedir()];
  const entries: ExpandedEntry[] = [];
  for (const configured of policy.neverSend) {
    if (configured.startsWith("~/")) {
      const rest = configured.slice(2);
      for (const home of homes) {
        entries.push({ configured, path: join(home, rest) });
      }
    } else {
      entries.push({ configured, path: configured });
    }
  }
  return entries;
}

/** systemAccounts lists the accounts of /etc/passwd, or the adapter's own account when it cannot. */
function systemAccounts(): AccountHome[] {
  try {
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
    if (accounts.length > 0) {
      return accounts;
    }
  } catch {
    // Fall through to the adapter's own account.
  }
  try {
    const info = userInfo();
    return [{ name: info.username, home: info.homedir }];
  } catch {
    return [];
  }
}

/** resolveEntry resolves every link in an entry path, keeping its bytes when it cannot. */
export function resolveEntry(entry: string): Buffer {
  try {
    return realpathSync(entry, { encoding: "buffer" });
  } catch {
    return utf8(entry);
  }
}

/** resolveEntryPath resolves an entry to a string for walking its directory. */
function resolveEntryPath(entry: string): string {
  return replaceInvalid(resolveEntry(entry));
}

/** hardLinkMatch walks the entries for a regular file with the same device and inode. */
function hardLinkMatch(
  entries: ExpandedEntry[],
  dev: bigint,
  ino: bigint,
  log: Logger,
): string | undefined {
  let visited = 0;
  let truncated = false;
  let matched: string | undefined;
  const walk = (dir: string, configured: string): void => {
    if (matched !== undefined || truncated) {
      return;
    }
    let children;
    try {
      children = readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const child of children) {
      if (matched !== undefined || truncated) {
        return;
      }
      const full = join(dir, child.name);
      let status;
      try {
        status = lstatSync(full, { bigint: true });
      } catch {
        continue;
      }
      if (status.isSymbolicLink()) {
        continue;
      }
      if (status.isDirectory()) {
        walk(full, configured);
        continue;
      }
      if (!status.isFile()) {
        continue;
      }
      if (visited >= HARD_LINK_WALK_BOUND) {
        truncated = true;
        return;
      }
      visited++;
      if (status.dev === dev && status.ino === ino) {
        matched = configured;
        return;
      }
    }
  };
  for (const entry of entries) {
    walk(resolveEntryPath(entry.path), entry.configured);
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

/**
 * Reports whether the volume holding `dirPath` compares names without regard
 * to case. It probes for a case-toggled spelling of the directory and falls
 * back to the platform's usual file system.
 */
export function volumeIsCaseInsensitive(dirPath: string): boolean {
  const name = basename(dirPath);
  const toggled = swapCase(name);
  if (toggled !== name) {
    try {
      const original = statSync(dirPath);
      const other = statSync(join(dirname(dirPath), toggled));
      return original.dev === other.dev && original.ino === other.ino;
    } catch {
      // The toggled spelling does not resolve, so the volume is case-sensitive.
    }
  }
  return process.platform === "darwin";
}

/** swapCase toggles the case of every character that has one. */
function swapCase(value: string): string {
  let out = "";
  for (const char of value) {
    out += char === char.toLowerCase() ? char.toUpperCase() : char.toLowerCase();
  }
  return out;
}
