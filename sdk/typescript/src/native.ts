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

/**
 * The addon's file functions, which the file-transfer engine uses. Each runs
 * synchronously; a descriptor a function returns is close-on-exec, and a
 * failure throws an `Error` whose `code` is the POSIX errno name.
 */
export interface FileFunctions {
  /** Creates `name` in the directory `dirFd` exclusively with mode 0600 and returns its descriptor. */
  openatCreate(dirFd: number, name: string): number;
  /**
   * Opens `name` in the directory `dirFd` as a directory without following a
   * link at the last component, creating it with mode 0700 first when `create`
   * is true and it is absent.
   */
  openDirNoFollow(dirFd: number, name: string, create: boolean): number;
  /** Returns the exact bytes of the path of the file the descriptor names. */
  descriptorPath(fd: number): Buffer;
  /** Links `from` to `to` in the directory `dirFd` without following a link and never replacing. */
  linkatNoReplace(dirFd: number, from: string, to: string): void;
  /** Removes the regular file `name` in the directory `dirFd`. */
  unlinkat(dirFd: number, name: string | Uint8Array): void;
  /** Renames `from` to `to` in the directory `dirFd`, never replacing an existing name. */
  renameNoReplace(dirFd: number, from: string, to: string): void;
  /** Returns the file system type of `fd`: a number on Linux, a string on macOS. */
  fstatfsType(fd: number): number | string;
  /**
   * Allocates disk blocks for `length` bytes from `offset` of `fd`. On macOS
   * the offset is not passed to the system, which allocates from the file's
   * physical end.
   */
  fallocate(fd: number, offset: number, length: number): void;
  /** Locks `fd`, returning false when a non-blocking lock is held elsewhere. */
  flock(fd: number, exclusive: boolean, nonBlocking: boolean): boolean;
  /**
   * Reports whether the directory `fd` names lets another principal write, add
   * or delete entries. `ownerUid` is the directory owner's uid, which macOS maps
   * to the owner's UUID to recognize the owner's own entry.
   */
  aclGrantsOthersWrite(fd: number, ownerUid: number): boolean;
  /**
   * Runs the same check with `mapUid` standing in for the uid-to-UUID mapping, so
   * a test can make the mapping fail: it returns the owner's 16-byte UUID, or a
   * non-zero errno the check turns into the system error text. The engine calls
   * `aclGrantsOthersWrite`.
   */
  aclGrantsOthersWriteWith(
    fd: number,
    ownerUid: number,
    mapUid: (uid: number) => Buffer | number,
  ): boolean;
  /**
   * Reports whether an ACL entry refuses the directory: an allow entry whose
   * 16-byte principal qualifier is neither the owner's UUID nor the well-known
   * owner or nobody principal, granting a right in the write set the accepting
   * directory check refuses.
   */
  aclEntryRefuses(allow: boolean, qualifier: Buffer, owner: Buffer, rights: number): boolean;
  /** Returns the exact bytes of the account name of `uid`, empty when the lookup fails. */
  getpwuidName(uid: number): Buffer;
  /** Stats `name` in `dirFd` without following a link, returning its device, inode and mode. */
  fstatatNoFollow(
    dirFd: number,
    name: string | Uint8Array,
  ): { dev: bigint; ino: bigint; mode: number };
  /** Reports whether the volume holding the directory descriptor is case-sensitive. */
  isCaseSensitive(fd: number): boolean;
  /** Opens the regular file `name` in `dirFd` read-only, without following a link. */
  openatRead(dirFd: number, name: string | Uint8Array): number;
  /** Lists the directory's entries with their status, without following links. */
  listDir(dirFd: number): {
    name: Buffer;
    dev: bigint;
    ino: bigint;
    mode: number;
    size: bigint;
    blocks: bigint;
  }[];
  /** Returns the bytes `fstatfs` reports available to an ordinary writer on the descriptor's volume. */
  statfsAvailable(fd: number): number;
  /** Returns the C library's text for an errno. */
  strerror(errno: number): string;
}

/** The connection functions the addon exports. */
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

/**
 * Returns `addon`'s file functions, or undefined when the addon lacks any of
 * them, as an addon built by an earlier release does.
 */
export function fileFunctions(addon: Partial<FileFunctions>): FileFunctions | undefined {
  const functions: Partial<FileFunctions> = {
    openatCreate: addon.openatCreate,
    openDirNoFollow: addon.openDirNoFollow,
    descriptorPath: addon.descriptorPath,
    linkatNoReplace: addon.linkatNoReplace,
    unlinkat: addon.unlinkat,
    renameNoReplace: addon.renameNoReplace,
    fstatfsType: addon.fstatfsType,
    fallocate: addon.fallocate,
    flock: addon.flock,
    aclGrantsOthersWrite: addon.aclGrantsOthersWrite,
    aclGrantsOthersWriteWith: addon.aclGrantsOthersWriteWith,
    aclEntryRefuses: addon.aclEntryRefuses,
    getpwuidName: addon.getpwuidName,
    fstatatNoFollow: addon.fstatatNoFollow,
    isCaseSensitive: addon.isCaseSensitive,
    openatRead: addon.openatRead,
    listDir: addon.listDir,
    statfsAvailable: addon.statfsAvailable,
    strerror: addon.strerror,
  };
  for (const value of Object.values(functions)) {
    if (typeof value !== "function") {
      return undefined;
    }
  }
  return addon as FileFunctions;
}

const addon = loadNative({
  platform: process.platform,
  arch: process.arch,
  glibcVersion: process.platform === "linux" ? glibcVersion() : undefined,
}) as NativeAddon & Partial<FileFunctions>;

/**
 * The loaded addon's file functions, or undefined when this installation's
 * addon lacks them. The file-transfer engine reports an unavailable
 * installation from this value.
 */
export const nativeFileFunctions: FileFunctions | undefined = fileFunctions(addon);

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
