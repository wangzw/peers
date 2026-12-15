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

/** One connected direct-copy socket and the uid of its server process. */
export interface DirectConnection {
  /** The connected socket's descriptor, close-on-exec. */
  readonly fd: number;
  /** The uid of the process at the other end of the socket. */
  readonly uid: number;
}

/** One received direct-copy frame and its optional SCM_RIGHTS descriptor. */
export interface DirectFrame {
  /** The frame's bytes. */
  readonly data: Buffer;
  /** The one received descriptor, or -1 when the frame carried none. */
  readonly fd: number;
}

/** The direct-copy socket functions the addon exports, callback style. */
export interface DirectAddon {
  directListen(path: string): number;
  directClose(fd: number): void;
  directAccept(
    listenFd: number,
    timeoutMs: number,
    callback: (error: Error | null | undefined, connection?: DirectConnection) => void,
  ): void;
  directConnect(
    path: string,
    timeoutMs: number,
    callback: (error: Error | null | undefined, connection?: DirectConnection) => void,
  ): void;
  directSendFrame(
    fd: number,
    data: Uint8Array,
    passFd: number,
    timeoutMs: number,
    callback: (error: Error | null | undefined) => void,
  ): void;
  directRecvFrame(
    fd: number,
    timeoutMs: number,
    maxFrame: number,
    callback: (error: Error | null | undefined, frame?: DirectFrame, sawFd?: boolean) => void,
    hardTimeoutMs?: number,
  ): void;
  directIsReadOnly(fd: number): boolean;
  /** Reports whether an in-flight or last frame receive saw a descriptor. */
  directRecvFdSeen?(fd: number): boolean;
  /** Registers a descriptor the addon received, so its frame calls accept it. */
  directRegisterFd?(fd: number): void;
}

/** The promise-based direct-copy socket functions the engine uses. */
export interface DirectFunctions {
  /** Binds and listens on a private Unix socket path, returning its descriptor. */
  listen(path: string): number;
  /** Closes a direct socket descriptor and cancels operations using it. */
  close(fd: number): void;
  /** Accepts a connection; resolves null on timeout. */
  accept(listenFd: number, timeoutMs: number): Promise<DirectConnection | null>;
  /** Connects to a Unix socket path and returns its descriptor and peer uid. */
  connect(path: string, timeoutMs: number): Promise<DirectConnection>;
  /** Sends one frame, attaching `passFd` as SCM_RIGHTS when non-negative. */
  sendFrame(fd: number, data: Uint8Array, passFd: number, timeoutMs: number): Promise<void>;
  /**
   * Receives one frame whose body is at most `maxFrame` bytes; resolves null
   * when the poll timeout passes before any byte of the frame arrives, or with
   * `hardTimeoutMs` when the whole-frame deadline passes before a descriptor
   * arrives. A failure or timeout after a descriptor rejects with `fdSeen`.
   */
  recvFrame(
    fd: number,
    timeoutMs: number,
    maxFrame: number,
    hardTimeoutMs?: number,
  ): Promise<DirectFrame | null>;
  /** Reports whether a received descriptor is read-only. */
  isReadOnly(fd: number): boolean;
  /** Reports whether the addon's receive on `fd` has seen a descriptor. */
  recvFdSeen?(fd: number): boolean;
  /**
   * Registers a descriptor the addon received with SCM_RIGHTS so `sendFrame`,
   * `recvFrame` and `close` accept it. Absent on an addon built earlier.
   */
  registerFd?(fd: number): void;
}

function errnoCode(error: unknown): string | undefined {
  return (error as { code?: string }).code;
}

/**
 * Returns the direct-copy socket functions when `addon` has all of them, as an
 * addon built by an earlier release does not.
 */
export function directFunctions(addon: Partial<DirectAddon>): DirectFunctions | undefined {
  const names = [
    "directListen",
    "directClose",
    "directAccept",
    "directConnect",
    "directSendFrame",
    "directRecvFrame",
    "directIsReadOnly",
  ] as const;
  for (const name of names) {
    if (typeof addon[name] !== "function") {
      return undefined;
    }
  }
  const raw = addon as DirectAddon;
  const callAccept = <T>(
    start: (callback: (error: Error | null | undefined, value?: T) => void) => void,
    timeoutIsNull: boolean,
  ): Promise<T | null> =>
    new Promise<T | null>((resolve, reject) => {
      start((error, value) => {
        if (error) {
          if (timeoutIsNull && errnoCode(error) === "ETIMEDOUT") {
            resolve(null);
          } else {
            reject(error);
          }
        } else {
          resolve(value ?? null);
        }
      });
    });
  const functions: DirectFunctions = {
    listen: (path) => raw.directListen(path),
    close: (fd) => raw.directClose(fd),
    accept: (listenFd, timeoutMs) =>
      callAccept<DirectConnection>(
        (callback) => raw.directAccept(listenFd, timeoutMs, callback),
        true,
      ),
    connect: (path, timeoutMs) =>
      new Promise<DirectConnection>((resolve, reject) => {
        raw.directConnect(path, timeoutMs, (error, connection) => {
          if (error) {
            reject(error);
          } else if (connection === undefined) {
            reject(new Error("@wangzw85/peers: the native addon returned no connection"));
          } else {
            resolve(connection);
          }
        });
      }),
    sendFrame: (fd, data, passFd, timeoutMs) =>
      new Promise<void>((resolve, reject) => {
        raw.directSendFrame(fd, data, passFd, timeoutMs, (error) => {
          if (error) {
            reject(error);
          } else {
            resolve();
          }
        });
      }),
    recvFrame: (fd, timeoutMs, maxFrame, hardTimeoutMs) =>
      new Promise<DirectFrame | null>((resolve, reject) => {
        raw.directRecvFrame(
          fd,
          timeoutMs,
          maxFrame,
          (error, frame, sawFd) => {
            if (error === null || error === undefined) {
              resolve(frame ?? null);
              return;
            }
            if (errnoCode(error) === "ETIMEDOUT" && sawFd !== true) {
              resolve(null);
              return;
            }
            if (sawFd === true) {
              const wrapped = new Error(error.message) as Error & {
                code?: string;
                fdSeen?: boolean;
              };
              wrapped.name = error.name;
              const code = errnoCode(error);
              if (code !== undefined) {
                wrapped.code = code;
              }
              wrapped.fdSeen = true;
              reject(wrapped);
              return;
            }
            reject(error);
          },
          hardTimeoutMs,
        );
      }),
    isReadOnly: (fd) => raw.directIsReadOnly(fd),
  };
  if (typeof raw.directRecvFdSeen === "function") {
    const recvFdSeen = raw.directRecvFdSeen.bind(raw);
    functions.recvFdSeen = (fd: number): boolean => recvFdSeen(fd);
  }
  if (typeof raw.directRegisterFd === "function") {
    const register = raw.directRegisterFd.bind(raw);
    functions.registerFd = (fd: number): void => {
      register(fd);
    };
  }
  return functions;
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
 * The loaded addon's direct-copy socket functions, or undefined when this
 * installation's addon lacks them.
 */
export const nativeDirectFunctions: DirectFunctions | undefined = directFunctions(
  addon as Partial<DirectAddon>,
);

/**
 * Returns the loaded addon's direct-copy socket functions. It throws when the
 * installation's addon lacks them.
 */
export function directIO(): DirectFunctions {
  if (nativeDirectFunctions === undefined) {
    throw new Error(
      "@wangzw85/peers: the addon has no direct-copy socket functions; reinstall @wangzw85/peers",
    );
  }
  return nativeDirectFunctions;
}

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
