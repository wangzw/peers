/**
 * The receiving directory: its path, its checks, its quota and free space, and
 * the part files a transfer writes into it. The counterpart of the Go engine's
 * OpenReceiveDir and ReceiveDir.
 */

import {
  closeSync,
  constants,
  fchmodSync,
  fstatSync,
  ftruncateSync,
  lstatSync,
  openSync,
  type BigIntStats,
} from "node:fs";
import { constants as osConstants } from "node:os";
import { basename, dirname, isAbsolute, join } from "node:path";

import { AuditEventKind } from "../gen/pkg/peers/localpb/local_pb.js";
import { nativeFileFunctions, type FileFunctions } from "../native.js";
import { cutUtf8, foldCase, isWithin, replaceInvalid, utf8 } from "./bytes.js";
import { quoteUntrusted } from "./notice.js";
import { expandPolicyEntries, resolveEntry } from "./neverSend.js";
import { PART_PREFIX, Part, randomId } from "./part.js";
import { causeForErrno, systemCause } from "./systemError.js";
import type { Policy, ReportFileEvent } from "./policy.js";
import { NoSpaceError, QuotaError } from "./quota.js";

/** The kernel file-system types whose directories the receiver refuses. */
const MEMORY_BACKED_FILESYSTEMS: ReadonlySet<number> = new Set([
  0x01021994, // tmpfs
  0x858458f6, // ramfs
]);

const DIRECTORY_CHECKS = "the receiving directory";
const MEBIBYTE = 1024 * 1024;

/** How a test replaces the available space, the file-system type and the addon functions. */
export interface ReceiveDirOptions {
  /** Returns the bytes available to an ordinary writer on the volume of the descriptor. */
  availableBytes?: (fd: number) => number;
  /** Returns the file system type of the descriptor. */
  fsType?: (fd: number) => number | string;
  /** Replaces some of the addon's file functions; a test uses it to move a part file's name. */
  files?: Partial<FileFunctions>;
}

/** A receiving directory that failed its checks. */
export class DirError extends Error {
  /** The cause, one of the engine's fixed texts or the system's error. */
  override readonly cause: string;

  constructor(dir: string, cause: string) {
    super(`${DIRECTORY_CHECKS} ${quoteUntrusted(dir)} cannot be used: ${cause}`);
    this.name = "DirError";
    this.cause = cause;
  }
}

/**
 * The room a size passed the check for, held until the part file is created
 * or the reservation is released. Every agent of the process shares them per
 * receiving directory; `reserve` adds one in the same step that checks it.
 */
export class Reservation {
  /** The reserved bytes. */
  readonly size: number;
  private readonly directory: string;
  private open = true;

  constructor(directory: string, size: number) {
    this.directory = directory;
    this.size = size;
  }

  /** Releases an unused reservation. */
  release(): void {
    if (this.open) {
      this.open = false;
      removeReservation(this.directory, this);
    }
  }

  /** take consumes the reservation for a part file of this directory. */
  take(directory: string): boolean {
    if (!this.open || this.directory !== directory) {
      return false;
    }
    this.open = false;
    removeReservation(directory, this);
    return true;
  }
}

/** The receiving directory's path, its room check and its part files. */
export class ReceiveDir {
  /** The joined path, or the path the directory would have when it is absent. */
  readonly path: string;
  private readonly files: FileFunctions;
  private readonly fd: number;
  private readonly absent: boolean;
  private readonly volumeFd: number;
  private readonly availableBytes: (fd: number) => number;
  /** The device and inode of the directory, which every spelling of it shares. */
  private readonly key: string;
  private closed = false;

  constructor(
    path: string,
    fd: number,
    absent: boolean,
    volumeFd: number,
    files: FileFunctions,
    availableBytes: (fd: number) => number,
  ) {
    this.path = path;
    this.fd = fd;
    this.absent = absent;
    this.volumeFd = volumeFd;
    this.files = files;
    this.availableBytes = availableBytes;
    if (absent) {
      // The parent's identity plus the name, so every spelling of the parent shares it.
      const status = fstatSync(volumeFd, { bigint: true });
      this.key = `absent:${status.dev}:${status.ino}:${basename(path)}`;
    } else {
      const status = fstatSync(fd, { bigint: true });
      this.key = `${status.dev}:${status.ino}`;
    }
  }

  /**
   * Checks the size against the quota and the free space and holds the room
   * it passed for in one step, under the directory's reservations. It refuses
   * with `QuotaError` or `NoSpaceError` carrying the size and the room left.
   */
  reserve(size: number, policy: Policy): Reservation {
    const scan = this.absent ? { used: 0, extra: 0 } : this.scan();
    const reserved = reservedBytes(this.key);
    const quotaRoom = policy.receiveQuotaMiB * MEBIBYTE - scan.used - reserved;
    if (size > quotaRoom) {
      throw new QuotaError(size, Math.max(0, quotaRoom), "files.receive_quota_mib");
    }
    const reserve = policy.minFreeMiB * MEBIBYTE;
    const freeRoom = this.availableBytes(this.volumeFd) - reserve - scan.extra - reserved;
    if (size > freeRoom) {
      throw new NoSpaceError(size, Math.max(0, freeRoom), "files.min_free_mib");
    }
    const reservation = new Reservation(this.key, size);
    addReservation(this.key, reservation);
    return reservation;
  }

  /** Creates and locks a part file for a reservation and returns it. */
  createPart(reservation: Reservation): Part {
    if (!reservation.take(this.key)) {
      throw new Error("the reservation does not belong to this directory or was released");
    }
    if (this.absent) {
      throw new Error("the receiving directory does not exist");
    }
    let lastErrno: number | undefined;
    for (let attempt = 0; attempt < 8; attempt++) {
      const name = PART_PREFIX + randomId();
      const fd = this.files.openatCreate(this.fd, name);
      try {
        const status = fstatSync(fd, { bigint: true });
        fchmodSync(fd, 0o600);
        if (!this.files.flock(fd, true, true)) {
          // Remove only this process's name; another file at it is left alone.
          if (mismatchErrno(this.files, this.fd, name, status.dev, status.ino) === undefined) {
            try {
              this.files.unlinkat(this.fd, name);
            } catch {
              // The name was already gone.
            }
          }
          lastErrno = osConstants.errno.EWOULDBLOCK;
          closeSync(fd);
          continue;
        }
        const mismatch = mismatchErrno(this.files, this.fd, name, status.dev, status.ino);
        if (mismatch !== undefined) {
          lastErrno = mismatch;
          closeSync(fd);
          continue;
        }
        ftruncateSync(fd, reservation.size);
        register(this.key, status.ino);
        return new Part(
          this.fd,
          this.path,
          name,
          fd,
          status.ino,
          reservation.size,
          this.files,
          (ino) => {
            unregister(this.key, ino);
          },
        );
      } catch (cause) {
        closeSync(fd);
        try {
          this.files.unlinkat(this.fd, name);
        } catch {
          // The part name was already gone.
        }
        throw cause;
      }
    }
    throw new Error(causeForErrno(lastErrno ?? osConstants.errno.EIO));
  }

  /** Closes the directory. */
  close(): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    if (this.absent) {
      closeSync(this.volumeFd);
    } else {
      closeSync(this.fd);
    }
  }

  /** prepare deletes a dead process's part files the first time the directory is opened. */
  prepare(): void {
    if (this.absent || initialized.has(this.path)) {
      return;
    }
    initialized.add(this.path);
    this.cleanup();
  }

  /** Lists the directory through its descriptor, wrapping a system error. */
  private entries(): ReturnType<FileFunctions["listDir"]> {
    try {
      return this.files.listDir(this.fd);
    } catch (cause) {
      throw new DirError(this.path, causeText(cause));
    }
  }

  /** Deletes the part files of dead processes and counts the directory's room. */
  private scan(): { used: number; extra: number } {
    this.cleanup();
    // Collect regular files by inode first, so the count does not depend on which name the listing reports first.
    const inodes = new Map<string, { part: boolean; allocated: number; length: number }>();
    for (const entry of this.entries()) {
      if (!isRegular(entry.mode)) {
        continue;
      }
      const identity = `${entry.dev}:${entry.ino}`;
      const known = inodes.get(identity);
      if (known === undefined) {
        inodes.set(identity, {
          part: isPartName(entry.name),
          allocated: Number(entry.blocks) * 512,
          length: Number(entry.size),
        });
      } else if (isPartName(entry.name)) {
        known.part = true;
      }
    }
    let used = 0;
    let extra = 0;
    for (const inode of inodes.values()) {
      if (inode.part) {
        // A part inode counts its length, not the allocation its blocks hold.
        used += inode.length;
        // Every accepted, unfinished transfer's unwritten bytes count, whichever process holds it.
        extra += Math.max(0, inode.length - inode.allocated);
      } else {
        used += inode.allocated;
      }
    }
    return { used, extra };
  }

  /** Deletes every unregistered part file whose lock this process can take. */
  private cleanup(): void {
    for (const entry of this.entries()) {
      if (!isPartName(entry.name) || !isRegular(entry.mode)) {
        continue;
      }
      let fd: number;
      try {
        fd = this.files.openatRead(this.fd, entry.name);
      } catch (cause) {
        if ((cause as { code?: string }).code === "ENOENT") {
          continue;
        }
        throw new DirError(this.path, causeText(cause));
      }
      try {
        // The name may have been replaced after the listing; never touch a non-regular file.
        let opened: BigIntStats;
        try {
          opened = fstatSync(fd, { bigint: true });
        } catch (cause) {
          throw new DirError(this.path, causeText(cause));
        }
        if (!opened.isFile() || registered(this.key).has(opened.ino)) {
          continue;
        }
        let locked: boolean;
        try {
          locked = this.files.flock(fd, true, true);
        } catch (cause) {
          throw new DirError(this.path, causeText(cause));
        }
        if (locked) {
          try {
            this.files.unlinkat(this.fd, entry.name);
          } catch (cause) {
            if ((cause as { code?: string }).code !== "ENOENT") {
              throw new DirError(this.path, causeText(cause));
            }
          }
        }
      } finally {
        closeSync(fd);
      }
    }
  }
}

/**
 * Opens the receiving directory, creating it with mode 0700 when `create` is
 * true and it is absent, and runs its checks. An absent directory stays absent
 * and only its reservations work.
 */
export function openReceiveDir(
  policy: Policy,
  workDir: string,
  create: boolean,
  report: ReportFileEvent,
  options: ReceiveDirOptions = {},
): ReceiveDir {
  const loaded = nativeFileFunctions;
  if (loaded === undefined) {
    throw new Error("@wangzw85/peers: the addon has no file functions");
  }
  const files = withFiles(loaded, options.files);
  const availableBytes =
    options.availableBytes ?? ((fd: number) => files.statfsAvailable(fd));
  const fsType = options.fsType ?? ((fd: number) => files.fstatfsType(fd));
  // The returned path keeps the configured value as written; only the split of
  // its last component ignores a trailing slash.
  const configured = policy.receiveDir === "" ? ".peers-received" : policy.receiveDir;
  const absolute = joinReceiveDir(workDir, configured);
  if (configured.includes("\u0000")) {
    throw new DirError(absolute, causeForErrno(osConstants.errno.EINVAL));
  }
  const parentPath = dirname(absolute);
  const name = basename(absolute);
  let parentFd: number;
  try {
    parentFd = openSync(parentPath, constants.O_RDONLY | constants.O_DIRECTORY);
  } catch (cause) {
    throw new DirError(absolute, causeText(cause));
  }
  let dirFd: number;
  try {
    dirFd = files.openDirNoFollow(parentFd, name, create);
  } catch (cause) {
    let handedOff = false;
    try {
      const code = (cause as { code?: string }).code;
      let parentBytes: Buffer;
      let insensitive: boolean;
      let memory: string | undefined;
      try {
        parentBytes = files.descriptorPath(parentFd);
        insensitive = !files.isCaseSensitive(parentFd);
        memory = memoryBacked(fsType(parentFd));
      } catch (inner) {
        throw new DirError(absolute, causeText(inner));
      }
      if (!create && code === "ENOENT") {
        const absentBytes = Buffer.concat([parentBytes, Buffer.from("/"), utf8(name)]);
        if (memory !== undefined) {
          throw new DirError(absolute, memory);
        }
        const entry = noWriteEntry(policy, absentBytes, insensitive);
        if (entry !== undefined) {
          report(
            AuditEventKind.FILE_WRITE_REFUSED,
            cutUtf8(replaceInvalid(absentBytes), MAX_REPORT_DETAIL),
          );
          throw new DirError(absolute, `it is under the no-write entry ${quoteUntrusted(entry)}`);
        }
        const directory = new ReceiveDir(absolute, -1, true, parentFd, files, availableBytes);
        handedOff = true;
        return directory;
      }
      const status = lstatOrUndefined(join(parentPath, name));
      if (status !== undefined && status.isSymbolicLink()) {
        throw new DirError(absolute, "it is a symbolic link");
      }
      throw new DirError(absolute, causeText(cause));
    } catch (inner) {
      if (inner instanceof DirError) {
        throw inner;
      }
      throw new DirError(absolute, causeText(inner));
    } finally {
      if (!handedOff) {
        closeSync(parentFd);
      }
    }
  }
  try {
    const status = fstatSync(dirFd, { bigint: true });
    const canonicalBytes = files.descriptorPath(dirFd);
    const insensitive = !files.isCaseSensitive(dirFd);
    const failure = directoryFailure(
      policy,
      dirFd,
      canonicalBytes,
      status,
      fsType,
      files,
      insensitive,
    );
    if (failure !== undefined) {
      if (failure.entry !== undefined) {
        report(
          AuditEventKind.FILE_WRITE_REFUSED,
          cutUtf8(replaceInvalid(canonicalBytes), MAX_REPORT_DETAIL),
        );
      }
      throw new DirError(absolute, failure.cause);
    }
    const directory = new ReceiveDir(absolute, dirFd, false, dirFd, files, availableBytes);
    directory.prepare();
    return directory;
  } catch (cause) {
    closeSync(dirFd);
    throw cause instanceof DirError ? cause : new DirError(absolute, causeText(cause));
  } finally {
    closeSync(parentFd);
  }
}

/** The longest report detail, in bytes. */
const MAX_REPORT_DETAIL = 1024;

/** The directories whose initial cleanup this process has run. */
const initialized = new Set<string>();

/**
 * directoryFailure runs the checks of Accepting in order, returning the cause
 * of the first one the directory fails.
 */
function directoryFailure(
  policy: Policy,
  dirFd: number,
  canonical: Uint8Array,
  status: BigIntStats,
  fsType: (fd: number) => number | string,
  files: FileFunctions,
  insensitive: boolean,
): { cause: string; entry?: string } | undefined {
  const euid = process.geteuid?.() ?? 0;
  if (Number(status.uid) !== euid) {
    return { cause: "it is not owned by this account" };
  }
  if ((Number(status.mode) & 0o022) !== 0) {
    return { cause: "it is writable by group or others" };
  }
  if (files.aclGrantsOthersWrite(dirFd, Number(status.uid))) {
    return { cause: "its ACL lets another account write to it" };
  }
  const memory = memoryBacked(fsType(dirFd));
  if (memory !== undefined) {
    return { cause: memory };
  }
  const entry = noWriteEntry(policy, canonical, insensitive);
  if (entry !== undefined) {
    return { cause: `it is under the no-write entry ${quoteUntrusted(entry)}`, entry };
  }
  return undefined;
}

/** memoryBacked reports the memory-backed file system a type names, or undefined. */
function memoryBacked(type: number | string): string | undefined {
  if (typeof type === "string") {
    return type === "tmpfs" ? "it is on a memory-backed file system" : undefined;
  }
  return MEMORY_BACKED_FILESYSTEMS.has(type) ? "it is on a memory-backed file system" : undefined;
}

/** noWriteEntry returns the no-write entry the canonical path falls under, or undefined. */
function noWriteEntry(
  policy: Policy,
  canonical: Uint8Array,
  insensitive: boolean,
): string | undefined {
  const components = splitComponents(canonical);
  for (const entry of expandPolicyEntries(policy.noWriteDirs)) {
    const entryBytes = utf8(entry.path);
    if (!entry.path.includes("/")) {
      if (components.some((part) => sameBytes(part, entryBytes, insensitive))) {
        return entry.configured;
      }
      continue;
    }
    if (
      isWithin(canonical, entryBytes, insensitive) ||
      isWithin(canonical, resolveEntry(entry.path), insensitive)
    ) {
      return entry.configured;
    }
  }
  return undefined;
}

/** splitComponents splits a path into its `/`-separated components. */
function splitComponents(path: Uint8Array): Buffer[] {
  const components: Buffer[] = [];
  let start = 0;
  for (let index = 0; index <= path.length; index++) {
    if (index === path.length || path[index] === 0x2f) {
      if (index > start) {
        components.push(Buffer.from(path.subarray(start, index)));
      }
      start = index + 1;
    }
  }
  return components;
}

/** sameBytes reports whether two byte strings are equal, folding case when asked. */
function sameBytes(left: Uint8Array, right: Uint8Array, insensitive: boolean): boolean {
  if (insensitive) {
    return foldCase(left).equals(foldCase(right));
  }
  return Buffer.from(left).equals(Buffer.from(right));
}

/** The bytes of a part file's name prefix. */
const PART_PREFIX_BYTES = Buffer.from(PART_PREFIX);

/** isPartName reports whether a name has the part file's prefix. */
function isPartName(name: Uint8Array): boolean {
  return (
    name.length >= PART_PREFIX_BYTES.length &&
    Buffer.from(name.subarray(0, PART_PREFIX_BYTES.length)).equals(PART_PREFIX_BYTES)
  );
}

/** isRegular reports whether a mode names a regular file. */
function isRegular(mode: number): boolean {
  return (mode & 0o170000) === 0o100000;
}

/** lstatOrUndefined returns the status of the path, or undefined when it cannot read it. */
function lstatOrUndefined(path: string): BigIntStats | undefined {
  try {
    return lstatSync(path, { bigint: true });
  } catch {
    return undefined;
  }
}

/** causeText returns the system's cause for an errno, or an engine-written cause. */
function causeText(cause: unknown): string {
  return systemCause(cause) ?? (cause instanceof Error ? cause.message : String(cause));
}

/**
 * joinReceiveDir joins a relative receive_dir to the working directory
 * without lexical cleaning; the kernel resolves the result component by
 * component when the directory is opened.
 */
function joinReceiveDir(workDir: string, configured: string): string {
  if (isAbsolute(configured)) {
    return configured;
  }
  if (workDir === "" || workDir.endsWith("/")) {
    return workDir + configured;
  }
  return `${workDir}/${configured}`;
}

/** withFiles wraps the addon's file functions with a test's replacements. */
function withFiles(base: FileFunctions, overrides?: Partial<FileFunctions>): FileFunctions {
  if (overrides === undefined) {
    return base;
  }
  const wrapper = Object.create(base) as object;
  for (const [key, value] of Object.entries(overrides)) {
    Object.defineProperty(wrapper, key, {
      value,
      writable: true,
      enumerable: true,
      configurable: true,
    });
  }
  return wrapper as FileFunctions;
}

/**
 * mismatchErrno reports the errno when the name no longer refers to the
 * descriptor's device and inode, and undefined when it does. It stats the name
 * relative to the directory descriptor without following a link.
 */
function mismatchErrno(
  files: FileFunctions,
  dirFd: number,
  name: string,
  dev: bigint,
  ino: bigint,
): number | undefined {
  try {
    const named = files.fstatatNoFollow(dirFd, name);
    return named.dev === dev && named.ino === ino ? undefined : osConstants.errno.EEXIST;
  } catch (cause) {
    const errno = (cause as { errno?: unknown }).errno;
    if (typeof errno === "number") {
      return Math.abs(errno);
    }
    const code = (cause as { code?: string }).code;
    const named = typeof code === "string" ? (osConstants.errno as unknown as Record<string, number | undefined>)[code] : undefined;
    return named ?? osConstants.errno.EIO;
  }
}

/** The reservations this process holds per receiving directory. */
const reservations = new Map<string, Set<Reservation>>();

/** addReservation holds a reservation under its directory. */
function addReservation(dir: string, reservation: Reservation): void {
  let held = reservations.get(dir);
  if (held === undefined) {
    held = new Set();
    reservations.set(dir, held);
  }
  held.add(reservation);
}

/** removeReservation drops a reservation from its directory. */
function removeReservation(dir: string, reservation: Reservation): void {
  const held = reservations.get(dir);
  if (held === undefined) {
    return;
  }
  held.delete(reservation);
  if (held.size === 0) {
    reservations.delete(dir);
  }
}

/** reservedBytes sums the active reservations of a directory. */
function reservedBytes(dir: string): number {
  let total = 0;
  for (const reservation of reservations.get(dir) ?? []) {
    total += reservation.size;
  }
  return total;
}

/** The inodes this process registered per receiving directory. */
const registrations = new Map<string, Set<bigint>>();

/** register marks an inode as this process's own in the directory. */
function register(dir: string, ino: bigint): void {
  let inodes = registrations.get(dir);
  if (inodes === undefined) {
    inodes = new Set();
    registrations.set(dir, inodes);
  }
  inodes.add(ino);
}

/** unregister removes an inode from the directory's registered ones. */
function unregister(dir: string, ino: bigint): void {
  const inodes = registrations.get(dir);
  if (inodes === undefined) {
    return;
  }
  inodes.delete(ino);
  if (inodes.size === 0) {
    registrations.delete(dir);
  }
}

/** registered returns the inodes this process registered in the directory. */
function registered(dir: string): Set<bigint> {
  return registrations.get(dir) ?? new Set();
}
