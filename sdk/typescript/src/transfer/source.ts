/**
 * The sending engine's source: the path checks, the never-send check, the
 * descriptor kept open and the hashing of the file. The counterpart of the Go
 * engine's OpenSource and Source.
 */

import { create } from "@bufbuild/protobuf";
import { createHash } from "node:crypto";
import {
  constants,
  closeSync,
  fstatSync,
  lstatSync,
  openSync,
  read,
  readSync,
  realpathSync,
  statSync,
} from "node:fs";
import { constants as osConstants } from "node:os";
import { basename, dirname, isAbsolute } from "node:path";
import { promisify } from "node:util";

import {
  AuditEventKind,
  DirectCopySourceSchema,
  FileOfferSchema,
  type DirectCopySource,
  type FileOffer,
} from "../gen/pkg/peers/localpb/local_pb.js";
import { nativeFileFunctions, type FileFunctions } from "../native.js";
import type { Logger } from "../topics.js";
import { cutUtf8, memberValue, replaceInvalid, utf8 } from "./bytes.js";
import { quoteUntrusted } from "./notice.js";
import { causeForErrno, systemCause } from "./systemError.js";
import { componentRule } from "./offerCheck.js";
import {
  adapterHome,
  expandPolicyEntries,
  neverSendEntry,
  neverSendGiven,
  type ExpandedEntry,
  type NeverSendOptions,
} from "./neverSend.js";
import {
  BLOCK_SIZE,
  INLINE_MAX,
  MAX_DATA_PART_BYTES,
  MAX_NOTE_BYTES,
  MAX_PATH_BYTES,
  TransferError,
  type Policy,
  type ReportFileEvent,
} from "./policy.js";

const silentLogger: Logger = { debug() {}, warn() {}, error() {} };

const readAsync = promisify(read);

/** The kernel file-system types whose regular files the sender refuses. */
const PSEUDO_FILE_SYSTEMS: ReadonlySet<number> = new Set([
  0x9fa0, // procfs
  0x62656572, // sysfs
  0x64626720, // debugfs
  0x73636673, // securityfs
  0x74726163, // tracefs
]);

/** The media type of each extension, as design-sdk-transfer.md's table gives it. */
const MEDIA_TYPES: Readonly<Record<string, string>> = {
  ".avif": "image/avif",
  ".css": "text/css",
  ".csv": "text/csv",
  ".gif": "image/gif",
  ".gz": "application/gzip",
  ".htm": "text/html",
  ".html": "text/html",
  ".ico": "image/vnd.microsoft.icon",
  ".jpeg": "image/jpeg",
  ".jpg": "image/jpeg",
  ".js": "text/javascript",
  ".mjs": "text/javascript",
  ".json": "application/json",
  ".md": "text/markdown",
  ".mp3": "audio/mpeg",
  ".mp4": "video/mp4",
  ".ogg": "audio/ogg",
  ".pdf": "application/pdf",
  ".png": "image/png",
  ".svg": "image/svg+xml",
  ".tar": "application/x-tar",
  ".toml": "application/toml",
  ".txt": "text/plain",
  ".wav": "audio/wav",
  ".webm": "video/webm",
  ".webp": "image/webp",
  ".xml": "application/xml",
  ".yaml": "application/yaml",
  ".yml": "application/yaml",
  ".zip": "application/zip",
};

/** What the sending engine is given for one file. */
export interface SourceRequest {
  /** The path as the agent gave it. */
  path: string;
  /** The process's working directory. */
  workDir: string;
  /** The agent's note, empty when it gave none. */
  note: string;
  /** Reports a file security event; a never-send hit reports `file_send_refused`. */
  report: ReportFileEvent;
  /** The client's logger; the hard-link walk's bound is logged through it once. */
  log?: Logger;
  /** Replaces the never-send account listings and platform; a test passes it. */
  neverSend?: NeverSendOptions;
}

/** The file's identity differs from the one hashing recorded. */
export class SourceChangedError extends Error {
  constructor() {
    super("transfer: source changed");
    this.name = "SourceChangedError";
  }
}

/** One opened file the sending engine offers. */
export class Source {
  private readonly fd: number;
  private readonly files: NonNullable<typeof nativeFileFunctions>;
  private readonly absolutePath: string;
  private readonly realPath: string;
  private readonly realPathBytes: Uint8Array;
  private readonly name: string;
  private readonly pathType: string;
  private size: number;
  private readonly note: string;
  private mode: number;
  private uid: number;
  private gid: number;
  private ownerName: string;
  private modified: string;
  private dev: bigint;
  private ino: bigint;
  private sizeBig: bigint;
  private mtimeNs: bigint;
  private ctimeNs: bigint;
  private hashed = false;
  private digest = "";
  private blockHashes: string[] = [];
  private buffer: Buffer | undefined;
  private closed = false;
  private closeRequested = false;
  private hashing = false;
  private directUsers = 0;

  constructor(
    fd: number,
    files: NonNullable<typeof nativeFileFunctions>,
    fields: {
      absolutePath: string;
      realPath: string;
      realPathBytes: Uint8Array;
      name: string;
      pathType: string;
      size: number;
      note: string;
      mode: number;
      uid: number;
      gid: number;
      ownerName: string;
    },
    identity: { dev: bigint; ino: bigint; size: bigint; mtimeNs: bigint; ctimeNs: bigint },
  ) {
    this.fd = fd;
    this.files = files;
    this.absolutePath = fields.absolutePath;
    this.realPath = fields.realPath;
    this.realPathBytes = fields.realPathBytes;
    this.name = fields.name;
    this.pathType = fields.pathType;
    this.size = fields.size;
    this.note = fields.note;
    this.mode = fields.mode;
    this.uid = fields.uid;
    this.gid = fields.gid;
    this.ownerName = fields.ownerName;
    this.modified = rfc3339(identity.mtimeNs);
    this.dev = identity.dev;
    this.ino = identity.ino;
    this.sizeBig = identity.size;
    this.mtimeNs = identity.mtimeNs;
    this.ctimeNs = identity.ctimeNs;
  }

  /**
   * Hashes the file from the descriptor, keeping the SHA-256 of every 64 KiB
   * block for a channel delivery, and reading an inline file into one buffer
   * once.
   */
  async hash(signal?: AbortSignal): Promise<void> {
    if (this.hashed) {
      return;
    }
    if (this.closed) {
      throw new Error("the source is closed");
    }
    this.hashing = true;
    try {
      await this.hashOnce(signal);
    } finally {
      this.hashing = false;
      if (this.closeRequested && this.directUsers === 0) {
        this.finishClose();
      }
    }
  }

  /** hashOnce reads and hashes the file; hash wraps it to close a deferred descriptor. */
  private async hashOnce(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    const status = fstatSync(this.fd, { bigint: true });
    this.dev = status.dev;
    this.ino = status.ino;
    this.sizeBig = status.size;
    this.size = Number(status.size);
    this.mode = Number(status.mode & 0o7777n);
    this.uid = Number(status.uid);
    this.gid = Number(status.gid);
    this.ownerName = ownerWithin(
      replaceInvalid(this.files.getpwuidName(this.uid)),
    );
    this.mtimeNs = status.mtimeNs;
    this.ctimeNs = status.ctimeNs;
    this.modified = rfc3339(status.mtimeNs);
    if (this.deliveryOf() === "inline") {
      const buffer = Buffer.alloc(this.size);
      await readExactly(this.fd, buffer, 0, this.size, 0, signal);
      this.buffer = buffer;
      this.digest = sha256(buffer);
    } else {
      const whole = createHash("sha256");
      const blocks: string[] = [];
      const block = Buffer.alloc(BLOCK_SIZE);
      for (let offset = 0; offset < this.size; offset += BLOCK_SIZE) {
        signal?.throwIfAborted();
        const length = Math.min(BLOCK_SIZE, this.size - offset);
        await readExactly(this.fd, block, 0, length, offset, signal);
        const slice = block.subarray(0, length);
        whole.update(slice);
        blocks.push(sha256(slice));
      }
      this.digest = whole.digest("hex");
      this.blockHashes = blocks;
    }
    this.hashed = true;
  }

  /** The file's size in bytes, read when the source was opened. */
  get sizeBytes(): number {
    return this.size;
  }

  /** How the file travels: inline at or below the inline maximum, else channel. */
  get delivery(): "inline" | "channel" {
    return this.deliveryOf();
  }

  /** Returns the offer's members, every member but key and expires_in_ms. */
  offer(): FileOffer {
    if (!this.hashed) {
      throw new Error("the file has not been hashed");
    }
    const real = memberValue(this.realPathBytes);
    return create(FileOfferSchema, {
      path: this.absolutePath,
      realPath: real.text,
      realPathBytes: real.bytes,
      name: this.name,
      pathType: this.pathType,
      size: BigInt(this.size),
      sha256: this.digest,
      mode: this.mode,
      owner: { uid: this.uid, name: this.ownerName },
      modified: this.modified,
      delivery: this.deliveryOf(),
      note: this.note,
      mediaType: mediaTypeOf(this.name),
    });
  }

  /**
   * Returns the sender's direct-copy source message and its read-only
   * descriptor for SCM_RIGHTS.
   */
  directSource(offerId: string, token: Uint8Array): { message: DirectCopySource; fd: number } {
    if (this.closed || this.closeRequested) {
      throw new Error("the source is closed");
    }
    this.directUsers += 1;
    try {
      const mtime = splitNanoseconds(this.mtimeNs);
      const ctime = splitNanoseconds(this.ctimeNs);
      const message = create(DirectCopySourceSchema, {
        offerId,
        token: new Uint8Array(token),
        size: BigInt(this.size),
        sha256: this.digest,
        blockSha256: this.blockHashes.map((hash) => Buffer.from(hash, "hex")),
        stat: {
          dev: this.dev,
          ino: this.ino,
          size: this.sizeBig,
          mode: this.mode,
          uid: this.uid,
          gid: this.gid,
          mtimeSec: mtime.seconds,
          mtimeNsec: mtime.nanos,
          ctimeSec: ctime.seconds,
          ctimeNsec: ctime.nanos,
        },
      });
      return { message, fd: this.fd };
    } catch (error) {
      this.directUsers -= 1;
      throw error;
    }
  }

  /**
   * Releases one direct-copy use of the descriptor, closing the source when a
   * close was requested and no hash or direct send still uses it.
   */
  releaseDirect(): void {
    if (this.directUsers === 0) {
      return;
    }
    this.directUsers -= 1;
    if (this.directUsers === 0 && this.closeRequested && !this.hashing) {
      this.finishClose();
    }
  }

  /** Throws `SourceChangedError` when the file's identity or times differ from those hashing recorded. */
  unchanged(): void {
    const status = fstatSync(this.fd, { bigint: true });
    if (
      status.dev !== this.dev ||
      status.ino !== this.ino ||
      status.size !== this.sizeBig ||
      status.mtimeNs !== this.mtimeNs ||
      status.ctimeNs !== this.ctimeNs
    ) {
      throw new SourceChangedError();
    }
  }

  /** Returns the buffer hashing read, for an inline delivery only. */
  inline(): Uint8Array {
    if (this.deliveryOf() !== "inline" || this.buffer === undefined) {
      throw new Error("the file does not travel inline");
    }
    return this.buffer;
  }

  /** deliveryOf chooses the delivery from the size hashing recorded. */
  private deliveryOf(): "inline" | "channel" {
    return this.size <= INLINE_MAX ? "inline" : "channel";
  }

  /**
   * Reads one block at `offset` and returns the bytes read, throwing
   * `SourceChangedError` when the block differs from its hash.
   */
  readBlock(offset: number, buffer: Uint8Array): number {
    if (this.closed) {
      throw new Error("the source is closed");
    }
    this.unchanged();
    if (offset % BLOCK_SIZE !== 0) {
      throw new Error("the offset is not a block boundary");
    }
    const length = Math.min(buffer.length, this.size - offset);
    const read = readSync(this.fd, buffer, 0, length, offset);
    if (read !== length) {
      throw new SourceChangedError();
    }
    const expected = this.blockHashes[offset / BLOCK_SIZE];
    if (expected === undefined || sha256(buffer.subarray(0, read)) !== expected) {
      throw new SourceChangedError();
    }
    return read;
  }

  /**
   * Closes the descriptor, or defers the close until an in-flight hash ends so
   * that no read runs on a descriptor whose number could be reused.
   */
  close(): void {
    if (this.closed) {
      return;
    }
    this.closeRequested = true;
    if (!this.hashing && this.directUsers === 0) {
      this.finishClose();
    }
  }

  /** finishClose closes the descriptor once. */
  private finishClose(): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    closeSync(this.fd);
  }
}

/**
 * Checks the path and the policy, opens the file and returns the source. Every
 * refusal is a `TransferError` carrying one of the engine's fixed texts.
 */
export function openSource(policy: Policy, request: SourceRequest): Source {
  const files = nativeFileFunctions;
  if (files === undefined) {
    throw new Error("@wangzw85/peers: the addon has no file functions");
  }
  const log = request.log ?? silentLogger;
  if (request.path === "") {
    throw invalid(`cannot open ${quote("")}: the path is empty`);
  }
  if (request.path.includes("\u0000")) {
    throw invalid(
      `cannot open ${quote(request.path)}: ${causeForErrno(osConstants.errno.EINVAL)}`,
    );
  }
  const absolutePath = absoluteOf(request.path, request.workDir);
  const givenBytes = utf8(absolutePath);
  const dirResolved = resolveDirectoryOf(absolutePath);
  // The account table is read once, before both never-send legs.
  const entries = expandEntriesGuarded(absolutePath, () =>
    expandPolicyEntries(policy.neverSend, request.neverSend),
  );
  const givenHit = neverSendGiven(entries, [givenBytes, dirResolved], givenInsensitive(absolutePath));
  if (givenHit !== undefined) {
    const detail = resolveDetail(absolutePath, dirResolved);
    request.report(
      AuditEventKind.FILE_SEND_REFUSED,
      cutUtf8(replaceInvalid(detail), MAX_REPORT_DETAIL),
    );
    throw invalid(
      `${quote(replaceInvalid(givenHit.path))} is under the never-send entry ${quote(givenHit.entry)}`,
    );
  }
  // A path the kernel could not open is refused as too long after the given leg.
  if (givenBytes.length > MAX_PATH_BYTES) {
    throw invalid("the path is longer than 4096 bytes");
  }
  let pathType = "file";
  try {
    if (lstatSync(absolutePath).isSymbolicLink()) {
      pathType = "symlink";
    }
  } catch (cause) {
    throw invalid(`cannot open ${quote(absolutePath)}: ${causeText(cause)}`);
  }
  const fd = openForRead(files, absolutePath);
  try {
    const status = fstatSync(fd, { bigint: true });
    const descriptorBytes = stripDeleted(files.descriptorPath(fd), status);
    const realPathText = replaceInvalid(descriptorBytes);
    const hit = neverSendEntry(
      entries,
      descriptorBytes,
      status.dev,
      status.ino,
      Number(status.nlink),
      !files.isCaseSensitive(fd),
      log,
    );
    if (hit !== undefined) {
      request.report(AuditEventKind.FILE_SEND_REFUSED, cutUtf8(realPathText, MAX_REPORT_DETAIL));
      throw invalid(
        `${quote(replaceInvalid(hit.path))} is under the never-send entry ${quote(hit.entry)}`,
      );
    }
    if (descriptorBytes.length > MAX_PATH_BYTES) {
      throw invalid("the path is longer than 4096 bytes");
    }
    const name = basename(absolutePath);
    const rule = componentRule(name);
    if (rule !== undefined) {
      throw invalid(
        `${quote(absolutePath)} has a name that cannot be offered: ${rule}; rename the file first`,
      );
    }
    if (status.size > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw invalid(`${quote(absolutePath)} is larger than 9007199254740991 bytes`);
    }
    if (byteLength(request.note) > MAX_NOTE_BYTES) {
      throw invalid("the note is longer than 4096 bytes");
    }
    const ownerName = ownerWithin(replaceInvalid(files.getpwuidName(Number(status.uid))));
    const encoded =
      byteLength(absolutePath) +
      descriptorBytes.length +
      byteLength(name) +
      byteLength(request.note) +
      byteLength(ownerName) +
      byteLength(mediaTypeOf(name)) +
      1024;
    if (encoded > MAX_DATA_PART_BYTES) {
      throw invalid(`offer too large: ${encoded} bytes encoded, limit 131072; shorten the note`);
    }
    const size = Number(status.size);
    return new Source(
      fd,
      files,
      {
        absolutePath,
        realPath: realPathText,
        realPathBytes: descriptorBytes,
        name,
        pathType,
        size,
        note: request.note,
        mode: Number(status.mode & 0o7777n),
        uid: Number(status.uid),
        gid: Number(status.gid),
        ownerName,
      },
      {
        dev: status.dev,
        ino: status.ino,
        size: status.size,
        mtimeNs: status.mtimeNs,
        ctimeNs: status.ctimeNs,
      },
    );
  } catch (cause) {
    closeSync(fd);
    throw cause;
  }
}

/** The longest report detail, in bytes. */
const MAX_REPORT_DETAIL = 1024;

/** O_PATH and O_CLOEXEC from Linux's asm-generic/fcntl.h; Node exports neither. */
const O_PATH = 0x200000;
const O_CLOEXEC = 0x80000;

/** absoluteOf makes a path absolute, expanding a leading `~/` without lexical cleaning. */
function absoluteOf(path: string, workDir: string): string {
  if (path.startsWith("~/")) {
    return joinUncleaned(adapterHome(), path.slice(2));
  }
  if (isAbsolute(path)) {
    return path;
  }
  return joinUncleaned(workDir, path);
}

/** joinUncleaned joins a relative value to a base without lexical cleaning. */
function joinUncleaned(base: string, value: string): string {
  if (base === "" || base.endsWith("/")) {
    return base + value;
  }
  return `${base}/${value}`;
}

/**
 * givenInsensitive reports whether the given path's volume folds case, for the
 * never-send leg that runs before the file is opened.
 */
function givenInsensitive(path: string): boolean {
  if (process.platform === "linux") {
    return false;
  }
  let fd: number | undefined;
  try {
    fd = openSync(dirname(path), constants.O_RDONLY | constants.O_DIRECTORY);
    const files = nativeFileFunctions;
    return files === undefined ? true : !files.isCaseSensitive(fd);
  } catch {
    return true;
  } finally {
    if (fd !== undefined) {
      closeSync(fd);
    }
  }
}

/**
 * resolveDetail resolves a path for a refusal's detail, keeping its exact
 * bytes, and falls back to the directory-resolved form.
 */
function resolveDetail(path: string, fallback: Uint8Array): Buffer {
  try {
    return realpathSync.native(path, { encoding: "buffer" });
  } catch {
    return Buffer.from(fallback);
  }
}

/** expandEntriesGuarded turns a failed home-directory read into the engine's open error. */
function expandEntriesGuarded(
  path: string,
  call: () => ExpandedEntry[],
): ExpandedEntry[] {
  try {
    return call();
  } catch (cause) {
    throw invalid(`cannot open ${quote(path)}: ${causeText(cause)}`);
  }
}

/**
 * resolveDirectoryOf lets the kernel resolve the path's directory, keeping its
 * last component, and compares the path as written only when it cannot.
 */
function resolveDirectoryOf(path: string): Buffer {
  const cut = path.lastIndexOf("/");
  if (cut < 0) {
    return utf8(path);
  }
  const dir = cut === 0 ? "/" : path.slice(0, cut);
  const base = path.slice(cut + 1);
  const files = nativeFileFunctions;
  if (files === undefined) {
    return utf8(path);
  }
  let fd: number;
  try {
    fd =
      process.platform === "linux"
        ? openSync(dir, O_PATH | constants.O_DIRECTORY | O_CLOEXEC)
        : openSync(dir, constants.O_RDONLY | constants.O_DIRECTORY);
  } catch {
    return utf8(path);
  }
  try {
    const resolved = files.descriptorPath(fd);
    return Buffer.concat([resolved, Buffer.from("/"), utf8(base)]);
  } catch {
    return utf8(path);
  } finally {
    closeSync(fd);
  }
}

/**
 * openForRead opens the file for reading through the kernel's own resolution,
 * refusing a device or FIFO without ever opening it for reading.
 */
function openForRead(files: FileFunctions, given: string): number {
  if (process.platform === "linux") {
    return openLinux(files, given);
  }
  return openDarwin(given);
}

/** openLinux opens an O_PATH descriptor, then the file itself, checking both. */
function openLinux(files: FileFunctions, given: string): number {
  let pathFd: number;
  try {
    pathFd = openSync(given, O_PATH | O_CLOEXEC);
  } catch (cause) {
    throw invalid(`cannot open ${quote(given)}: ${causeText(cause)}`);
  }
  try {
    const status = fstatSync(pathFd, { bigint: true });
    const kind = nonRegularKind(status);
    if (kind !== undefined) {
      throw invalid(kindText(given, kind));
    }
    if (PSEUDO_FILE_SYSTEMS.has(files.fstatfsType(pathFd) as number)) {
      throw invalid(kindText(given, "file on a pseudo file system"));
    }
    let fd: number;
    try {
      fd = openSync(`/proc/self/fd/${pathFd}`, constants.O_RDONLY | constants.O_NOCTTY);
    } catch (cause) {
      throw invalid(`cannot open ${quote(given)}: ${causeText(cause)}`);
    }
    try {
      const opened = fstatSync(fd, { bigint: true });
      if (opened.dev !== status.dev || opened.ino !== status.ino) {
        throw invalid(`cannot open ${quote(given)}: the file changed while it was opened`);
      }
      return fd;
    } catch (cause) {
      closeSync(fd);
      throw cause;
    }
  } finally {
    closeSync(pathFd);
  }
}

/** openDarwin stats the given path following links, then opens it and checks the descriptor. */
function openDarwin(given: string): number {
  let status;
  try {
    status = statSync(given, { bigint: true });
  } catch (cause) {
    throw invalid(`cannot open ${quote(given)}: ${causeText(cause)}`);
  }
  const kind = nonRegularKind(status);
  if (kind !== undefined) {
    throw invalid(kindText(given, kind));
  }
  let fd: number;
  try {
    fd = openSync(given, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOCTTY);
  } catch (cause) {
    throw invalid(`cannot open ${quote(given)}: ${causeText(cause)}`);
  }
  try {
    const opened = fstatSync(fd, { bigint: true });
    const typeMask = 0o170000n;
    if (
      opened.dev !== status.dev ||
      opened.ino !== status.ino ||
      (opened.mode & typeMask) !== (status.mode & typeMask)
    ) {
      throw invalid(`cannot open ${quote(given)}: the file changed while it was opened`);
    }
    return fd;
  } catch (cause) {
    closeSync(fd);
    throw cause;
  }
}

/** stripDeleted removes a Linux descriptor path's " (deleted)" suffix when the file was unlinked. */
export function stripDeleted(bytes: Buffer, status: { nlink: bigint }): Buffer {
  if (process.platform !== "linux" || status.nlink !== 0n) {
    return bytes;
  }
  const suffix = Buffer.from(" (deleted)");
  if (bytes.length > suffix.length && bytes.subarray(bytes.length - suffix.length).equals(suffix)) {
    return bytes.subarray(0, bytes.length - suffix.length);
  }
  return bytes;
}

/** nonRegularKind classifies a file that is not regular, or returns undefined. */
function nonRegularKind(status: {
  isDirectory(): boolean;
  isCharacterDevice(): boolean;
  isBlockDevice(): boolean;
  isFIFO(): boolean;
  isSocket(): boolean;
}): "directory" | "device" | "FIFO" | "socket" | undefined {
  if (status.isDirectory()) {
    return "directory";
  }
  if (status.isCharacterDevice() || status.isBlockDevice()) {
    return "device";
  }
  if (status.isFIFO()) {
    return "FIFO";
  }
  if (status.isSocket()) {
    return "socket";
  }
  return undefined;
}

/** kindText writes the refusal for a path of the kind. */
function kindText(given: string, kind: string): string {
  if (kind === "directory") {
    return `${quote(given)} is a directory; pack it into one file first`;
  }
  return `${quote(given)} is a ${kind}; only a regular file can be sent`;
}

/** ownerWithin keeps the account name when it is at most 256 bytes. */
function ownerWithin(name: string): string {
  return byteLength(name) > 256 ? "" : name;
}

/** mediaTypeOf guesses the media type from the name's extension. */
function mediaTypeOf(name: string): string {
  const dot = name.lastIndexOf(".");
  if (dot <= 0) {
    return "application/octet-stream";
  }
  return MEDIA_TYPES[asciiLower(name.slice(dot))] ?? "application/octet-stream";
}

/** asciiLower maps only A-Z, so an extension with another case fold matches nothing. */
function asciiLower(value: string): string {
  let out = "";
  for (const char of value) {
    const code = char.codePointAt(0) ?? 0;
    out += code >= 0x41 && code <= 0x5a ? String.fromCharCode(code + 0x20) : char;
  }
  return out;
}

/** readExactly fills the buffer from the descriptor, refusing a short read. */
async function readExactly(
  fd: number,
  buffer: Buffer,
  offset: number,
  length: number,
  position: number,
  signal: AbortSignal | undefined,
): Promise<void> {
  let done = 0;
  while (done < length) {
    signal?.throwIfAborted();
    const { bytesRead } = await readAsync(fd, buffer, offset + done, length - done, position + done);
    if (bytesRead === 0) {
      throw new SourceChangedError();
    }
    done += bytesRead;
  }
}

/** sha256 returns the lowercase hexadecimal SHA-256 of the bytes. */
function sha256(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

/** Splits a nanosecond timestamp into floor seconds and a non-negative remainder. */
function splitNanoseconds(nanos: bigint): { seconds: bigint; nanos: number } {
  const second = 1_000_000_000n;
  let seconds = nanos / second;
  let remainder = nanos % second;
  if (remainder < 0n) {
    seconds -= 1n;
    remainder += second;
  }
  return { seconds, nanos: Number(remainder) };
}

/** rfc3339 writes a nanosecond timestamp as an RFC 3339 date and time in UTC. */
function rfc3339(nanos: bigint): string {
  return new Date(Number(nanos / 1_000_000n)).toISOString().replace(/\.\d{3}Z$/, "Z");
}

/** byteLength counts the UTF-8 bytes of value. */
function byteLength(value: string): number {
  return Buffer.byteLength(value, "utf8");
}

/** quote writes a path or an entry in the fixed quoted form of the envelope. */
function quote(value: string): string {
  return quoteUntrusted(value);
}

/** causeText returns the system's cause for an errno, or an engine-written cause. */
function causeText(cause: unknown): string {
  return systemCause(cause) ?? (cause instanceof Error ? cause.message : String(cause));
}

/** invalid builds a refused-step error of the engine. */
function invalid(text: string): TransferError {
  return new TransferError("invalid_argument", text);
}
