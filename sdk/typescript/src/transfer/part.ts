/**
 * The part file a receiving transfer writes into: allocation only as verified
 * data arrives, a running SHA-256, and publication without replacing or
 * following anything at the published name. The counterpart of the Go
 * engine's Part.
 */

import { createHash, randomBytes, type Hash } from "node:crypto";
import { closeSync, fsyncSync, writeSync } from "node:fs";
import { constants as osConstants } from "node:os";

import type { FileFunctions } from "../native.js";
import { SEGMENT_BYTES } from "./policy.js";
import { NoSpaceError } from "./quota.js";

/** The prefix of a part file's name. */
export const PART_PREFIX = ".peers-part-";

/** The prefix of a published file's name. */
export const PUBLISHED_PREFIX = "peers-";

/** The alphabet of a part or published name: `a`-`z` and `2`-`7`. */
const ALPHABET = "abcdefghijklmnopqrstuvwxyz234567";

/** Returns a 26-character random name id of 130 bits. */
export function randomId(): string {
  const bytes = randomBytes(26);
  let out = "";
  for (const byte of bytes) {
    out += ALPHABET[byte & 31];
  }
  return out;
}

/** Content that would pass the offered size was written past it. */
export class SizeMismatchError extends Error {
  constructor(message = "the content does not match the offered size") {
    super(message);
    this.name = "SizeMismatchError";
  }
}

/** The written content's SHA-256 differs from the offer. */
export class ChecksumMismatchError extends Error {
  constructor(message = "the content does not match the offered SHA-256") {
    super(message);
    this.name = "ChecksumMismatchError";
  }
}

/** The part file's end was reached twice or after publication. */
const finished = "the part file is finished";

/** One part file of a receiving transfer. */
export class Part {
  private readonly dirFd: number;
  private readonly dirPath: string;
  private readonly name: string;
  private readonly fd: number;
  private readonly size: number;
  private readonly files: FileFunctions;
  private readonly onEnd: (ino: bigint) => void;
  private readonly ino: bigint;
  private readonly hash: Hash;
  private written = 0;
  private allocated = 0;
  private done = false;

  constructor(
    dirFd: number,
    dirPath: string,
    name: string,
    fd: number,
    ino: bigint,
    size: number,
    files: FileFunctions,
    onEnd: (ino: bigint) => void,
  ) {
    this.dirFd = dirFd;
    this.dirPath = dirPath;
    this.name = name;
    this.fd = fd;
    this.ino = ino;
    this.size = size;
    this.files = files;
    this.onEnd = onEnd;
    this.hash = createHash("sha256");
  }

  /** The bytes written so far. */
  get verified(): number {
    return this.written;
  }

  /** Writes the next bytes at `offset`, refusing anything past the size before writing it. */
  writeAt(offset: number, data: Uint8Array): void {
    if (this.done) {
      throw new Error(finished);
    }
    if (offset !== this.written) {
      throw new Error("the content does not continue from the verified offset");
    }
    if (offset + data.length > this.size) {
      throw new SizeMismatchError();
    }
    this.allocate(this.written + data.length);
    let sent = 0;
    while (sent < data.length) {
      let count;
      try {
        count = writeSync(this.fd, data, sent, data.length - sent, this.written + sent);
      } catch (cause) {
        if (isNoSpace(cause)) {
          throw new NoSpaceError(this.size, 0);
        }
        throw cause;
      }
      if (count === 0) {
        throw new Error("the write made no progress");
      }
      sent += count;
    }
    this.hash.update(data);
    this.written += data.length;
  }

  /**
   * Runs the end check, syncs the file and publishes it under a random name,
   * returning its path.
   */
  finish(sha256: string): string {
    if (this.done) {
      throw new Error(finished);
    }
    if (this.written !== this.size) {
      throw new SizeMismatchError();
    }
    if (this.hash.copy().digest("hex") !== sha256) {
      throw new ChecksumMismatchError();
    }
    fsyncSync(this.fd);
    const published = this.publish();
    this.close();
    return joinPath(this.dirPath, published);
  }

  /** Deletes the part file. */
  abort(): void {
    if (this.done) {
      return;
    }
    try {
      this.files.unlinkat(this.dirFd, this.name);
    } catch (cause) {
      if ((cause as { code?: string }).code !== "ENOENT") {
        throw cause;
      }
    }
    this.close();
  }

  /** Allocates the segments that reach `end`, one 64 MiB segment at a time. */
  private allocate(end: number): void {
    while (this.allocated < end) {
      const length = Math.min(SEGMENT_BYTES, this.size - this.allocated);
      try {
        this.files.fallocate(this.fd, this.allocated, length);
      } catch (cause) {
        if (isNoSpace(cause)) {
          throw new NoSpaceError(this.size, 0);
        }
        throw cause;
      }
      this.allocated += length;
    }
  }

  /** publish links the part file to a free published name and removes the part name. */
  private publish(): string {
    for (;;) {
      const published = PUBLISHED_PREFIX + randomId();
      try {
        this.files.linkatNoReplace(this.dirFd, this.name, published);
      } catch (cause) {
        const code = (cause as { code?: string }).code;
        if (code === "EEXIST") {
          continue;
        }
        if (!hardLinksUnsupported(code)) {
          throw cause;
        }
        try {
          this.files.renameNoReplace(this.dirFd, this.name, published);
        } catch (renamed) {
          if ((renamed as { code?: string }).code === "EEXIST") {
            continue;
          }
          throw renamed;
        }
        return published;
      }
      try {
        this.files.unlinkat(this.dirFd, this.name);
      } catch {
        // A failure to remove the part name leaves it for the cleanup.
      }
      return published;
    }
  }

  /** close ends the part file and reports its inode to the directory. */
  private close(): void {
    this.done = true;
    closeSync(this.fd);
    this.onEnd(this.ino);
  }
}

/**
 * isNoSpace reports ENOSPC and EDQUOT. Node leaves EDQUOT unnamed, so the
 * check reads the numeric errno.
 */
export function isNoSpace(cause: unknown): boolean {
  if (typeof cause !== "object" || cause === null) {
    return false;
  }
  const value = cause as { errno?: unknown; code?: unknown };
  if (typeof value.code === "string" && (value.code === "ENOSPC" || value.code === "EDQUOT")) {
    return true;
  }
  if (typeof value.errno === "number") {
    const errno = Math.abs(value.errno);
    return errno === osConstants.errno.ENOSPC || errno === osConstants.errno.EDQUOT;
  }
  return false;
}

/** hardLinksUnsupported reports the errno names a file system gives for a link. */
function hardLinksUnsupported(code: string | undefined): boolean {
  return (
    code === "EPERM" ||
    code === "ENOTSUP" ||
    code === "EOPNOTSUPP" ||
    code === "EXDEV" ||
    code === "EMLINK" ||
    code === "ENOSYS"
  );
}

/** joinPath joins a directory path and a name with one slash. */
function joinPath(dir: string, name: string): string {
  return dir.endsWith("/") ? dir + name : `${dir}/${name}`;
}
