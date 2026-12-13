import { createHash } from "node:crypto";
import {
  closeSync,
  constants,
  existsSync,
  fstatSync,
  ftruncateSync,
  mkdtempSync,
  openSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { constants as osConstants, tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import { nativeFileFunctions, type FileFunctions } from "../../src/native.js";
import {
  ChecksumMismatchError,
  isNoSpace,
  PART_PREFIX,
  Part,
  SizeMismatchError,
} from "../../src/transfer/part.js";
import { NoSpaceError } from "../../src/transfer/quota.js";
import { SEGMENT_BYTES } from "../../src/transfer/policy.js";

const workDirs: string[] = [];

function workDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "peers-part-"));
  workDirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of workDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function files(): FileFunctions {
  if (nativeFileFunctions === undefined) {
    throw new Error("the addon has no file functions");
  }
  return nativeFileFunctions;
}

interface Direct {
  part: Part;
  dirFd: number;
  ended: bigint[];
  name: string;
}

function withFunctions(overrides: Partial<FileFunctions> = {}): FileFunctions {
  // The addon's properties are not enumerable, so a wrapper inherits them.
  const wrapper = Object.create(files()) as object;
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

function directPart(dir: string, size: number, overrides: Partial<FileFunctions> = {}): Direct {
  const functions = withFunctions(overrides);
  const dirFd = openSync(dir, constants.O_RDONLY | constants.O_DIRECTORY);
  const name = PART_PREFIX + "test";
  const fd = functions.openatCreate(dirFd, name);
  ftruncateSync(fd, size);
  const ino = fstatSync(fd, { bigint: true }).ino;
  const ended: bigint[] = [];
  const part = new Part(dirFd, dir, name, fd, ino, size, functions, (value) => {
    ended.push(value);
  });
  return { part, dirFd, ended, name };
}

function sha256(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

describe("isNoSpace", () => {
  it("recognizes ENOSPC and EDQUOT by errno, which Node leaves unnamed for EDQUOT", () => {
    expect(isNoSpace({ errno: -osConstants.errno.ENOSPC })).toBe(true);
    expect(isNoSpace({ errno: -osConstants.errno.EDQUOT })).toBe(true);
    expect(isNoSpace({ code: "ENOSPC" })).toBe(true);
    expect(isNoSpace({ errno: -osConstants.errno.EACCES })).toBe(false);
    expect(isNoSpace(new Error("x"))).toBe(false);
  });
});

describe("Part", () => {
  it("raises no space for an EDQUOT allocation failure", () => {
    const dir = workDir();
    const { part, dirFd } = directPart(dir, 10, {
      fallocate() {
        throw Object.assign(new Error("quota"), { errno: -osConstants.errno.EDQUOT });
      },
    });
    try {
      expect(() => part.writeAt(0, Buffer.alloc(10))).toThrow(NoSpaceError);
    } finally {
      part.abort();
      closeSync(dirFd);
    }
  });

  it("publishes a complete file with mode 0600 and removes the part name", () => {
    const dir = workDir();
    const data = Buffer.from("the received bytes");
    const { part, dirFd, ended, name } = directPart(dir, data.length);
    try {
      part.writeAt(0, data);
      expect(part.verified).toBe(data.length);
      const published = part.finish(sha256(data));
      expect(readFileSync(published)).toEqual(data);
      expect(statSync(published).mode & 0o777).toBe(0o600);
      expect(existsSync(join(dir, name))).toBe(false);
      expect(published.startsWith(join(dir, "peers-"))).toBe(true);
      expect(ended).toHaveLength(1);
    } finally {
      closeSync(dirFd);
    }
  });

  it("writes in order and refuses content past the size before writing it", () => {
    const dir = workDir();
    const { part, dirFd, name } = directPart(dir, 4);
    try {
      part.writeAt(0, Buffer.from("ab"));
      expect(() => part.writeAt(2, Buffer.from("cde"))).toThrow(SizeMismatchError);
      expect(statSync(join(dir, name)).size).toBe(4);
      expect(() => part.writeAt(1, Buffer.from("x"))).toThrow("verified offset");
      part.writeAt(2, Buffer.from("cd"));
      expect(part.verified).toBe(4);
    } finally {
      part.abort();
      closeSync(dirFd);
    }
  });

  it("refuses a short file and a wrong digest at the end check", () => {
    const dir = workDir();
    const data = Buffer.from("abcd");
    const first = directPart(dir, data.length);
    try {
      first.part.writeAt(0, Buffer.from("ab"));
      expect(() => first.part.finish(sha256(Buffer.from("abcd")))).toThrow(SizeMismatchError);
    } finally {
      first.part.abort();
      closeSync(first.dirFd);
    }
    const second = directPart(dir, data.length);
    try {
      second.part.writeAt(0, data);
      expect(() => second.part.finish("0".repeat(64))).toThrow(ChecksumMismatchError);
    } finally {
      second.part.abort();
      closeSync(second.dirFd);
    }
  });

  it("deletes the part file on abort and keeps it on a repeated abort", () => {
    const dir = workDir();
    const { part, dirFd, name, ended } = directPart(dir, 4);
    try {
      part.writeAt(0, Buffer.from("ab"));
      part.abort();
      expect(existsSync(join(dir, name))).toBe(false);
      part.abort();
      expect(ended).toHaveLength(1);
    } finally {
      closeSync(dirFd);
    }
  });

  it("allows at most one segment beyond the bytes received", () => {
    const dir = workDir();
    const size = 2 * SEGMENT_BYTES;
    const { part, dirFd, name } = directPart(dir, size);
    try {
      part.writeAt(0, Buffer.alloc(100, 1));
      const allocated = Number(statSync(join(dir, name)).blocks) * 512;
      // One 64 MiB segment, not the file's two-segment length.
      expect(allocated).toBeLessThanOrEqual(100 + SEGMENT_BYTES + 1024 * 1024);
    } finally {
      part.abort();
      closeSync(dirFd);
    }
  });

  it("redraws the published name when it is taken and never follows a link at it", () => {
    const dir = workDir();
    const target = join(dir, "target");
    writeFileSync(target, "untouched");
    const real = files();
    const planted: string[] = [];
    let calls = 0;
    const overrides: Partial<FileFunctions> = {
      linkatNoReplace(dirFd, from, to) {
        if (calls++ === 0) {
          planted.push(to);
          symlinkSync(target, join(dir, to));
        }
        real.linkatNoReplace(dirFd, from, to);
      },
    };
    // The wrapper is built inside directPart from the overrides.
    const data = Buffer.from("content");
    const { part, dirFd } = directPart(dir, data.length, overrides);
    try {
      part.writeAt(0, data);
      const published = part.finish(sha256(data));
      expect(planted).toHaveLength(1);
      expect(join(dir, planted[0] ?? "")).not.toBe(published);
      expect(statSync(published).isFile()).toBe(true);
      expect(readFileSync(target, "utf8")).toBe("untouched");
    } finally {
      closeSync(dirFd);
    }
  });

  it("renames where hard links are unsupported", () => {
    const dir = workDir();
    const data = Buffer.from("content");
    const overrides: Partial<FileFunctions> = {
      linkatNoReplace() {
        throw Object.assign(new Error("operation not permitted"), { code: "EPERM" });
      },
    };
    const { part, dirFd } = directPart(dir, data.length, overrides);
    try {
      part.writeAt(0, data);
      const published = part.finish(sha256(data));
      expect(readFileSync(published)).toEqual(data);
    } finally {
      closeSync(dirFd);
    }
  });

  it("refuses the end check twice", () => {
    const dir = workDir();
    const data = Buffer.from("x");
    const { part, dirFd } = directPart(dir, data.length);
    try {
      part.writeAt(0, data);
      part.finish(sha256(data));
      expect(() => part.finish(sha256(data))).toThrow("finished");
      part.abort();
    } finally {
      closeSync(dirFd);
    }
  });

  it("leaves the part name listed when the file is written but not finished", () => {
    const dir = workDir();
    const { part, dirFd, name } = directPart(dir, 2);
    try {
      part.writeAt(0, Buffer.from("ab"));
      expect(readdirSync(dir)).toContain(name);
    } finally {
      part.abort();
      closeSync(dirFd);
    }
  });
});
