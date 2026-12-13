import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import {
  chmodSync,
  closeSync,
  existsSync,
  ftruncateSync,
  linkSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { constants } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import { AuditEventKind } from "../../src/gen/pkg/peers/localpb/local_pb.js";
import { nativeFileFunctions, type FileFunctions } from "../../src/native.js";
import { PART_PREFIX } from "../../src/transfer/part.js";
import type { Policy } from "../../src/transfer/policy.js";
import { NoSpaceError, QuotaError } from "../../src/transfer/quota.js";
import { DirError, openReceiveDir } from "../../src/transfer/recvDir.js";

const workDirs: string[] = [];

function workDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "peers-recv-"));
  workDirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of workDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

const MEBIBYTE = 1024 * 1024;
const EXT = 0xef53;
const TMPFS = 0x01021994;

function policy(overrides: Partial<Policy> = {}): Policy {
  return {
    receiveDir: "",
    receiveQuotaMiB: 10240,
    minFreeMiB: 0,
    noWriteDirs: [],
    neverSend: [],
    offerLifetime: 1_800_000,
    resumeWindow: 300_000,
    stallTimeout: 120_000,
    ...overrides,
  };
}

function options(available = 2 ** 40, replaced?: Partial<FileFunctions>) {
  return {
    fsType: () => EXT,
    availableBytes: () => available,
    ...(replaced === undefined ? {} : { files: replaced }),
  };
}

interface Recorded {
  kind: AuditEventKind;
  detail: string;
}

function recorder(): { reports: Recorded[]; report: (kind: AuditEventKind, detail: string) => void } {
  const reports: Recorded[] = [];
  return {
    reports,
    report(kind, detail) {
      reports.push({ kind, detail });
    },
  };
}

function files() {
  if (nativeFileFunctions === undefined) {
    throw new Error("the addon has no file functions");
  }
  return nativeFileFunctions;
}

function refusal(call: () => unknown): DirError {
  try {
    call();
  } catch (error) {
    if (error instanceof DirError) {
      return error;
    }
    throw error;
  }
  throw new Error("the call was accepted");
}

function grantAcl(dir: string): boolean {
  try {
    if (process.platform === "darwin") {
      execFileSync("chmod", ["+a", "daemon allow write", dir], { stdio: "ignore" });
    } else {
      // Keep the mode's group bits read-only while the named entry holds write.
      execFileSync("setfacl", ["-m", "u:1:rw", "-m", "m::---", dir], { stdio: "ignore" });
    }
    return true;
  } catch (error) {
    if ((error as { code?: string }).code === "ENOENT") {
      return false;
    }
    throw error;
  }
}

describe("openReceiveDir", () => {
  it("creates the default directory with mode 0700", () => {
    const root = workDir();
    const dir = openReceiveDir(policy(), root, true, recorder().report, options());
    try {
      expect(dir.path).toBe(join(root, ".peers-received"));
      expect(statSync(dir.path).mode & 0o777).toBe(0o700);
    } finally {
      dir.close();
    }
  });

  it("ignores a trailing slash when opening but keeps it in the returned path", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv/" }), root, true, recorder().report, options());
    try {
      expect(dir.path).toBe(`${root}/recv/`);
      expect(statSync(`${root}/recv`).isDirectory()).toBe(true);
    } finally {
      dir.close();
    }
  });

  it("creates a configured relative directory", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "incoming" }), root, true, recorder().report, options());
    try {
      expect(dir.path).toBe(join(root, "incoming"));
    } finally {
      dir.close();
    }
  });

  it("refuses a directory owned by another account", (ctx) => {
    if (process.geteuid?.() === 0) {
      ctx.skip("root owns the directories the test can reach");
      return;
    }
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "/usr" }), "/", false, recorder().report, options()),
    );
    expect(error.cause).toBe("it is not owned by this account");
  });

  it("refuses a configured directory with a NUL byte", () => {
    const root = workDir();
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "a\u0000b" }), root, true, recorder().report, options()),
    );
    expect(error.cause).toBe("invalid argument");
    expect(error.message).toContain("cannot be used");
  });

  it("refuses a symbolic link as the last component", () => {
    const root = workDir();
    const real = join(root, "real");
    mkdirSync(real);
    symlinkSync(real, join(root, "recv"));
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options()),
    );
    expect(error.cause).toBe("it is a symbolic link");
    expect(error.message).toContain("cannot be used");
  });

  it("refuses a directory writable by group or others", () => {
    const root = workDir();
    const dirPath = join(root, "recv");
    mkdirSync(dirPath);
    // chmod after creation, so the umask cannot take the group write bit away.
    chmodSync(dirPath, 0o770);
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options()),
    );
    expect(error.cause).toBe("it is writable by group or others");
  });

  it("refuses a directory whose ACL lets another account write", (ctx) => {
    const root = workDir();
    const dirPath = join(root, "recv");
    mkdirSync(dirPath, { mode: 0o700 });
    if (!grantAcl(dirPath)) {
      ctx.skip("setfacl (Linux) or chmod +a (macOS) is not available");
      return;
    }
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options()),
    );
    expect(error.cause).toBe("its ACL lets another account write to it");
  });

  it("refuses a memory-backed file system", () => {
    const root = workDir();
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
        fsType: () => TMPFS,
        availableBytes: () => 2 ** 40,
      }),
    );
    expect(error.cause).toBe("it is on a memory-backed file system");
  });

  it("refuses a no-write entry by path and reports it", () => {
    const root = workDir();
    const dirPath = join(root, "recv");
    const log = recorder();
    const error = refusal(() =>
      openReceiveDir(
        policy({ receiveDir: "recv", noWriteDirs: [dirPath] }),
        root,
        true,
        log.report,
        options(),
      ),
    );
    expect(error.cause).toBe(`it is under the no-write entry ${JSON.stringify(dirPath)}`);
    // The report carries the resolved path, while the text shows the joined one.
    expect(log.reports).toEqual([
      { kind: AuditEventKind.FILE_WRITE_REFUSED, detail: realpathSync(dirPath) },
    ]);
  });

  it("refuses a no-write entry by component", () => {
    const root = workDir();
    const error = refusal(() =>
      openReceiveDir(
        policy({ receiveDir: "site-packages", noWriteDirs: ["site-packages"] }),
        root,
        true,
        recorder().report,
        options(),
      ),
    );
    expect(error.cause).toContain("it is under the no-write entry");
  });

  it("folds a no-write component only on a case-insensitive volume", () => {
    const root = workDir();
    const call = (caseSensitive: boolean) =>
      openReceiveDir(
        policy({ receiveDir: "Recv", noWriteDirs: ["recv"] }),
        root,
        true,
        recorder().report,
        options(2 ** 40, { isCaseSensitive: () => caseSensitive }),
      );
    expect(refusal(() => call(false)).cause).toContain("it is under the no-write entry");
    const exact = call(true);
    exact.close();
  });

  it("checks an absent directory's parent and the path it would have", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "absent" }), root, false, recorder().report, options());
    try {
      expect(dir.path).toBe(join(root, "absent"));
      dir.reserve(1, policy()).release();
      expect(() => dir.createPart(dir.reserve(1, policy()))).toThrow("does not exist");
    } finally {
      dir.close();
    }
  });

  it("refuses an absent directory under a no-write entry", () => {
    const root = workDir();
    const absent = join(root, "absent");
    const log = recorder();
    const error = refusal(() =>
      openReceiveDir(
        policy({ receiveDir: "absent", noWriteDirs: [absent] }),
        root,
        false,
        log.report,
        options(),
      ),
    );
    expect(error.cause).toBe(`it is under the no-write entry ${JSON.stringify(absent)}`);
    expect(log.reports[0]?.detail).toBe(`${realpathSync(root)}/absent`);
  });

  it("refuses an absent directory on a memory-backed parent", () => {
    const root = workDir();
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "absent" }), root, false, recorder().report, {
        fsType: () => TMPFS,
        availableBytes: () => 2 ** 40,
      }),
    );
    expect(error.cause).toBe("it is on a memory-backed file system");
  });

  it("reports a parent it cannot open", () => {
    const root = workDir();
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "missing/child" }), root, true, recorder().report, options()),
    );
    expect(error.cause).toBe("no such file or directory");
  });
});

/** check runs the directory's scan through a zero-size reservation. */
function check(dir: ReturnType<typeof openReceiveDir>): void {
  dir.reserve(0, policy()).release();
}

type ListedEntry = ReturnType<FileFunctions["listDir"]>[number];

/** listed is one entry a synthetic directory listing reports, for the quota tests. */
function listed(name: string, size: number, blocks: number, ino = 1n, dev = 1n): ListedEntry {
  return { name: Buffer.from(name), dev, ino, mode: 0o100644, size: BigInt(size), blocks: BigInt(blocks) };
}

/** quotaRoom scans a directory that lists `entries` and returns the quota room a scan leaves. */
function quotaRoom(entries: ListedEntry[], quotaMiB = 1): number {
  const root = workDir();
  const quota = policy({ receiveDir: "recv", receiveQuotaMiB: quotaMiB });
  const dir = openReceiveDir(quota, root, true, recorder().report, options(2 ** 40, { listDir: () => entries }));
  try {
    try {
      dir.reserve(quotaMiB * MEBIBYTE, quota).release();
    } catch (caught) {
      if (caught instanceof QuotaError) {
        return caught.available;
      }
      throw caught;
    }
    throw new Error("the whole quota was available");
  } finally {
    dir.close();
  }
}

describe("ReceiveDir reservations", () => {
  it("checks and reserves the room in one step", () => {
    const root = workDir();
    const quota = policy({ receiveDir: "recv", receiveQuotaMiB: 10 });
    const dir = openReceiveDir(quota, root, true, recorder().report, options());
    try {
      writeFileSync(join(dir.path, "five"), randomBytes(5 * MEBIBYTE));
      const first = dir.reserve(3 * MEBIBYTE, quota);
      let error: unknown;
      try {
        dir.reserve(3 * MEBIBYTE, quota);
      } catch (caught) {
        error = caught;
      }
      expect(error).toBeInstanceOf(QuotaError);
      expect((error as QuotaError).needed).toBe(3 * MEBIBYTE);
      expect((error as QuotaError).available).toBe(2 * MEBIBYTE);
      expect((error as QuotaError).limit).toBe("files.receive_quota_mib");
      first.release();
      dir.reserve(3 * MEBIBYTE, quota).release();
      unlinkSync(join(dir.path, "five"));
      dir.reserve(3 * MEBIBYTE, quota).release();
    } finally {
      dir.close();
    }
  });

  it("keeps the reservations of two overlapping calls apart", async () => {
    const root = workDir();
    const quota = policy({ receiveDir: "recv", receiveQuotaMiB: 10 });
    const dir = openReceiveDir(quota, root, true, recorder().report, options());
    try {
      writeFileSync(join(dir.path, "five"), randomBytes(5 * MEBIBYTE));
      const outcome = await Promise.allSettled([
        (async () => {
          await Promise.resolve();
          return dir.reserve(3 * MEBIBYTE, quota);
        })(),
        (async () => {
          await Promise.resolve();
          return dir.reserve(3 * MEBIBYTE, quota);
        })(),
      ]);
      const accepted = outcome.filter((entry) => entry.status === "fulfilled");
      expect(accepted).toHaveLength(1);
      expect(outcome.filter((entry) => entry.status === "rejected")).toHaveLength(1);
      for (const entry of accepted) {
        if (entry.status === "fulfilled") {
          entry.value.release();
        }
      }
    } finally {
      dir.close();
    }
  });

  it("refuses a size that would break the free-space reserve", () => {
    const root = workDir();
    const free = 20 * MEBIBYTE;
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options(free));
    try {
      const reserve = policy({ minFreeMiB: 16 });
      let error: unknown;
      try {
        dir.reserve(5 * MEBIBYTE, reserve);
      } catch (caught) {
        error = caught;
      }
      expect(error).toBeInstanceOf(NoSpaceError);
      expect((error as NoSpaceError).needed).toBe(5 * MEBIBYTE);
      expect((error as NoSpaceError).available).toBe(4 * MEBIBYTE);
      expect((error as NoSpaceError).limit).toBe("files.min_free_mib");
      dir.reserve(4 * MEBIBYTE, reserve).release();
    } finally {
      dir.close();
    }
  });

  it("counts a part file at its length against the quota and its unwritten tail against free space", () => {
    const root = workDir();
    const free = 20 * MEBIBYTE;
    const dir = openReceiveDir(policy({ receiveDir: "recv", receiveQuotaMiB: 10 }), root, true, recorder().report, options(free));
    const part = dir.createPart(dir.reserve(10 * MEBIBYTE, policy({ receiveQuotaMiB: 10 })));
    try {
      let quota: unknown;
      try {
        dir.reserve(1, policy({ receiveQuotaMiB: 10 }));
      } catch (caught) {
        quota = caught;
      }
      expect(quota).toBeInstanceOf(QuotaError);
      expect((quota as QuotaError).available).toBe(0);
      let space: unknown;
      try {
        dir.reserve(1, policy({ minFreeMiB: 16 }));
      } catch (caught) {
        space = caught;
      }
      expect(space).toBeInstanceOf(NoSpaceError);
      expect((space as NoSpaceError).available).toBe(0);
    } finally {
      part.abort();
      dir.close();
    }
    const second = openReceiveDir(policy({ receiveDir: "recv" }), root, false, recorder().report, options(free));
    try {
      second.reserve(1, policy({ minFreeMiB: 16 })).release();
    } finally {
      second.close();
    }
  });

  it("counts a part inode by its length above and below its allocated size", () => {
    // A 1 048 000-byte part holding 1 048 576 allocated bytes counts 1 048 000, not the allocation.
    expect(quotaRoom([listed(`${PART_PREFIX}a`, 1_048_000, 2048)])).toBe(576);
    // The same length with only 524 288 allocated bytes still counts 1 048 000.
    expect(quotaRoom([listed(`${PART_PREFIX}a`, 1_048_000, 1024)])).toBe(576);
  });

  it("counts a part inode's hard link once in either listing order", () => {
    const part = listed(`${PART_PREFIX}p`, 1_048_000, 2048, 42n);
    const published = listed("published", 1_048_000, 2048, 42n);
    // Whichever name the listing reports first, the inode counts once at the part's length.
    expect(quotaRoom([part, published])).toBe(576);
    expect(quotaRoom([published, part])).toBe(576);
  });

  it("counts a non-part file by its allocated size", () => {
    // 900 000 by length for the part plus 51 200 allocated for the non-part file leaves 97 376.
    const part = listed(`${PART_PREFIX}c`, 900_000, 2048, 3n);
    const published = listed("published", 1_000, 100, 7n);
    expect(quotaRoom([part, published])).toBe(97_376);
  });
});

describe("ReceiveDir part files", () => {
  it("creates a locked part file with mode 0600 and the offered length", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options());
    try {
      const part = dir.createPart(dir.reserve(12_345, policy()));
      const names = readdirSync(dir.path).filter((name) => name.startsWith(PART_PREFIX));
      expect(names).toHaveLength(1);
      const status = statSync(join(dir.path, names[0] ?? ""));
      expect(status.mode & 0o777).toBe(0o600);
      expect(status.size).toBe(12_345);
      // The process's own part file survives a scan.
      check(dir);
      expect(existsSync(join(dir.path, names[0] ?? ""))).toBe(true);
      part.abort();
      expect(readdirSync(dir.path).filter((name) => name.startsWith(PART_PREFIX))).toHaveLength(0);
    } finally {
      dir.close();
    }
  });

  it("deletes a stale part file and keeps a locked one", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options());
    try {
      const stale = join(dir.path, PART_PREFIX + "stale");
      writeFileSync(stale, "");
      check(dir);
      expect(existsSync(stale)).toBe(false);

      const locked = join(dir.path, PART_PREFIX + "locked");
      writeFileSync(locked, "");
      const fd = openSync(locked, constants.O_RDWR);
      try {
        expect(files().flock(fd, true, true)).toBe(true);
        check(dir);
        expect(existsSync(locked)).toBe(true);
      } finally {
        closeSync(fd);
      }
      check(dir);
      expect(existsSync(locked)).toBe(false);
    } finally {
      dir.close();
    }
  });

  it("keeps a part file a transfer still holds", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options());
    const part = dir.createPart(dir.reserve(1, policy()));
    try {
      part.writeAt(0, Buffer.from("x"));
      check(dir);
      expect(part.verified).toBe(1);
    } finally {
      part.abort();
      dir.close();
    }
  });

  it("counts a file with several hard links once", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv", receiveQuotaMiB: 10 }), root, true, recorder().report, options());
    try {
      const file = join(dir.path, "five");
      writeFileSync(file, randomBytes(5 * MEBIBYTE));
      linkSync(file, join(dir.path, "link"));
      dir.reserve(4 * MEBIBYTE, policy({ receiveQuotaMiB: 10 })).release();
    } finally {
      dir.close();
    }
  });

  it("does not open a FIFO named like a part file", async () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options());
    const fifo = join(dir.path, PART_PREFIX + "fifo");
    execFileSync("mkfifo", [fifo]);
    const writer = spawn("python3", ["-c", "import sys; open(sys.argv[1], 'w')", fifo], {
      stdio: "ignore",
    });
    let spawnError: Error | undefined;
    writer.on("error", (error) => {
      spawnError = error;
    });
    try {
      await new Promise((resolve) => setTimeout(resolve, 500));
      expect(spawnError).toBeUndefined();
      expect(writer.exitCode).toBeNull();
      check(dir);
      await new Promise((resolve) => setTimeout(resolve, 1000));
      expect(writer.exitCode).toBeNull();
    } finally {
      const exited = new Promise<void>((resolve) => writer.once("exit", () => resolve()));
      writer.kill("SIGKILL");
      await exited;
      dir.close();
    }
  });

  it("closes the parent descriptor when it refuses an absent directory", () => {
    if (process.platform !== "linux") {
      return;
    }
    const root = workDir();
    const before = readdirSync("/proc/self/fd").length;
    refusal(() =>
      openReceiveDir(policy({ receiveDir: "absent" }), root, false, recorder().report, {
        fsType: () => TMPFS,
        availableBytes: () => 2 ** 40,
      }),
    );
    expect(readdirSync("/proc/self/fd").length).toBe(before);
    refusal(() =>
      openReceiveDir(
        policy({ receiveDir: "absent", noWriteDirs: [join(root, "absent")] }),
        root,
        false,
        recorder().report,
        options(),
      ),
    );
    expect(readdirSync("/proc/self/fd").length).toBe(before);
  });

  it("counts another process's unwritten part space in the free-space reserve", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options(21 * MEBIBYTE));
    const other = join(dir.path, PART_PREFIX + "other");
    const fd = openSync(other, constants.O_RDWR | constants.O_CREAT, 0o600);
    try {
      ftruncateSync(fd, 10 * MEBIBYTE);
      expect(files().flock(fd, true, true)).toBe(true);
      let error: unknown;
      try {
        dir.reserve(4 * MEBIBYTE, policy({ minFreeMiB: 16 }));
      } catch (caught) {
        error = caught;
      }
      expect(error).toBeInstanceOf(NoSpaceError);
      expect((error as NoSpaceError).available).toBe(0);
    } finally {
      closeSync(fd);
      dir.close();
    }
  });

  it("wraps an ACL read failure in the directory's text", () => {
    const root = workDir();
    const error = refusal(() =>
      openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
        ...options(),
        files: {
          aclGrantsOthersWrite() {
            throw Object.assign(new Error("bad access ACL"), { code: "EINVAL" });
          },
        },
      }),
    );
    expect(error.message).toContain("cannot be used");
    expect(error.cause).toBe("invalid argument");
  });

  it("counts a file whose name is not valid UTF-8", (ctx) => {
    if (process.platform === "darwin") {
      ctx.skip("APFS refuses a name that is not valid UTF-8");
      return;
    }
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv", receiveQuotaMiB: 10 }), root, true, recorder().report, options());
    try {
      const raw = Buffer.concat([Buffer.from(dir.path + "/"), Buffer.from([0xff])]);
      writeFileSync(raw, randomBytes(3 * MEBIBYTE));
      let error: unknown;
      try {
        dir.reserve(8 * MEBIBYTE, policy({ receiveQuotaMiB: 10 }));
      } catch (caught) {
        error = caught;
      }
      expect(error).toBeInstanceOf(QuotaError);
    } finally {
      dir.close();
    }
  });

  it("wraps a scan failure in the directory's text", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options());
    dir.close();
    expect(() => dir.reserve(1, policy())).toThrow(DirError);
  });

  it("deletes a stale part file it can open only for reading", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options());
    try {
      const stale = join(dir.path, PART_PREFIX + "readonly");
      writeFileSync(stale, "");
      chmodSync(stale, 0o400);
      check(dir);
      expect(existsSync(stale)).toBe(false);
    } finally {
      dir.close();
    }
  });

  it("creates the part file with mode 0600 whatever the umask", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, options());
    const previous = process.umask(0o777);
    try {
      const part = dir.createPart(dir.reserve(1, policy()));
      try {
        const name = readdirSync(dir.path).find((entry) => entry.startsWith(PART_PREFIX));
        expect(statSync(join(dir.path, name ?? "")).mode & 0o777).toBe(0o600);
      } finally {
        part.abort();
      }
    } finally {
      process.umask(previous);
      dir.close();
    }
  });

  it("fails with the system's error after eight names another process removed", () => {
    const root = workDir();
    let attempts = 0;
    const hook = {
      openatCreate(dirFd: number, name: string): number {
        attempts += 1;
        const fd = files().openatCreate(dirFd, name);
        const dirPath = files().descriptorPath(dirFd);
        unlinkSync(Buffer.concat([dirPath, Buffer.from("/"), Buffer.from(name)]));
        return fd;
      },
    };
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
      ...options(),
      files: hook,
    });
    try {
      let error: unknown;
      try {
        dir.createPart(dir.reserve(16, policy()));
      } catch (caught) {
        error = caught;
      }
      expect((error as Error).message).toBe("no such file or directory");
      expect(attempts).toBe(8);
    } finally {
      dir.close();
    }
  });

  it("gives the lock error after eight names another descriptor holds locked", () => {
    const root = workDir();
    const locked: number[] = [];
    let attempts = 0;
    const hook = {
      openatCreate(dirFd: number, name: string): number {
        attempts += 1;
        const fd = files().openatCreate(dirFd, name);
        const other = files().openatRead(dirFd, name);
        files().flock(other, true, true);
        locked.push(other);
        return fd;
      },
    };
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
      ...options(),
      files: hook,
    });
    try {
      let error: unknown;
      try {
        dir.createPart(dir.reserve(16, policy()));
      } catch (caught) {
        error = caught;
      }
      expect((error as Error).message).toBe("resource temporarily unavailable");
      expect(attempts).toBe(8);
      // This process removes the names it created, so none of its part names survives.
      expect(readdirSync(dir.path).filter((name) => name.startsWith(PART_PREFIX))).toEqual([]);
    } finally {
      for (const fd of locked) {
        closeSync(fd);
      }
      dir.close();
    }
  });

  it("leaves a part name another file replaced", () => {
    const root = workDir();
    let replaced: string | undefined;
    const hook = {
      openatCreate(dirFd: number, name: string): number {
        const fd = files().openatCreate(dirFd, name);
        if (replaced === undefined) {
          replaced = name;
          const dirPath = files().descriptorPath(dirFd);
          const full = Buffer.concat([dirPath, Buffer.from("/"), Buffer.from(name)]);
          unlinkSync(full);
          writeFileSync(full, "other");
        }
        return fd;
      },
    };
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
      ...options(),
      files: hook,
    });
    try {
      const part = dir.createPart(dir.reserve(1, policy()));
      try {
        expect(replaced).toBeDefined();
        expect(readFileSync(join(dir.path, replaced ?? "")).toString()).toBe("other");
      } finally {
        part.abort();
      }
    } finally {
      dir.close();
    }
  });

  it("retries a part name another descriptor holds locked", () => {
    const root = workDir();
    const locked: number[] = [];
    let attempts = 0;
    const hook = {
      openatCreate(dirFd: number, name: string): number {
        attempts += 1;
        const fd = files().openatCreate(dirFd, name);
        if (attempts === 1) {
          const other = files().openatRead(dirFd, name);
          files().flock(other, true, true);
          locked.push(other);
        }
        return fd;
      },
    };
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
      ...options(),
      files: hook,
    });
    try {
      const part = dir.createPart(dir.reserve(1, policy()));
      try {
        expect(attempts).toBe(2);
      } finally {
        part.abort();
      }
    } finally {
      for (const fd of locked) {
        closeSync(fd);
      }
      dir.close();
    }
  });

  it("shares reservations between two spellings of one directory", () => {
    const root = workDir();
    const first = openReceiveDir(policy({ receiveDir: "recv", receiveQuotaMiB: 10 }), root, true, recorder().report, options());
    symlinkSync(root, join(root, "link"));
    const second = openReceiveDir(
      policy({ receiveDir: "link/recv", receiveQuotaMiB: 10 }),
      root,
      false,
      recorder().report,
      options(),
    );
    try {
      const reservation = first.reserve(6 * MEBIBYTE, policy({ receiveQuotaMiB: 10 }));
      let error: unknown;
      try {
        second.reserve(6 * MEBIBYTE, policy({ receiveQuotaMiB: 10 }));
      } catch (caught) {
        error = caught;
      }
      expect(error).toBeInstanceOf(QuotaError);
      reservation.release();
    } finally {
      first.close();
      second.close();
    }
  });

  it("reads the available space from the directory descriptor", () => {
    const root = workDir();
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
      fsType: () => EXT,
    });
    try {
      dir.reserve(1, policy()).release();
    } finally {
      dir.close();
    }
  });

  it("retries a part name another process removed", () => {
    const root = workDir();
    let removed = 0;
    let attempts = 0;
    const hook = {
      openatCreate(dirFd: number, name: string): number {
        attempts += 1;
        const fd = files().openatCreate(dirFd, name);
        if (removed === 0) {
          removed = 1;
          const dirPath = files().descriptorPath(dirFd);
          unlinkSync(Buffer.concat([dirPath, Buffer.from("/"), Buffer.from(name)]));
        }
        return fd;
      },
    };
    const dir = openReceiveDir(policy({ receiveDir: "recv" }), root, true, recorder().report, {
      ...options(),
      files: hook,
    });
    try {
      const data = Buffer.alloc(16, 1);
      const part = dir.createPart(dir.reserve(data.length, policy()));
      try {
        expect(removed).toBe(1);
        expect(attempts).toBe(2);
        const names = readdirSync(dir.path).filter((name) => name.startsWith(PART_PREFIX));
        expect(names).toHaveLength(1);
        part.writeAt(0, data);
        expect(readFileSync(join(dir.path, names[0] ?? ""))).toEqual(data);
      } finally {
        part.abort();
      }
    } finally {
      dir.close();
    }
  });
});
