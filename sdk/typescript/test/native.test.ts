import { execFileSync, spawn } from "node:child_process";
import {
  chmodSync,
  closeSync,
  constants,
  fstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { createServer, type Server } from "node:net";
import { constants as osConstants, tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";

import {
  accountLockHeld,
  connectChecked,
  descriptorCloseOnExec,
  directFunctions,
  fileFunctions,
  loadNative,
  nativeFileFunctions,
  type DirectAddon,
  type FileFunctions,
  type NativeAddon,
} from "../src/native.js";

const workDirs: string[] = [];

const TEMPLATE = "peers-native-";
const SOCKET_NAME = "broker.sock";
const MAX_SOCKET_NAME = 16;
const SOCKET_PATH_LIMIT = process.platform === "darwin" ? 104 : 108;

function fits(base: string): boolean {
  return base.length + 1 + TEMPLATE.length + 6 + 1 + MAX_SOCKET_NAME < SOCKET_PATH_LIMIT;
}

function workDir(): string {
  const bases = [tmpdir()];
  const system = process.env.PEERS_TEST_SYSTEM_TMPDIR;
  if (system !== undefined && system !== "") {
    bases.push(system);
  }
  bases.push("/tmp");
  const base = bases.find(fits) ?? "/tmp";
  const dir = mkdtempSync(join(base, TEMPLATE));
  workDirs.push(dir);
  return dir;
}

function effectiveUid(): number {
  const geteuid = process.geteuid;
  if (geteuid === undefined) {
    throw new Error("process.geteuid is not available");
  }
  return geteuid();
}

async function listen(dir: string): Promise<{ path: string; server: Server }> {
  const path = join(dir, SOCKET_NAME);
  const server = createServer((socket) => socket.end());
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(path, resolve);
  });
  return { path, server };
}

async function close(server: Server): Promise<void> {
  await new Promise<void>((resolve) => server.close(() => resolve()));
}

afterEach(() => {
  for (const dir of workDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

it.skipIf(process.platform !== "linux")(
  "excludes network information from the report read at import",
  async () => {
    vi.resetModules();
    const report = process.report as unknown as
      | { excludeNetwork: boolean; getReport(options?: unknown): unknown }
      | undefined;
    expect(report).toBeDefined();
    if (report === undefined) {
      return;
    }
    const original = report.getReport;
    const previous = report.excludeNetwork;
    const seen: boolean[] = [];
    report.getReport = (options?: unknown) => {
      seen.push(report.excludeNetwork);
      return original.call(report, options);
    };
    try {
      await import("../src/native.js");
    } finally {
      report.getReport = original;
    }
    expect(seen).toEqual([true]);
    expect(report.excludeNetwork).toBe(previous);
  },
);

it("reads the credentials of the process answering the socket", async () => {
  const dir = workDir();
  const { path, server } = await listen(dir);
  try {
    const credentials = await connectChecked(path, 1000);
    try {
      expect(credentials.uid).toBe(effectiveUid());
      if (process.platform === "darwin") {
        // XUCRED_VERSION in <sys/ucred.h>.
        expect(credentials.version).toBe(0);
      } else {
        expect(credentials.version).toBeUndefined();
      }
    } finally {
      closeSync(credentials.fd);
    }
  } finally {
    await close(server);
  }
});

it("marks the connected descriptor close-on-exec", async () => {
  const dir = workDir();
  const { path, server } = await listen(dir);
  const credentials = await connectChecked(path, 1000);
  try {
    expect(descriptorCloseOnExec(credentials.fd)).toBe(true);
  } finally {
    closeSync(credentials.fd);
    await close(server);
  }
});

it("does not pass the connected descriptor to a child process", async () => {
  const dir = workDir();
  const { path, server } = await listen(dir);
  const credentials = await connectChecked(path, 1000);
  try {
    const listDir = process.platform === "darwin" ? "/dev/fd" : "/proc/self/fd";
    const script = `process.stdout.write(require("node:fs").readdirSync(${JSON.stringify(listDir)}).join(" "))`;
    const listed = execFileSync(process.execPath, ["-e", script], { encoding: "utf8" });
    const descriptors = listed.split(/\s+/).filter(Boolean).map(Number);
    expect(descriptors).not.toContain(credentials.fd);
  } finally {
    closeSync(credentials.fd);
    await close(server);
  }
});

it("reports ENOENT for a missing path and ECONNREFUSED for a stale socket", async () => {
  const dir = workDir();
  await expect(connectChecked(join(dir, "missing.sock"), 1000)).rejects.toMatchObject({
    code: "ENOENT",
  });
  const stale = join(dir, "stale.sock");
  execFileSync("python3", [
    "-c",
    "import socket, sys; s = socket.socket(socket.AF_UNIX); s.bind(sys.argv[1]); s.close()",
    stale,
  ]);
  await expect(connectChecked(stale, 1000)).rejects.toMatchObject({ code: "ECONNREFUSED" });
});

it("reports EACCES for a socket inside a directory without search permission", async (ctx) => {
  if (effectiveUid() === 0) {
    ctx.skip("root bypasses the directory search permission");
    return;
  }
  const dir = workDir();
  const locked = join(dir, "locked");
  mkdirSync(locked);
  const { path, server } = await listen(locked);
  await close(server);
  chmodSync(locked, 0o400);
  try {
    await expect(connectChecked(path, 1000)).rejects.toMatchObject({ code: "EACCES" });
  } finally {
    chmodSync(locked, 0o700);
  }
});

it("reports the account lock held by another process only while it holds it", async () => {
  const dir = workDir();
  const lock = join(dir, "lock");
  writeFileSync(lock, "");
  const euid = effectiveUid();
  expect(accountLockHeld(lock, euid)).toBe(false);
  expect(accountLockHeld(lock, euid)).toBe(false);
  const script =
    "import fcntl, sys, time; f = open(sys.argv[1], 'r+'); fcntl.flock(f, fcntl.LOCK_EX); print('held', flush=True); time.sleep(60)";
  const holder = spawn("python3", ["-c", script, lock], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  try {
    const stdout = holder.stdout;
    if (stdout === null) {
      throw new Error("the lock holder has no stdout");
    }
    await new Promise<void>((resolve) => stdout.once("data", () => resolve()));
    expect(accountLockHeld(lock, euid)).toBe(true);
  } finally {
    holder.kill();
    await new Promise<void>((resolve) => holder.once("exit", () => resolve()));
  }
  expect(accountLockHeld(lock, euid)).toBe(false);
});

it("never reports the account lock held for a symbolic link", () => {
  const dir = workDir();
  const lock = join(dir, "lock");
  writeFileSync(lock, "");
  const link = join(dir, "lock.link");
  symlinkSync(lock, link);
  expect(accountLockHeld(link, effectiveUid())).toBe(false);
});

function files(): FileFunctions {
  if (nativeFileFunctions === undefined) {
    throw new Error("the loaded addon has no file functions");
  }
  return nativeFileFunctions;
}

const addon: NativeAddon = {
  connectChecked() {},
  accountLockHeld() {
    return false;
  },
  descriptorCloseOnExec() {
    return true;
  },
};

it("refuses a platform other than Linux and macOS, naming it", () => {
  expect(() =>
    loadNative({ platform: "win32", arch: "x64", glibcVersion: "2.35", load: () => addon }),
  ).toThrow(/win32/);
});

it("refuses an architecture other than x64 and arm64, naming it", () => {
  expect(() =>
    loadNative({ platform: "linux", arch: "ia32", glibcVersion: "2.35", load: () => addon }),
  ).toThrow(/ia32/);
});

it("refuses Linux without glibc, naming musl", () => {
  expect(() =>
    loadNative({ platform: "linux", arch: "x64", glibcVersion: undefined, load: () => addon }),
  ).toThrow(/musl/);
});

it("accepts Linux with glibc and macOS", () => {
  expect(loadNative({ platform: "linux", arch: "x64", glibcVersion: "2.35", load: () => addon })).toBe(
    addon,
  );
  expect(loadNative({ platform: "darwin", arch: "arm64", load: () => addon })).toBe(addon);
});

it("reports a missing addon with the platform and architecture", () => {
  expect(() =>
    loadNative({
      platform: "linux",
      arch: "arm64",
      glibcVersion: "2.35",
      load: () => {
        throw new Error("No native build was found for platform=linux arch=arm64");
      },
    }),
  ).toThrow(/linux-arm64/);
});

function openDir(dir: string): number {
  return openSync(dir, constants.O_RDONLY | constants.O_DIRECTORY);
}

function errnoOf(call: () => unknown): string {
  try {
    call();
  } catch (error) {
    return (error as { code?: string }).code ?? "";
  }
  return "";
}

it("creates a file exclusively with mode 0600 and a close-on-exec descriptor", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  let fd = -1;
  try {
    fd = files().openatCreate(dirFd, "new");
    expect(fstatSync(fd).mode & 0o777).toBe(0o600);
    expect(descriptorCloseOnExec(fd)).toBe(true);
    expect(errnoOf(() => files().openatCreate(dirFd, "new"))).toBe("EEXIST");
    symlinkSync(join(dir, "new"), join(dir, "link"));
    expect(errnoOf(() => files().openatCreate(dirFd, "link"))).toBe("EEXIST");
  } finally {
    if (fd >= 0) {
      closeSync(fd);
    }
    closeSync(dirFd);
  }
});

it("opens a directory without following a link, creating it with mode 0700 only when asked", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  const opened: number[] = [];
  try {
    expect(errnoOf(() => files().openDirNoFollow(dirFd, "child", false))).toBe("ENOENT");
    opened.push(files().openDirNoFollow(dirFd, "child", true));
    expect(statSync(join(dir, "child")).mode & 0o777).toBe(0o700);
    expect(descriptorCloseOnExec(opened[0] ?? -1)).toBe(true);
    opened.push(files().openDirNoFollow(dirFd, "child", true));
    symlinkSync(join(dir, "child"), join(dir, "child-link"));
    // Linux reports ENOTDIR and macOS ELOOP for a link under O_NOFOLLOW|O_DIRECTORY.
    expect(["ELOOP", "ENOTDIR"]).toContain(
      errnoOf(() => files().openDirNoFollow(dirFd, "child-link", false)),
    );
  } finally {
    for (const fd of opened) {
      closeSync(fd);
    }
    closeSync(dirFd);
  }
});

it("returns the real path of a descriptor", () => {
  const dir = workDir();
  const file = join(dir, "target");
  writeFileSync(file, "x");
  const link = join(dir, "target-link");
  symlinkSync(file, link);
  const fd = openSync(link, constants.O_RDONLY);
  try {
    expect(files().descriptorPath(fd)).toEqual(Buffer.from(realpathSync(file)));
  } finally {
    closeSync(fd);
  }
});

it("links and renames without replacing an existing name, and unlinks", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  try {
    writeFileSync(join(dir, "a"), "content");
    expect(() => files().linkatNoReplace(dirFd, "a", "b")).not.toThrow();
    expect(readFileSync(join(dir, "b"), "utf8")).toBe("content");
    expect(errnoOf(() => files().linkatNoReplace(dirFd, "a", "b"))).toBe("EEXIST");
    expect(errnoOf(() => files().renameNoReplace(dirFd, "a", "b"))).toBe("EEXIST");
    expect(() => files().renameNoReplace(dirFd, "a", "c")).not.toThrow();
    expect(readFileSync(join(dir, "c"), "utf8")).toBe("content");
    expect(() => files().unlinkat(dirFd, "c")).not.toThrow();
    expect(errnoOf(() => statSync(join(dir, "c")))).toBe("ENOENT");
  } finally {
    closeSync(dirFd);
  }
});

it("reports the file system type as a number on Linux and a string on macOS", () => {
  const dir = workDir();
  const fd = openDir(dir);
  try {
    const type = files().fstatfsType(fd);
    if (process.platform === "darwin") {
      expect(typeof type).toBe("string");
    } else {
      expect(typeof type).toBe("number");
    }
  } finally {
    closeSync(fd);
  }
});

it("allocates disk blocks for a file", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  const fd = files().openatCreate(dirFd, "alloc");
  try {
    expect(() => files().fallocate(fd, 0, 1 << 20)).not.toThrow();
    if (process.platform === "linux") {
      expect(fstatSync(fd).blocks * 512).toBeGreaterThanOrEqual(1 << 20);
    }
  } finally {
    closeSync(fd);
    closeSync(dirFd);
  }
});

it("reports a non-blocking lock held by another descriptor as false", () => {
  const dir = workDir();
  const file = join(dir, "lock");
  writeFileSync(file, "");
  const first = openSync(file, constants.O_RDWR);
  const second = openSync(file, constants.O_RDWR);
  try {
    expect(files().flock(first, true, true)).toBe(true);
    expect(files().flock(second, true, true)).toBe(false);
    closeSync(first);
    expect(files().flock(second, true, true)).toBe(true);
  } finally {
    closeSync(second);
  }
});

function grantOtherAccountWrite(dir: string): boolean {
  try {
    if (process.platform === "darwin") {
      execFileSync("chmod", ["+a", "daemon allow write,add_file,add_subdirectory,delete_child", dir], {
        stdio: "ignore",
      });
    } else {
      execFileSync("setfacl", ["-m", "u:1:rwx", dir], { stdio: "ignore" });
    }
    return true;
  } catch (error) {
    if ((error as { code?: string }).code === "ENOENT") {
      return false;
    }
    throw error;
  }
}

it("reports whether an ACL lets another account write to a directory", (ctx) => {
  const dir = workDir();
  const fd = openDir(dir);
  const ownerUid = statSync(dir).uid;
  try {
    expect(files().aclGrantsOthersWrite(fd, ownerUid)).toBe(false);
    if (!grantOtherAccountWrite(dir)) {
      ctx.skip("setfacl (Linux) or chmod +a (macOS) is not available");
      return;
    }
    expect(files().aclGrantsOthersWrite(fd, ownerUid)).toBe(true);
  } finally {
    closeSync(fd);
  }
});

it("refuses a negative, fractional or unsafe byte range and a name with NUL", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  const fd = files().openatCreate(dirFd, "range");
  try {
    expect(() => files().fallocate(fd, -1, 10)).toThrow();
    expect(() => files().fallocate(fd, 0, 1.5)).toThrow();
    expect(() => files().fallocate(fd, 0, 2 ** 53)).toThrow();
    expect(() => files().fallocate(fd, Number.NaN, 1)).toThrow();
    expect(() => files().fallocate(fd, 0, 0)).not.toThrow();
    expect(() => files().openatCreate(dirFd, "a\u0000b")).toThrow(/NUL/);
  } finally {
    closeSync(fd);
    closeSync(dirFd);
  }
});

it.skipIf(process.platform !== "darwin")(
  "judges an extended ACL's allow entries by the owner and the permissions",
  () => {
    const cases: [string, boolean][] = [
      ["everyone allow add_file", true],
      ["everyone allow add_subdirectory", true],
      ["everyone allow delete_child", true],
      ["everyone allow writesecurity", true],
      ["everyone allow write,file_inherit,only_inherit", true],
      ["everyone deny add_file", false],
      ["owner allow add_file", false],
      [`${userInfo().username} allow add_file`, false],
      ["staff allow add_file", true],
    ];
    for (const [entry, refused] of cases) {
      const dir = workDir();
      // Clear any ACL the temporary directory inherited, then add only this entry.
      execFileSync("chmod", ["-N", dir], { stdio: "ignore" });
      execFileSync("chmod", ["+a", entry, dir], { stdio: "ignore" });
      const fd = openDir(dir);
      try {
        expect(files().aclGrantsOthersWrite(fd, statSync(dir).uid)).toBe(refused);
      } finally {
        closeSync(fd);
      }
    }
    const dir = workDir();
    execFileSync("chmod", ["-N", dir], { stdio: "ignore" });
    const fd = openDir(dir);
    try {
      expect(files().aclGrantsOthersWrite(fd, statSync(dir).uid)).toBe(false);
    } finally {
      closeSync(fd);
    }
  },
);

it.skipIf(process.platform !== "darwin")(
  "refuses the directory when the owner uid mapping reports an error",
  () => {
    const dir = workDir();
    const fd = openDir(dir);
    try {
      // A non-zero return is the mapping's errno, as mbr_uid_to_uuid returns it; EIO reads "Input/output error".
      expect(() =>
        files().aclGrantsOthersWriteWith(fd, statSync(dir).uid, () => osConstants.errno.EIO),
      ).toThrow(/input\/output error/i);
    } finally {
      closeSync(fd);
    }
  },
);

it("judges an ACL entry by its principal qualifier and rights", () => {
  const guid = (hex: string): Buffer => Buffer.from(hex, "hex");
  const fingerprint = "abcdefabcdefabcdefabcdef";
  const wellKnown = (code: string): Buffer => guid(fingerprint + code);
  // The owner's UUID is the account's from mbr_uid_to_uuid, the one chmod +a files a concrete account's entry against.
  const owner = guid("6e07be5c360945f18c494b275c420f5b");
  const another = guid("ffeeddccbbaa99887766554433221100");
  const wellKnownOwner = wellKnown("0000000a");
  const wellKnownEverybody = wellKnown("0000000c");
  const wellKnownGroup = wellKnown("00000010");
  const wellKnownNobody = wellKnown("fffffffe");
  // write_data/add_file is 1 << 2 among the ACL rights bits.
  const addFile = 1 << 2;
  const refuses = (qualifier: Buffer, allow = true, rights = addFile): boolean =>
    files().aclEntryRefuses(allow, qualifier, owner, rights);
  expect(refuses(owner)).toBe(false);
  expect(refuses(wellKnownOwner)).toBe(false);
  expect(refuses(wellKnownEverybody)).toBe(true);
  expect(refuses(wellKnownGroup)).toBe(true);
  expect(refuses(wellKnownNobody)).toBe(false);
  expect(refuses(another)).toBe(true);
  expect(refuses(another, false)).toBe(false);
  expect(refuses(another, true, 1 << 1)).toBe(false);
});

it("returns the account name of a uid and an empty string for an unused uid", () => {
  expect(files().getpwuidName(effectiveUid())).toEqual(Buffer.from(userInfo().username));
  // macOS's nobody is 0xfffffffe, so choose a uid neither platform assigns.
  expect(files().getpwuidName(4_000_000_000)).toEqual(Buffer.alloc(0));
  expect(() => files().getpwuidName(Number.NaN)).toThrow();
});

it("stats a name in a directory without following a link", () => {
  const dir = workDir();
  const content = Buffer.from("data");
  writeFileSync(join(dir, "file"), content);
  symlinkSync(join(dir, "file"), join(dir, "link"));
  const dirFd = openDir(dir);
  try {
    const named = files().fstatatNoFollow(dirFd, "file");
    const fd = openSync(join(dir, "file"), constants.O_RDONLY);
    try {
      const status = fstatSync(fd, { bigint: true });
      expect(named.dev).toBe(status.dev);
      expect(named.ino).toBe(status.ino);
    } finally {
      closeSync(fd);
    }
    expect(named.mode & 0o170000).toBe(0o100000);
    expect(files().fstatatNoFollow(dirFd, "link").mode & 0o170000).toBe(0o120000);
    expect(errnoOf(() => files().fstatatNoFollow(dirFd, "missing"))).toBe("ENOENT");
  } finally {
    closeSync(dirFd);
  }
});

it("opens and lists a directory's entries through its descriptor", () => {
  const dir = workDir();
  writeFileSync(join(dir, "file"), "data");
  symlinkSync(join(dir, "file"), join(dir, "link"));
  const dirFd = openDir(dir);
  try {
    const entries = files().listDir(dirFd);
    const names = entries.map((entry) => entry.name.toString("utf8"));
    expect(names).toEqual(expect.arrayContaining(["file", "link"]));
    const listed = new Map(entries.map((entry) => [entry.name.toString("utf8"), entry]));
    expect(listed.get("file")?.size).toBe(4n);
    expect((listed.get("link")?.mode ?? 0) & 0o170000).toBe(0o120000);

    const fd = files().openatRead(dirFd, "file");
    expect(descriptorCloseOnExec(fd)).toBe(true);
    closeSync(fd);
    expect(errnoOf(() => files().openatRead(dirFd, "missing"))).toBe("ENOENT");
  } finally {
    closeSync(dirFd);
  }
});

it("attaches the numeric errno to an addon error", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  try {
    const fd = files().openatCreate(dirFd, "x");
    closeSync(fd);
    let error: unknown;
    try {
      files().openatCreate(dirFd, "x");
    } catch (caught) {
      error = caught;
    }
    expect((error as { errno?: number }).errno).toBe(-osConstants.errno.EEXIST);
  } finally {
    closeSync(dirFd);
  }
});

it("returns the C library's text for an errno", () => {
  expect(files().strerror(osConstants.errno.ELOOP)).toBe("Too many levels of symbolic links");
  expect(files().strerror(osConstants.errno.ENOENT)).toBe("No such file or directory");
  expect(files().strerror(osConstants.errno.EWOULDBLOCK)).toBe(
    "Resource temporarily unavailable",
  );
});

it("reports the bytes available on the descriptor's volume", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  try {
    expect(files().statfsAvailable(dirFd)).toBeGreaterThan(0);
  } finally {
    closeSync(dirFd);
  }
});

it("reports whether the directory's volume is case-sensitive", () => {
  const dir = workDir();
  const dirFd = openDir(dir);
  try {
    const sensitive = files().isCaseSensitive(dirFd);
    expect(typeof sensitive).toBe("boolean");
    if (process.platform === "linux") {
      expect(sensitive).toBe(true);
    }
  } finally {
    closeSync(dirFd);
  }
});

it("returns the file functions of a complete addon and undefined for an incomplete one", () => {
  const complete = files();
  expect(fileFunctions(complete)).toBe(complete);
  const all = (): Partial<FileFunctions> => ({
    openatCreate: complete.openatCreate,
    openDirNoFollow: complete.openDirNoFollow,
    descriptorPath: complete.descriptorPath,
    linkatNoReplace: complete.linkatNoReplace,
    unlinkat: complete.unlinkat,
    renameNoReplace: complete.renameNoReplace,
    fstatfsType: complete.fstatfsType,
    fallocate: complete.fallocate,
    flock: complete.flock,
    aclGrantsOthersWrite: complete.aclGrantsOthersWrite,
    aclGrantsOthersWriteWith: complete.aclGrantsOthersWriteWith,
    aclEntryRefuses: complete.aclEntryRefuses,
    getpwuidName: complete.getpwuidName,
    fstatatNoFollow: complete.fstatatNoFollow,
    isCaseSensitive: complete.isCaseSensitive,
    openatRead: complete.openatRead,
    listDir: complete.listDir,
    statfsAvailable: complete.statfsAvailable,
    strerror: complete.strerror,
  });
  for (const key of Object.keys(all())) {
    const partial = all();
    delete partial[key as keyof FileFunctions];
    expect(fileFunctions(partial)).toBeUndefined();
  }
  expect(fileFunctions({})).toBeUndefined();
});

it("returns the direct-copy functions of a complete addon and wraps their callbacks", async () => {
  const connection = { fd: 7, uid: 1000 };
  const frame = { data: Buffer.from([1, 2]), fd: -1 };
  const calls: string[] = [];
  const complete: DirectAddon = {
    directListen(path) {
      calls.push(`listen:${path}`);
      return 11;
    },
    directClose(fd) {
      calls.push(`close:${fd}`);
    },
    directAccept(_listenFd, _timeoutMs, callback) {
      calls.push("accept");
      callback(null, connection);
    },
    directConnect(path, _timeoutMs, callback) {
      calls.push(`connect:${path}`);
      callback(null, connection);
    },
    directSendFrame(fd, data, passFd, _timeoutMs, callback) {
      calls.push(`send:${fd}:${data.length}:${passFd}`);
      callback(null);
    },
    directRecvFrame(fd, _timeoutMs, maxFrame, callback) {
      calls.push(`recv:${fd}:${maxFrame}`);
      callback(null, frame);
    },
    directIsReadOnly(fd) {
      calls.push(`readonly:${fd}`);
      return true;
    },
    directRegisterFd(fd) {
      calls.push(`register:${fd}`);
    },
  };
  const direct = directFunctions(complete);
  expect(direct).toBeDefined();
  expect(direct!.listen("/tmp/s")).toBe(11);
  direct!.close(11);
  await expect(direct!.accept(11, 5)).resolves.toEqual(connection);
  await expect(direct!.connect("/tmp/s", 5)).resolves.toEqual(connection);
  await direct!.sendFrame(7, new Uint8Array([1, 2, 3]), -1, 5);
  await expect(direct!.recvFrame(7, 5, 4096)).resolves.toEqual(frame);
  expect(direct!.isReadOnly(7)).toBe(true);
  direct!.registerFd?.(7);
  expect(calls).toEqual([
    "listen:/tmp/s",
    "close:11",
    "accept",
    "connect:/tmp/s",
    "send:7:3:-1",
    "recv:7:4096",
    "readonly:7",
    "register:7",
  ]);

  const timeout = directFunctions({
    ...complete,
    directAccept(_listenFd, _timeoutMs, callback) {
      callback(Object.assign(new Error("timed out"), { code: "ETIMEDOUT" }));
    },
    directRecvFrame(_fd, _timeoutMs, _maxFrame, callback) {
      callback(Object.assign(new Error("timed out"), { code: "ETIMEDOUT" }));
    },
  } as Partial<DirectAddon>);
  await expect(timeout!.accept(11, 5)).resolves.toBeNull();
  await expect(timeout!.recvFrame(7, 5, 4096)).resolves.toBeNull();

  const failing = directFunctions({
    ...complete,
    directAccept(_listenFd, _timeoutMs, callback) {
      callback(Object.assign(new Error("closed"), { code: "ECANCELED" }));
    },
    directConnect(_path, _timeoutMs, callback) {
      callback(Object.assign(new Error("refused"), { code: "ECONNREFUSED" }));
    },
    directSendFrame(_fd, _data, _passFd, _timeoutMs, callback) {
      callback(Object.assign(new Error("closed"), { code: "EPIPE" }));
    },
    directRecvFrame(_fd, _timeoutMs, _maxFrame, callback) {
      callback(null);
    },
  } as Partial<DirectAddon>);
  await expect(failing!.accept(11, 5)).rejects.toMatchObject({ code: "ECANCELED" });
  await expect(failing!.connect("/tmp/s", 5)).rejects.toMatchObject({ code: "ECONNREFUSED" });
  await expect(failing!.sendFrame(7, new Uint8Array([1]), -1, 5)).rejects.toMatchObject({
    code: "EPIPE",
  });
  await expect(failing!.recvFrame(7, 5, 4096)).resolves.toBeNull();

  const sawFd = directFunctions({
    ...complete,
    directRecvFrame(_fd, _timeoutMs, _maxFrame, callback) {
      callback(Object.assign(new Error("closed"), { code: "ECONNRESET" }), undefined, true);
    },
  } as Partial<DirectAddon>);
  await expect(sawFd!.recvFrame(7, 5, 4096)).rejects.toMatchObject({
    code: "ECONNRESET",
    fdSeen: true,
  });
  const timeoutAfterFd = directFunctions({
    ...complete,
    directRecvFrame(_fd, _timeoutMs, _maxFrame, callback) {
      callback(Object.assign(new Error("timed out"), { code: "ETIMEDOUT" }), undefined, true);
    },
  } as Partial<DirectAddon>);
  await expect(timeoutAfterFd!.recvFrame(7, 5, 4096)).rejects.toMatchObject({
    code: "ETIMEDOUT",
    fdSeen: true,
  });
  let receivedHardTimeout: number | undefined;
  const hardBounded = directFunctions({
    ...complete,
    directRecvFrame(_fd, _timeoutMs, _maxFrame, callback, hardTimeoutMs) {
      receivedHardTimeout = hardTimeoutMs;
      callback(null, frame);
    },
  } as Partial<DirectAddon>);
  await expect(hardBounded!.recvFrame(7, 5, 4096, 123)).resolves.toEqual(frame);
  expect(receivedHardTimeout).toBe(123);
  expect(direct!.recvFdSeen).toBeUndefined();
  const seenBound = directFunctions({
    ...complete,
    directRecvFdSeen(fd) {
      return fd === 7;
    },
  } as Partial<DirectAddon>);
  expect(seenBound!.recvFdSeen?.(7)).toBe(true);
  expect(seenBound!.recvFdSeen?.(8)).toBe(false);

  const noConnection = directFunctions({
    ...complete,
    directConnect(_path, _timeoutMs, callback) {
      callback(null);
    },
  } as Partial<DirectAddon>);
  await expect(noConnection!.connect("/tmp/s", 5)).rejects.toThrow(/no connection/);

  for (const key of Object.keys(complete)) {
    const partial: Partial<DirectAddon> = { ...complete };
    delete partial[key as keyof DirectAddon];
    if (key === "directRegisterFd") {
      expect(directFunctions(partial)).toBeDefined();
      expect(directFunctions(partial)!.registerFd).toBeUndefined();
    } else {
      expect(directFunctions(partial)).toBeUndefined();
    }
  }
  expect(directFunctions({})).toBeUndefined();
});
