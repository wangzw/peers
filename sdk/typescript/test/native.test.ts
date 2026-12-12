import { execFileSync, spawn } from "node:child_process";
import {
  chmodSync,
  closeSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { createServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";

import {
  accountLockHeld,
  connectChecked,
  descriptorCloseOnExec,
  loadNative,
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
