/**
 * Tests of the runtime directory, socket paths and the getconf fallback.
 */

import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  fallbackBase,
  fallbackBaseUsable,
  GETCONF_TIMEOUT_MS,
  preferredRuntimeDir,
  resetFallbackCache,
  runGetconf,
  runtimeDir,
  runtimeDirCandidates,
  runtimeDirOccupied,
  socketPath,
  systemRuntimeDir,
  userSocketCandidates,
  type Paths,
} from "../../src/localclient/runtimeDir.js";

import { fakeStat, lstatFrom, pathsFor } from "./support.js";

const EUID = 1001;

beforeEach(resetFallbackCache);
afterEach(resetFallbackCache);

async function assertRejects(promise: Promise<unknown>): Promise<void> {
  let rejected = false;
  try {
    await promise;
  } catch {
    rejected = true;
  }
  expect(rejected).toBe(true);
}

describe("fixed paths", () => {
  it("names the system runtime directory by platform", () => {
    expect(systemRuntimeDir("linux")).toBe("/run/peers");
    expect(systemRuntimeDir("darwin")).toBe("/var/run/peers");
  });

  it("names the preferred runtime directory, which root shares with the system one", () => {
    expect(preferredRuntimeDir(1001, "linux")).toBe("/tmp/peers-1001");
    expect(preferredRuntimeDir(0, "linux")).toBe("/run/peers");
    expect(preferredRuntimeDir(0, "darwin")).toBe("/var/run/peers");
  });

  it("joins the socket name inside a runtime directory", () => {
    expect(socketPath("/run/user/1001/peers")).toBe("/run/user/1001/peers/broker.sock");
  });
});

describe("occupancy rules", () => {
  const lstat = lstatFrom({
    "/tmp/own": fakeStat({ uid: EUID }),
    "/tmp/other": fakeStat({ uid: 1002 }),
    "/tmp/plain-file": fakeStat({ mode: 0o100600, uid: EUID }),
    "/tmp/link": fakeStat({ mode: 0o120777, uid: EUID }),
  });

  it("treats a missing or own directory as unoccupied", () => {
    expect(runtimeDirOccupied("/tmp/absent", EUID, lstat)).toBe(false);
    expect(runtimeDirOccupied("/tmp/own", EUID, lstat)).toBe(false);
  });

  it("treats another account's directory, a plain file and a symbolic link as occupied", () => {
    expect(runtimeDirOccupied("/tmp/other", EUID, lstat)).toBe(true);
    expect(runtimeDirOccupied("/tmp/plain-file", EUID, lstat)).toBe(true);
    expect(runtimeDirOccupied("/tmp/link", EUID, lstat)).toBe(true);
  });

  const baseLstat = lstatFrom({
    "/base": fakeStat(),
    "/base/group": fakeStat({ mode: 0o040750 }),
    "/base/other": fakeStat({ uid: 1002 }),
    "/base/link": fakeStat({ mode: 0o120777 }),
  });

  it("accepts an owned private directory as a fallback base", () => {
    expect(fallbackBaseUsable("/base", EUID, baseLstat)).toBe(true);
  });

  it("refuses a group-accessible, foreign, symbolic or missing fallback base", () => {
    expect(fallbackBaseUsable("/base/group", EUID, baseLstat)).toBe(false);
    expect(fallbackBaseUsable("/base/other", EUID, baseLstat)).toBe(false);
    expect(fallbackBaseUsable("/base/link", EUID, baseLstat)).toBe(false);
    expect(fallbackBaseUsable("/base/absent", EUID, baseLstat)).toBe(false);
  });
});

describe("the getconf fallback base", () => {
  it("asks no getconf on Linux", async () => {
    const getconf = async (): Promise<string> => {
      throw new Error("getconf must not run on Linux");
    };
    expect(await fallbackBase(EUID, "linux", getconf)).toBe("/run/user/1001");
  });

  it("keeps a successful answer for the process", async () => {
    const calls: number[] = [];
    const getconf = async (timeoutMs: number): Promise<string> => {
      calls.push(timeoutMs);
      return "/private/tmp/user";
    };
    expect(await fallbackBase(EUID, "darwin", getconf)).toBe("/private/tmp/user");
    expect(await fallbackBase(EUID, "darwin", getconf)).toBe("/private/tmp/user");
    expect(calls).toEqual([5000]);
  });

  it("asks again after a failure", async () => {
    let calls = 0;
    const getconf = async (): Promise<string> => {
      calls += 1;
      if (calls === 1) {
        throw new Error("getconf is missing");
      }
      return "/private/tmp/user";
    };
    await assertRejects(fallbackBase(EUID, "darwin", getconf));
    expect(await fallbackBase(EUID, "darwin", getconf)).toBe("/private/tmp/user");
    expect(calls).toBe(2);
  });

  it("bounds the question at five seconds", async () => {
    const timeouts: number[] = [];
    await fallbackBase(EUID, "darwin", async (timeoutMs) => {
      timeouts.push(timeoutMs);
      return "/private/tmp/user";
    });
    expect(timeouts).toEqual([GETCONF_TIMEOUT_MS]);
    expect(GETCONF_TIMEOUT_MS).toBe(5000);
  });
});

describe("the runtime directory", () => {
  const unusedGetconf = async (): Promise<string> => {
    throw new Error("getconf must not run on Linux");
  };

  it("prefers the unoccupied preferred directory", async () => {
    const paths = pathsFor("linux", unusedGetconf);
    expect(await runtimeDir(EUID, paths, () => fakeStat())).toBe("/tmp/peers-1001");
  });

  it("falls back when another account occupies the preferred directory", async () => {
    const paths = pathsFor("linux", unusedGetconf);
    const lstat = lstatFrom({
      "/tmp/peers-1001": fakeStat({ uid: 1002 }),
      "/run/user/1001": fakeStat({ uid: EUID }),
    });
    expect(await runtimeDir(EUID, paths, lstat)).toBe("/run/user/1001/peers");
  });

  it("keeps the preferred directory when the fallback base is unusable", async () => {
    const paths = pathsFor("linux", unusedGetconf);
    const lstat = lstatFrom({
      "/tmp/peers-1001": fakeStat({ uid: 1002 }),
      "/run/user/1001": fakeStat({ mode: 0o040750 }),
    });
    expect(await runtimeDir(EUID, paths, lstat)).toBe("/tmp/peers-1001");
  });

  it("keeps the preferred directory when getconf fails", async () => {
    const paths = pathsFor("darwin", async () => {
      throw new Error("getconf failed");
    });
    const lstat = lstatFrom({ "/tmp/peers-1001": fakeStat({ uid: 1002 }) });
    expect(await runtimeDir(EUID, paths, lstat)).toBe("/tmp/peers-1001");
  });

  it("names both candidate directories once", async () => {
    const paths = pathsFor("linux", unusedGetconf);
    expect(await runtimeDirCandidates(EUID, paths, () => fakeStat())).toEqual([
      "/tmp/peers-1001",
      "/run/user/1001/peers",
    ]);
  });

  it("stops after a failed getconf", async () => {
    const paths = pathsFor("darwin", async () => {
      throw new Error("getconf failed");
    });
    expect(await runtimeDirCandidates(EUID, paths, () => fakeStat())).toEqual([
      "/tmp/peers-1001",
    ]);
  });

  it("gives root one candidate, the system directory", async () => {
    const paths = pathsFor("linux", unusedGetconf);
    expect(await runtimeDirCandidates(0, paths, () => fakeStat({ uid: 0 }))).toEqual([
      "/run/peers",
    ]);
  });

  it("names the user socket of each candidate directory", async () => {
    const paths = pathsFor("linux", unusedGetconf);
    expect(await userSocketCandidates(EUID, paths, () => fakeStat())).toEqual([
      "/tmp/peers-1001/broker.sock",
      "/run/user/1001/peers/broker.sock",
    ]);
  });

  it("uses a supplied fallback base", async () => {
    const paths: Paths = {
      preferredRuntimeDir: () => "/preferred",
      systemRuntimeDir: () => "/system",
      fallbackBase: async () => "/fallback",
    };
    const lstat = lstatFrom({
      "/preferred": fakeStat({ uid: 1002 }),
      "/fallback": fakeStat({ uid: EUID }),
    });
    expect(await runtimeDir(EUID, paths, lstat)).toBe("/fallback/peers");
  });
});

describe("runGetconf", () => {
  it("answers an absolute directory on macOS", async () => {
    if (process.platform !== "darwin") {
      await assertRejects(runGetconf(GETCONF_TIMEOUT_MS));
      return;
    }
    expect(await runGetconf(GETCONF_TIMEOUT_MS)).toMatch(/^\//);
  });
});
