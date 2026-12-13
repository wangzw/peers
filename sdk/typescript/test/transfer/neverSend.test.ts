import { execFileSync } from "node:child_process";
import {
  linkSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import type { Logger } from "../../src/topics.js";
import { utf8 } from "../../src/transfer/bytes.js";
import {
  expandPolicyEntries,
  HARD_LINK_WALK_BOUND,
  neverSendEntry as findOpened,
  neverSendGiven,
  type NeverSendOptions,
} from "../../src/transfer/neverSend.js";
import type { Policy } from "../../src/transfer/policy.js";

function neverSendEntry(
  policy: Policy,
  path: string,
  realPath: string,
  dev: bigint,
  ino: bigint,
  nlink: number,
  log: Logger,
  options?: NeverSendOptions,
  insensitive = false,
): string | undefined {
  const entries = expandPolicyEntries(policy.neverSend, options);
  const given = neverSendGiven(entries, [utf8(path)], insensitive);
  if (given !== undefined) {
    return given.entry;
  }
  return findOpened(entries, utf8(realPath), dev, ino, nlink, insensitive, log)?.entry;
}

const workDirs: string[] = [];

function workDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "peers-never-"));
  workDirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of workDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function policy(neverSend: string[]): Policy {
  return {
    receiveDir: "",
    receiveQuotaMiB: 10240,
    minFreeMiB: 1024,
    noWriteDirs: [],
    neverSend,
    offerLifetime: 1_800_000,
    resumeWindow: 300_000,
    stallTimeout: 120_000,
  };
}

const silent: Logger = { debug() {}, warn() {}, error() {} };

describe("neverSendEntry", () => {
  it("matches an entry and every path below it by whole components", () => {
    const covered = neverSendEntry(
      policy(["/a/secret"]),
      "/a/secret/f",
      "/a/secret/f",
      1n,
      2n,
      1,
      silent,
      { euid: 1 },
    );
    expect(covered).toBe("/a/secret");
    expect(
      neverSendEntry(policy(["/a/secret"]), "/a/secretx/f", "/a/secretx/f", 1n, 2n, 1, silent, {
        euid: 1,
      }),
    ).toBeUndefined();
    expect(
      neverSendEntry(policy(["/a/secret/"]), "/a/secret", "/a/secret", 1n, 2n, 1, silent, {
        euid: 1,
      }),
    ).toBe("/a/secret/");
  });

  it("matches the resolved path of the file as well as the given one", () => {
    const dir = workDir();
    const real = join(dir, "real");
    mkdirSync(real);
    writeFileSync(join(real, "f"), "x");
    const link = join(dir, "link");
    symlinkSync(real, link);
    const entry = neverSendEntry(
      policy([link]),
      join(dir, "elsewhere"),
      join(real, "f"),
      1n,
      2n,
      1,
      silent,
      { euid: 1 },
    );
    expect(entry).toBe(link);
  });

  it("matches the given path before resolving it", () => {
    const entry = neverSendEntry(
      policy(["/a"]),
      "/a/b",
      "/z/y",
      1n,
      2n,
      1,
      silent,
      { euid: 1 },
    );
    expect(entry).toBe("/a");
  });

  it("expands a home entry to every account when the effective uid is 0", () => {
    const listing = [
      { name: "alice", home: "/home/alice" },
      { name: "root", home: "/root" },
    ];
    const options = { euid: 0, listAccounts: () => listing };
    expect(
      neverSendEntry(
        policy(["~/.ssh"]),
        "/home/alice/.ssh/id",
        "/home/alice/.ssh/id",
        1n,
        2n,
        1,
        silent,
        options,
      ),
    ).toBe("~/.ssh");
    expect(
      neverSendEntry(policy(["~/.ssh"]), "/root/.ssh/id", "/root/.ssh/id", 1n, 2n, 1, silent, options),
    ).toBe("~/.ssh");
    expect(
      neverSendEntry(
        policy(["~/.ssh"]),
        "/home/bob/.ssh/id",
        "/home/bob/.ssh/id",
        1n,
        2n,
        1,
        silent,
        options,
      ),
    ).toBeUndefined();
  });

  it("unions the account database with /Users under root on macOS", () => {
    const options: NeverSendOptions = {
      euid: 0,
      platform: "darwin",
      listAccounts: () => [{ name: "root", home: "/root" }],
      listUserHomes: () => [{ name: "alice", home: "/Users/alice" }],
    };
    expect(
      neverSendEntry(
        policy(["~/.ssh"]),
        "/Users/alice/.ssh/id",
        "/Users/alice/.ssh/id",
        1n,
        2n,
        1,
        silent,
        options,
      ),
    ).toBe("~/.ssh");
    expect(
      neverSendEntry(policy(["~/.ssh"]), "/root/.ssh/id", "/root/.ssh/id", 1n, 2n, 1, silent, options),
    ).toBe("~/.ssh");
    // Linux reads the account database alone.
    expect(
      findOpened(
        expandPolicyEntries(["~/.ssh"], { ...options, platform: "linux" }),
        utf8("/Users/alice/.ssh/id"),
        1n,
        2n,
        1,
        false,
        silent,
      ),
    ).toBeUndefined();
  });

  it("expands a home entry to the adapter's account when it is not root", () => {
    const home = "/home/someone";
    const listing = [{ name: "someone", home }];
    // A non-zero effective uid ignores the account database listing.
    expect(
      neverSendEntry(
        policy(["~/.ssh"]),
        "/definitely-not-a-home/.ssh/id",
        "/definitely-not-a-home/.ssh/id",
        1n,
        2n,
        1,
        silent,
        { euid: 1, listAccounts: () => listing },
      ),
    ).toBeUndefined();
  });

  it("refuses another hard link of the file under an entry", () => {
    const dir = workDir();
    const secret = join(dir, "secret");
    mkdirSync(secret);
    writeFileSync(join(secret, "target"), "x");
    const status = statSync(join(secret, "target"), { bigint: true });
    const entry = neverSendEntry(
      policy([secret]),
      join(dir, "elsewhere"),
      join(dir, "elsewhere"),
      status.dev,
      status.ino,
      2,
      silent,
      { euid: 1 },
    );
    expect(entry).toBe(secret);
  });

  it("keeps a file with one link out of the hard-link walk", () => {
    const dir = workDir();
    const secret = join(dir, "secret");
    mkdirSync(secret);
    writeFileSync(join(secret, "target"), "x");
    const status = statSync(join(secret, "target"), { bigint: true });
    expect(
      neverSendEntry(policy([secret]), "/z", "/z", status.dev, status.ino, 1, silent, { euid: 1 }),
    ).toBeUndefined();
  });

  it("records once that the hard-link walk stopped at its bound", () => {
    const dir = workDir();
    const entry = join(dir, "entry");
    mkdirSync(entry);
    for (let index = 0; index <= HARD_LINK_WALK_BOUND; index++) {
      writeFileSync(join(entry, `f${index}`), "");
    }
    const warnings: string[] = [];
    const logger: Logger = {
      debug() {},
      warn(message) {
        warnings.push(message);
      },
      error() {},
    };
    const target = join(dir, "target");
    writeFileSync(target, "");
    const status = statSync(target, { bigint: true });
    const matched = neverSendEntry(policy([entry]), target, target, status.dev, status.ino, 2, logger, {
      euid: 1,
    });
    expect(matched).toBeUndefined();
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain("bound");
  });

  it("does not record the bound when the entries hold no more files", () => {
    const dir = workDir();
    const entry = join(dir, "entry");
    mkdirSync(entry);
    writeFileSync(join(entry, "f"), "");
    const warnings: string[] = [];
    const logger: Logger = {
      debug() {},
      warn(message) {
        warnings.push(message);
      },
      error() {},
    };
    const target = join(dir, "target");
    writeFileSync(target, "");
    const status = statSync(target, { bigint: true });
    expect(
      neverSendEntry(policy([entry]), target, target, status.dev, status.ino, 2, logger, { euid: 1 }),
    ).toBeUndefined();
    expect(warnings).toHaveLength(0);
  });

  it("matches the given path with its directory components resolved", () => {
    const hit = neverSendGiven(
      expandPolicyEntries(["/a/secret"]),
      [utf8("/elsewhere"), utf8("/a/secret/missing")],
      false,
    );
    expect(hit?.path.toString()).toBe("/a/secret/missing");
  });

  it("reports a home entry before a plain entry that also matches", () => {
    const entries = expandPolicyEntries(["/home/u", "~/.ssh"], {
      euid: 0,
      listAccounts: () => [{ name: "u", home: "/home/u" }],
      platform: "linux",
    });
    const hit = neverSendGiven(entries, [utf8("/home/u/.ssh/id")], false);
    expect(hit?.entry).toBe("~/.ssh");
  });

  it("reports the first path that matches, with the given path before the resolved one", () => {
    const hit = neverSendGiven(
      expandPolicyEntries(["/x", "/y"]),
      [utf8("/y/link"), utf8("/x/file")],
      false,
    );
    expect(hit?.entry).toBe("/y");
    expect(hit?.path.toString()).toBe("/y/link");
  });

  it("walks a directory whose name is not valid UTF-8", () => {
    if (process.platform === "darwin") {
      return;
    }
    const dir = workDir();
    const entry = join(dir, "entry");
    mkdirSync(entry);
    const rawDir = Buffer.concat([Buffer.from(entry + "/"), Buffer.from([0xff])]);
    mkdirSync(rawDir);
    const link = Buffer.concat([rawDir, Buffer.from("/link")]);
    writeFileSync(link, "secret");
    const target = join(dir, "target");
    linkSync(link, target);
    const status = statSync(target, { bigint: true });
    const hit = findOpened(
      expandPolicyEntries([entry], { euid: 1 }),
      utf8(target),
      status.dev,
      status.ino,
      2,
      false,
      silent,
    );
    expect(hit?.entry).toBe(entry);
    expect(hit === undefined ? undefined : Buffer.from(hit.path)).toEqual(link);
  });

  it("compares the exact bytes of a path that is not valid UTF-8", () => {
    const realPath = Buffer.concat([utf8("/a/"), Buffer.from([0xff])]);
    const entries = expandPolicyEntries(["/a"], { euid: 1 });
    expect(findOpened(entries, realPath, 1n, 2n, 1, false, silent)?.entry).toBe("/a");
    expect(findOpened(entries, utf8("/a/x"), 1n, 2n, 1, false, silent)?.entry).toBe("/a");
  });

  it("uses an absolute $HOME for the adapter account's home", () => {
    const dir = workDir();
    const previous = process.env.HOME;
    try {
      process.env.HOME = join(dir, "home");
      const entries = expandPolicyEntries(["~/.ssh"], { euid: 1 });
      expect(entries.map((entry) => entry.path)).toEqual([join(dir, "home", ".ssh")]);
      process.env.HOME = "relative";
      const fallback = expandPolicyEntries(["~/.ssh"], { euid: 1 });
      expect(fallback[0]?.path).toBe(join(userInfo().homedir, ".ssh"));
    } finally {
      if (previous === undefined) {
        delete process.env.HOME;
      } else {
        process.env.HOME = previous;
      }
    }
  });

  it("continues with no entries when the account database lists none", () => {
    expect(
      expandPolicyEntries(["~/.ssh"], { euid: 0, platform: "linux", listAccounts: () => [] }),
    ).toEqual([]);
  });

  it("reads no account database for an empty entry list", () => {
    expect(
      expandPolicyEntries([], {
        euid: 0,
        listAccounts: () => {
          throw new Error("the database was read");
        },
      }),
    ).toEqual([]);
  });

  it("leaves out a home of / when expanding the entries", () => {
    const entries = expandPolicyEntries(["~/.ssh"], {
      euid: 0,
      platform: "darwin",
      listAccounts: () => [{ name: "root", home: "/root" }],
      listUserHomes: () => [{ name: "all", home: "/" }],
    });
    expect(entries.map((entry) => entry.path)).toEqual(["/root/.ssh"]);
  });

  it("folds each code point's simple lowercase when the volume is case-insensitive", () => {
    const dir = workDir();
    mkdirSync(join(dir, "secret"));
    writeFileSync(join(dir, "secret", "f"), "x");
    const entry = join(dir, "secret");
    const upper = join(dir, "SECRET", "F");
    expect(
      neverSendEntry(policy([entry]), upper, upper, 1n, 2n, 1, silent, { euid: 1 }, true),
    ).toBe(entry);
    expect(
      neverSendEntry(policy([entry]), upper, upper, 1n, 2n, 1, silent, { euid: 1 }, false),
    ).toBeUndefined();
    const umlaut = join(dir, "Ärger");
    expect(
      neverSendEntry(policy([umlaut]), join(dir, "ärger", "f"), join(dir, "ärger", "f"), 1n, 2n, 1, silent, { euid: 1 }, true),
    ).toBe(umlaut);
  });

  it("refuses another hard link of a file that is itself an entry", () => {
    const dir = workDir();
    const entry = join(dir, "credentials");
    writeFileSync(entry, "secret");
    const link = join(dir, "link");
    execFileSync("ln", [entry, link]);
    const status = statSync(link, { bigint: true });
    expect(
      neverSendEntry(policy([entry]), link, link, status.dev, status.ino, 2, silent, { euid: 1 }),
    ).toBe(entry);
  });
});
