import {
  mkdirSync,
  mkdtempSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import type { Logger } from "../../src/topics.js";
import { utf8 } from "../../src/transfer/bytes.js";
import {
  HARD_LINK_WALK_BOUND,
  neverSendEntry as findEntry,
  type NeverSendOptions,
  volumeIsCaseInsensitive,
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
): string | undefined {
  return findEntry(policy, utf8(path), utf8(realPath), dev, ino, nlink, log, options);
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

  it("compares the exact bytes of a path that is not valid UTF-8", () => {
    const realPath = Buffer.concat([utf8("/a/"), Buffer.from([0xff])]);
    expect(
      findEntry(policy(["/a"]), utf8("/elsewhere"), realPath, 1n, 2n, 1, silent, { euid: 1 }),
    ).toBe("/a");
    expect(
      findEntry(policy(["/a"]), utf8("/elsewhere"), utf8("/a/x"), 1n, 2n, 1, silent, { euid: 1 }),
    ).toBe("/a");
  });

  it("folds case on a case-insensitive volume and compares exactly otherwise", () => {
    const dir = workDir();
    mkdirSync(join(dir, "secret"));
    writeFileSync(join(dir, "secret", "f"), "x");
    const upper = join(dir, "SECRET", "F");
    const matched = neverSendEntry(
      policy([join(dir, "secret")]),
      upper,
      upper,
      1n,
      2n,
      1,
      silent,
      { euid: 1 },
    );
    if (process.platform === "darwin") {
      expect(matched).toBe(join(dir, "secret"));
    } else {
      expect(matched).toBeUndefined();
    }
  });
});

describe("volumeIsCaseInsensitive", () => {
  it("reports the platform's usual file system for a temporary directory", () => {
    expect(volumeIsCaseInsensitive(tmpdir())).toBe(process.platform === "darwin");
  });
});
