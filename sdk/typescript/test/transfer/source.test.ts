import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  fstatSync,
  mkdirSync,
  mkdtempSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { createServer, type Server } from "node:net";
import { homedir, tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import { create } from "@bufbuild/protobuf";

import {
  AuditEventKind,
  FileMessageSchema,
} from "../../src/gen/pkg/peers/localpb/local_pb.js";
import type { Logger } from "../../src/topics.js";
import { replaceInvalid } from "../../src/transfer/bytes.js";
import { checkOffer } from "../../src/transfer/offerCheck.js";
import {
  BLOCK_SIZE,
  type Policy,
  TransferError,
} from "../../src/transfer/policy.js";
import { openSource, SourceChangedError, stripDeleted } from "../../src/transfer/source.js";

const workDirs: string[] = [];
const servers: Server[] = [];

function workDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "peers-source-"));
  workDirs.push(dir);
  return dir;
}

/** socketPath returns a socket path short enough for the kernel's sun_path limit. */
function socketPath(): string {
  const base = process.env.PEERS_TEST_SYSTEM_TMPDIR ?? tmpdir();
  const dir = mkdtempSync(join(base, "peers-sock-"));
  workDirs.push(dir);
  return join(dir, "s");
}

afterEach(async () => {
  for (const server of servers.splice(0)) {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
  for (const dir of workDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function policy(overrides: Partial<Policy> = {}): Policy {
  return {
    receiveDir: "",
    receiveQuotaMiB: 10240,
    minFreeMiB: 1024,
    noWriteDirs: [],
    neverSend: [],
    offerLifetime: 1_800_000,
    resumeWindow: 300_000,
    stallTimeout: 120_000,
    ...overrides,
  };
}

const silent: Logger = { debug() {}, warn() {}, error() {} };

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

async function refusal(
  callback: () => Promise<unknown> | unknown,
): Promise<TransferError> {
  try {
    await callback();
  } catch (error) {
    if (error instanceof TransferError) {
      return error;
    }
    throw error;
  }
  throw new Error("the call was accepted");
}

function euid(): number {
  const geteuid = process.geteuid;
  if (geteuid === undefined) {
    throw new Error("process.geteuid is not available");
  }
  return geteuid();
}

describe("openSource", () => {
  it("describes a regular file in the offer", async () => {
    const dir = workDir();
    const realDir = realpathSync(dir);
    const file = join(dir, "a.txt");
    const content = Buffer.from("hello world\n");
    writeFileSync(file, content);
    const log = recorder();
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "a note",
      report: log.report,
      log: silent,
    });
    try {
      await source.hash();
      const offer = source.offer();
      const status = statSync(file, { bigint: true });
      expect(offer.path).toBe(file);
      expect(offer.realPath).toBe(join(realDir, "a.txt"));
      expect(offer.name).toBe("a.txt");
      expect(offer.pathType).toBe("file");
      expect(offer.size).toBe(BigInt(content.length));
      expect(offer.sha256).toBe(createHash("sha256").update(content).digest("hex"));
      expect(offer.mode).toBe(Number(status.mode & 0o7777n));
      expect(offer.owner?.uid).toBe(Number(status.uid));
      expect(offer.owner?.name).toBe(userInfo().username);
      expect(offer.modified).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/);
      expect(offer.delivery).toBe("inline");
      expect(offer.note).toBe("a note");
      expect(offer.mediaType).toBe("text/plain");
      expect(offer.key.length).toBe(0);
      expect(source.inline()).toEqual(content);
      expect(log.reports).toHaveLength(0);
    } finally {
      source.close();
    }
  });

  it("guesses the media type from the design's extension table", async () => {
    const dir = workDir();
    const cases: [string, string][] = [
      ["a.yaml", "application/yaml"],
      ["a.htm", "text/html"],
      ["a.İCO", "application/octet-stream"],
    ];
    for (const [name, expected] of cases) {
      writeFileSync(join(dir, name), "x");
      const source = openSource(policy(), {
        path: name,
        workDir: dir,
        note: "",
        report: recorder().report,
      });
      try {
        await source.hash();
        expect(source.offer().mediaType).toBe(expected);
      } finally {
        source.close();
      }
    }
  });

  it("keeps the given path of a symbolic link and the resolved real path", async () => {
    const dir = workDir();
    const realDir = realpathSync(dir);
    const target = join(dir, "target.bin");
    writeFileSync(target, "data");
    const link = join(dir, "link.bin");
    symlinkSync(target, link);
    const source = openSource(policy(), {
      path: link,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      const offer = source.offer();
      expect(offer.path).toBe(link);
      expect(offer.realPath).toBe(join(realDir, "target.bin"));
      expect(offer.pathType).toBe("symlink");
      expect(offer.name).toBe("link.bin");
      expect(offer.mediaType).toBe("application/octet-stream");
    } finally {
      source.close();
    }
  });

  it("keeps the exact bytes of a real path that is not valid UTF-8", async (ctx) => {
    if (process.platform === "darwin") {
      ctx.skip("APFS refuses a name that is not valid UTF-8");
      return;
    }
    const dir = workDir();
    const realDir = realpathSync(dir);
    const raw = Buffer.concat([Buffer.from(realDir + "/"), Buffer.from([0xff])]);
    writeFileSync(raw, "data");
    const link = join(dir, "link");
    symlinkSync(raw, link);
    const source = openSource(policy(), {
      path: link,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      const offer = source.offer();
      expect(offer.realPath).toBe(replaceInvalid(raw));
      expect(Buffer.from(offer.realPathBytes)).toEqual(raw);
      const message = create(FileMessageSchema, {
        offerId: "7c1e4d2a-1b3c-4d5e-8f90-123456789abc",
        kind: { case: "offer", value: offer },
      });
      expect(checkOffer(message, "f".repeat(64))).toBeUndefined();
    } finally {
      source.close();
    }
  });

  it("joins a relative path to the working directory without cleaning it", async () => {
    const dir = workDir();
    mkdirSync(join(dir, "sub"));
    writeFileSync(join(dir, "rel.md"), "# x");
    const given = "sub/../rel.md";
    const source = openSource(policy(), {
      path: given,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      expect(source.offer().path).toBe(`${dir}/${given}`);
      expect(source.offer().mediaType).toBe("text/markdown");
    } finally {
      source.close();
    }
  });

  it("defers the close until an in-flight hash ends", async () => {
    const dir = workDir();
    const file = join(dir, "large");
    writeFileSync(file, Buffer.alloc(750_001, 1));
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    const pending = source.hash();
    source.close();
    await pending;
    expect(() => source.readBlock(0, Buffer.alloc(BLOCK_SIZE))).toThrow("closed");
  });

  it("expands a leading home path", async () => {
    const name = `peers-missing-${process.pid}`;
    const error = await refusal(() =>
      openSource(policy(), {
        path: `~/${name}`,
        workDir: homedir(),
        note: "",
        report: recorder().report,
      }),
    );
    expect(error.text).toContain(join(homedir(), name));
  });

  it("refuses a directory, a device, a FIFO and a socket, naming the kind", async () => {
    const dir = workDir();
    const directory = await refusal(() =>
      openSource(policy(), {
        path: dir,
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(directory.text).toContain("is a directory; pack it into one file first");

    const device = await refusal(() =>
      openSource(policy(), {
        path: "/dev/null",
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(device.text).toContain("is a device; only a regular file can be sent");

    const fifo = join(dir, "fifo");
    execFileSync("mkfifo", [fifo]);
    const fifoRefusal = await refusal(() =>
      openSource(policy(), {
        path: fifo,
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(fifoRefusal.text).toContain("is a FIFO; only a regular file can be sent");

    const socket = socketPath();
    const server = createServer((connection) => connection.end());
    servers.push(server);
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(socket, resolve);
    });
    const socketRefusal = await refusal(() =>
      openSource(policy(), {
        path: socket,
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(socketRefusal.text).toContain("is a socket; only a regular file can be sent");
  });

  it("refuses a file of a kernel pseudo file system on Linux", async () => {
    if (process.platform !== "linux") {
      return;
    }
    const error = await refusal(() =>
      openSource(policy(), {
        path: "/proc/self/status",
        workDir: "/",
        note: "",
        report: recorder().report,
      }),
    );
    expect(error.text).toContain("file on a pseudo file system");
  });

  it("refuses a path with a NUL byte as an invalid argument", async () => {
    const dir = workDir();
    const error = await refusal(() =>
      openSource(policy(), { path: "a\u0000b", workDir: dir, note: "", report: recorder().report }),
    );
    expect(error.text).toContain("invalid argument");
    expect(error.text).not.toContain("ERR_INVALID_ARG_VALUE");
  });

  it("expands ~/ from the account database when $HOME is relative", async () => {
    const previous = process.env.HOME;
    try {
      process.env.HOME = "relative";
      const name = `peers-home-${process.pid}`;
      const error = await refusal(() =>
        openSource(policy(), { path: `~/${name}`, workDir: "/", note: "", report: recorder().report }),
      );
      expect(error.text).toContain(join(userInfo().homedir, name));
    } finally {
      if (previous === undefined) {
        delete process.env.HOME;
      } else {
        process.env.HOME = previous;
      }
    }
  });

  it("refuses an empty path", async () => {
    const error = await refusal(() =>
      openSource(policy(), { path: "", workDir: "/", note: "", report: recorder().report }),
    );
    expect(error.text).toBe('cannot open "": the path is empty');
  });

  it("refuses the never-send entry itself, a FIFO under it and a long path under it first", async () => {
    const dir = workDir();
    const secret = join(dir, "secret");
    mkdirSync(secret);
    let reports = 0;
    const report = (): void => {
      reports += 1;
    };
    const itself = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: secret,
        workDir: dir,
        note: "",
        report,
      }),
    );
    expect(itself.text).toContain("is under the never-send entry");

    execFileSync("mkfifo", [join(secret, "fifo")]);
    const fifo = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: join(secret, "fifo"),
        workDir: dir,
        note: "",
        report,
      }),
    );
    expect(fifo.text).toContain("is under the never-send entry");
    expect(fifo.text).not.toContain("FIFO");

    let deep = secret;
    while (deep.length < 4000) {
      deep = join(deep, "d".repeat(200));
    }
    const long = `${deep}/${"n".repeat(200)}`;
    expect(long.length).toBeGreaterThan(4096);
    const overlong = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: long,
        workDir: dir,
        note: "",
        report,
      }),
    );
    expect(overlong.text).toContain("is under the never-send entry");
    expect(reports).toBe(3);
  });

  it("refuses a chain of forty-one symbolic links with the kernel's ELOOP", async () => {
    const dir = workDir();
    const target = join(dir, "target");
    writeFileSync(target, "x");
    let previous = target;
    for (let index = 0; index < 41; index++) {
      const link = join(dir, `l${index}`);
      symlinkSync(previous, link);
      previous = link;
    }
    const error = await refusal(() =>
      openSource(policy(), { path: previous, workDir: dir, note: "", report: recorder().report }),
    );
    expect(error.text).toBe(
      `cannot open ${JSON.stringify(previous)}: too many levels of symbolic links`,
    );
  });

  it("refuses a dangling symbolic link with the C library's ENOENT text", async () => {
    const dir = workDir();
    const link = join(dir, "dangling");
    symlinkSync(join(dir, "missing"), link);
    const error = await refusal(() =>
      openSource(policy(), { path: link, workDir: dir, note: "", report: recorder().report }),
    );
    expect(error.text).toBe(`cannot open ${JSON.stringify(link)}: no such file or directory`);
  });

  it("refuses a symbolic link to a FIFO, leaving its writer blocked", async () => {
    if (process.platform !== "linux") {
      return;
    }
    const dir = workDir();
    const fifo = join(dir, "fifo");
    execFileSync("mkfifo", [fifo]);
    const link = join(dir, "link");
    symlinkSync(fifo, link);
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
      const error = await refusal(() =>
        openSource(policy(), { path: link, workDir: dir, note: "", report: recorder().report }),
      );
      expect(error.text).toContain("FIFO");
      await new Promise((resolve) => setTimeout(resolve, 1000));
      expect(writer.exitCode).toBeNull();
    } finally {
      const exited = new Promise<void>((resolve) => writer.once("exit", () => resolve()));
      writer.kill("SIGKILL");
      await exited;
    }
  });

  it("never opens a FIFO, leaving its writer blocked", async () => {
    if (process.platform !== "linux") {
      return;
    }
    const dir = workDir();
    const fifo = join(dir, "fifo");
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
      await refusal(() =>
        openSource(policy(), { path: fifo, workDir: dir, note: "", report: recorder().report }),
      );
      await new Promise((resolve) => setTimeout(resolve, 1000));
      expect(writer.exitCode).toBeNull();
    } finally {
      const exited = new Promise<void>((resolve) => writer.once("exit", () => resolve()));
      writer.kill("SIGKILL");
      await exited;
    }
  });

  it("strips a deleted suffix only for an unlinked Linux file", () => {
    const bytes = Buffer.from("/x (deleted)");
    if (process.platform === "linux") {
      expect(stripDeleted(bytes, { nlink: 0n }).toString()).toBe("/x");
    }
    expect(stripDeleted(bytes, { nlink: 1n })).toEqual(bytes);
  });

  it("refuses a missing file whose directory resolves under a never-send entry", async () => {
    const dir = workDir();
    const secret = join(dir, "secret");
    mkdirSync(secret);
    const link = join(dir, "link");
    symlinkSync(secret, link);
    const log = recorder();
    const error = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: join(link, "missing"),
        workDir: dir,
        note: "",
        report: log.report,
      }),
    );
    expect(error.text).toContain("is under the never-send entry");
    // The audit detail is the directory-resolved path when the file does not exist.
    expect(log.reports[0]?.detail).toBe(`${realpathSync(secret)}/missing`);
  });

  it("refuses with the open error when root cannot read the account database", async () => {
    const dir = workDir();
    const file = join(dir, "a");
    writeFileSync(file, "x");
    const error = await refusal(() =>
      openSource(policy({ neverSend: ["~/.ssh"] }), {
        path: file,
        workDir: dir,
        note: "",
        report: recorder().report,
        neverSend: {
          euid: 0,
          listAccounts: () => {
            throw new Error("no /etc/passwd");
          },
        },
      }),
    );
    expect(error.code).toBe("invalid_argument");
    expect(error.text.startsWith(`cannot open ${JSON.stringify(file)}: `)).toBe(true);
  });

  it("refuses with the open error when root cannot read /Users", async () => {
    const dir = workDir();
    const file = join(dir, "a");
    writeFileSync(file, "x");
    const error = await refusal(() =>
      openSource(policy({ neverSend: ["~/.ssh"] }), {
        path: file,
        workDir: dir,
        note: "",
        report: recorder().report,
        neverSend: {
          euid: 0,
          platform: "darwin",
          listAccounts: () => [{ name: "root", home: "/root" }],
          listUserHomes: () => {
            throw new Error("no /Users");
          },
        },
      }),
    );
    expect(error.code).toBe("invalid_argument");
    expect(error.text.startsWith(`cannot open ${JSON.stringify(file)}: `)).toBe(true);
  });

  it("checks the given path against the never-send list before its length", async () => {
    const long = "/" + "x".repeat(4096);
    const log = recorder();
    const error = await refusal(() =>
      openSource(policy({ neverSend: [long] }), {
        path: long,
        workDir: "/",
        note: "",
        report: log.report,
      }),
    );
    expect(error.text).toContain("is under the never-send entry");
    expect(log.reports).toHaveLength(1);
  });

  it("refuses a note and a path past their byte limits", async () => {
    const dir = workDir();
    const file = join(dir, "a");
    writeFileSync(file, "x");
    const note = await refusal(() =>
      openSource(policy(), {
        path: file,
        workDir: dir,
        note: "x".repeat(4097),
        report: recorder().report,
      }),
    );
    expect(note.text).toBe("the note is longer than 4096 bytes");
    const longPath = `/${"x".repeat(4096)}`;
    const path = await refusal(() =>
      openSource(policy(), {
        path: longPath,
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(path.text).toBe("the path is longer than 4096 bytes");
  });

  it("refuses a file it cannot open", async (ctx) => {
    const dir = workDir();
    const file = join(dir, "unreadable");
    writeFileSync(file, "x");
    if (euid() === 0) {
      ctx.skip("root reads a file of mode 000");
      return;
    }
    chmodSync(file, 0o000);
    const error = await refusal(() =>
      openSource(policy(), {
        path: file,
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(error.text).toContain("cannot open");
    expect(error.text).toContain("permission denied");
  });

  it("refuses a name that cannot be offered", async () => {
    const dir = workDir();
    const file = join(dir, "a\u0001b");
    writeFileSync(file, "x");
    const error = await refusal(() =>
      openSource(policy(), {
        path: file,
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(error.text).toContain("has a name that cannot be offered");
  });

  it("refuses a file under a never-send entry and reports it", async () => {
    const dir = workDir();
    const realDir = realpathSync(dir);
    const secret = join(dir, "secret");
    mkdirSync(secret);
    const file = join(secret, "id");
    writeFileSync(file, "x");
    const log = recorder();
    const error = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: file,
        workDir: dir,
        note: "",
        report: log.report,
      }),
    );
    expect(error.text).toContain(`is under the never-send entry ${JSON.stringify(secret)}`);
    expect(log.reports).toEqual([
      { kind: AuditEventKind.FILE_SEND_REFUSED, detail: join(realDir, "secret", "id") },
    ]);
  });

  it("refuses a file reached through a symbolic link into a never-send entry", async () => {
    const dir = workDir();
    const realDir = realpathSync(dir);
    const secret = join(dir, "secret");
    mkdirSync(secret);
    const file = join(secret, "id");
    writeFileSync(file, "x");
    const link = join(dir, "link");
    symlinkSync(file, link);
    const log = recorder();
    const error = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: link,
        workDir: dir,
        note: "",
        report: log.report,
      }),
    );
    expect(error.text).toContain("is under the never-send entry");
    expect(log.reports[0]?.detail).toBe(join(realDir, "secret", "id"));
  });

  it("refuses a file with another hard link under a never-send entry", async () => {
    const dir = workDir();
    const realDir = realpathSync(dir);
    const secret = join(dir, "secret");
    mkdirSync(secret);
    const file = join(secret, "id");
    writeFileSync(file, "x");
    const other = join(dir, "other");
    mkdirSync(other);
    execFileSync("ln", [file, join(other, "id")]);
    const error = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: join(other, "id"),
        workDir: dir,
        note: "",
        report: recorder().report,
      }),
    );
    expect(error.text).toBe(
      `${JSON.stringify(join(realDir, "secret", "id"))} is under the never-send entry ${JSON.stringify(secret)}`,
    );
  });

  it("prefers the never-send text over the note length and reports once", async () => {
    const dir = workDir();
    const secret = join(dir, "secret");
    mkdirSync(secret);
    const file = join(secret, "id");
    writeFileSync(file, "x");
    const log = recorder();
    const error = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: file,
        workDir: dir,
        note: "x".repeat(4097),
        report: log.report,
      }),
    );
    expect(error.text).toContain("is under the never-send entry");
    expect(log.reports).toHaveLength(1);
  });

  it("cuts a long refusal detail to 1024 bytes", async (ctx) => {
    if (process.platform === "darwin") {
      ctx.skip("macOS limits a path to 1024 bytes, so no such file can be created");
      return;
    }
    const dir = workDir();
    const secret = join(dir, "secret");
    mkdirSync(secret);
    const file = join(secret, "id");
    writeFileSync(file, "x");
    let deep = dir;
    while (deep.length < 1900) {
      deep = join(deep, "d".repeat(200));
      mkdirSync(deep);
    }
    const longPath = join(deep, "link");
    execFileSync("ln", [file, longPath]);
    const log = recorder();
    await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: longPath,
        workDir: dir,
        note: "",
        report: log.report,
      }),
    );
    expect(Buffer.byteLength(log.reports[0]?.detail ?? "", "utf8")).toBeLessThanOrEqual(1024);
  });

  it("cuts a long lexical path's refusal detail to 1024 bytes", async () => {
    const dir = workDir();
    const secret = join(dir, "secret");
    // The path is lexically under the never-send entry and is never created, so
    // the given leg refuses it before any file is opened.
    const given = join(secret, "p".repeat(2000));
    const log = recorder();
    const error = await refusal(() =>
      openSource(policy({ neverSend: [secret] }), {
        path: given,
        workDir: dir,
        note: "",
        report: log.report,
      }),
    );
    expect(error.text).toContain("is under the never-send entry");
    expect(log.reports).toHaveLength(1);
    expect(Buffer.from(log.reports[0]?.detail ?? "", "utf8")).toHaveLength(1024);
  });

  it("sends a file under a never-send entry's sibling", async () => {
    const dir = workDir();
    const secret = join(dir, "secret");
    mkdirSync(secret);
    const sibling = join(dir, "secretx");
    mkdirSync(sibling);
    const file = join(sibling, "f");
    writeFileSync(file, "x");
    const source = openSource(policy({ neverSend: [secret] }), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    source.close();
  });

  it("hashes an inline file into one buffer and a channel file into blocks", async () => {
    const dir = workDir();
    const inline = Buffer.alloc(750_000, 7);
    const small = join(dir, "small");
    writeFileSync(small, inline);
    const inlineSource = openSource(policy(), {
      path: small,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await inlineSource.hash();
      expect(inlineSource.offer().delivery).toBe("inline");
      expect(inlineSource.inline().length).toBe(750_000);
      expect(createHash("sha256").update(inlineSource.inline()).digest("hex")).toBe(
        inlineSource.offer().sha256,
      );
    } finally {
      inlineSource.close();
    }

    const channel = Buffer.alloc(750_001, 9);
    const large = join(dir, "large");
    writeFileSync(large, channel);
    const channelSource = openSource(policy(), {
      path: large,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await channelSource.hash();
      expect(channelSource.offer().delivery).toBe("channel");
      expect(() => channelSource.inline()).toThrow();
      const block = Buffer.alloc(BLOCK_SIZE);
      expect(channelSource.readBlock(0, block)).toBe(BLOCK_SIZE);
      expect(Buffer.compare(block, channel.subarray(0, BLOCK_SIZE))).toBe(0);
      const lastOffset = Math.floor(750_001 / BLOCK_SIZE) * BLOCK_SIZE;
      const last = Buffer.alloc(BLOCK_SIZE);
      expect(channelSource.readBlock(lastOffset, last)).toBe(750_001 - lastOffset);
      expect(Buffer.compare(last.subarray(0, 750_001 - lastOffset), channel.subarray(lastOffset))).toBe(0);
      expect(() => channelSource.readBlock(1, block)).toThrow("block boundary");
    } finally {
      channelSource.close();
    }
  });

  it("keeps sending the pinned file after its given path is replaced by rename", async () => {
    const dir = workDir();
    const real = join(dir, "real");
    const link = join(dir, "link");
    const replacement = join(dir, "replacement");
    const original = Buffer.alloc(750_001, 1);
    writeFileSync(real, original);
    symlinkSync(real, link);
    writeFileSync(replacement, Buffer.alloc(750_001, 2));
    const source = openSource(policy(), {
      path: link,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      // Replacing the given path leaves the pinned target's identity and times unchanged.
      renameSync(replacement, link);
      source.unchanged();
      const block = Buffer.alloc(BLOCK_SIZE);
      expect(source.readBlock(0, block)).toBe(BLOCK_SIZE);
      expect(Buffer.compare(block, original.subarray(0, BLOCK_SIZE))).toBe(0);
    } finally {
      source.close();
    }
  });

  it("refuses a regular file whose path another rename replaced", async () => {
    const dir = workDir();
    const file = join(dir, "file");
    const replacement = join(dir, "replacement");
    writeFileSync(file, Buffer.alloc(200_000, 1));
    writeFileSync(replacement, Buffer.alloc(200_000, 2));
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      // Replacing the only link drops nlink to 0 and changes ctime, so the file counts as changed.
      renameSync(replacement, file);
      expect(() => source.unchanged()).toThrow(SourceChangedError);
    } finally {
      source.close();
    }
  });

  it("reports a changed block and a changed file", async () => {
    const dir = workDir();
    const file = join(dir, "large");
    const content = Buffer.alloc(750_001, 1);
    writeFileSync(file, content);
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      source.unchanged();
      const changed = Buffer.from(content);
      changed[0] = 2;
      writeFileSync(file, changed);
      const future = new Date(Date.now() + 5000);
      utimesSync(file, future, future);
      expect(() => source.readBlock(0, Buffer.alloc(BLOCK_SIZE))).toThrow(SourceChangedError);
      expect(() => source.unchanged()).toThrow(SourceChangedError);
    } finally {
      source.close();
    }
  });

  it("keeps the source descriptor open for a direct copy and normalizes negative times", async () => {
    const dir = workDir();
    const file = join(dir, "direct.bin");
    writeFileSync(file, Buffer.alloc(750_001, 3));
    const past = new Date(-1500);
    utimesSync(file, past, past);
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      const direct = source.directSource("offer-1", Buffer.alloc(32));
      const st = statSync(file, { bigint: true });
      const second = 1_000_000_000n;
      const expectedSec = st.mtimeNs / second - (st.mtimeNs % second < 0n ? 1n : 0n);
      const expectedNsec = Number(st.mtimeNs - expectedSec * second);
      expect(direct.message.stat).toBeDefined();
      expect(direct.message.stat!.mtimeSec).toBe(expectedSec);
      expect(direct.message.stat!.mtimeNsec).toBe(expectedNsec);
      expect(direct.message.stat!.mtimeSec).toBeLessThan(0n);
      expect(direct.message.stat!.mtimeNsec).toBeGreaterThanOrEqual(0);
      expect(direct.message.stat!.mtimeNsec).toBeLessThan(1_000_000_000);
      expect(direct.message.stat!.mtimeSec * second + BigInt(direct.message.stat!.mtimeNsec)).toBe(
        st.mtimeNs,
      );
      expect(() => fstatSync(direct.fd, { bigint: true })).not.toThrow();
      source.close();
      expect(() => fstatSync(direct.fd, { bigint: true })).not.toThrow();
      expect(() => source.directSource("offer-2", Buffer.alloc(32))).toThrow("source is closed");
      source.releaseDirect();
      expect(() => fstatSync(direct.fd, { bigint: true })).toThrow();
    } finally {
      source.close();
    }
  });

  it("throws a source-changed error when a block read comes short after the file shrank", async () => {
    const dir = workDir();
    const file = join(dir, "file");
    writeFileSync(file, Buffer.alloc(750_001, 1));
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      writeFileSync(file, Buffer.alloc(100, 1));
      expect(() => source.readBlock(0, Buffer.alloc(BLOCK_SIZE))).toThrow(SourceChangedError);
    } finally {
      source.close();
    }
  });

  it("refuses a block read after the file's times changed", async () => {
    const dir = workDir();
    const file = join(dir, "large");
    writeFileSync(file, Buffer.alloc(750_001, 1));
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      const future = new Date(Date.now() + 5000);
      utimesSync(file, future, future);
      expect(() => source.readBlock(0, Buffer.alloc(BLOCK_SIZE))).toThrow(SourceChangedError);
    } finally {
      source.close();
    }
  });

  it("hashes nothing twice", async () => {
    const dir = workDir();
    const file = join(dir, "file");
    writeFileSync(file, "abc");
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      await source.hash();
      await source.hash();
      expect(source.offer().sha256).toBe(
        createHash("sha256").update("abc").digest("hex"),
      );
    } finally {
      source.close();
    }
  });

  it("refuses an offer and inline bytes before hashing, and closes twice", () => {
    const dir = workDir();
    const file = join(dir, "file");
    writeFileSync(file, "abc");
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    expect(() => source.offer()).toThrow("has not been hashed");
    expect(() => source.inline()).toThrow("does not travel inline");
    source.close();
    source.close();
  });

  it("stops hashing on an aborted signal", async () => {
    const dir = workDir();
    const file = join(dir, "file");
    writeFileSync(file, "abc");
    const source = openSource(policy(), {
      path: file,
      workDir: dir,
      note: "",
      report: recorder().report,
    });
    try {
      const controller = new AbortController();
      controller.abort(new Error("stopped"));
      await expect(source.hash(controller.signal)).rejects.toThrow("stopped");
    } finally {
      source.close();
    }
  });
});
