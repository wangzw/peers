/**
 * Docker-free tests of the conformance suite's TypeScript driver.
 *
 * The driver runs as a child process against the SDK's fake Broker, so it gets
 * only what a program on the public API gets. `make sdk-check` builds the SDK
 * and runs this file after its unit tests, as the Python SDK's checks run the
 * Python driver's tests.
 */

import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import {
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import { Code } from "@wangzw85/peers";
import { ErrorStatus, FakeBroker, type FakeAgentConn } from "@wangzw85/peers/testing";

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, "../../../..");
const sdk = resolve(root, "sdk/typescript");

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolveSleep) => setTimeout(resolveSleep, milliseconds));
}

/** Compiles the driver into a fresh program directory that links the SDK. */
function compileDriver(): string {
  const program = mkdtempSync(join(tmpdir(), "peers-conformance-driver-"));
  writeFileSync(join(program, "package.json"), '{"type":"module"}\n');
  mkdirSync(join(program, "node_modules", "@wangzw85"), { recursive: true });
  symlinkSync(sdk, join(program, "node_modules", "@wangzw85", "peers"), "dir");
  copyFileSync(join(here, "driver.ts"), join(program, "driver.ts"));
  execFileSync(
    join(sdk, "node_modules/.bin/tsc"),
    [
      "--target",
      "ES2022",
      "--lib",
      "ES2022",
      "--module",
      "NodeNext",
      "--moduleResolution",
      "NodeNext",
      "--strict",
      "--skipLibCheck",
      "--types",
      "node",
      "--typeRoots",
      join(sdk, "node_modules/@types"),
      "--outDir",
      join(program, "dist"),
      join(program, "driver.ts"),
    ],
    { cwd: program, stdio: "pipe" },
  );
  return join(program, "dist", "driver.js");
}

/** One running driver and the events it wrote. */
class DriverProc {
  private readonly child: ChildProcess;
  private readonly events: Record<string, unknown>[] = [];
  private waiters: ((event: Record<string, unknown>) => void)[] = [];
  private stderr = "";

  constructor(driver: string, socket: string) {
    this.child = spawn(process.execPath, [driver, "--socket", socket], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    const stdout = this.child.stdout;
    const stderr = this.child.stderr;
    if (stdout === null || stderr === null) {
      throw new Error("the driver's pipes are missing");
    }
    createInterface({ input: stdout, crlfDelay: Infinity }).on("line", (line) => {
      const event = JSON.parse(line) as Record<string, unknown>;
      const waiter = this.waiters.shift();
      if (waiter !== undefined) {
        waiter(event);
        return;
      }
      this.events.push(event);
    });
    stderr.on("data", (chunk: Buffer) => {
      this.stderr += chunk.toString("utf8");
    });
  }

  private next(timeoutMs: number): Promise<Record<string, unknown>> {
    const event = this.events.shift();
    if (event !== undefined) {
      return Promise.resolve(event);
    }
    return new Promise((resolveEvent, rejectEvent) => {
      const timer = setTimeout(() => {
        rejectEvent(
          new Error(`the driver wrote no event within ${timeoutMs} ms; stderr: ${this.stderr}`),
        );
      }, timeoutMs);
      this.waiters.push((next) => {
        clearTimeout(timer);
        resolveEvent(next);
      });
    });
  }

  /** Writes one command and returns the result that answers it. */
  async command(command: Record<string, unknown> & { id: string }): Promise<Record<string, unknown>> {
    this.child.stdin?.write(JSON.stringify(command) + "\n");
    for (;;) {
      const event = await this.next(15000);
      if (event["event"] === "fatal") {
        throw new Error(`the driver wrote a fatal event: ${JSON.stringify(event)}`);
      }
      if (event["event"] === "result" && event["id"] === command.id) {
        return event;
      }
    }
  }

  /** Ends the driver with the exit command and checks its exit code. */
  async finish(): Promise<void> {
    await this.command({ cmd: "exit", id: "exit" });
    await new Promise<void>((resolveExit, rejectExit) => {
      this.child.once("exit", (code) => {
        if (code === 0) {
          resolveExit();
        } else {
          rejectExit(new Error(`the driver exited with ${code}; stderr: ${this.stderr}`));
        }
      });
    });
  }

  stop(): void {
    this.child.kill("SIGKILL");
  }
}

async function register(proc: DriverProc, broker: FakeBroker): Promise<FakeAgentConn> {
  const pending = proc.command({
    cmd: "register",
    id: "register",
    name: "worker",
    stable_id: "stable-1",
    handler: "accept",
  });
  const conn = await broker.nextAgent();
  await conn.complete("agent-1", "worker@hostA", false);
  const result = await pending;
  expect(result["ok"]).toBe(true);
  const waited = await proc.command({ cmd: "wait_registered", id: "wait", timeout_ms: 5000 });
  expect(waited["ok"]).toBe(true);
  return conn;
}

describe("the TypeScript driver's delivery unknown", () => {
  let driver: string;
  let proc: DriverProc | undefined;
  let broker: FakeBroker | undefined;

  beforeAll(() => {
    driver = compileDriver();
  });

  afterEach(async () => {
    proc?.stop();
    proc = undefined;
    await broker?.close();
    broker = undefined;
  });

  afterAll(() => {
    if (driver !== undefined) {
      rmSync(dirname(dirname(driver)), { recursive: true, force: true });
    }
  });

  it("reports a send the SDK ended without the Broker's answer with no sentinel", async () => {
    broker = await FakeBroker.start();
    broker.handlers.send = async () => {
      await sleep(1000);
      return {};
    };
    proc = new DriverProc(driver, broker.socketPath);
    await register(proc, broker);

    const result = await proc.command({
      cmd: "send",
      id: "send",
      to: "boss@hostB#def",
      text: "hi",
      timeout_ms: 300,
    });
    expect(result["ok"]).toBe(false);
    expect(result["sentinel"]).toBe("");
    expect(String(result["error"])).toMatch(
      /^the send ended without the Broker's answer/,
    );
  });

  it("keeps the Broker's delivery_unknown code as the sentinel", async () => {
    broker = await FakeBroker.start();
    broker.handlers.send = () => {
      throw ErrorStatus(Code.DeliveryUnknown, "the Broker could not confirm the message");
    };
    proc = new DriverProc(driver, broker.socketPath);
    await register(proc, broker);

    const result = await proc.command({
      cmd: "send",
      id: "send",
      to: "boss@hostB#def",
      text: "hi",
      timeout_ms: 3000,
    });
    expect(result["ok"]).toBe(false);
    expect(result["sentinel"]).toBe("delivery_unknown");
    expect(String(result["error"])).toMatch(/^delivery_unknown: /);
  });
});
