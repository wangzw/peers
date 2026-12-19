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
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import { createHash, randomUUID } from "node:crypto";

import { Code } from "@wangzw85/peers";
import {
  ErrorStatus,
  FakeBroker,
  defaultFilePolicy,
  filePolicyAnswer,
  socketDir,
  transferSplice,
  type FakeAgentConn,
} from "@wangzw85/peers/testing";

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

interface DriverProcOptions {
  forward?: boolean;
  tmpdir?: string;
}

/** One running driver and the events it wrote. */
class DriverProc {
  private readonly child: ChildProcess;
  private readonly events: Record<string, unknown>[] = [];
  readonly received: Record<string, unknown>[] = [];
  readonly rawLines: string[] = [];
  private waiters: ((event: Record<string, unknown>) => void)[] = [];
  private stderr = "";

  constructor(driver: string, socket: string, options: DriverProcOptions = {}) {
    const args = options.forward
      ? [driver, "--forward", socket]
      : [driver, "--socket", socket];
    const env: NodeJS.ProcessEnv = { ...process.env };
    if (options.tmpdir !== undefined) {
      env["TMPDIR"] = options.tmpdir;
    }
    this.child = spawn(process.execPath, args, {
      stdio: ["pipe", "pipe", "pipe"],
      env,
    });
    const stdout = this.child.stdout;
    const stderr = this.child.stderr;
    if (stdout === null || stderr === null) {
      throw new Error("the driver's pipes are missing");
    }
    createInterface({ input: stdout, crlfDelay: Infinity }).on("line", (line) => {
      this.rawLines.push(line);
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
      this.received.push(event);
      if (event["event"] === "fatal") {
        throw new Error(`the driver wrote a fatal event: ${JSON.stringify(event)}`);
      }
      if (event["event"] === "result" && event["id"] === command.id) {
        return event;
      }
    }
  }

  /** Waits for an event matching predicate, among the events received so far or later. */
  async expect(
    predicate: (event: Record<string, unknown>) => boolean,
    timeoutMs = 15000,
  ): Promise<Record<string, unknown>> {
    const existing = this.received.find(predicate);
    if (existing !== undefined) {
      return existing;
    }
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        throw new Error(
          `the expected event did not arrive within ${timeoutMs} ms; events: ${JSON.stringify(this.received)}`,
        );
      }
      const event = await this.next(remaining);
      this.received.push(event);
      if (predicate(event)) {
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

interface CompleteOptions {
  agentId?: string;
  address?: string;
  autoJoin?: boolean;
  uniqueAddress?: string;
  senderField?: string;
  scanInterval?: number;
}

async function register(
  proc: DriverProc,
  broker: FakeBroker,
  extra: Record<string, unknown> = {},
  complete: CompleteOptions = {},
): Promise<FakeAgentConn> {
  const pending = proc.command({
    cmd: "register",
    id: "register",
    name: "worker",
    stable_id: "stable-1",
    handler: "accept",
    ...extra,
  });
  const key = typeof extra["agent"] === "string" && extra["agent"] !== "" ? extra["agent"] : "a";
  const agentId = complete.agentId ?? (key === "a" ? "agent-1" : `agent-${key}`);
  const address =
    complete.address ??
    (key === "a"
      ? "worker@hostA"
      : `${typeof extra["name"] === "string" ? extra["name"] : "worker"}@hostA`);
  const conn = await broker.nextAgent();
  await conn.complete(
    agentId,
    address,
    complete.autoJoin ?? false,
    complete.uniqueAddress ?? "",
    complete.senderField ?? "",
    complete.scanInterval ?? 0,
  );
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

  it.each([
    ["connection_lost", Code.ConnectionLost],
    ["refused", Code.Refused],
    ["busy", Code.Busy],
  ] as [string, number][])(
    "keeps the Broker's %s code as the sentinel",
    async (name, code) => {
      broker = await FakeBroker.start();
      broker.handlers.send = () => {
        throw ErrorStatus(code, "the Broker refused the message");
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
      expect(result["sentinel"]).toBe(name);
      expect(String(result["error"])).toBe(`${name}: the Broker refused the message`);
    },
  );
});

describe("the TypeScript driver's sender field", () => {
  let driver: string;
  let proc: DriverProc | undefined;
  let broker: FakeBroker | undefined;

  const senderField = "worker@hostA#0123456789ab";
  const uniqueAddress = "worker [333333]@ff";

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

  it("writes sender_field in state events and self_sender in list_agents", async () => {
    broker = await FakeBroker.start({
      listAgents: async () => ({
        selfAddress: "worker@hostA#abc",
        selfUniqueAddress: uniqueAddress,
        selfSenderField: senderField,
        agents: [],
      }),
    });
    proc = new DriverProc(driver, broker.socketPath);
    const pending = proc.command({
      cmd: "register",
      id: "register",
      name: "worker",
      stable_id: "stable-1",
      handler: "accept",
    });
    const conn = await broker.nextAgent();
    await conn.complete("agent-1", "worker@hostA#abc", false, uniqueAddress, senderField);
    expect((await pending)["ok"]).toBe(true);
    const waited = await proc.command({ cmd: "wait_registered", id: "wait", timeout_ms: 5000 });
    expect(waited["ok"]).toBe(true);

    const stateEvent = await proc.expect(
      (ev) => ev["event"] === "state" && ev["phase"] === "registered",
    );
    expect(stateEvent["sender_field"]).toBe(senderField);

    const state = await proc.command({ cmd: "state", id: "state" });
    expect(state["ok"]).toBe(true);
    expect(state["sender_field"]).toBe(senderField);

    const listing = await proc.command({
      cmd: "list_agents",
      id: "list-agents",
      timeout_ms: 5000,
    });
    expect(listing["ok"]).toBe(true);
    expect(listing["self"]).toBe("worker@hostA#abc");
    expect(listing["self_unique"]).toBe(uniqueAddress);
    expect(listing["self_sender"]).toBe(senderField);
  });
});

async function waitCondition(condition: () => boolean, what: string): Promise<void> {
  for (let attempt = 0; attempt < 1000; attempt++) {
    if (condition()) {
      return;
    }
    await sleep(10);
  }
  throw new Error(`${what} did not happen`);
}

interface FileSendRequest {
  agentId?: string;
  toAddress?: string;
  messageId?: string;
  file?: {
    offerId?: string;
    kind?: {
      case?: string;
      value?: {
        path?: string;
        name?: string;
        note?: string;
        delivery?: string;
        mode?: number;
        mediaType?: string;
        token?: Uint8Array;
        reason?: string;
        outcome?: string;
      };
    };
  };
}

function fileSendOf(
  calls: { method: string; request: unknown }[],
  offerID: string,
  kind: string,
): FileSendRequest | undefined {
  for (const call of calls) {
    if (call.method !== "Send") {
      continue;
    }
    const request = call.request as FileSendRequest;
    if (request.file?.offerId === offerID && request.file.kind?.case === kind) {
      return request;
    }
  }
  return undefined;
}

describe("the TypeScript driver's file commands", () => {
  let driver: string;
  let proc: DriverProc | undefined;
  let broker: FakeBroker | undefined;
  let work: string;

  const senderFingerprint = createHash("sha256").update("driver-sender").digest("hex");
  const uniqueSender = `sender [${senderFingerprint.slice(0, 6)}]@${senderFingerprint}`;

  beforeAll(() => {
    driver = compileDriver();
  });

  beforeEach(() => {
    work = mkdtempSync(join(tmpdir(), "peers-driver-files-"));
  });

  afterEach(async () => {
    proc?.stop();
    proc = undefined;
    await broker?.close();
    broker = undefined;
    rmSync(work, { recursive: true, force: true });
  });

  afterAll(() => {
    if (driver !== undefined) {
      rmSync(dirname(dirname(driver)), { recursive: true, force: true });
    }
  });

  function offerValue(): Record<string, unknown> {
    const content = Buffer.from("hello");
    return {
      path: "/tmp/driver-offer/report.txt",
      pathBytes: new Uint8Array(),
      realPath: "/tmp/driver-offer/report.txt",
      realPathBytes: new Uint8Array(),
      name: "report.txt",
      nameBytes: new Uint8Array(),
      pathType: "file",
      size: BigInt(content.length),
      sha256: createHash("sha256").update(content).digest("hex"),
      mode: 0o600,
      owner: { uid: typeof process.getuid === "function" ? process.getuid() : 0, name: "" },
      modified: "2026-12-14T00:00:00Z",
      delivery: "inline",
      key: new Uint8Array(),
      expiresInMs: 1_800_000n,
      note: "",
      mediaType: "text/plain",
    };
  }

  async function deliverOffer(
    conn: FakeAgentConn,
    deliveryID: bigint,
    offerID: string,
  ): Promise<void> {
    await conn.deliver({
      deliveryId: deliveryID,
      messageId: randomUUID(),
      sender: "sender@hostA",
      text: "",
      timeLimitMs: 30_000,
      file: {
        offerId: offerID,
        kind: { case: "offer", value: offerValue() },
      },
      senderUniqueAddress: uniqueSender,
      senderAllowed: true,
    });
  }

  it("maps send_file, transfers, cancel_transfer and the record file handler", async () => {
    const policy = defaultFilePolicy();
    policy.receiveDir = join(work, "inbox");
    policy.noWriteDirs = [];
    policy.neverSend = [];
    policy.minFreeMib = 0n;
    broker = await FakeBroker.start({
      getFilePolicy: filePolicyAnswer(policy),
      reportFileEvent: () => ({}),
      send: async () => ({}),
      transfer: transferSplice(),
    });
    proc = new DriverProc(driver, broker.socketPath);
    const conn = await register(proc, broker, { file_handler: "record" });

    const content = "hello file";
    const source = join(work, "report.txt");
    writeFileSync(source, content, { mode: 0o600 });
    const sha = createHash("sha256").update(content).digest("hex");

    const sent = await proc.command({
      cmd: "send_file",
      id: "send-file",
      to: "boss@hostB#def",
      path: source,
      note: "the note",
      timeout_ms: 10000,
    });
    expect(sent["ok"]).toBe(true);
    expect(sent["delivery"]).toBe("inline");
    expect(sent["size"]).toBe(Buffer.byteLength(content));
    expect(sent["state"]).toBe("hashing");
    const offerID = String(sent["offer_id"]);
    expect(offerID).not.toBe("");

    const offerSent = await proc.expect(
      (ev) => ev["event"] === "file" && ev["kind"] === "offer_sent" && ev["offer_id"] === offerID,
    );
    expect(offerSent["agent"]).toBe("a");
    expect(offerSent["peer"]).toBe("boss@hostB#def");
    expect(offerSent["name"]).toBe("report.txt");
    expect(offerSent["sha256"]).toBe(sha);
    expect(offerSent["size"]).toBe(Buffer.byteLength(content));
    expect(offerSent["state"]).toBe("offered");
    expect(String(offerSent["notice"])).toContain("file transfer: this agent's offer was sent;");
    const offerCall = fileSendOf(broker.calls, offerID, "offer");
    expect(offerCall).toBeDefined();
    expect(offerCall?.toAddress).toBe("boss@hostB#def");
    const offer = offerCall?.file?.kind?.value ?? {};
    expect(offer.path).toBe(source);
    expect(offer.name).toBe("report.txt");
    expect(offer.note).toBe("the note");
    expect(offer.delivery).toBe("inline");
    expect(offer.mode).toBe(0o600);
    expect(offer.mediaType).toBe("text/plain");

    const list = await proc.command({ cmd: "transfers", id: "transfers" });
    expect(list["ok"]).toBe(true);
    expect((list["incoming"] as unknown[]).length).toBe(0);
    const outgoing = list["outgoing"] as Record<string, unknown>[];
    expect(outgoing).toHaveLength(1);
    expect(outgoing[0]).toMatchObject({
      offer_id: offerID,
      peer: "boss@hostB#def",
      name: "report.txt",
      sha256: sha,
      size: Buffer.byteLength(content),
      state: "offered",
      reason: "",
      local_path: "",
      security_warning: false,
    });

    const cancelledResult = await proc.command({
      cmd: "cancel_transfer",
      id: "cancel",
      offer_id: offerID,
      timeout_ms: 10000,
    });
    expect(cancelledResult["ok"]).toBe(true);
    await waitCondition(
      () => fileSendOf(broker!.calls, offerID, "result")?.file?.kind?.value?.outcome === "cancelled",
      "the cancelled result",
    );
    const cancelled = await proc.expect(
      (ev) => ev["event"] === "file" && ev["kind"] === "cancelled" && ev["offer_id"] === offerID,
    );
    expect(cancelled["state"]).toBe("cancelled");
    expect(cancelled["reason"]).toBe("cancelled");

    const offerID2 = "11111111-1111-4111-8111-111111111111";
    await deliverOffer(conn, 1n, offerID2);
    const offered = await proc.expect(
      (ev) => ev["event"] === "file" && ev["kind"] === "offered" && ev["offer_id"] === offerID2,
    );
    expect(offered["agent"]).toBe("a");
    expect(offered["peer"]).toBe(uniqueSender);
    expect(offered["name"]).toBe("report.txt");
    expect(offered["size"]).toBe(5);
    expect(offered["state"]).toBe("offered");
    expect(String(offered["notice"])).toContain("file transfer: the other agent offers a file;");
    expect(String(offered["notice"])).toContain('"event":"offered"');

    const accepted = await proc.command({
      cmd: "accept_file",
      id: "accept",
      offer_id: offerID2,
      timeout_ms: 10000,
    });
    expect(accepted["ok"]).toBe(true);
    expect(accepted["directory"]).toBe(policy.receiveDir);
    await waitCondition(
      () => fileSendOf(broker!.calls, offerID2, "accept") !== undefined,
      "the accept message",
    );
    const accept = fileSendOf(broker!.calls, offerID2, "accept");
    expect(accept?.file?.kind?.value?.token?.length).toBe(32);
    const afterAccept = await proc.command({ cmd: "transfers", id: "after-accept" });
    const incomingAccepted = (afterAccept["incoming"] as Record<string, unknown>[]).find(
      (entry) => entry["offer_id"] === offerID2,
    );
    expect(incomingAccepted?.["state"]).toBe("accepted");

    const declineID = "22222222-2222-4222-8222-222222222222";
    await deliverOffer(conn, 2n, declineID);
    await proc.expect(
      (ev) => ev["event"] === "file" && ev["kind"] === "offered" && ev["offer_id"] === declineID,
    );
    const declined = await proc.command({
      cmd: "decline_file",
      id: "decline",
      offer_id: declineID,
      note: "no thanks",
      timeout_ms: 10000,
    });
    expect(declined["ok"]).toBe(true);
    await waitCondition(
      () => fileSendOf(broker!.calls, declineID, "decline") !== undefined,
      "the decline message",
    );
    const decline = fileSendOf(broker!.calls, declineID, "decline");
    expect(decline?.file?.kind?.value).toMatchObject({
      reason: "declined",
      note: "no thanks",
    });
    const afterDecline = await proc.command({ cmd: "transfers", id: "after-decline" });
    const incomingDeclined = (afterDecline["incoming"] as Record<string, unknown>[]).find(
      (entry) => entry["offer_id"] === declineID,
    );
    expect(incomingDeclined?.["state"]).toBe("declined");
    expect(incomingDeclined?.["reason"]).toBe("declined");
  });

  it("declines every offer not_supported when file_handler is none", async () => {
    const policy = defaultFilePolicy();
    policy.receiveDir = join(work, "inbox");
    policy.noWriteDirs = [];
    policy.neverSend = [];
    policy.minFreeMib = 0n;
    broker = await FakeBroker.start({
      getFilePolicy: filePolicyAnswer(policy),
      reportFileEvent: () => ({}),
      send: async () => ({}),
      transfer: transferSplice(),
    });
    proc = new DriverProc(driver, broker.socketPath);
    const conn = await register(proc, broker, { file_handler: "none" });
    const offerID = "44444444-4444-4444-8444-444444444444";
    await deliverOffer(conn, 1n, offerID);
    await waitCondition(
      () => fileSendOf(broker!.calls, offerID, "decline")?.file?.kind?.value?.reason === "not_supported",
      "the not_supported decline",
    );
    expect(proc.received.some((ev) => ev["event"] === "file")).toBe(false);
  });

  it("accepts every offer at once and writes a file event for each event when file_handler is accept", async () => {
    const policy = defaultFilePolicy();
    policy.receiveDir = join(work, "inbox");
    policy.noWriteDirs = [];
    policy.neverSend = [];
    policy.minFreeMib = 0n;
    broker = await FakeBroker.start({
      getFilePolicy: filePolicyAnswer(policy),
      reportFileEvent: () => ({}),
      send: async () => ({}),
      transfer: transferSplice(),
    });
    proc = new DriverProc(driver, broker.socketPath);
    const conn = await register(proc, broker, { file_handler: "accept" });
    const offerID = "55555555-5555-4555-8555-555555555555";
    await deliverOffer(conn, 1n, offerID);
    const offered = await proc.expect(
      (ev) => ev["event"] === "file" && ev["kind"] === "offered" && ev["offer_id"] === offerID,
    );
    expect(offered["agent"]).toBe("a");
    expect(offered["peer"]).toBe(uniqueSender);
    expect(offered["name"]).toBe("report.txt");
    expect(offered["size"]).toBe(5);
    expect(offered["state"]).toBe("offered");
    expect(String(offered["notice"])).toContain("file transfer: the other agent offers a file;");
    expect(String(offered["notice"])).toContain('"event":"offered"');
    await waitCondition(
      () => fileSendOf(broker!.calls, offerID, "accept") !== undefined,
      "the automatic accept",
    );
    const accept = fileSendOf(broker!.calls, offerID, "accept");
    expect(accept?.file?.kind?.value?.token?.length).toBe(32);
  });

  it("refuses raw_transfer as a Go-only command", async () => {
    broker = await FakeBroker.start({
      getFilePolicy: filePolicyAnswer(defaultFilePolicy()),
      reportFileEvent: () => ({}),
      transfer: transferSplice(),
    });
    proc = new DriverProc(driver, broker.socketPath);
    const result = await proc.command({
      cmd: "raw_transfer",
      id: "raw",
      offer_id: "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47",
      peer: "boss@hostB#def",
      path: "/work/x",
      plan: "honest",
      timeout_ms: 1000,
    });
    expect(result["ok"]).toBe(false);
    expect(String(result["error"])).toContain("Go");
  });
});

describe("the TypeScript driver's session commands", () => {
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

  it("registers a session and memory and answers session_memory", async () => {
    broker = await FakeBroker.start();
    proc = new DriverProc(driver, broker.socketPath);
    const conn = await register(proc, broker, {
      session: {
        pid: 4242,
        started_at_ms: 1700000000123,
        session_id: "session-a",
        continued_from: "session-0",
      },
      session_memory: {
        session_id: "session-a",
        name: "worker",
        topics: [
          { name: "t1" },
          { name: "t2", public: true, description: "nightly" },
        ],
        updated_at_ms: 1700000000456,
      },
    });

    const report = conn.sessionReports[0];
    expect(report).toBeDefined();
    expect(report?.pid).toBe(4242);
    expect(report?.startedAtMs).toBe(1700000000123n);
    expect(report?.sessionId).toBe("session-a");
    expect(report?.continuedFrom).toBe("session-0");
    expect(report?.defaultTopics).toEqual([]);
    expect(report?.memory?.sessionId).toBe("session-a");
    expect(report?.memory?.name).toBe("worker");
    expect(report?.memory?.updatedAtMs).toBe(1700000000456n);
    expect(
      report?.memory?.topics.map((topic) => ({
        name: topic.name,
        isPublic: topic.isPublic,
        description: topic.description,
      })),
    ).toEqual([
      { name: "t1", isPublic: false, description: "" },
      { name: "t2", isPublic: true, description: "nightly" },
    ]);

    const memory = await proc.command({ cmd: "session_memory", id: "memory" });
    expect(memory["ok"]).toBe(true);
    expect(memory["memory"]).toEqual({
      session_id: "session-a",
      name: "worker",
      topics: [
        { name: "t1", public: false, description: "" },
        { name: "t2", public: true, description: "nightly" },
      ],
      updated_at_ms: 1700000000456,
    });
  });

  it("refuses a session with topics and session memory without a session", async () => {
    broker = await FakeBroker.start();
    proc = new DriverProc(driver, broker.socketPath);
    const withTopics = await proc.command({
      cmd: "register",
      id: "session-topics",
      name: "worker",
      stable_id: "stable-1",
      handler: "accept",
      session: {
        pid: 1,
        started_at_ms: 1,
        session_id: "session-a",
        continued_from: "",
      },
      topics: ["t1"],
    });
    expect(withTopics["ok"]).toBe(false);
    expect(withTopics["sentinel"]).toBe("invalid_argument");
    expect(withTopics["error"]).toBe(
      "invalid_argument: an agent registered with its session takes its topics from the Broker; give it no topics to join",
    );

    const memoryOnly = await proc.command({
      cmd: "register",
      id: "memory-only",
      name: "worker",
      stable_id: "stable-1",
      handler: "accept",
      session_memory: {
        session_id: "session-a",
        name: "worker",
        topics: [],
        updated_at_ms: 1,
      },
    });
    expect(memoryOnly["ok"]).toBe(false);
    expect(memoryOnly["sentinel"]).toBe("invalid_argument");
    expect(memoryOnly["error"]).toBe(
      "invalid_argument: an agent registered without its session takes no session memory",
    );
  });

  it("reports a session change, emits session_value and answers session_memory", async () => {
    broker = await FakeBroker.start();
    proc = new DriverProc(driver, broker.socketPath);
    const conn = await register(proc, broker, {
      session: {
        pid: 17,
        started_at_ms: 1700000000000,
        session_id: "session-a",
      },
    });
    expect(conn.sessionReports[0]?.continuedFrom).toBe("");

    const empty = await proc.command({ cmd: "session_memory", id: "memory-empty" });
    expect(empty["ok"]).toBe(true);
    expect(empty["memory"]).toBeNull();

    const reported = await proc.command({
      cmd: "report_session",
      id: "report",
      session: {
        pid: 17,
        started_at_ms: 1700000000000,
        session_id: "session-b",
        continued_from: "session-a",
      },
    });
    expect(reported["ok"]).toBe(true);
    const frame = await conn.recv();
    expect(frame?.event.case).toBe("sessionReport");
    if (frame?.event.case === "sessionReport") {
      expect(frame.event.value.pid).toBe(17);
      expect(frame.event.value.startedAtMs).toBe(1700000000000n);
      expect(frame.event.value.sessionId).toBe("session-b");
      expect(frame.event.value.continuedFrom).toBe("session-a");
    }

    const wrongProcess = await proc.command({
      cmd: "report_session",
      id: "report-wrong",
      session: {
        pid: 18,
        started_at_ms: 1700000000000,
        session_id: "session-c",
      },
    });
    expect(wrongProcess["ok"]).toBe(false);
    expect(wrongProcess["sentinel"]).toBe("invalid_argument");
    expect(wrongProcess["error"]).toBe(
      "invalid_argument: every registration of this agent must report the same process",
    );

    await conn.sessionValue({
      sessionId: "session-b",
      name: "worker",
      topics: [
        { name: "t1", isPublic: false, description: "" },
        { name: "t2", isPublic: true, description: "nightly" },
      ],
      updatedAtMs: 1700000000789n,
    });
    const event = await proc.expect((ev) => ev["event"] === "session_value");
    expect(event).toEqual({
      event: "session_value",
      agent: "a",
      session_id: "session-b",
      name: "worker",
      topics: [
        { name: "t1", public: false, description: "" },
        { name: "t2", public: true, description: "nightly" },
      ],
      updated_at_ms: 1700000000789,
    });

    const value = await proc.command({ cmd: "session_memory", id: "memory-value" });
    expect(value["ok"]).toBe(true);
    expect(value["memory"]).toEqual({
      session_id: "session-b",
      name: "worker",
      topics: [
        { name: "t1", public: false, description: "" },
        { name: "t2", public: true, description: "nightly" },
      ],
      updated_at_ms: 1700000000789,
    });

    await conn.sessionValue({
      sessionId: "session-empty",
      name: "worker",
      topics: [],
      updatedAtMs: 1700000000790n,
    });
    const emptyEvent = await proc.expect(
      (ev) => ev["event"] === "session_value" && ev["session_id"] === "session-empty",
    );
    expect(emptyEvent).toEqual({
      event: "session_value",
      agent: "a",
      session_id: "session-empty",
      name: "worker",
      topics: [],
      updated_at_ms: 1700000000790,
    });
    const rawEmpty = proc.rawLines.find(
      (line) => line.includes('"event":"session_value"') && line.includes('"session_id":"session-empty"'),
    );
    expect(rawEmpty).toBeDefined();
    expect(rawEmpty).toContain('"topics":[]');
    const emptyValue = await proc.command({ cmd: "session_memory", id: "memory-empty-value" });
    expect(emptyValue["ok"]).toBe(true);
    expect(emptyValue["memory"]).toEqual({
      session_id: "session-empty",
      name: "worker",
      topics: [],
      updated_at_ms: 1700000000790,
    });
  });

  it("refuses report_session on a plain agent", async () => {
    broker = await FakeBroker.start();
    proc = new DriverProc(driver, broker.socketPath);
    await register(proc, broker);
    const result = await proc.command({
      cmd: "report_session",
      id: "report-plain",
      session: {
        pid: 5,
        started_at_ms: 1700000000000,
        session_id: "session-a",
      },
    });
    expect(result["ok"]).toBe(false);
    expect(result["sentinel"]).toBe("invalid_argument");
    expect(result["error"]).toBe(
      "invalid_argument: this agent was registered without its session",
    );
  });

  it("writes session_scan_interval_ms in state events and the state command", async () => {
    broker = await FakeBroker.start();
    proc = new DriverProc(driver, broker.socketPath);
    await register(
      proc,
      broker,
      { agent: "a", name: "worker", stable_id: "stable-a" },
      { agentId: "agent-a", address: "worker@hostA", scanInterval: 5000 },
    );
    const eventA = await proc.expect(
      (ev) => ev["event"] === "state" && ev["agent"] === "a" && ev["phase"] === "registered",
    );
    expect(eventA["session_scan_interval_ms"]).toBe(5000);
    const resultA = await proc.command({ cmd: "state", id: "state-a", agent: "a" });
    expect(resultA["ok"]).toBe(true);
    expect(resultA["session_scan_interval_ms"]).toBe(5000);

    await register(
      proc,
      broker,
      { agent: "b", name: "worker-b", stable_id: "stable-b", id: "register-b" },
      { agentId: "agent-b", address: "worker-b@hostA", scanInterval: 0 },
    );
    const eventB = await proc.expect(
      (ev) => ev["event"] === "state" && ev["agent"] === "b" && ev["phase"] === "registered",
    );
    expect(eventB["session_scan_interval_ms"]).toBe(0);
    const resultB = await proc.command({ cmd: "state", id: "state-b", agent: "b" });
    expect(resultB["ok"]).toBe(true);
    expect(resultB["session_scan_interval_ms"]).toBe(0);
  });
});

describe("the TypeScript driver's load_failing store", () => {
  let driver: string;
  let proc: DriverProc | undefined;
  let broker: FakeBroker | undefined;
  let work: string;

  beforeAll(() => {
    driver = compileDriver();
  });

  beforeEach(() => {
    work = mkdtempSync(join(tmpdir(), "peers-driver-store-"));
  });

  afterEach(async () => {
    proc?.stop();
    proc = undefined;
    await broker?.close();
    broker = undefined;
    rmSync(work, { recursive: true, force: true });
  });

  afterAll(() => {
    if (driver !== undefined) {
      rmSync(dirname(dirname(driver)), { recursive: true, force: true });
    }
  });

  it("writes topic_calls 0 for a session-bound agent and records its messages", async () => {
    broker = await FakeBroker.start();
    broker.handlers.send = async () => ({});
    proc = new DriverProc(driver, broker.socketPath);
    const path = join(work, "store.json");
    const conn = await register(proc, broker, {
      store: "load_failing",
      store_path: path,
      session: {
        pid: 91,
        started_at_ms: 1700000001000,
        session_id: "session-store",
      },
    });
    const afterRegister = JSON.parse(readFileSync(path, "utf8")) as Record<string, unknown>;
    expect(afterRegister["topic_calls"]).toBe(0);

    const sent = await proc.command({
      cmd: "send",
      id: "send",
      to: "boss@hostB#def",
      text: "stored",
      timeout_ms: 5000,
    });
    expect(sent["ok"]).toBe(true);
    await conn.deliver({
      deliveryId: 1n,
      messageId: randomUUID(),
      sender: "boss@hostB#def",
      text: "incoming",
      timeLimitMs: 30000,
      senderUniqueAddress: "boss@hostB#0123456789ab",
      senderAllowed: true,
    });
    await waitCondition(() => {
      try {
        const document = JSON.parse(readFileSync(path, "utf8")) as { records?: unknown[] };
        return Array.isArray(document.records) && document.records.length === 2;
      } catch {
        return false;
      }
    }, "the stored message records");

    const document = JSON.parse(readFileSync(path, "utf8")) as {
      topic_calls?: number;
      records: Record<string, unknown>[];
    };
    expect(document["topic_calls"]).toBe(0);
    expect(document.records).toContainEqual(
      expect.objectContaining({
        dir: "outgoing",
        peer: "boss@hostB#def",
        text: "stored",
        result: "sent",
        error: "",
      }),
    );
    expect(document.records).toContainEqual(
      expect.objectContaining({
        dir: "incoming",
        peer: "boss@hostB#def",
        text: "incoming",
        result: "",
        error: "",
      }),
    );
  });

  it("counts the topic calls a plain agent makes", async () => {
    broker = await FakeBroker.start();
    proc = new DriverProc(driver, broker.socketPath);
    const path = join(work, "plain.json");
    const result = await proc.command({
      cmd: "register",
      id: "register-plain",
      name: "worker",
      stable_id: "stable-1",
      handler: "accept",
      store: "load_failing",
      store_path: path,
    });
    expect(result["ok"]).toBe(false);
    expect(result["sentinel"]).toBe("");
    expect(String(result["error"])).toContain("loading the agent's topics");
    const document = JSON.parse(readFileSync(path, "utf8")) as { topic_calls?: number };
    expect(document["topic_calls"]).toBe(1);
  });
});

describe("the TypeScript driver's forwarder and cut_stream", () => {
  let driver: string;
  let proc: DriverProc | undefined;
  let broker: FakeBroker | undefined;
  let scratch: string | undefined;

  beforeAll(() => {
    driver = compileDriver();
  });

  afterEach(async () => {
    proc?.stop();
    proc = undefined;
    await broker?.close();
    broker = undefined;
    if (scratch !== undefined) {
      rmSync(scratch, { recursive: true, force: true });
      scratch = undefined;
    }
  });

  afterAll(() => {
    if (driver !== undefined) {
      rmSync(dirname(dirname(driver)), { recursive: true, force: true });
    }
  });

  it("listens at TMPDIR/fwd.sock and reaches the Broker through it", async () => {
    broker = await FakeBroker.start();
    scratch = await socketDir();
    proc = new DriverProc(driver, broker.socketPath, { forward: true, tmpdir: scratch });
    const listenPath = join(scratch, "fwd.sock");
    await waitCondition(() => existsSync(listenPath), "the forward socket");
    expect(Buffer.byteLength(listenPath, "utf8")).toBeLessThanOrEqual(103);
    await register(proc, broker);
    expect(broker.calls.some((call) => call.method === "RegisterAgent")).toBe(true);
    await proc.finish();
  });

  it("refuses a forward socket path longer than 103 bytes", async () => {
    broker = await FakeBroker.start();
    const longDir = join(tmpdir(), "x".repeat(120));
    let stdout = "";
    let stderr = "";
    const child = spawn(process.execPath, [driver, "--forward", broker.socketPath], {
      stdio: ["pipe", "pipe", "pipe"],
      env: { ...process.env, TMPDIR: longDir },
    });
    child.stdout?.on("data", (chunk: Buffer) => {
      stdout += chunk.toString("utf8");
    });
    child.stderr?.on("data", (chunk: Buffer) => {
      stderr += chunk.toString("utf8");
    });
    child.stdin?.end();
    const code = await new Promise<number | null>((resolveExit) => {
      child.once("close", (exitCode) => resolveExit(exitCode));
    });
    expect(code).toBe(2);
    const events = stdout
      .split("\n")
      .filter((line) => line.trim() !== "")
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ event: "fatal" });
    expect(String(events[0]?.["error"])).toContain("103");
    expect(stderr).toBe("");
  });

  it("answers cut_stream without --forward with an error", async () => {
    broker = await FakeBroker.start();
    proc = new DriverProc(driver, broker.socketPath);
    const result = await proc.command({
      cmd: "cut_stream",
      id: "cut",
      session: {
        pid: 1,
        started_at_ms: 1,
        session_id: "session-a",
        continued_from: "",
      },
    });
    expect(result["ok"]).toBe(false);
    expect(result["sentinel"]).toBe("");
    expect(String(result["error"])).toContain("--forward");
  });

  it("refuses cut_stream for an agent the driver does not hold", async () => {
    broker = await FakeBroker.start();
    scratch = await socketDir();
    proc = new DriverProc(driver, broker.socketPath, { forward: true, tmpdir: scratch });
    await waitCondition(() => existsSync(join(scratch!, "fwd.sock")), "the forward socket");
    await register(proc, broker);
    const result = await proc.command({
      cmd: "cut_stream",
      id: "cut-missing",
      agent: "missing",
    });
    expect(result["ok"]).toBe(false);
    expect(result["sentinel"]).toBe("");
    expect(String(result["error"])).toBe('no agent "missing"');
    await proc.finish();
  });

  it("writes a fatal event and exits 2 when both --socket and --forward are given", async () => {
    let stdout = "";
    let stderr = "";
    const child = spawn(
      process.execPath,
      [driver, "--socket", "/not/used.sock", "--forward", "/not/used-broker.sock"],
      { stdio: ["pipe", "pipe", "pipe"] },
    );
    child.stdout?.on("data", (chunk: Buffer) => {
      stdout += chunk.toString("utf8");
    });
    child.stderr?.on("data", (chunk: Buffer) => {
      stderr += chunk.toString("utf8");
    });
    child.stdin?.end();
    const code = await new Promise<number | null>((resolveExit) => {
      child.once("close", (exitCode) => resolveExit(exitCode));
    });
    expect(code).toBe(2);
    const events = stdout
      .split("\n")
      .filter((line) => line.trim() !== "")
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ event: "fatal" });
    expect(String(events[0]?.["error"])).toContain("either --socket or --forward");
    expect(stderr).toBe("");
  });

  it("keeps the callback report after a refused report_session when the stream is cut", async () => {
    broker = await FakeBroker.start();
    scratch = await socketDir();
    proc = new DriverProc(driver, broker.socketPath, { forward: true, tmpdir: scratch });
    await waitCondition(() => existsSync(join(scratch!, "fwd.sock")), "the forward socket");
    const first = await register(proc, broker, {
      session: {
        pid: 41,
        started_at_ms: 1700000003000,
        session_id: "session-original",
      },
    });
    expect(first.sessionReports[0]?.sessionId).toBe("session-original");

    const refused = await proc.command({
      cmd: "report_session",
      id: "report-refused",
      session: {
        pid: 42,
        started_at_ms: 1700000003000,
        session_id: "session-refused",
      },
    });
    expect(refused["ok"]).toBe(false);
    expect(refused["sentinel"]).toBe("invalid_argument");
    expect(String(refused["error"])).toContain(
      "every registration of this agent must report the same process",
    );

    const cut = await proc.command({ cmd: "cut_stream", id: "cut" });
    expect(cut["ok"]).toBe(true);
    expect(await first.recv()).toBeNull();
    const second = await broker.nextAgent();
    expect(second.sessionReports[0]?.sessionId).toBe("session-original");
    await second.complete("agent-1", "worker@hostA", false);
    const waited = await proc.command({ cmd: "wait_registered", id: "wait-2", timeout_ms: 5000 });
    expect(waited["ok"]).toBe(true);
    await proc.finish();
  });

  it("keeps the registered agent's report after a refused register", async () => {
    broker = await FakeBroker.start();
    scratch = await socketDir();
    proc = new DriverProc(driver, broker.socketPath, { forward: true, tmpdir: scratch });
    await waitCondition(() => existsSync(join(scratch!, "fwd.sock")), "the forward socket");
    const first = await register(proc, broker, {
      session: {
        pid: 51,
        started_at_ms: 1700000003000,
        session_id: "session-kept",
      },
    });
    expect(first.sessionReports[0]?.sessionId).toBe("session-kept");

    const refused = await proc.command({
      cmd: "register",
      id: "register-refused",
      agent: "a",
      name: "worker",
      stable_id: "stable-2",
      handler: "accept",
      topics: ["t1"],
      session: {
        pid: 51,
        started_at_ms: 1700000003000,
        session_id: "session-replacement",
      },
    });
    expect(refused["ok"]).toBe(false);
    expect(refused["sentinel"]).toBe("invalid_argument");
    expect(String(refused["error"])).toContain(
      "an agent registered with its session takes its topics from the Broker",
    );

    const cut = await proc.command({ cmd: "cut_stream", id: "cut" });
    expect(cut["ok"]).toBe(true);
    expect(await first.recv()).toBeNull();
    const second = await broker.nextAgent();
    expect(second.sessionReports[0]?.sessionId).toBe("session-kept");
    await second.complete("agent-1", "worker@hostA", false);
    const waited = await proc.command({ cmd: "wait_registered", id: "wait-2", timeout_ms: 5000 });
    expect(waited["ok"]).toBe(true);
    await proc.finish();
  });

  it("cuts the stream and registers again with the cut_stream session", async () => {
    broker = await FakeBroker.start();
    scratch = await socketDir();
    proc = new DriverProc(driver, broker.socketPath, { forward: true, tmpdir: scratch });
    await waitCondition(() => existsSync(join(scratch!, "fwd.sock")), "the forward socket");

    const first = await register(proc, broker, {
      session: {
        pid: 31,
        started_at_ms: 1700000002000,
        session_id: "session-a",
        continued_from: "",
      },
    });
    expect(first.sessionReports[0]?.sessionId).toBe("session-a");

    const cutA = await proc.command({
      cmd: "cut_stream",
      id: "cut-a",
      session: {
        pid: 31,
        started_at_ms: 1700000002000,
        session_id: "session-b",
        continued_from: "session-a",
      },
    });
    expect(cutA["ok"]).toBe(true);
    expect(await first.recv()).toBeNull();

    const second = await broker.nextAgent();
    const secondReport = second.sessionReports[0];
    expect(secondReport?.pid).toBe(31);
    expect(secondReport?.startedAtMs).toBe(1700000002000n);
    expect(secondReport?.sessionId).toBe("session-b");
    expect(secondReport?.continuedFrom).toBe("session-a");
    await second.complete("agent-1", "worker@hostA", false);
    const waited2 = await proc.command({ cmd: "wait_registered", id: "wait-2", timeout_ms: 5000 });
    expect(waited2["ok"]).toBe(true);

    const reported = await proc.command({
      cmd: "report_session",
      id: "report",
      session: {
        pid: 31,
        started_at_ms: 1700000002000,
        session_id: "session-c",
        continued_from: "session-b",
      },
    });
    expect(reported["ok"]).toBe(true);
    const reportFrame = await second.recv();
    expect(reportFrame?.event.case).toBe("sessionReport");
    if (reportFrame?.event.case === "sessionReport") {
      expect(reportFrame.event.value.sessionId).toBe("session-c");
      expect(reportFrame.event.value.continuedFrom).toBe("session-b");
    }

    const cutB = await proc.command({ cmd: "cut_stream", id: "cut-b" });
    expect(cutB["ok"]).toBe(true);
    expect(await second.recv()).toBeNull();

    const third = await broker.nextAgent();
    const thirdReport = third.sessionReports[0];
    expect(thirdReport?.sessionId).toBe("session-c");
    expect(thirdReport?.continuedFrom).toBe("session-b");
    await third.complete("agent-1", "worker@hostA", false);
    const waited3 = await proc.command({ cmd: "wait_registered", id: "wait-3", timeout_ms: 5000 });
    expect(waited3["ok"]).toBe(true);
    await proc.finish();
  });
});
