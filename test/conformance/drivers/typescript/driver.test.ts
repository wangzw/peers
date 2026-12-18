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

import { createHash, randomUUID } from "node:crypto";

import { Code } from "@wangzw85/peers";
import {
  ErrorStatus,
  FakeBroker,
  defaultFilePolicy,
  filePolicyAnswer,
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

/** One running driver and the events it wrote. */
class DriverProc {
  private readonly child: ChildProcess;
  private readonly events: Record<string, unknown>[] = [];
  readonly received: Record<string, unknown>[] = [];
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

async function register(
  proc: DriverProc,
  broker: FakeBroker,
  extra: Record<string, unknown> = {},
): Promise<FakeAgentConn> {
  const pending = proc.command({
    cmd: "register",
    id: "register",
    name: "worker",
    stable_id: "stable-1",
    handler: "accept",
    ...extra,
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
