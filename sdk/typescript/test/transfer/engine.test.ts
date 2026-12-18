import { create } from "@bufbuild/protobuf";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { DurationSchema, type Duration } from "@bufbuild/protobuf/wkt";
import {
  Code as ConnectCode,
  ConnectError,
  createClient,
  type Client,
} from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from "node:fs/promises";
import { readdirSync, readlinkSync, realpathSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterEach, describe, expect, it, vi } from "vitest";

import type { FileEventKind, Transfer } from "../../src/agent.js";
import {
  AuditEventKind,
  ErrorCode,
  FileAcceptSchema,
  FileMessageSchema,
  FileOfferSchema,
  FilePolicySchema,
  Local,
  TransferDownSchema,
  TransferPath,
  type FileMessage,
  type FilePolicy,
  type TransferDown,
  type TransferUp,
} from "../../src/gen/pkg/peers/localpb/local_pb.js";
import type { LocalClient } from "../../src/localclient/connector.js";
import { nativeDirectFunctions } from "../../src/native.js";
import { Engine, type EngineOptions } from "../../src/transfer/engine.js";
import type { Part } from "../../src/transfer/part.js";
import { BLOCK_SIZE, marshalRecord, unmarshalRecord } from "../../src/transfer/records.js";
import { SealSession, agreeSecret, ephemeralKeyPair } from "../../src/transfer/seal.js";
import { Source, SourceChangedError } from "../../src/transfer/source.js";
import { NoSpaceError } from "../../src/transfer/quota.js";
import { MAX_TIMEOUT_MS } from "../../src/transfer/timers.js";
import type { Logger } from "../../src/topics.js";
import { QuotaExceededError } from "../../src/errors.js";
import { ErrorStatus, FakeBroker, type Call, type TransferHandler } from "../../src/testing.js";
import { DirectHandoffBroker } from "./support.js";

const FINGERPRINT_A = "a".repeat(64);
const FINGERPRINT_B = "b".repeat(64);
const UNIQUE_A = `alice [3f2a1c]@${FINGERPRINT_A}`;
const UNIQUE_B = `bob [4e5d6c]@${FINGERPRINT_B}`;
/** The receiver's full unique address as the accept delivery names it. */
const ACCEPT_UNIQUE = `bob [7a8b9c]@${"c".repeat(64)}`;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

const silent = { debug() {}, warn() {}, error() {} };

/** A logger that records the warnings the engine writes, so a test can read them. */
function recordingLogger(): { logger: Logger; warnings: string[] } {
  const warnings: string[] = [];
  return {
    logger: {
      debug() {},
      warn(message: string) {
        warnings.push(message);
      },
      error() {},
    },
    warnings,
  };
}

function durationOf(ms: number): Duration {
  const nanos = BigInt(Math.round(ms)) * 1_000_000n;
  return create(DurationSchema, {
    seconds: nanos / 1_000_000_000n,
    nanos: Number(nanos % 1_000_000_000n),
  });
}

interface PolicyOptions {
  offerLifetimeMs?: number;
  resumeWindowMs?: number;
  receiveQuotaMib?: number;
  minFreeMib?: number;
  receiveDir?: string;
  noWriteDirs?: string[];
  neverSend?: string[];
}

function testPolicy(options: PolicyOptions = {}): FilePolicy {
  return create(FilePolicySchema, {
    receiveDir: options.receiveDir ?? "",
    receiveQuotaMib: BigInt(options.receiveQuotaMib ?? 10240),
    minFreeMib: BigInt(options.minFreeMib ?? 0),
    noWriteDirs: options.noWriteDirs ?? [],
    neverSend: options.neverSend ?? [],
    offerLifetime: durationOf(options.offerLifetimeMs ?? 1_800_000),
    resumeWindow: durationOf(options.resumeWindowMs ?? 300_000),
    stallTimeout: durationOf(120_000),
  });
}

interface RecordedEvent {
  kind: FileEventKind;
  transfer: Transfer;
  notice: string;
}

interface Harness {
  readonly engine: Engine;
  readonly events: RecordedEvent[];
  readonly security: { kind: AuditEventKind; detail: string; offerId: string }[];
  readonly workDir: string;
  uniqueAddressOf(): string;
}

interface AgentSpec {
  agentId: string;
  uniqueAddress: string;
  workDir: string;
  files?: null;
  hasFileHandler?: boolean;
  engineOptions?: EngineOptions;
  logger?: Logger;
  onEvent?: (kind: FileEventKind) => void;
}

/** A fake Broker that routes file messages between the engines under test. */
class FileBroker {
  readonly fake: FakeBroker;
  readonly byAddress = new Map<string, Harness>();
  readonly byAgentId = new Map<string, Harness>();
  readonly securityEvents: { kind: AuditEventKind; detail: string; offerId: string }[] = [];
  policy: FilePolicy;
  fault: ((file: FileMessage | undefined) => ConnectError | undefined) | undefined;
  dropKind: "content" | undefined;

  private constructor(fake: FakeBroker, policy: FilePolicy) {
    this.fake = fake;
    this.policy = policy;
  }

  static async start(policy: FilePolicy = testPolicy()): Promise<FileBroker> {
    const holder: { current?: FileBroker } = {};
    const fake = await FakeBroker.start({
      getFilePolicy: () => holder.current!.policy,
      reportFileEvent: (request) => {
        holder.current!.securityEvents.push({
          kind: request.kind,
          detail: request.detail,
          offerId: request.offerId,
        });
        return {};
      },
      send: async (request) => {
        const fault = holder.current!.fault?.(request.file);
        if (fault !== undefined) {
          throw fault;
        }
        if (
          holder.current!.dropKind !== undefined &&
          request.file?.kind.case === holder.current!.dropKind
        ) {
          return {};
        }
        if (request.file === undefined) {
          return {};
        }
        const target = holder.current!.byAddress.get(request.toAddress);
        if (target === undefined) {
          throw ErrorStatus(ErrorCode.NOT_FOUND, `no such agent ${request.toAddress}`);
        }
        const sender = holder.current!.byAgentId.get(request.agentId);
        await holder.current!.deliver(target, request.file, sender?.uniqueAddressOf() ?? "", true);
        return {};
      },
    });
    holder.current = new FileBroker(fake, policy);
    return holder.current;
  }

  async stop(): Promise<void> {
    // Stop every engine's background work before the Broker goes away.
    for (const harness of [...this.byAddress.values()]) {
      await harness.engine.close().catch(() => undefined);
    }
    await this.fake.close();
  }

  register(spec: AgentSpec): Harness {
    const client = clientFor(this.fake.socketPath);
    const events: RecordedEvent[] = [];
    const security: Harness["security"] = [];
    const aborter = new AbortController();
    const engine = new Engine(
      {
        local: () => client,
        agentId: () => spec.agentId,
        logger: spec.logger ?? silent,
        workDir: spec.workDir,
        signal: aborter.signal,
        fileEvent: (kind, transfer, notice) => {
          events.push({ kind, transfer, notice });
          spec.onEvent?.(kind);
        },
        securityEvent: (kind, detail, offerId) => {
          security.push({ kind, detail, offerId });
          this.securityEvents.push({ kind, detail, offerId });
          return Promise.resolve();
        },
      },
      {
        ...spec.engineOptions,
        files: spec.files === null ? null : undefined,
        hasFileHandler: spec.hasFileHandler ?? true,
      },
    );
    const harness: Harness = {
      engine,
      events,
      security,
      workDir: spec.workDir,
      uniqueAddressOf: () => spec.uniqueAddress,
    };
    this.byAddress.set(spec.uniqueAddress, harness);
    this.byAgentId.set(spec.agentId, harness);
    return harness;
  }

  fileSends(from: Harness): Call[] {
    return this.fake.calls.filter(
      (call) =>
        call.method === "Send" &&
        (call.request as { file?: unknown }).file !== undefined &&
        this.byAgentId.get((call.request as { agentId?: string }).agentId ?? "") === from,
    );
  }

  async deliver(
    target: Harness,
    file: FileMessage,
    senderUniqueAddress: string,
    senderAllowed: boolean,
  ): Promise<void> {
    const answer = await target.engine.deliverFile(
      {
        deliveryId: 1n,
        messageId: "00000000-0000-4000-8000-000000000001",
        sender: "",
        text: "",
        timeLimitMs: 30_000,
        file,
        senderUniqueAddress,
        senderAllowed,
      },
      new AbortController().signal,
    );
    answer?.();
  }
}

function clientFor(socketPath: string): Client<typeof Local> {
  const transport = createGrpcTransport({
    baseUrl: "http://localhost",
    nodeOptions: { createConnection: () => net.connect(socketPath) },
  });
  return createClient(Local, transport);
}

interface OfferOptions {
  offerId?: string;
  name?: string;
  size?: number;
  sha256?: string;
  delivery?: "inline" | "channel";
  expiresInMs?: number;
}

function offerMessage(options: OfferOptions = {}): FileMessage {
  const name = options.name ?? "report.txt";
  return create(FileMessageSchema, {
    offerId: options.offerId ?? "7c1e5f2a-0000-4000-8000-000000000000",
    kind: {
      case: "offer",
      value: create(FileOfferSchema, {
        path: `/home/alice/${name}`,
        realPath: `/home/alice/${name}`,
        name,
        pathType: "file",
        size: BigInt(options.size ?? 10),
        sha256: options.sha256 ?? "ab".repeat(32),
        mode: 0o644,
        owner: { uid: 1000, name: "alice" },
        modified: "2026-12-14T01:02:03Z",
        delivery: options.delivery ?? "inline",
        key: options.delivery === "channel" ? new Uint8Array(32) : new Uint8Array(0),
        note: "",
        mediaType: "text/plain",
        expiresInMs: BigInt(options.expiresInMs ?? 1_800_000),
      }),
    },
  });
}

function declineMessage(offerId: string, reason: string): FileMessage {
  return create(FileMessageSchema, {
    offerId,
    kind: { case: "decline", value: { reason, note: "" } },
  });
}

function acceptMessage(
  offerId: string,
  token: Uint8Array,
  key?: Uint8Array,
): FileMessage {
  return create(FileMessageSchema, {
    offerId,
    kind: {
      case: "accept",
      value: create(FileAcceptSchema, {
        token: new Uint8Array(token),
        key: new Uint8Array(key ?? new Uint8Array(0)),
      }),
    },
  });
}

function fileSendOfKind(broker: FileBroker, from: Harness, kind: string): Call | undefined {
  return broker.fileSends(from).find(
    (call) => (call.request as { file?: FileMessage }).file?.kind.case === kind,
  );
}

/** A transfer handler that records each TransferOpen's peer and then stops the stream. */
function recordingTransferOpens(opens: string[]): TransferHandler {
  return (requests) => {
    const iterator = requests[Symbol.asyncIterator]();
    return {
      [Symbol.asyncIterator]: () => ({
        next: async () => {
          const first = await iterator.next();
          if (!first.done && first.value.msg.case === "open") {
            opens.push(first.value.msg.value.peerAddress);
          }
          throw new ConnectError("the test stopped the stream", ConnectCode.Unavailable);
        },
      }),
    };
  };
}

function resultMessage(
  offerId: string,
  outcome: string,
  reason: string,
): FileMessage {
  return create(FileMessageSchema, {
    offerId,
    kind: { case: "result", value: { outcome, reason } },
  });
}

function contentMessage(
  offerId: string,
  token: Uint8Array,
  raw: string,
): FileMessage {
  return create(FileMessageSchema, {
    offerId,
    kind: {
      case: "content",
      value: {
        token,
        raw: Buffer.from(raw),
        name: "report.txt",
        mediaType: "text/plain",
      },
    },
  });
}

function setPerAgentPolicies(
  broker: FileBroker,
  aPolicy: FilePolicy,
  bPolicy: FilePolicy,
): void {
  broker.fake.handlers.getFilePolicy = (request) =>
    request.agentId === "agent-a" ? aPolicy : bPolicy;
}

async function waitDecline(broker: FileBroker, from: Harness): Promise<string> {
  await waitFor(
    () =>
      broker
        .fileSends(from)
        .some((call) => (call.request as { file?: FileMessage }).file?.kind.case === "decline"),
    "the decline",
  );
  const decline = broker
    .fileSends(from)
    .find((call) => (call.request as { file?: FileMessage }).file?.kind.case === "decline")
    ?.request as { file?: FileMessage } | undefined;
  if (decline?.file?.kind.case !== "decline") {
    throw new Error("no decline was sent");
  }
  return decline.file.kind.value.reason;
}

async function waitFor(condition: () => boolean, what = "the condition"): Promise<void> {
  for (let attempt = 0; attempt < 3000; attempt++) {
    if (condition()) {
      return;
    }
    await new Promise((resolveSleep) => setTimeout(resolveSleep, 2));
  }
  throw new Error(`${what} did not become true`);
}

const cleanups: (() => Promise<void> | void)[] = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

interface Scene {
  broker: FileBroker;
  work: string;
  a: Harness;
  b: Harness;
}

async function setup(
  policy: FilePolicy = testPolicy(),
  options: { onEvent?: (kind: FileEventKind) => void } = {},
): Promise<Scene> {
  const work = await mkdtemp(join(tmpdir(), "peers-transfer-"));
  const broker = await FileBroker.start(policy);
  cleanups.push(async () => {
    await broker.stop();
    await rm(work, { recursive: true, force: true });
  });
  const a = broker.register({ agentId: "agent-a", uniqueAddress: UNIQUE_A, workDir: work });
  const b = broker.register({
    agentId: "agent-b",
    uniqueAddress: UNIQUE_B,
    workDir: work,
    onEvent: options.onEvent,
  });
  return { broker, work, a, b };
}

async function sourceFile(work: string, name: string, content: string): Promise<string> {
  const path = join(work, name);
  await writeFile(path, content);
  return path;
}

/** accepts a synthetic offer and returns the token the receiver issued. */
async function acceptSynthetic(
  broker: FileBroker,
  b: Harness,
  offer: FileMessage,
): Promise<Uint8Array> {
  await broker.deliver(b, offer, UNIQUE_A, true);
  await b.engine.acceptFile(offer.offerId);
  const accept = broker.fake.calls.find(
    (call) =>
      call.method === "Send" &&
      (call.request as { file?: FileMessage }).file?.offerId === offer.offerId &&
      (call.request as { file?: FileMessage }).file?.kind.case === "accept",
  )?.request as { file?: FileMessage } | undefined;
  if (accept?.file?.kind.case !== "accept") {
    throw new Error("no accept was sent");
  }
  return new Uint8Array(accept.file.kind.value.token);
}

describe("the file-transfer engine", () => {
  it("sends and receives a file inline through two engines", async () => {
    const { broker, work, a, b } = await setup();
    const content = "hello file";
    const path = await sourceFile(work, "report.txt", content);

    const offer = await a.engine.sendFile(UNIQUE_B, path, { note: "the report" });
    expect(offer.state).toBe("hashing");
    expect(offer.delivery).toBe("inline");
    expect(offer.size).toBe(Buffer.byteLength(content));
    expect(UUID.test(offer.offerId)).toBe(true);

    await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
    const offered = b.events.find((event) => event.kind === "offered");
    expect(offered?.transfer.name).toBe("report.txt");
    expect(offered?.notice).toContain("the report");

    const directory = await b.engine.acceptFile(offer.offerId);
    expect(directory).toContain(".peers-received");

    await waitFor(() => b.events.some((event) => event.kind === "received"), "the received file");
    const received = b.events.find((event) => event.kind === "received");
    expect(received?.transfer.state).toBe("completed");
    expect(received?.transfer.bytes).toBe(Buffer.byteLength(content));
    const published = await readFile(received!.transfer.localPath);
    expect(published.toString()).toBe(content);
    const publishedStat = await stat(received!.transfer.localPath);
    expect(publishedStat.mode & 0o777).toBe(0o600);

    await waitFor(() => a.events.some((event) => event.kind === "completed"), "the completed event");
    expect(a.events.map((event) => event.kind)).toEqual(["offer_sent", "accepted", "completed"]);
    expect(b.events.map((event) => event.kind)).toEqual(["offered", "received"]);
    expect(broker.securityEvents).toEqual([]);

    const ids = broker
      .fileSends(a)
      .map((call) => (call.request as unknown as { messageId: string }).messageId);
    expect(ids.length).toBeGreaterThanOrEqual(2);
    for (const id of ids) {
      expect(UUID.test(id)).toBe(true);
    }
    expect(new Set(ids).size).toBe(ids.length);
  });

  it("addresses later messages by the accept's sender unique address", async () => {
    const { broker, work, a } = await setup();
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(
      UNIQUE_B,
      await sourceFile(work, "accept-address.txt", "abc"),
    );
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");
    await broker.deliver(a, acceptMessage(offer.offerId, randomBytes(32)), ACCEPT_UNIQUE, true);
    await waitFor(() => fileSendOfKind(broker, a, "content") !== undefined, "the content");
    const content = fileSendOfKind(broker, a, "content")!.request as unknown as { toAddress: string };
    expect(content.toAddress).toBe(ACCEPT_UNIQUE);
    expect(a.engine.transfers().outgoing[0]?.peer).toBe(ACCEPT_UNIQUE);
  });

  it("keeps the sendFile address when the accept carries no sender unique address", async () => {
    const { broker, work, a } = await setup();
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(
      UNIQUE_B,
      await sourceFile(work, "accept-no-address.txt", "abc"),
    );
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");
    await broker.deliver(a, acceptMessage(offer.offerId, randomBytes(32)), "", true);
    await waitFor(() => fileSendOfKind(broker, a, "content") !== undefined, "the content");
    const content = fileSendOfKind(broker, a, "content")!.request as unknown as { toAddress: string };
    expect(content.toAddress).toBe(UNIQUE_B);
    expect(a.engine.transfers().outgoing[0]?.peer).toBe(UNIQUE_B);
  });

  it("opens the Transfer stream with the accept's sender unique address", async () => {
    const { broker, work, a } = await setup();
    const opens: string[] = [];
    broker.fake.handlers.transfer = recordingTransferOpens(opens);
    const offer = await a.engine.sendFile(
      UNIQUE_B,
      await sourceFile(work, "accept-channel.bin", "x".repeat(750_001)),
    );
    expect(offer.delivery).toBe("channel");
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");
    const key = ephemeralKeyPair();
    await broker.deliver(
      a,
      acceptMessage(offer.offerId, randomBytes(32), key.publicKey),
      ACCEPT_UNIQUE,
      true,
    );
    await waitFor(() => opens.length > 0, "the TransferOpen");
    expect(opens[0]).toBe(ACCEPT_UNIQUE);
  });

  it("opens the Transfer stream with the sendFile address when the accept carries none", async () => {
    const { broker, work, a } = await setup();
    const opens: string[] = [];
    broker.fake.handlers.transfer = recordingTransferOpens(opens);
    const offer = await a.engine.sendFile(
      UNIQUE_B,
      await sourceFile(work, "accept-channel-none.bin", "x".repeat(750_001)),
    );
    expect(offer.delivery).toBe("channel");
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");
    const key = ephemeralKeyPair();
    await broker.deliver(
      a,
      acceptMessage(offer.offerId, randomBytes(32), key.publicKey),
      "",
      true,
    );
    await waitFor(() => opens.length > 0, "the TransferOpen");
    expect(opens[0]).toBe(UNIQUE_B);
  });

  it("declines an offer that fails the offer check, sending nothing", async () => {
    const { broker, b } = await setup();
    await broker.deliver(b, offerMessage({ name: "../escape" }), UNIQUE_A, true);
    expect(broker.fileSends(b)).toHaveLength(0);
    expect(b.events).toHaveLength(0);
  });

  it("declines a repeated offer id with invalid_argument and reports nothing", async () => {
    const { broker, b } = await setup();
    const good = offerMessage({ offerId: "11111111-1111-4111-8111-111111111111" });
    await broker.deliver(b, good, UNIQUE_A, true);
    expect(b.events.map((event) => event.kind)).toEqual(["offered"]);
    await broker.deliver(b, good, UNIQUE_A, true);
    expect(await waitDecline(broker, b)).toBe("invalid_argument");
  });

  it("declines sender_not_allowed and lists nothing", async () => {
    const { broker, b } = await setup();
    await broker.deliver(b, offerMessage(), UNIQUE_A, false);
    expect(await waitDecline(broker, b)).toBe("sender_not_allowed");
    expect(b.events).toHaveLength(0);
    expect(b.engine.transfers().incoming).toHaveLength(0);
  });

  it("offers a channel offer rather than declining it", async () => {
    const { broker, b } = await setup();
    await broker.deliver(
      b,
      offerMessage({ delivery: "channel", size: 750_001 }),
      UNIQUE_A,
      true,
    );
    await waitFor(() => b.events.length === 1);
    expect(b.events[0]?.kind).toBe("offered");
    expect(b.engine.transfers().incoming).toHaveLength(1);
    expect(b.engine.transfers().incoming[0]?.delivery).toBe("channel");
  });

  it("sends a file above the inline maximum over a channel offer", async () => {
    const { work, a } = await setup();
    const path = await sourceFile(work, "large.bin", "a".repeat(750_001));
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    expect(offer.delivery).toBe("channel");
    expect(offer.size).toBe(750_001);
    expect(offer.state).toBe("hashing");
  });

  it("declines every offer and refuses to send without the addon's file functions", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-old-"));
    const broker = await FileBroker.start();
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const old = broker.register({
      agentId: "agent-old",
      uniqueAddress: UNIQUE_A,
      workDir: work,
      files: null,
    });
    const path = await sourceFile(work, "small.txt", "abc");
    const failure = await old.engine.sendFile(UNIQUE_B, path).catch((error: unknown) => error);
    expect((failure as Error).message).toBe(
      "invalid_argument: file transfer needs the package's native file functions, which this installation lacks; reinstall @wangzw85/peers",
    );
    await broker.deliver(old, offerMessage(), UNIQUE_B, true);
    expect(await waitDecline(broker, old)).toBe("not_supported");
    expect(old.events).toHaveLength(0);
  });

  it("declines every passing offer not_supported without a file handler", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-nohandler-"));
    const broker = await FileBroker.start();
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const none = broker.register({
      agentId: "agent-none",
      uniqueAddress: UNIQUE_A,
      workDir: work,
      hasFileHandler: false,
    });
    await broker.deliver(none, offerMessage(), UNIQUE_B, true);
    expect(await waitDecline(broker, none)).toBe("not_supported");
  });

  it("declines policy_unavailable, reports it once, and refuses a send", async () => {
    const { broker, b } = await setup();
    broker.fake.handlers.getFilePolicy = () => {
      throw new ConnectError("unavailable", ConnectCode.Unavailable);
    };
    await broker.deliver(b, offerMessage(), UNIQUE_A, true);
    expect(await waitDecline(broker, b)).toBe("policy_unavailable");
    expect(b.events.map((event) => event.kind)).toEqual(["declined"]);
    expect(b.engine.transfers().incoming).toHaveLength(1);

    const failure = await b.engine
      .sendFile(UNIQUE_A, await sourceFile(b.workDir, "x.txt", "x"))
      .catch((error: unknown) => error);
    expect((failure as Error).message).toContain("file policy unavailable");
  });

  it("declines an offer over the quota with its reason and reports it", async () => {
    const { broker, b } = await setup(testPolicy({ receiveQuotaMib: 1 }));
    await broker.deliver(b, offerMessage({ size: 2 * 1024 * 1024, delivery: "channel" }), UNIQUE_A, true);
    expect(await waitDecline(broker, b)).toBe("quota");
    expect(b.events.map((event) => event.kind)).toEqual(["declined"]);
    expect(b.events[0]?.transfer.reason).toBe("quota");
    expect(b.engine.transfers().incoming[0]?.delivery).toBe("channel");
    expect(b.engine.transfers().incoming[0]?.ended).toBeInstanceOf(Date);
  });

  it("ends content with a wrong token as token_rejected and reports the security event", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "22222222-2222-4222-8222-222222222222", size: 7 });
    const token = await acceptSynthetic(broker, b, offer);
    expect(token).toHaveLength(32);
    await broker.deliver(
      b,
      contentMessage(offer.offerId, new Uint8Array(32), "payload"),
      UNIQUE_A,
      true,
    );
    const failed = b.events.find((event) => event.kind === "failed");
    expect(failed?.transfer.reason).toBe("token_rejected");
    expect(failed?.transfer.securityWarning).toBe(true);
    expect(
      broker.securityEvents.some((event) => event.kind === AuditEventKind.FILE_TOKEN_REJECTED),
    ).toBe(true);
  });

  it("ends content of the wrong size as size_mismatch", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "33333333-3333-4333-8333-333333333333", size: 4 });
    const token = await acceptSynthetic(broker, b, offer);
    await broker.deliver(b, contentMessage(offer.offerId, token, "abc"), UNIQUE_A, true);
    const failed = b.events.find((event) => event.kind === "failed");
    expect(failed?.transfer.reason).toBe("size_mismatch");
    expect(
      broker.securityEvents.some((event) => event.kind === AuditEventKind.FILE_CONTENT_MISMATCH),
    ).toBe(true);
    expect(await partFiles(receiveDirOf(b))).toEqual([]);
  });

  it("ends content of the wrong digest as checksum_mismatch", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "44444444-4444-4444-8444-444444444444", size: 4 });
    const token = await acceptSynthetic(broker, b, offer);
    await broker.deliver(b, contentMessage(offer.offerId, token, "wxyz"), UNIQUE_A, true);
    const failed = b.events.find((event) => event.kind === "failed");
    expect(failed?.transfer.reason).toBe("checksum_mismatch");
    expect(failed?.transfer.securityWarning).toBe(true);
    expect(await partFiles(receiveDirOf(b))).toEqual([]);
  });

  it("ends a send as failed source_changed when the file changes after the offer", async () => {
    const { work, a, b } = await setup();
    const path = await sourceFile(work, "changed.txt", "original");
    await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await writeFile(path, "changed!");
    const offerId = a.engine.transfers().outgoing[0]?.offerId ?? "";
    await b.engine.acceptFile(offerId);
    await waitFor(() => a.events.some((event) => event.kind === "failed"), "the failure");
    expect(a.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "source_changed",
    );
    await waitFor(() => b.events.some((event) => event.kind === "failed"), "the receiving failure");
    expect(b.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "source_changed",
    );
  });

  it("ends an offer as declined with busy when the Broker answers busy", async () => {
    const { broker, work, a } = await setup();
    broker.fault = (file) =>
      file?.kind.case === "offer" ? ErrorStatus(ErrorCode.BUSY, "too many offers") : undefined;
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "busy.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "declined"), "the busy decline");
    expect(a.events.find((event) => event.kind === "declined")?.transfer.reason).toBe("busy");
    expect(a.events.some((event) => event.kind === "offer_sent")).toBe(false);
  });

  it("ends an offer as expired without offer_sent when the Broker definitely refuses it", async () => {
    const { broker, work, a } = await setup();
    broker.fault = (file) =>
      file?.kind.case === "offer"
        ? ErrorStatus(ErrorCode.INVALID_ARGUMENT, "refused")
        : undefined;
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "refused.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "expired"), "the definite refusal");
    expect(a.events.map((event) => event.kind)).toEqual(["expired"]);
    expect(a.events[0]?.transfer.reason).toBe("expired");
    expect(a.engine.transfers().outgoing[0]?.state).toBe("expired");
  });

  it("ends an outgoing transfer failed with connection_lost on a definite refusal", async () => {
    const { broker, work, a, b } = await setup();
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "lost.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    broker.fault = (file) =>
      file?.kind.case === "content" ? ErrorStatus(ErrorCode.INVALID_ARGUMENT, "refused") : undefined;
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "failed"), "the failure");
    expect(a.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "connection_lost",
    );
  });

  it("declines and accepts with the expected error classes", async () => {
    const { work, a, b } = await setup();
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "classes.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));

    const unknown = await a.engine
      .cancelTransfer("00000000-0000-4000-8000-000000000000")
      .catch((error: unknown) => error);
    expect((unknown as Error).message).toBe(
      "not_found: no transfer 00000000-0000-4000-8000-000000000000",
    );

    await b.engine.declineFile(offer.offerId, { note: "not wanted" });
    await waitFor(() => a.events.some((event) => event.kind === "declined"));
    expect(a.events.find((event) => event.kind === "declined")?.transfer.reason).toBe("declined");
    expect(a.events.find((event) => event.kind === "declined")?.notice).toContain("not wanted");

    const notWaiting = await b.engine
      .acceptFile(offer.offerId)
      .catch((error: unknown) => error);
    expect((notWaiting as Error).message).toBe(
      `invalid_argument: transfer ${offer.offerId} is declined, not waiting for a decision`,
    );

    const unknownAccept = await b.engine
      .acceptFile("00000000-0000-4000-8000-000000000000")
      .catch((error: unknown) => error);
    expect((unknownAccept as Error).message).toBe(
      "not_found: no transfer 00000000-0000-4000-8000-000000000000",
    );
  });

  it("cancels an active transfer and tells the other side", async () => {
    const { broker, work, a, b } = await setup();
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "cancel.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    broker.dropKind = "content";
    await b.engine.acceptFile(offer.offerId);
    await a.engine.cancelTransfer(offer.offerId);
    await waitFor(() => b.events.some((event) => event.kind === "cancelled"), "the cancelled event");
    expect(b.events.find((event) => event.kind === "cancelled")?.transfer.reason).toBe("cancelled");
    expect(
      a.engine.transfers().outgoing.find((transfer) => transfer.offerId === offer.offerId)?.state,
    ).toBe("cancelled");
  });

  it("expires the receiver's offer and ends the sender's as declined expired", async () => {
    const { broker, work, a, b } = await setup();
    setPerAgentPolicies(
      broker,
      testPolicy({ offerLifetimeMs: 600_000 }),
      testPolicy({ offerLifetimeMs: 40 }),
    );
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "expire.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await waitFor(() => b.events.some((event) => event.kind === "expired"), "the receiving expiry");
    await waitFor(() => a.events.some((event) => event.kind === "declined"), "the sending decline");
    expect(b.events.find((event) => event.kind === "expired")?.transfer.state).toBe("expired");
    const declined = a.events.find((event) => event.kind === "declined");
    expect(declined?.transfer.state).toBe("declined");
    expect(declined?.transfer.reason).toBe("expired");
  });

  it("keeps the message id when a delivery_unknown is resent", async () => {
    const { broker, work, a, b } = await setup();
    let failed = false;
    broker.fault = (file) => {
      if (file?.kind.case === "offer" && !failed) {
        failed = true;
        return ErrorStatus(ErrorCode.DELIVERY_UNKNOWN, "unknown");
      }
      return undefined;
    };
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "resend.txt", "abc"));
    await waitFor(
      () =>
        broker
          .fileSends(a)
          .filter((call) => (call.request as { file?: FileMessage }).file?.kind.case === "offer")
          .length >= 2,
      "the resend",
    );
    const offerRequests = broker
      .fileSends(a)
      .filter((call) => (call.request as { file?: FileMessage }).file?.kind.case === "offer")
      .map((call) => call.request as unknown as { messageId: string; file?: FileMessage });
    const ids = offerRequests.map((request) => request.messageId);
    expect(ids[0]).toBe(ids[1]);
    expect(UUID.test(ids[0] ?? "")).toBe(true);
    // The resend carries the same FileMessage unchanged.
    expect(offerRequests[1]!.file).toEqual(offerRequests[0]!.file);
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
  });

  it("lists active and finished transfers by direction", async () => {
    const { work, a, b } = await setup();
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "list.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    expect(a.engine.transfers().outgoing).toHaveLength(1);
    expect(a.engine.transfers().outgoing[0]?.state).toBe("offered");
    expect(a.engine.transfers().outgoing[0]?.delivery).toBe("inline");
    expect(a.engine.transfers().outgoing[0]?.ended).toBeUndefined();
    expect(b.engine.transfers().incoming).toHaveLength(1);
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => b.engine.transfers().incoming[0]?.state === "completed");
    expect(b.engine.transfers().incoming[0]?.localPath).not.toBe("");
    expect(b.engine.transfers().incoming[0]?.securityWarning).toBe(false);
    expect(b.engine.transfers().incoming[0]?.delivery).toBe("inline");
    expect(b.engine.transfers().incoming[0]?.ended).toBeInstanceOf(Date);
    expect(b.engine.transfers().incoming[0]?.ended?.getTime()).toBeGreaterThan(0);
  });
});

function openFdCount(path: string): number {
  let count = 0;
  for (const name of readdirSync("/proc/self/fd")) {
    try {
      if (readlinkSync(`/proc/self/fd/${name}`) === path) {
        count += 1;
      }
    } catch {
      // The descriptor closed while it was read.
    }
  }
  return count;
}

describe("the engine's edge cases", () => {
  it("occupies an offer before the first await so two decisions cannot both go ahead", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "66666666-6666-4666-8666-666666666666" });
    await broker.deliver(b, offer, UNIQUE_A, true);
    let release: (() => void) | undefined;
    broker.fake.handlers.getFilePolicy = () =>
      new Promise((resolve) => {
        release = () => resolve(broker.policy);
      });
    const accepting = b.engine.acceptFile(offer.offerId);
    await waitFor(() => release !== undefined, "the policy request");
    const second = await b.engine.declineFile(offer.offerId).catch((error: unknown) => error);
    expect((second as Error).message).toBe(
      `invalid_argument: transfer ${offer.offerId} is offered, not waiting for a decision`,
    );
    release!();
    expect(await accepting).toContain(".peers-received");
  });

  it("declines an expired unanswered offer with reason expired and the sender sends nothing", async () => {
    const { broker, work, a, b } = await setup();
    setPerAgentPolicies(
      broker,
      testPolicy({ offerLifetimeMs: 600_000 }),
      testPolicy({ offerLifetimeMs: 40 }),
    );
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "unanswered.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "expired"), "the receiving expiry");
    expect(await waitDecline(broker, b)).toBe("expired");
    await waitFor(() => a.events.some((event) => event.kind === "declined"), "the sending decline");
    const kinds = broker
      .fileSends(a)
      .map((call) => (call.request as { file?: FileMessage }).file?.kind.case);
    expect(kinds.every((kind) => kind === "offer")).toBe(true);
    expect(a.engine.transfers().outgoing[0]?.state).toBe("declined");
  });

  it("accepts an accept that arrives while the offer is being resent", async () => {
    const { broker, work, a, b } = await setup();
    const base = broker.fake.handlers.send;
    let firstDelivered = false;
    broker.fake.handlers.send = async (request) => {
      if (request.file?.kind.case === "offer" && !firstDelivered) {
        firstDelivered = true;
        const target = broker.byAddress.get(request.toAddress);
        const sender = broker.byAgentId.get(request.agentId);
        await broker.deliver(target!, request.file, sender?.uniqueAddressOf() ?? "", true);
        throw ErrorStatus(ErrorCode.DELIVERY_UNKNOWN, "unknown");
      }
      return base!(request);
    };
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "during.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "accepted"), "the accept");
    await waitFor(() => b.events.some((event) => event.kind === "received"), "the received file");
    await waitFor(
      () =>
        a.engine.transfers().outgoing.find((t) => t.offerId === offer.offerId)?.state ===
        "completed",
      "the completed sender",
    );
  });

  (process.platform === "linux" ? it : it.skip)(
    "closes the sender's descriptor at completion and at close",
    async () => {
      const { work, a, b } = await setup();
      const path = await sourceFile(work, "descriptor.txt", "payload");
      const offer = await a.engine.sendFile(UNIQUE_B, path);
      await waitFor(() => b.events.some((event) => event.kind === "offered"));
      const real = realpathSync(path);
      expect(openFdCount(real)).toBe(1);
      await b.engine.acceptFile(offer.offerId);
      await waitFor(() => a.events.some((event) => event.kind === "completed"));
      expect(openFdCount(real)).toBe(0);

      const pathDeclined = await sourceFile(work, "declined.txt", "payload");
      await a.engine.sendFile(UNIQUE_B, pathDeclined);
      const declinedReal = realpathSync(pathDeclined);
      await waitFor(
        () => a.engine.transfers().outgoing.some((t) => t.name === "declined.txt"),
        "the declined transfer",
      );
      const declinedOffer = a.engine.transfers().outgoing.find((t) => t.name === "declined.txt");
      await waitFor(
        () =>
          b.engine.transfers().incoming.some((t) => t.offerId === declinedOffer!.offerId),
        "the receiving offer",
      );
      await b.engine.declineFile(declinedOffer!.offerId);
      await waitFor(
        () =>
          a.engine.transfers().outgoing.find((t) => t.name === "declined.txt")?.state ===
          "declined",
        "the decline",
      );
      expect(openFdCount(declinedReal)).toBe(0);

      const path2 = await sourceFile(work, "descriptor2.txt", "payload");
      await a.engine.sendFile(UNIQUE_B, path2);
      await waitFor(() => a.engine.transfers().outgoing.some((t) => t.name === "descriptor2.txt"));
      const real2 = realpathSync(path2);
      await waitFor(() => openFdCount(real2) === 1, "the open descriptor");
      await a.engine.close();
      expect(openFdCount(real2)).toBe(0);
    },
  );

  it("ends an accepted inline send failed connection_lost at the resume window without a result", async () => {
    const { broker, work, a, b } = await setup();
    setPerAgentPolicies(
      broker,
      testPolicy({ resumeWindowMs: 40 }),
      testPolicy({ resumeWindowMs: 600_000 }),
    );
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "resume.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "failed"), "the resume failure");
    expect(a.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "connection_lost",
    );
  });

  it("does not report a terminal transfer again on late content", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "77777777-7777-4777-8777-777777777777", size: 7 });
    const token = await acceptSynthetic(broker, b, offer);
    const wrong = contentMessage(offer.offerId, new Uint8Array(32), "payload");
    await broker.deliver(b, wrong, UNIQUE_A, true);
    await waitFor(() => b.events.some((event) => event.kind === "failed"));
    await broker.deliver(b, wrong, UNIQUE_A, true);
    await broker.deliver(b, contentMessage(offer.offerId, token, "payload"), UNIQUE_A, true);
    expect(b.events.filter((event) => event.kind === "failed")).toHaveLength(1);
    expect(
      broker.securityEvents.filter((event) => event.kind === AuditEventKind.FILE_TOKEN_REJECTED),
    ).toHaveLength(1);
    await waitFor(
      () =>
        broker
          .fileSends(b)
          .some(
            (call) =>
              (call.request as { file?: FileMessage }).file?.kind.case === "result" &&
              (call.request as { file?: FileMessage }).file?.offerId === offer.offerId,
          ),
      "the failed result",
    );
    const results = broker
      .fileSends(b)
      .filter(
        (call) =>
          (call.request as { file?: FileMessage }).file?.kind.case === "result" &&
          (call.request as { file?: FileMessage }).file?.offerId === offer.offerId,
      );
    expect(results).toHaveLength(1);
  });

  it("keeps a cancelled transfer cancelled when its result cannot be sent", async () => {
    const { broker, work, a, b } = await setup();
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "sticky.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await b.engine.acceptFile(offer.offerId);
    broker.fault = (file) =>
      file?.kind.case === "result" ? ErrorStatus(ErrorCode.INVALID_ARGUMENT, "refused") : undefined;
    await a.engine.cancelTransfer(offer.offerId);
    expect(
      a.engine.transfers().outgoing.find((transfer) => transfer.offerId === offer.offerId)?.state,
    ).toBe("cancelled");
    expect(a.events.filter((event) => event.kind === "failed")).toHaveLength(0);
    await expect(a.engine.cancelTransfer(offer.offerId)).resolves.toBeUndefined();
    expect(
      a.engine.transfers().outgoing.find((transfer) => transfer.offerId === offer.offerId)?.state,
    ).toBe("cancelled");
  });

  it("honours the caller's deadline on the accept's policy call and the decline's send", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "88888888-8888-4888-8888-888888888888" });
    await broker.deliver(b, offer, UNIQUE_A, true);

    broker.fake.handlers.getFilePolicy = () => new Promise(() => {});
    const policyFailure = await b.engine
      .acceptFile(offer.offerId, { timeoutMs: 20 })
      .catch((error: unknown) => error);
    expect(policyFailure).toBeInstanceOf(ConnectError);
    expect((policyFailure as ConnectError).code).toBe(ConnectCode.DeadlineExceeded);

    broker.fake.handlers.send = () => new Promise(() => {});
    const declineFailure = await b.engine
      .declineFile(offer.offerId, { timeoutMs: 20 })
      .catch((error: unknown) => error);
    expect(declineFailure).toBeInstanceOf(ConnectError);
    expect((declineFailure as ConnectError).code).toBe(ConnectCode.DeadlineExceeded);
  });

  it("reports a no-write receiving directory as write_refused and declines the offer", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-nowrite-"));
    await mkdir(join(work, ".git"), { mode: 0o700 });
    await mkdir(join(work, ".git", "inbox"), { mode: 0o700 });
    const broker = await FileBroker.start(
      testPolicy({ receiveDir: join(work, ".git", "inbox"), noWriteDirs: [".git"] }),
    );
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const b = broker.register({ agentId: "agent-b", uniqueAddress: UNIQUE_B, workDir: work });
    await broker.deliver(b, offerMessage(), UNIQUE_A, true);
    expect(await waitDecline(broker, b)).toBe("write_refused");
    await waitFor(
      () => b.security.some((event) => event.kind === AuditEventKind.FILE_WRITE_REFUSED),
      "the write-refused report",
    );
    expect(b.events.map((event) => event.kind)).toEqual(["declined"]);
    expect(b.events[0]?.transfer.reason).toBe("write_refused");
  });

  it("fails an accept over the quota and closes the receiving directory", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-accept-quota-"));
    const broker = await FileBroker.start(testPolicy());
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    let available = 2 ** 40;
    const b = broker.register({
      agentId: "agent-b",
      uniqueAddress: UNIQUE_B,
      workDir: work,
      engineOptions: { availableBytes: () => available },
    });
    const offer = offerMessage({ offerId: "99999999-9999-4999-8999-999999999999", size: 700_000 });
    await broker.deliver(b, offer, UNIQUE_A, true);
    available = 0;
    const failure = await b.engine.acceptFile(offer.offerId).catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(QuotaExceededError);
    expect((failure as QuotaExceededError).message).toContain("not enough room");
    if (process.platform === "linux") {
      // The directory the failed accept opened is closed again.
      const receiveDir = realpathSync(join(work, ".peers-received"));
      expect(openFdCount(receiveDir)).toBe(0);
    }
  });
});

describe("the engine's refusal paths", () => {
  it("refuses a directory and a never-send path with the engine's texts", async () => {
    const { broker, work, a } = await setup();
    const directory = join(work, "a-directory");
    await mkdir(directory);
    const dirFailure = await a.engine.sendFile(UNIQUE_B, directory).catch((error: unknown) => error);
    expect((dirFailure as Error).message).toContain("is a directory; pack it into one file first");

    const secret = join(work, "secret");
    await mkdir(secret);
    const leak = join(secret, "leak.txt");
    await writeFile(leak, "secret");
    broker.policy = testPolicy({ neverSend: [secret] });
    const leakFailure = await a.engine.sendFile(UNIQUE_B, leak).catch((error: unknown) => error);
    expect((leakFailure as Error).message).toContain("is under the never-send entry");
    expect(
      broker.securityEvents.some((event) => event.kind === AuditEventKind.FILE_SEND_REFUSED),
    ).toBe(true);
  });

  it("refuses an accept into a symbolic-link receiving directory", async () => {
    const { broker, work, b } = await setup();
    const offer = offerMessage({ offerId: "cccccccc-cccc-4ccc-8ccc-cccccccccccc" });
    await broker.deliver(b, offer, UNIQUE_A, true);
    await mkdir(join(work, "real"));
    await symlink(join(work, "real"), join(work, "link"));
    broker.policy = testPolicy({ receiveDir: join(work, "link") });
    const failure = await b.engine.acceptFile(offer.offerId).catch((error: unknown) => error);
    expect((failure as Error).message).toContain("it is a symbolic link");
  });

  it("refuses a decline note longer than 4096 bytes", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "dddddddd-dddd-4ddd-8ddd-dddddddddddd" });
    await broker.deliver(b, offer, UNIQUE_A, true);
    const failure = await b.engine
      .declineFile(offer.offerId, { note: "a".repeat(4097) })
      .catch((error: unknown) => error);
    expect((failure as Error).message).toBe("invalid_argument: the note is longer than 4096 bytes");
  });

  it("times out before the accept's policy request", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee" });
    await broker.deliver(b, offer, UNIQUE_A, true);
    const failure = await b.engine
      .acceptFile(offer.offerId, { timeoutMs: 0 })
      .catch((error: unknown) => error);
    expect((failure as Error).name).toBe("TimeoutError");
  });

  it("ends an accept whose send is refused as expired", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "ffffffff-ffff-4fff-8fff-ffffffffffff" });
    await broker.deliver(b, offer, UNIQUE_A, true);
    broker.fake.handlers.send = () => {
      throw ErrorStatus(ErrorCode.INVALID_ARGUMENT, "refused");
    };
    const directory = await b.engine.acceptFile(offer.offerId);
    expect(directory).toContain(".peers-received");
    await waitFor(
      () => b.engine.transfers().incoming[0]?.state === "expired",
      "the expired accept",
    );
  });

  it("declines an offer with no_space when the free-space reserve is short", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-nospace-"));
    const broker = await FileBroker.start(testPolicy());
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const b = broker.register({
      agentId: "agent-b",
      uniqueAddress: UNIQUE_B,
      workDir: work,
      engineOptions: { availableBytes: () => 0 },
    });
    await broker.deliver(b, offerMessage(), UNIQUE_A, true);
    expect(await waitDecline(broker, b)).toBe("no_space");
    expect(b.events.map((event) => event.kind)).toEqual(["declined"]);
  });

  it("answers a repeated content of a completed transfer with its stored result", async () => {
    const { broker, b } = await setup();
    const raw = "payload";
    const sha = createHash("sha256").update(raw).digest("hex");
    const offer = offerMessage({
      offerId: "99999999-9999-4999-8999-999999999998",
      size: raw.length,
      sha256: sha,
    });
    const token = await acceptSynthetic(broker, b, offer);
    const results = (): number =>
      broker
        .fileSends(b)
        .filter(
          (call) =>
            (call.request as { file?: FileMessage }).file?.kind.case === "result" &&
            (call.request as { file?: FileMessage }).file?.offerId === offer.offerId,
        ).length;
    await broker.deliver(b, contentMessage(offer.offerId, token, raw), UNIQUE_A, true);
    await waitFor(() => results() >= 1, "the first result");
    await broker.deliver(b, contentMessage(offer.offerId, token, raw), UNIQUE_A, true);
    await waitFor(() => results() >= 2, "the stored result");
    const outcomes = broker
      .fileSends(b)
      .filter(
        (call) =>
          (call.request as { file?: FileMessage }).file?.kind.case === "result" &&
          (call.request as { file?: FileMessage }).file?.offerId === offer.offerId,
      )
      .map((call) => {
        const file = (call.request as { file?: FileMessage }).file;
        return file?.kind.case === "result" ? file.kind.value.outcome : "";
      });
    expect(outcomes).toEqual(["completed", "completed"]);
    expect(broker.securityEvents).toEqual([]);
  });

  it("ignores a reply that breaks the reply rules and ends on an expired result", async () => {
    const { broker, work, a, b } = await setup();
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "reply.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "accepted"));
    await broker.deliver(
      a,
      declineMessage(offer.offerId, "not_a_reason"),
      UNIQUE_B,
      true,
    );
    await broker.deliver(
      a,
      resultMessage(offer.offerId, "completed", "unexpected"),
      UNIQUE_B,
      true,
    );
    expect(
      a.engine.transfers().outgoing.find((transfer) => transfer.offerId === offer.offerId)
        ?.state,
    ).toBe("accepted");
    await broker.deliver(
      a,
      resultMessage(offer.offerId, "expired", "expired"),
      UNIQUE_B,
      true,
    );
    await waitFor(
      () =>
        a.engine.transfers().outgoing.find((transfer) => transfer.offerId === offer.offerId)
          ?.state === "expired",
      "the expired result",
    );
  });
});

async function partFiles(dir: string): Promise<string[]> {
  try {
    return (await readdir(dir)).filter((name) => name.startsWith(".peers-part-"));
  } catch {
    return [];
  }
}

function partFilesSync(dir: string): string[] {
  try {
    return readdirSync(dir).filter((name) => name.startsWith(".peers-part-"));
  } catch {
    return [];
  }
}

function waitingTransferHandler(): TransferHandler {
  return (_requests, context) => ({
    [Symbol.asyncIterator]: () => ({
      next: () =>
        new Promise<IteratorResult<TransferDown>>((resolve) => {
          if (context.signal.aborted) {
            resolve({ value: undefined, done: true });
            return;
          }
          context.signal.addEventListener(
            "abort",
            () => resolve({ value: undefined, done: true }),
            { once: true },
          );
        }),
    }),
  });
}

function receiveDirOf(harness: Harness): string {
  return join(harness.workDir, ".peers-received");
}

describe("the engine's failures, lifetimes and ordering", () => {
  it("rechecks the offer after the policy request and creates no part", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-000000000001", expiresInMs: 30 });
    await broker.deliver(b, offer, UNIQUE_A, true);
    await waitFor(() => b.events.some((event) => event.kind === "expired"), "the expiry");
    const failure = await b.engine.acceptFile(offer.offerId).catch((error: unknown) => error);
    expect((failure as Error).message).toBe(
      `invalid_argument: transfer ${offer.offerId} is expired, not waiting for a decision`,
    );
    expect(await partFiles(receiveDirOf(b))).toEqual([]);
    expect(b.events.filter((event) => event.kind === "expired")).toHaveLength(1);
  });

  it("keeps an interrupted accept under the resume window and releases its part", async () => {
    const { broker, b } = await setup(testPolicy({ resumeWindowMs: 40 }));
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-000000000002", size: 7 });
    await broker.deliver(b, offer, UNIQUE_A, true);
    broker.fake.handlers.send = () => new Promise(() => {});
    const failure = await b.engine
      .acceptFile(offer.offerId, { timeoutMs: 20 })
      .catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(ConnectError);
    expect((failure as ConnectError).code).toBe(ConnectCode.DeadlineExceeded);
    await waitFor(
      () => b.engine.transfers().incoming[0]?.state === "expired",
      "the resume-window expiry",
    );
    expect(await partFiles(receiveDirOf(b))).toEqual([]);
  });

  it("reports offer_sent first and stops the offer send once an answer arrives", async () => {
    const { broker, work, a } = await setup();
    const b = broker.byAddress.get(UNIQUE_B)!;
    const base = broker.fake.handlers.send!;
    broker.fake.handlers.send = async (request) => {
      if (request.file?.kind.case === "offer") {
        const target = broker.byAddress.get(request.toAddress)!;
        const sender = broker.byAgentId.get(request.agentId);
        await broker.deliver(target, request.file, sender?.uniqueAddressOf() ?? "", true);
        broker.dropKind = "content";
        await b.engine.acceptFile(request.file.offerId);
        throw ErrorStatus(ErrorCode.INVALID_ARGUMENT, "refused");
      }
      return base!(request);
    };
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "race.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "accepted"), "the accept");
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(a.events.map((event) => event.kind)).toEqual(["offer_sent", "accepted"]);
    expect(["accepted", "transferring"]).toContain(
      a.engine.transfers().outgoing[0]?.state,
    );
  });

  it("reports offer_sent before a decline that arrives during the first offer send", async () => {
    const { broker, work, a } = await setup();
    broker.fake.handlers.send = async (request) => {
      if (request.file?.kind.case === "offer") {
        await broker.deliver(
          a,
          declineMessage(request.file.offerId, "declined"),
          UNIQUE_B,
          true,
        );
        return {};
      }
      return {};
    };
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "decline-race.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "declined"), "the decline");
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(a.events.map((event) => event.kind)).toEqual(["offer_sent", "declined"]);
    expect(a.engine.transfers().outgoing[0]?.state).toBe("declined");
  });

  it("reports offer_sent once when an accept arrives during the offer's resend", async () => {
    const { broker, work, a } = await setup();
    const base = broker.fake.handlers.send!;
    let attempts = 0;
    broker.fake.handlers.send = async (request) => {
      if (request.file?.kind.case === "offer") {
        attempts += 1;
        if (attempts === 1) {
          throw ErrorStatus(ErrorCode.DELIVERY_UNKNOWN, "unknown");
        }
        broker.dropKind = "content";
        await broker.deliver(
          a,
          acceptMessage(request.file.offerId, randomBytes(32)),
          UNIQUE_B,
          true,
        );
        return {};
      }
      return base!(request);
    };
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "accept-race.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "accepted"), "the accept");
    await waitFor(() => attempts >= 2, "the resend");
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(a.events.map((event) => event.kind)).toEqual(["offer_sent", "accepted"]);
    expect(a.events.filter((event) => event.kind === "offer_sent")).toHaveLength(1);
    expect(["accepted", "transferring"]).toContain(
      a.engine.transfers().outgoing[0]?.state,
    );
  });

  it("reports offer_sent before expiring when every offer send fails peer_unreachable", async () => {
    const { broker, work, a } = await setup();
    setPerAgentPolicies(
      broker,
      testPolicy({ offerLifetimeMs: 500 }),
      testPolicy(),
    );
    broker.fault = (file) =>
      file?.kind.case === "offer"
        ? ErrorStatus(ErrorCode.PEER_UNREACHABLE, "unreachable")
        : undefined;
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "unreachable.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "expired"), "the expiry");
    expect(a.events.map((event) => event.kind)).toEqual(["offer_sent", "expired"]);
    expect(a.engine.transfers().outgoing[0]?.state).toBe("expired");
  });

  it("resends an offer after waits of 1, 2 and 4 seconds", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-resend-"));
    cleanups.push(() => rm(work, { recursive: true, force: true }));
    const sentAt: number[] = [];
    const events: FileEventKind[] = [];
    const local = {
      getFilePolicy: async () => testPolicy(),
      send: async (request: { file?: FileMessage }) => {
        if (request.file?.kind.case === "offer") {
          sentAt.push(Date.now());
          throw ErrorStatus(ErrorCode.PEER_UNREACHABLE, "unreachable");
        }
        return {};
      },
    } as unknown as LocalClient;
    const engine = new Engine(
      {
        local: () => local,
        agentId: () => "agent-a",
        logger: silent,
        workDir: work,
        signal: new AbortController().signal,
        fileEvent: (kind) => events.push(kind),
        securityEvent: () => Promise.resolve(),
      },
      { now: () => Date.now() },
    );
    try {
      await engine.sendFile(UNIQUE_B, await sourceFile(work, "resend.txt", "abc"));
      await flushUntil(
        () => sentAt.length === 1 && events.includes("offer_sent"),
        "the first offer send",
      );
      const first = sentAt[0]!;
      expect(events).toEqual(["offer_sent"]);

      await vi.advanceTimersByTimeAsync(999);
      await settle();
      expect(sentAt).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      await flushUntil(() => sentAt.length === 2, "the first resend");

      await vi.advanceTimersByTimeAsync(1999);
      await settle();
      expect(sentAt).toHaveLength(2);
      await vi.advanceTimersByTimeAsync(1);
      await flushUntil(() => sentAt.length === 3, "the second resend");

      await vi.advanceTimersByTimeAsync(3999);
      await settle();
      expect(sentAt).toHaveLength(3);
      await vi.advanceTimersByTimeAsync(1);
      await flushUntil(() => sentAt.length === 4, "the third resend");

      expect(sentAt).toEqual([first, first + 1000, first + 3000, first + 7000]);
    } finally {
      vi.useRealTimers();
      await engine.close().catch(() => undefined);
    }
  });

  it("ends content whose send is refused as failed, closes the source and tells the receiver", async () => {
    const { broker, work, a, b } = await setup();
    const path = await sourceFile(work, "lost-source.txt", "abc");
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    broker.fault = (file) =>
      file?.kind.case === "content" ? ErrorStatus(ErrorCode.INVALID_ARGUMENT, "refused") : undefined;
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "failed"), "the failure");
    expect(a.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "connection_lost",
    );
    await waitFor(() => b.events.some((event) => event.kind === "failed"), "the receiving failure");
    expect(b.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "connection_lost",
    );
    if (process.platform === "linux") {
      expect(openFdCount(realpathSync(path))).toBe(0);
    }
  });

  it("marks itself closing before the first await, refuses new calls and declines new offers", async () => {
    const { broker, work, a, b } = await setup();
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "closing.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "accepted"));
    const base = broker.fake.handlers.send!;
    broker.fake.handlers.send = (request) =>
      request.file?.kind.case === "result" ? new Promise<never>(() => {}) : base!(request);
    const closing = a.engine.close();
    const newOffer = offerMessage({ offerId: "a0000000-0000-4000-8000-000000000003" });
    await broker.deliver(a, newOffer, UNIQUE_B, true);
    await waitFor(
      () =>
        broker.fileSends(a).some((call) => {
          const file = (call.request as { file?: FileMessage }).file;
          return file?.kind.case === "decline" && file.kind.value.reason === "receiver_gone";
        }),
      "the receiver_gone decline",
    );
    const acceptFailure = await a.engine
      .acceptFile(newOffer.offerId)
      .catch((error: unknown) => error);
    expect((acceptFailure as Error).message).toContain("not registered");
    const sendFailure = await a.engine
      .sendFile(UNIQUE_B, await sourceFile(work, "after-close.txt", "abc"))
      .catch((error: unknown) => error);
    expect((sendFailure as Error).message).toContain("not registered");
    await closing;
  });

  it("ends a decline whose reason is expired as declined and eventful", async () => {
    const { broker, work, a } = await setup();
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "declined-expired.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"));
    const offerId = a.engine.transfers().outgoing[0]?.offerId ?? "";
    await broker.deliver(a, declineMessage(offerId, "expired"), UNIQUE_B, true);
    await waitFor(() => a.events.some((event) => event.kind === "declined"), "the decline");
    const declined = a.events.find((event) => event.kind === "declined");
    expect(declined?.transfer.state).toBe("declined");
    expect(declined?.transfer.reason).toBe("expired");
  });

  it("answers a completed token's different content and a different token with token_rejected", async () => {
    const { broker, b } = await setup();
    const raw = "payload";
    const sha = createHash("sha256").update(raw).digest("hex");
    const offer = offerMessage({
      offerId: "a0000000-0000-4000-8000-000000000004",
      size: raw.length,
      sha256: sha,
    });
    const token = await acceptSynthetic(broker, b, offer);
    const outcomes = (): string[] =>
      broker
        .fileSends(b)
        .filter(
          (call) =>
            (call.request as { file?: FileMessage }).file?.kind.case === "result" &&
            (call.request as { file?: FileMessage }).file?.offerId === offer.offerId,
        )
        .map((call) => {
          const file = (call.request as { file?: FileMessage }).file;
          return file?.kind.case === "result" ? `${file.kind.value.outcome}:${file.kind.value.reason}` : "";
        });
    await broker.deliver(b, contentMessage(offer.offerId, token, raw), UNIQUE_A, true);
    await waitFor(() => outcomes().length >= 1);
    await broker.deliver(b, contentMessage(offer.offerId, token, "PAYLOAD"), UNIQUE_A, true);
    await waitFor(() => outcomes().length >= 2);
    await broker.deliver(b, contentMessage(offer.offerId, new Uint8Array(32), raw), UNIQUE_A, true);
    await waitFor(() => outcomes().length >= 3);
    expect(outcomes()).toEqual([
      "completed:",
      "failed:token_rejected",
      "failed:token_rejected",
    ]);
    expect(b.events.filter((event) => event.kind === "failed")).toHaveLength(0);
    expect(broker.securityEvents).toEqual([]);
  });

  it("ends a content write that runs out of space as no_space", async () => {
    await expectWriteFailure("no_space");
  });

  it("ends a content write that fails as write_failed", async () => {
    await expectWriteFailure("write_failed");
  });

  async function expectWriteFailure(reason: "no_space" | "write_failed"): Promise<void> {
    const work = await mkdtemp(join(tmpdir(), `peers-transfer-${reason}-`));
    const broker = await FileBroker.start(testPolicy());
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    broker.register({ agentId: "agent-a", uniqueAddress: UNIQUE_A, workDir: work });
    let aborted = false;
    const fakePart = {
      get verified(): number {
        return 0;
      },
      writeAt(): void {
        if (reason === "no_space") {
          throw new NoSpaceError(4, 0);
        }
        throw new Error("the write failed");
      },
      finish(): string {
        throw new Error("unreachable");
      },
      abort(): void {
        aborted = true;
      },
    } as unknown as Part;
    const b = broker.register({
      agentId: "agent-b",
      uniqueAddress: UNIQUE_B,
      workDir: work,
      engineOptions: { createPart: () => fakePart },
    });
    const raw = "abcd";
    const offer = offerMessage({
      offerId: "a0000000-0000-4000-8000-000000000005",
      size: 4,
      sha256: createHash("sha256").update(raw).digest("hex"),
    });
    const token = await acceptSynthetic(broker, b, offer);
    await broker.deliver(b, contentMessage(offer.offerId, token, raw), UNIQUE_A, true);
    await waitFor(() => b.events.some((event) => event.kind === "failed"), "the write failure");
    const failed = b.events.find((event) => event.kind === "failed");
    expect(failed?.transfer.reason).toBe(reason);
    expect(failed?.transfer.securityWarning).toBe(false);
    expect(aborted).toBe(true);
  }

  it("expires an accepted transfer on the receiver after the resume window", async () => {
    const { broker, b } = await setup(testPolicy({ resumeWindowMs: 40 }));
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-000000000006", size: 7 });
    await broker.deliver(b, offer, UNIQUE_A, true);
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => b.events.some((event) => event.kind === "expired"), "the token expiry");
    const expired = b.events.find((event) => event.kind === "expired");
    expect(expired?.transfer.state).toBe("expired");
    await waitFor(
      () =>
        broker
          .fileSends(b)
          .some((call) => {
            const file = (call.request as { file?: FileMessage }).file;
            return (
              file?.kind.case === "result" &&
              file.offerId === offer.offerId &&
              file.kind.value.outcome === "expired"
            );
          }),
      "the expired result",
    );
  });

  it("removes a direct-copy receiver's part file before reporting cancelled", { timeout: 20_000 }, async () => {
    expect(nativeDirectFunctions).toBeDefined();
    let receiveDir = "";
    let partsAtCancelled: string[] | undefined;
    const { broker, b } = await setup(testPolicy(), {
      onEvent: (kind) => {
        if (kind === "cancelled") {
          partsAtCancelled = partFilesSync(receiveDir);
        }
      },
    });
    receiveDir = receiveDirOf(b);
    broker.fake.handlers.transfer = waitingTransferHandler();
    const offer = offerMessage({
      offerId: "a0000000-0000-4000-8000-00000000000e",
      size: 750_001,
      delivery: "channel",
    });
    await broker.deliver(b, offer, UNIQUE_A, true);
    await b.engine.acceptFile(offer.offerId);
    expect(await partFiles(receiveDir)).toHaveLength(1);
    await b.engine.cancelTransfer(offer.offerId);
    expect(b.events.some((event) => event.kind === "cancelled")).toBe(true);
    expect(partsAtCancelled).toEqual([]);
    expect(await partFiles(receiveDir)).toEqual([]);
  });

  it("removes a direct-copy receiver's part file before reporting expired", { timeout: 20_000 }, async () => {
    expect(nativeDirectFunctions).toBeDefined();
    let receiveDir = "";
    let partsAtExpired: string[] | undefined;
    const { broker, b } = await setup(testPolicy({ resumeWindowMs: 100 }), {
      onEvent: (kind) => {
        if (kind === "expired") {
          partsAtExpired = partFilesSync(receiveDir);
        }
      },
    });
    receiveDir = receiveDirOf(b);
    broker.fake.handlers.transfer = waitingTransferHandler();
    const offer = offerMessage({
      offerId: "a0000000-0000-4000-8000-00000000000f",
      size: 750_001,
      delivery: "channel",
    });
    await broker.deliver(b, offer, UNIQUE_A, true);
    await b.engine.acceptFile(offer.offerId);
    expect(await partFiles(receiveDir)).toHaveLength(1);
    await waitFor(() => b.events.some((event) => event.kind === "expired"), "the direct-copy expiry");
    expect(partsAtExpired).toEqual([]);
    expect(await partFiles(receiveDir)).toEqual([]);
  });

  it("sends a cancelled result when it closes an accepted transfer", async () => {
    const { broker, work, a, b } = await setup();
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "close-cancel.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "accepted"));
    broker.fake.handlers.send = () => ({});
    await a.engine.close();
    const cancelled = broker.fileSends(a).some((call) => {
      const file = (call.request as { file?: FileMessage }).file;
      return (
        file?.kind.case === "result" &&
        file.offerId === offer.offerId &&
        file.kind.value.outcome === "cancelled"
      );
    });
    expect(cancelled).toBe(true);
  });

  it("keeps at most 100 finished transfers", async () => {
    const { broker, a, b } = await setup(testPolicy({ receiveQuotaMib: 1 }));
    const ids: string[] = [];
    for (let index = 0; index < 101; index++) {
      const id = randomUUID();
      ids.push(id);
      await broker.deliver(
        b,
        offerMessage({ offerId: id, size: 2 * 1024 * 1024, delivery: "channel" }),
        UNIQUE_A,
        true,
      );
    }
    void a;
    const incoming = b.engine.transfers().incoming;
    expect(incoming).toHaveLength(100);
    expect(incoming.some((transfer) => transfer.offerId === ids[0])).toBe(false);
    expect(incoming.some((transfer) => transfer.offerId === ids[100])).toBe(true);
  });

  it("drops a finished transfer after an hour on the injected clock", async () => {
    const { broker, b } = await setupWithClock(testPolicy({ receiveQuotaMib: 1 }));
    await broker.deliver(
      b.harness,
      offerMessage({ offerId: "a0000000-0000-4000-8000-000000000007", size: 2 * 1024 * 1024, delivery: "channel" }),
      UNIQUE_A,
      true,
    );
    expect(b.harness.engine.transfers().incoming).toHaveLength(1);
    b.clock.value += 3_600_001;
    expect(b.harness.engine.transfers().incoming).toHaveLength(0);
  });

  async function setupWithClock(
    policy: FilePolicy,
  ): Promise<{ broker: FileBroker; b: { harness: Harness; clock: { value: number } } }> {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-clock-"));
    const broker = await FileBroker.start(policy);
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    broker.register({ agentId: "agent-a", uniqueAddress: UNIQUE_A, workDir: work });
    const clock = { value: 1_000_000 };
    const harness = broker.register({
      agentId: "agent-b",
      uniqueAddress: UNIQUE_B,
      workDir: work,
      engineOptions: { now: () => clock.value },
    });
    return { broker, b: { harness, clock } };
  }

  it("keeps the message id of a resent accept", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-000000000008", size: 3 });
    await broker.deliver(b, offer, UNIQUE_A, true);
    let failed = false;
    broker.fault = (file) => {
      if (file?.kind.case === "accept" && !failed) {
        failed = true;
        return ErrorStatus(ErrorCode.DELIVERY_UNKNOWN, "unknown");
      }
      return undefined;
    };
    await b.engine.acceptFile(offer.offerId);
    await waitFor(
      () =>
        broker.fileSends(b).filter((call) => (call.request as { file?: FileMessage }).file?.kind.case === "accept")
          .length >= 2,
      "the accept resend",
    );
    const ids = broker
      .fileSends(b)
      .filter((call) => (call.request as { file?: FileMessage }).file?.kind.case === "accept")
      .map((call) => (call.request as unknown as { messageId: string }).messageId);
    expect(ids[0]).toBe(ids[1]);
  });

  it("checks sender_allowed before the receiving directory and the quota", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-sender-first-"));
    await mkdir(join(work, ".git"), { mode: 0o700 });
    await mkdir(join(work, ".git", "inbox"), { mode: 0o700 });
    const broker = await FileBroker.start(
      testPolicy({ receiveDir: join(work, ".git", "inbox"), noWriteDirs: [".git"] }),
    );
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const b = broker.register({ agentId: "agent-b", uniqueAddress: UNIQUE_B, workDir: work });
    await broker.deliver(b, offerMessage(), UNIQUE_A, false);
    expect(await waitDecline(broker, b)).toBe("sender_not_allowed");
    expect(b.security.some((event) => event.kind === AuditEventKind.FILE_WRITE_REFUSED)).toBe(false);
  });

  it("releases the offer's reservation before the accept reserves again", async () => {
    const { broker, b } = await setup(testPolicy({ receiveQuotaMib: 1 }));
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-000000000009", size: 700_000 });
    await broker.deliver(b, offer, UNIQUE_A, true);
    broker.dropKind = "content";
    await expect(b.engine.acceptFile(offer.offerId)).resolves.toContain(".peers-received");
  });

  it("sends a file of exactly 750000 bytes inline", async () => {
    const { broker, work, a } = await setup();
    const path = await sourceFile(work, "exact-inline.bin", "a".repeat(750_000));
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    expect(offer.delivery).toBe("inline");
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");
    const sent = broker
      .fileSends(a)
      .map((call) => (call.request as { file?: FileMessage }).file)
      .find((file) => file?.kind.case === "offer");
    expect(sent?.kind.case === "offer" ? sent.kind.value.delivery : "").toBe("inline");
  });

  it("ends an offered transfer on a cancelled result", async () => {
    const { broker, work, a } = await setup();
    await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "offered-cancel.txt", "abc"));
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"));
    const offerId = a.engine.transfers().outgoing[0]?.offerId ?? "";
    await broker.deliver(a, resultMessage(offerId, "cancelled", "cancelled"), UNIQUE_B, true);
    await waitFor(() => a.events.some((event) => event.kind === "cancelled"), "the cancel");
    expect(a.events.find((event) => event.kind === "cancelled")?.transfer.state).toBe("cancelled");
  });

  it("lists transfers newest first", async () => {
    const { work, a } = await setup();
    const first = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "one.txt", "a"));
    const second = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "two.txt", "b"));
    await waitFor(
      () => a.engine.transfers().outgoing.every((transfer) => transfer.state === "offered"),
      "both offers",
    );
    expect(a.engine.transfers().outgoing.map((transfer) => transfer.offerId)).toEqual([
      second.offerId,
      first.offerId,
    ]);
  });

  it("cancels a transfer that is still hashing without sending an offer", async () => {
    const { broker, work, a } = await setup();
    const path = await sourceFile(work, "hashing-cancel.bin", "a".repeat(700_000));
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await a.engine.cancelTransfer(offer.offerId);
    expect(
      a.engine.transfers().outgoing.find((transfer) => transfer.offerId === offer.offerId)?.state,
    ).toBe("cancelled");
    expect(
      broker
        .fileSends(a)
        .some((call) => (call.request as { file?: FileMessage }).file?.kind.case === "offer"),
    ).toBe(false);
  });

  it("rechecks the offer after the policy request when it expires during the wait", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-00000000000a", expiresInMs: 30 });
    await broker.deliver(b, offer, UNIQUE_A, true);
    let release: (() => void) | undefined;
    broker.fake.handlers.getFilePolicy = () =>
      new Promise((resolve) => {
        release = () => resolve(broker.policy);
      });
    const accepting = b.engine.acceptFile(offer.offerId);
    await waitFor(() => release !== undefined, "the policy request");
    await waitFor(() => b.events.some((event) => event.kind === "expired"), "the expiry");
    release!();
    const failure = await accepting.catch((error: unknown) => error);
    expect((failure as Error).message).toBe(
      `invalid_argument: transfer ${offer.offerId} is expired, not waiting for a decision`,
    );
    expect(await partFiles(receiveDirOf(b))).toEqual([]);
  });

  it("rechecks the offer after the policy request when the engine closes during the wait", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-00000000000b" });
    await broker.deliver(b, offer, UNIQUE_A, true);
    let release: (() => void) | undefined;
    broker.fake.handlers.getFilePolicy = () =>
      new Promise((resolve) => {
        release = () => resolve(broker.policy);
      });
    const accepting = b.engine.acceptFile(offer.offerId);
    await waitFor(() => release !== undefined, "the policy request");
    const closing = b.engine.close();
    release!();
    const failure = await accepting.catch((error: unknown) => error);
    expect((failure as Error).message).toContain("not registered");
    expect(await partFiles(receiveDirOf(b))).toEqual([]);
    await closing;
  });

  it("rechecks closing after the policy request before it starts hashing", async () => {
    const { broker, work, a } = await setup();
    let release: (() => void) | undefined;
    broker.fake.handlers.getFilePolicy = () =>
      new Promise((resolve) => {
        release = () => resolve(broker.policy);
      });
    const sending = a.engine.sendFile(
      UNIQUE_B,
      await sourceFile(work, "closing-send.txt", "abc"),
    );
    await waitFor(() => release !== undefined, "the policy request");
    await a.engine.close();
    release!();
    const failure = await sending.catch((error: unknown) => error);
    expect((failure as Error).message).toContain("not registered");
    expect(a.events).toHaveLength(0);
    expect(a.engine.transfers().outgoing).toHaveLength(0);
  });

  it("declines an offer that was being checked when close began", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-00000000000c" });
    let release: (() => void) | undefined;
    broker.fake.handlers.getFilePolicy = () =>
      new Promise((resolve) => {
        release = () => resolve(broker.policy);
      });
    const delivering = broker.deliver(b, offer, UNIQUE_A, true);
    await waitFor(() => release !== undefined, "the policy request");
    const closing = b.engine.close();
    release!();
    await delivering;
    await waitFor(
      () =>
        broker.fileSends(b).some((call) => {
          const file = (call.request as { file?: FileMessage }).file;
          return file?.kind.case === "decline" && file.kind.value.reason === "receiver_gone";
        }),
      "the receiver_gone decline",
    );
    expect(b.events.some((event) => event.kind === "offered")).toBe(false);
    expect(b.engine.transfers().incoming).toHaveLength(0);
    await closing;
  });

  it("closes while a transfer is hashing without a failure, source_changed or a warning", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-hash-close-"));
    const broker = await FileBroker.start();
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const { logger, warnings } = recordingLogger();
    const a = broker.register({
      agentId: "agent-a",
      uniqueAddress: UNIQUE_A,
      workDir: work,
      logger,
    });
    broker.register({ agentId: "agent-b", uniqueAddress: UNIQUE_B, workDir: work });
    // Hashing a file after the engine closes rejects with the change a real
    // hash reports, so the test controls exactly when the hash fails.
    let failHash: (() => void) | undefined;
    const hash = vi.spyOn(Source.prototype, "hash").mockImplementation(
      () =>
        new Promise<void>((_resolve, reject) => {
          failHash = () => reject(new SourceChangedError());
        }),
    );
    cleanups.push(() => hash.mockRestore());
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "hashing-close.bin", "abc"));
    expect(offer.state).toBe("hashing");
    const closing = a.engine.close();
    failHash!();
    await closing;
    const transfer = a.engine
      .transfers()
      .outgoing.find((candidate) => candidate.offerId === offer.offerId);
    expect(a.events.some((event) => event.kind === "failed")).toBe(false);
    expect(transfer?.reason).not.toBe("source_changed");
    expect(transfer?.state).not.toBe("failed");
    expect(warnings.some((message) => message.includes("file could not be hashed"))).toBe(false);
  });

  it("declines receiver_gone when an offer's check throws after close began", async () => {
    const { broker, b } = await setup();
    const offer = offerMessage({ offerId: "a0000000-0000-4000-8000-00000000000d" });
    let fail: ((reason: Error) => void) | undefined;
    broker.fake.handlers.getFilePolicy = () =>
      new Promise((_resolve, reject) => {
        fail = (reason) => reject(reason);
      });
    const delivering = broker.deliver(b, offer, UNIQUE_A, true);
    await waitFor(() => fail !== undefined, "the policy request");
    const closing = b.engine.close();
    fail!(new Error("the policy request failed"));
    await delivering;
    expect(b.engine.transfers().incoming).toHaveLength(0);
    await waitFor(
      () =>
        broker.fileSends(b).some((call) => {
          const file = (call.request as { file?: FileMessage }).file;
          return file?.kind.case === "decline";
        }),
      "the decline",
    );
    const decline = broker
      .fileSends(b)
      .map((call) => (call.request as { file?: FileMessage }).file)
      .find((file) => file?.kind.case === "decline");
    expect(decline?.kind.case === "decline" ? decline.kind.value.reason : "").toBe("receiver_gone");
    await closing;
  });

  it("honours the caller's deadline when a cancel send hangs", async () => {
    const { broker, work, a, b } = await setup();
    broker.dropKind = "content";
    const offer = await a.engine.sendFile(UNIQUE_B, await sourceFile(work, "cancel-timeout.txt", "abc"));
    await waitFor(() => b.events.some((event) => event.kind === "offered"));
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "accepted"));
    broker.fake.handlers.send = () => new Promise(() => {});
    const failure = await a.engine
      .cancelTransfer(offer.offerId, { timeoutMs: 20 })
      .catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(ConnectError);
    expect((failure as ConnectError).code).toBe(ConnectCode.DeadlineExceeded);
    expect(
      a.engine.transfers().outgoing.find((transfer) => transfer.offerId === offer.offerId)?.state,
    ).toBe("cancelled");
  });
});


/** Queues the frames one fake receiver hands to the sender's Transfer stream. */
class PeerDownQueue {
  private readonly frames: TransferDown[] = [];
  private readonly waiters: ((result: IteratorResult<TransferDown>) => void)[] = [];
  private ended = false;

  push(frame: TransferDown): void {
    const waiter = this.waiters.shift();
    if (waiter === undefined) {
      this.frames.push(frame);
    } else {
      waiter({ value: frame, done: false });
    }
  }

  close(): void {
    this.ended = true;
    for (const waiter of this.waiters.splice(0)) {
      waiter({ value: undefined, done: true });
    }
  }

  next(): Promise<IteratorResult<TransferDown>> {
    const frame = this.frames.shift();
    if (frame !== undefined) {
      return Promise.resolve({ value: frame, done: false });
    }
    if (this.ended) {
      return Promise.resolve({ value: undefined, done: true });
    }
    return new Promise((resolve) => this.waiters.push(resolve));
  }
}

/** Yields the loop until condition holds, letting async I/O settle under fake timers. */
async function flushUntil(condition: () => boolean, what: string): Promise<void> {
  for (let turn = 0; turn < 5000; turn += 1) {
    if (condition()) {
      return;
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
  throw new Error(`${what} did not happen`);
}

/** Lets pending microtasks and promises run without moving the fake clock. */
async function settle(turns = 20): Promise<void> {
  for (let turn = 0; turn < turns; turn += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

describe("the channel's total lifetime", () => {
  it("ends the sender connection_lost at the total lifetime, not the resume window", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-total-"));
    cleanups.push(() => rm(work, { recursive: true, force: true }));

    // A channel file of 750001 bytes has 11 full blocks, so its total lifetime
    // is 11 s of block time plus the resume window.
    const size = 750_001;
    const resumeWindowMs = 6_000;
    const expectedTotalMs = Math.floor(size / BLOCK_SIZE) * 1000 + resumeWindowMs;
    expect(expectedTotalMs).toBe(17_000);
    const path = join(work, "total.bin");
    await writeFile(path, Buffer.alloc(size, 7));

    const receiverKey = ephemeralKeyPair();
    const readyNonce = randomBytes(16);
    const token = randomBytes(32);
    const down = new PeerDownQueue();
    let offerId = "";
    let secret: Uint8Array | undefined;
    let session: SealSession | undefined;
    let sentBytes = 0;
    let endSeen = false;

    const acknowledge = (offset: number): void => {
      const active = session;
      if (active === undefined) {
        throw new Error("the receiver has no sealed session yet");
      }
      down.push(
        create(TransferDownSchema, {
          msg: {
            case: "record",
            value: marshalRecord({
              record: {
                case: "sealed",
                value: active.sealBody({ body: { case: "ack", value: { offset: BigInt(offset) } } }),
              },
            }),
          },
        }),
      );
    };

    async function* serve(requests: AsyncIterable<TransferUp>): AsyncGenerator<TransferDown> {
      const iterator = requests[Symbol.asyncIterator]();
      const first = await iterator.next();
      if (first.done) {
        return;
      }
      const opened = first.value;
      if (opened.msg.case !== "open") {
        return;
      }
      yield create(TransferDownSchema, {
        msg: { case: "opened", value: { path: TransferPath.LOCAL } },
      });
      for (;;) {
        const next = await iterator.next();
        if (next.done) {
          return;
        }
        const frame = next.value;
        if (frame.msg.case !== "record") {
          continue;
        }
        const record = unmarshalRecord(frame.msg.value);
        if (record.record.case !== "start") {
          continue;
        }
        const shared = secret;
        if (shared === undefined) {
          return;
        }
        session = new SealSession(shared, opened.msg.value.offerId, record.record.value.nonce, readyNonce, false);
        const resume = session.sealBody({ body: { case: "resume", value: { offset: 0n } } });
        down.push(
          create(TransferDownSchema, {
            msg: {
              case: "record",
              value: marshalRecord({
                record: { case: "ready", value: { nonce: readyNonce, resume } },
              }),
            },
          }),
        );
        break;
      }
      void (async () => {
        for (;;) {
          const next = await iterator.next();
          if (next.done) {
            return;
          }
          const frame = next.value;
          if (frame.msg.case !== "record") {
            continue;
          }
          const active = session;
          if (active === undefined) {
            return;
          }
          const record = unmarshalRecord(frame.msg.value);
          if (record.record.case !== "sealed") {
            continue;
          }
          const body = active.openSealed(record.record.value);
          if (body.body.case === "data") {
            sentBytes = Number(body.body.value.offset) + body.body.value.data.length;
          } else if (body.body.case === "end") {
            endSeen = true;
          }
        }
      })();
      try {
        for (;;) {
          const next = await down.next();
          if (next.done) {
            return;
          }
          yield next.value;
        }
      } finally {
        void iterator.return?.(undefined);
      }
    }

    const policy = testPolicy({ resumeWindowMs });
    const local = {
      getFilePolicy: async () => policy,
      send: async (request: { file?: FileMessage }) => {
        const file = request.file;
        if (file?.kind.case === "offer") {
          offerId = file.offerId;
          secret = agreeSecret(receiverKey.privateKey, file.kind.value.key);
        }
        return {};
      },
      transfer: (requests: AsyncIterable<TransferUp>) => serve(requests),
    } as unknown as LocalClient;

    const events: RecordedEvent[] = [];
    const engine = new Engine(
      {
        local: () => local,
        agentId: () => "agent-a",
        logger: silent,
        workDir: work,
        signal: new AbortController().signal,
        fileEvent: (kind, transfer, notice) => events.push({ kind, transfer, notice }),
        securityEvent: () => Promise.resolve(),
      },
      { now: () => Date.now() },
    );
    try {
      await engine.sendFile(UNIQUE_B, path);
      await flushUntil(() => secret !== undefined && offerId !== "", "the offer");
      const totalStart = Date.now();
      await engine.deliverFile(
        {
          deliveryId: 1n,
          messageId: "00000000-0000-4000-8000-000000000001",
          sender: "",
          text: "",
          timeLimitMs: 30_000,
          file: create(FileMessageSchema, {
            offerId,
            kind: {
              case: "accept",
              value: create(FileAcceptSchema, { token, key: receiverKey.publicKey }),
            },
          }),
          senderUniqueAddress: UNIQUE_B,
          senderAllowed: true,
        },
        new AbortController().signal,
      );

      await flushUntil(() => endSeen, "the sender's End");
      expect(sentBytes).toBe(size);

      // Progress every 5 s keeps the 6 s resume window alive; the Ack cap allows
      // exactly these three.
      await vi.advanceTimersByTimeAsync(5000);
      acknowledge(1);
      await settle();

      await vi.advanceTimersByTimeAsync(5000);
      acknowledge(2);
      await settle();

      await vi.advanceTimersByTimeAsync(5000);
      acknowledge(3);
      await settle();

      await vi.advanceTimersByTimeAsync(1999);
      expect(events.some((event) => event.kind === "failed")).toBe(false);

      await vi.advanceTimersByTimeAsync(1);
      const failed = events.find((event) => event.kind === "failed");
      expect(failed?.transfer.reason).toBe("connection_lost");
      expect(failed?.transfer.ended?.getTime()).toBe(totalStart + expectedTotalMs);
    } finally {
      down.close();
      vi.useRealTimers();
      await engine.close().catch(() => undefined);
    }
  });
});

describe("the engine's close during a channel finish", () => {
  it("sends one completed result and emits no event after close begins", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-finish-close-"));
    cleanups.push(() => rm(work, { recursive: true, force: true }));
    const senderKey = ephemeralKeyPair();
    const senderNonce = randomBytes(16);
    const offerId = "b0000000-0000-4000-8000-000000000003";
    const size = 750_001;
    const sent: FileMessage[] = [];
    const events: RecordedEvent[] = [];
    let closing: Promise<void> | undefined;
    let eventsAtClose = -1;
    let finishCalled = false;
    const engineRef: { current?: Engine } = {};
    const fakePart = {
      verified: 0,
      writeAt(offset: number, data: Uint8Array): void {
        fakePart.verified = offset + data.length;
      },
      finish(): string {
        finishCalled = true;
        eventsAtClose = events.length;
        closing = engineRef.current!.close();
        return join(work, "received.bin");
      },
      abort(): void {},
    };
    const local = {
      getFilePolicy: async () => testPolicy(),
      send: async (request: { file?: FileMessage }) => {
        if (request.file !== undefined) {
          sent.push(request.file);
        }
        return {};
      },
      transfer: (requests: AsyncIterable<TransferUp>, options?: { signal?: AbortSignal }) => {
        async function* serve(): AsyncGenerator<TransferDown> {
          const iterator = requests[Symbol.asyncIterator]();
          const open = await iterator.next();
          if (open.done) {
            return;
          }
          yield create(TransferDownSchema, {
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          });
          const accept = sent.find((file) => file.kind.case === "accept");
          if (accept?.kind.case !== "accept") {
            throw new Error("the receiver sent no accept");
          }
          yield create(TransferDownSchema, {
            msg: {
              case: "record",
              value: marshalRecord({
                record: {
                  case: "start",
                  value: { offerId, token: accept.kind.value.token, nonce: senderNonce },
                },
              }),
            },
          });
          let readyNonce: Uint8Array | undefined;
          let readyResume: Uint8Array | undefined;
          for (;;) {
            const step = await iterator.next();
            if (step.done) {
              return;
            }
            if (step.value.msg.case !== "record") {
              continue;
            }
            const parsed = unmarshalRecord(step.value.msg.value);
            if (parsed.record.case === "ready") {
              readyNonce = parsed.record.value.nonce;
              readyResume = parsed.record.value.resume;
              break;
            }
          }
          if (readyNonce === undefined || readyResume === undefined) {
            return;
          }
          const secret = agreeSecret(senderKey.privateKey, accept.kind.value.key);
          const session = new SealSession(secret, offerId, senderNonce, readyNonce, true);
          session.openSealed(readyResume);
          for (let offset = 0; offset < size; offset += BLOCK_SIZE) {
            const count = Math.min(BLOCK_SIZE, size - offset);
            const sealed = session.sealBody({
              body: {
                case: "data",
                value: { offset: BigInt(offset), data: new Uint8Array(count).fill(4) },
              },
            });
            yield create(TransferDownSchema, {
              msg: {
                case: "record",
                value: marshalRecord({ record: { case: "sealed", value: sealed } }),
              },
            });
          }
          yield create(TransferDownSchema, {
            msg: {
              case: "record",
              value: marshalRecord({
                record: {
                  case: "sealed",
                  value: session.sealBody({ body: { case: "end", value: {} } }),
                },
              }),
            },
          });
          await new Promise<void>((resolve) => {
            const signal = options?.signal;
            if (signal?.aborted === true) {
              resolve();
              return;
            }
            signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        }
        return serve();
      },
    } as unknown as LocalClient;
    const engine = new Engine(
      {
        local: () => local,
        agentId: () => "agent-b",
        logger: silent,
        workDir: work,
        signal: new AbortController().signal,
        fileEvent: (kind, transfer, notice) => events.push({ kind, transfer, notice }),
        securityEvent: () => Promise.resolve(),
      },
      { hasFileHandler: true, createPart: () => fakePart as unknown as Part },
    );
    engineRef.current = engine;
    cleanups.push(() => engine.close().catch(() => undefined));
    const offer = offerMessage({ offerId, delivery: "channel", size });
    if (offer.kind.case === "offer") {
      offer.kind.value.key = senderKey.publicKey;
    }
    await engine.deliverFile(
      {
        deliveryId: 1n,
        messageId: "00000000-0000-4000-8000-000000000001",
        sender: "",
        text: "",
        timeLimitMs: 30_000,
        file: offer,
        senderUniqueAddress: UNIQUE_A,
        senderAllowed: true,
      },
      new AbortController().signal,
    );
    await engine.acceptFile(offerId);
    await waitFor(() => finishCalled, "the receiver's finish");
    expect(closing).toBeDefined();
    await closing;
    await settle(20);
    const results = sent.filter(
      (file) => file.offerId === offerId && file.kind.case === "result",
    );
    expect(results).toHaveLength(1);
    const only = results[0]!;
    if (only.kind.case !== "result") {
      throw new Error("expected a result message");
    }
    expect(only.kind.value.outcome).toBe("completed");
    expect(eventsAtClose).toBeGreaterThanOrEqual(0);
    expect(events).toHaveLength(eventsAtClose);
    expect(events.some((event) => event.kind === "received")).toBe(false);
  });

  it("sends no extra cancelled result when a record fails while close waits", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-close-wait-fail-"));
    cleanups.push(() => rm(work, { recursive: true, force: true }));
    const sent: FileMessage[] = [];
    let releaseGate!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });
    let streamOpened = false;
    const local = {
      getFilePolicy: async () => testPolicy(),
      send: async (request: { file?: FileMessage }) => {
        if (request.file !== undefined) {
          sent.push(request.file);
        }
        return {};
      },
      transfer: (requests: AsyncIterable<TransferUp>) => {
        async function* serve(): AsyncGenerator<TransferDown> {
          const iterator = requests[Symbol.asyncIterator]();
          await iterator.next();
          yield create(TransferDownSchema, {
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          });
          streamOpened = true;
          await gate;
          yield create(TransferDownSchema, {
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          });
        }
        return serve();
      },
    } as unknown as LocalClient;
    const events: RecordedEvent[] = [];
    const engine = new Engine(
      {
        local: () => local,
        agentId: () => "agent-b",
        logger: silent,
        workDir: work,
        signal: new AbortController().signal,
        fileEvent: (kind, transfer, notice) => events.push({ kind, transfer, notice }),
        securityEvent: () => Promise.resolve(),
      },
      { hasFileHandler: true },
    );
    cleanups.push(() => engine.close().catch(() => undefined));
    const offerId = "b0000000-0000-4000-8000-000000000001";
    await engine.deliverFile(
      {
        deliveryId: 1n,
        messageId: "00000000-0000-4000-8000-000000000001",
        sender: "",
        text: "",
        timeLimitMs: 30_000,
        file: offerMessage({ offerId, delivery: "channel", size: 750_001 }),
        senderUniqueAddress: UNIQUE_A,
        senderAllowed: true,
      },
      new AbortController().signal,
    );
    await engine.acceptFile(offerId);
    await waitFor(() => streamOpened, "the channel open");
    await settle(5);
    const closing = engine.close();
    releaseGate();
    await closing;
    await settle(10);
    const results = sent.filter(
      (file) => file.offerId === offerId && file.kind.case === "result",
    );
    expect(results).toHaveLength(1);
    const only = results[0]!;
    if (only.kind.case !== "result") {
      throw new Error("expected a result message");
    }
    expect(only.kind.value.outcome).toBe("failed");
    expect(only.kind.value.reason).toBe("protocol_error");
  });
});

describe("a published channel file while the stream stays open", () => {
  it("ends completed past the resume window with no failed event", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    const work = await mkdtemp(join(tmpdir(), "peers-published-"));
    cleanups.push(() => rm(work, { recursive: true, force: true }));
    const senderKey = ephemeralKeyPair();
    const senderNonce = randomBytes(16);
    const offerId = "b0000000-0000-4000-8000-000000000004";
    const size = 750_001;
    const localPath = join(work, "published.bin");
    const sent: FileMessage[] = [];
    const events: RecordedEvent[] = [];
    let finishCalled = false;
    let releaseStream!: () => void;
    const streamDone = new Promise<void>((resolve) => {
      releaseStream = resolve;
    });
    const fakePart = {
      verified: 0,
      writeAt(offset: number, data: Uint8Array): void {
        fakePart.verified = offset + data.length;
      },
      finish(): string {
        finishCalled = true;
        return localPath;
      },
      abort(): void {},
    };
    const local = {
      getFilePolicy: async () => testPolicy({ resumeWindowMs: 60_000 }),
      send: async (request: { file?: FileMessage }) => {
        if (request.file !== undefined) {
          sent.push(request.file);
        }
        return {};
      },
      transfer: (requests: AsyncIterable<TransferUp>) => {
        async function* serve(): AsyncGenerator<TransferDown> {
          const iterator = requests[Symbol.asyncIterator]();
          const open = await iterator.next();
          if (open.done) {
            return;
          }
          yield create(TransferDownSchema, {
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          });
          const accept = sent.find((file) => file.kind.case === "accept");
          if (accept?.kind.case !== "accept") {
            throw new Error("the receiver sent no accept");
          }
          yield create(TransferDownSchema, {
            msg: {
              case: "record",
              value: marshalRecord({
                record: {
                  case: "start",
                  value: { offerId, token: accept.kind.value.token, nonce: senderNonce },
                },
              }),
            },
          });
          let readyNonce: Uint8Array | undefined;
          let readyResume: Uint8Array | undefined;
          for (;;) {
            const step = await iterator.next();
            if (step.done) {
              return;
            }
            if (step.value.msg.case !== "record") {
              continue;
            }
            const parsed = unmarshalRecord(step.value.msg.value);
            if (parsed.record.case === "ready") {
              readyNonce = parsed.record.value.nonce;
              readyResume = parsed.record.value.resume;
              break;
            }
          }
          if (readyNonce === undefined || readyResume === undefined) {
            return;
          }
          const secret = agreeSecret(senderKey.privateKey, accept.kind.value.key);
          const session = new SealSession(secret, offerId, senderNonce, readyNonce, true);
          session.openSealed(readyResume);
          for (let offset = 0; offset < size; offset += BLOCK_SIZE) {
            const count = Math.min(BLOCK_SIZE, size - offset);
            const sealed = session.sealBody({
              body: {
                case: "data",
                value: { offset: BigInt(offset), data: new Uint8Array(count).fill(5) },
              },
            });
            yield create(TransferDownSchema, {
              msg: {
                case: "record",
                value: marshalRecord({ record: { case: "sealed", value: sealed } }),
              },
            });
          }
          yield create(TransferDownSchema, {
            msg: {
              case: "record",
              value: marshalRecord({
                record: {
                  case: "sealed",
                  value: session.sealBody({ body: { case: "end", value: {} } }),
                },
              }),
            },
          });
          await streamDone;
        }
        return serve();
      },
    } as unknown as LocalClient;
    const engine = new Engine(
      {
        local: () => local,
        agentId: () => "agent-b",
        logger: silent,
        workDir: work,
        signal: new AbortController().signal,
        fileEvent: (kind, transfer, notice) => events.push({ kind, transfer, notice }),
        securityEvent: () => Promise.resolve(),
      },
      { hasFileHandler: true, createPart: () => fakePart as unknown as Part },
    );
    try {
      const offer = offerMessage({ offerId, delivery: "channel", size });
      if (offer.kind.case === "offer") {
        offer.kind.value.key = senderKey.publicKey;
      }
      await engine.deliverFile(
        {
          deliveryId: 1n,
          messageId: "00000000-0000-4000-8000-000000000004",
          sender: "",
          text: "",
          timeLimitMs: 30_000,
          file: offer,
          senderUniqueAddress: UNIQUE_A,
          senderAllowed: true,
        },
        new AbortController().signal,
      );
      await engine.acceptFile(offerId);
      await flushUntil(() => finishCalled, "the receiver's finish");
      await settle(20);
      const received = events.find((event) => event.kind === "received");
      expect(received?.transfer.state).toBe("completed");
      expect(received?.transfer.localPath).toBe(localPath);
      const record = (
        engine as unknown as {
          records: Map<
            string,
            { receiverKey?: unknown; resumeTimer?: unknown; totalTimer?: unknown }
          >;
        }
      ).records.get(offerId);
      expect(record).toBeDefined();
      expect(record?.receiverKey).toBeUndefined();
      expect(record?.resumeTimer).toBeUndefined();
      expect(record?.totalTimer).toBeUndefined();
      await vi.advanceTimersByTimeAsync(60_001);
      await settle(20);
      expect(events.filter((event) => event.kind === "failed")).toHaveLength(0);
      expect(
        engine.transfers().incoming.find((transfer) => transfer.offerId === offerId)?.state,
      ).toBe("completed");
    } finally {
      releaseStream();
      vi.useRealTimers();
      await engine.close().catch(() => undefined);
    }
  });
});

describe("the engine's long channel timer", () => {
  it("steps an engine lifetime timer above the setTimeout bound and fires at thirty days", async () => {
    const day = 24 * 60 * 60 * 1000;
    const thirtyDays = 30 * day;
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    const timeoutSpy = vi.spyOn(globalThis, "setTimeout");
    const work = await mkdtemp(join(tmpdir(), "peers-schedule-long-"));
    cleanups.push(() => rm(work, { recursive: true, force: true }));
    let engine: Engine | undefined;
    try {
      const policy = testPolicy({ resumeWindowMs: thirtyDays });
      policy.stallTimeout = durationOf(60 * day);
      const local = {
        getFilePolicy: async () => policy,
        send: async () => ({}),
        transfer: (requests: AsyncIterable<TransferUp>, options?: { signal?: AbortSignal }) => {
          async function* serve(): AsyncGenerator<TransferDown> {
            const iterator = requests[Symbol.asyncIterator]();
            await iterator.next();
            yield create(TransferDownSchema, {
              msg: { case: "opened", value: { path: TransferPath.LOCAL } },
            });
            await new Promise<void>((resolve) => {
              const signal = options?.signal;
              if (signal?.aborted === true) {
                resolve();
                return;
              }
              signal?.addEventListener("abort", () => resolve(), { once: true });
            });
          }
          return serve();
        },
      } as unknown as LocalClient;
      const events: RecordedEvent[] = [];
      engine = new Engine(
        {
          local: () => local,
          agentId: () => "agent-b",
          logger: silent,
          workDir: work,
          signal: new AbortController().signal,
          fileEvent: (kind, transfer, notice) => events.push({ kind, transfer, notice }),
          securityEvent: () => Promise.resolve(),
        },
        { hasFileHandler: true, now: () => Date.now() },
      );
      const offerId = "b0000000-0000-4000-8000-000000000002";
      await engine.deliverFile(
        {
          deliveryId: 1n,
          messageId: "00000000-0000-4000-8000-000000000002",
          sender: "",
          text: "",
          timeLimitMs: 30_000,
          file: offerMessage({ offerId, delivery: "channel", size: 750_001 }),
          senderUniqueAddress: UNIQUE_A,
          senderAllowed: true,
        },
        new AbortController().signal,
      );
      await engine.acceptFile(offerId);
      await settle(20);
      const terminal = (): RecordedEvent[] =>
        events.filter(
          (event) =>
            event.kind === "expired" ||
            event.kind === "failed" ||
            event.kind === "cancelled" ||
            event.kind === "received" ||
            event.kind === "completed",
        );
      expect(terminal()).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(thirtyDays - 1);
      await settle(10);
      expect(terminal()).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(1);
      await settle(20);
      expect(events.filter((event) => event.kind === "expired")).toHaveLength(1);
      expect(terminal()).toHaveLength(1);
      expect(engine.transfers().incoming.find((t) => t.offerId === offerId)?.state).toBe("expired");
      const delays = timeoutSpy.mock.calls.map((call) => Number(call[1] ?? 0));
      expect(delays).toContain(MAX_TIMEOUT_MS);
      expect(Math.max(...delays)).toBeLessThanOrEqual(MAX_TIMEOUT_MS);
    } finally {
      timeoutSpy.mockRestore();
      vi.useRealTimers();
      await engine?.close().catch(() => undefined);
    }
  });
});

describe("the engine's channel outcome mapping", () => {
  async function channelScene(
    fileName: string,
    serve: (requests: AsyncIterable<TransferUp>) => AsyncIterable<TransferDown>,
  ) {
    const work = await mkdtemp(join(tmpdir(), `peers-channel-map-${fileName}-`));
    cleanups.push(() => rm(work, { recursive: true, force: true }));
    const sent: FileMessage[] = [];
    let attempts = 0;
    const local = {
      getFilePolicy: async () => testPolicy(),
      send: async (request: { file?: FileMessage }) => {
        if (request.file !== undefined) {
          sent.push(request.file);
        }
        return {};
      },
      transfer: (requests: AsyncIterable<TransferUp>) => {
        attempts += 1;
        return serve(requests);
      },
    } as unknown as LocalClient;
    const events: RecordedEvent[] = [];
    const engine = new Engine(
      {
        local: () => local,
        agentId: () => "agent-a",
        logger: silent,
        workDir: work,
        signal: new AbortController().signal,
        fileEvent: (kind, transfer, notice) => events.push({ kind, transfer, notice }),
        securityEvent: () => Promise.resolve(),
      },
      {},
    );
    cleanups.push(() => engine.close().catch(() => undefined));
    const path = join(work, fileName);
    await writeFile(path, "a".repeat(750_001));
    const offer = await engine.sendFile(UNIQUE_B, path);
    expect(offer.delivery).toBe("channel");
    await waitFor(() => events.some((event) => event.kind === "offer_sent"), "the offer");
    await engine.deliverFile(
      {
        deliveryId: 1n,
        messageId: "00000000-0000-4000-8000-000000000003",
        sender: "",
        text: "",
        timeLimitMs: 30_000,
        file: create(FileMessageSchema, {
          offerId: offer.offerId,
          kind: {
            case: "accept",
            value: create(FileAcceptSchema, {
              token: randomBytes(32),
              key: ephemeralKeyPair().publicKey,
            }),
          },
        }),
        senderUniqueAddress: UNIQUE_B,
        senderAllowed: true,
      },
      new AbortController().signal,
    );
    return { engine, events, sent, offer, attempts: () => attempts };
  }

  it("reports cancelled when the channel stream ends with Canceled", async () => {
    const { engine, events, offer, attempts } = await channelScene(
      "cancel.bin",
      (requests) => {
        async function* serve(): AsyncGenerator<TransferDown> {
          const iterator = requests[Symbol.asyncIterator]();
          const open = await iterator.next();
          if (open.done) {
            return;
          }
          yield create(TransferDownSchema, {
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          });
          const start = await iterator.next();
          if (start.done) {
            return;
          }
          throw new ConnectError("cancelled", ConnectCode.Canceled);
        }
        return serve();
      },
    );
    await waitFor(() => events.some((event) => event.kind === "cancelled"), "the cancelled event");
    const cancelled = events.find((event) => event.kind === "cancelled");
    expect(cancelled?.transfer.state).toBe("cancelled");
    expect(cancelled?.transfer.reason).toBe("cancelled");
    expect(events.some((event) => event.kind === "failed")).toBe(false);
    expect(attempts()).toBe(1);
    expect(engine.transfers().outgoing.find((t) => t.offerId === offer.offerId)?.state).toBe(
      "cancelled",
    );
  });

  it("reports failed when the channel outcome is failed", async () => {
    const { engine, events, offer, attempts } = await channelScene(
      "fail.bin",
      (requests) => {
        async function* serve(): AsyncGenerator<TransferDown> {
          const iterator = requests[Symbol.asyncIterator]();
          const open = await iterator.next();
          if (open.done) {
            return;
          }
          yield create(TransferDownSchema, {
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          });
          const start = await iterator.next();
          if (start.done) {
            return;
          }
          yield create(TransferDownSchema, {
            msg: {
              case: "record",
              value: marshalRecord({
                record: { case: "sealed", value: new Uint8Array(40).fill(9) },
              }),
            },
          });
        }
        return serve();
      },
    );
    await waitFor(() => events.some((event) => event.kind === "failed"), "the failed event");
    const failed = events.find((event) => event.kind === "failed");
    expect(failed?.transfer.state).toBe("failed");
    expect(failed?.transfer.reason).toBe("protocol_error");
    expect(events.some((event) => event.kind === "cancelled")).toBe(false);
    expect(attempts()).toBe(1);
    expect(engine.transfers().outgoing.find((t) => t.offerId === offer.offerId)?.state).toBe(
      "failed",
    );
  });
});

describe("the engine's direct transport", () => {
  it(
    "copies a channel file over the direct socketpair and reports verified progress",
    { timeout: 20_000 },
    async () => {
      const { broker, work, a, b } = await setup();
      const handoff = await DirectHandoffBroker.start({
        roleOf: (open) => (open.agentId === "agent-a" ? "sender" : "receiver"),
      });
      cleanups.push(() => handoff.close());
      broker.fake.handlers.transfer = handoff.handler;
      const progress: { agentId: string; offerId: string; verifiedOffset: bigint }[] = [];
      broker.fake.handlers.reportFileProgress = (request) => {
        progress.push({
          agentId: request.agentId,
          offerId: request.offerId,
          verifiedOffset: request.verifiedOffset,
        });
        return {};
      };
      const originalSend = broker.fake.handlers.send!;
      broker.fake.handlers.send = async (request) => {
        if (
          request.file?.kind.case === "accept" &&
          request.file.kind.value.localDirectCopy !== undefined
        ) {
          const accept = request.file.kind.value;
          request.file = create(FileMessageSchema, {
            offerId: request.file.offerId,
            kind: {
              case: "accept",
              value: { token: accept.token, key: accept.key },
            },
          });
        }
        return originalSend(request);
      };

      const size = 1_100_000;
      const content = Buffer.alloc(size, 7);
      const path = join(work, "direct-channel.bin");
      await writeFile(path, content);
      const offer = await a.engine.sendFile(UNIQUE_B, path);
      expect(offer.delivery).toBe("channel");
      expect(offer.size).toBe(size);
      await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
      await b.engine.acceptFile(offer.offerId);
      await waitFor(() => b.events.some((event) => event.kind === "received"), "the received file");
      await waitFor(() => a.events.some((event) => event.kind === "completed"), "the completed event");
      const received = b.events.find((event) => event.kind === "received");
      expect(received?.transfer.state).toBe("completed");
      expect((await readFile(received!.transfer.localPath)).equals(content)).toBe(true);

      expect(handoff.attempts).toHaveLength(1);
      const attempt = handoff.attempts[0]!;
      expect(attempt.sender?.records).toEqual([]);
      expect(attempt.receiver?.records).toEqual([]);
      expect(handoff.opens.every((open) => open.directTransport)).toBe(true);
      expect(attempt.sender?.session.hello?.agentId).toBe("agent-a");
      expect(attempt.sender?.session.hello?.role).toBe("sender");
      expect(attempt.receiver?.session.hello?.agentId).toBe("agent-b");
      expect(attempt.receiver?.session.hello?.role).toBe("receiver");

      expect(progress.length).toBeGreaterThanOrEqual(2);
      expect(progress[0]).toEqual({
        agentId: "agent-b",
        offerId: offer.offerId,
        verifiedOffset: 0n,
      });
      expect(progress[progress.length - 1]).toEqual({
        agentId: "agent-b",
        offerId: offer.offerId,
        verifiedOffset: BigInt(size),
      });
      for (const report of progress) {
        expect(report.agentId).toBe("agent-b");
        expect(report.offerId).toBe(offer.offerId);
      }
    },
  );
});
