import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import {
  closeSync,
  existsSync,
  openSync,
  readFileSync,
  readdirSync,
  rmdirSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { Code as ConnectCode, ConnectError, createClient, type Client } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { afterEach, describe, expect, it } from "vitest";

import type { FileEventKind, Transfer } from "../../src/agent.js";
import {
  AuditEventKind,
  DirectCopyMessageSchema,
  DirectCopySourceSchema,
  ErrorCode,
  FileMessageSchema,
  FileOfferSchema,
  FilePolicySchema,
  LocalDirectCopySchema,
  Local,
  type FileMessage,
  type FileOffer,
  type FilePolicy,
  type ReportFileProgressRequest,
  type TransferUp,
} from "../../src/gen/pkg/peers/localpb/local_pb.js";
import {
  nativeDirectFunctions,
  type DirectConnection,
  type DirectFrame,
  type DirectFunctions,
} from "../../src/native.js";
import {
  DIRECT_MAX_FRAME_BYTES,
  runDirectReceiver,
  runDirectSender,
  type DirectRecvOptions,
  type DirectSendOptions,
  type DirectState,
} from "../../src/transfer/direct.js";
import { Engine, type EngineOptions } from "../../src/transfer/engine.js";
import { BLOCK_SIZE, MAX_DATA_RECORD } from "../../src/transfer/records.js";
import type { Source } from "../../src/transfer/source.js";
import {
  ErrorStatus,
  FakeBroker,
  socketDir,
  transferSplice,
  type TransferHandler,
} from "../../src/testing.js";
import type { Logger } from "../../src/topics.js";

const UNIQUE_A = `alice [3f2a1c]@${"a".repeat(64)}`;
const UNIQUE_B = `bob [4e5d6c]@${"b".repeat(64)}`;
const silent: Logger = { debug() {}, warn() {}, error() {} };

function durationOf(ms: number) {
  const nanos = BigInt(Math.round(ms)) * 1_000_000n;
  return { seconds: nanos / 1_000_000_000n, nanos: Number(nanos % 1_000_000_000n) };
}

function testPolicy(resumeWindowMs = 300_000): FilePolicy {
  return create(FilePolicySchema, {
    receiveDir: "",
    receiveQuotaMib: 10240n,
    minFreeMib: 0n,
    noWriteDirs: [],
    neverSend: [],
    offerLifetime: durationOf(1_800_000),
    resumeWindow: durationOf(resumeWindowMs),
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

function clientFor(socketPath: string): Client<typeof Local> {
  const transport = createGrpcTransport({
    baseUrl: "http://localhost",
    nodeOptions: { createConnection: () => net.connect(socketPath) },
  });
  return createClient(Local, transport);
}

function frameOf(message: unknown): Buffer {
  const body = toBinary(DirectCopyMessageSchema, message as never);
  const frame = Buffer.alloc(4 + body.length);
  frame.writeUInt32BE(body.length, 0);
  frame.set(body, 4);
  return frame;
}

function recordingSplice(records: Uint8Array[]): TransferHandler {
  const base = transferSplice();
  return (requests, context) => {
    const tapped: AsyncIterable<TransferUp> = {
      [Symbol.asyncIterator]() {
        const iterator = requests[Symbol.asyncIterator]();
        return {
          async next() {
            const step = await iterator.next();
            if (!step.done && step.value.msg.case === "record") {
              records.push(step.value.msg.value);
            }
            return step;
          },
          ...(iterator.return === undefined ? {} : { return: iterator.return.bind(iterator) }),
        };
      },
    };
    return base(tapped, context);
  };
}

type ProgressBehavior = (
  request: ReportFileProgressRequest,
  index: number,
) => void | Promise<void>;

interface BrokerOptions {
  keepDirectCopy?: boolean;
  send?: "route" | "record";
  transfer?: TransferHandler;
  mutateAccept?: (accept: { localDirectCopy?: { socketPath: string; token: Uint8Array } }) => void;
  onProgress?: ProgressBehavior;
  holdResultDelivery?: Promise<void>;
}

class DirectBroker {
  readonly fake: FakeBroker;
  readonly policy: FilePolicy;
  readonly options: BrokerOptions;
  readonly byAddress = new Map<string, Harness>();
  readonly byAgentId = new Map<string, Harness>();
  readonly securityEvents: { kind: AuditEventKind; detail: string; offerId: string }[] = [];
  readonly endedResults = new Map<string, { outcome: string; reason: string }>();
  progress: ReportFileProgressRequest[] = [];

  private constructor(fake: FakeBroker, policy: FilePolicy, options: BrokerOptions) {
    this.fake = fake;
    this.policy = policy;
    this.options = options;
  }

  static async start(policy = testPolicy(), options: BrokerOptions = {}): Promise<DirectBroker> {
    const effective = { keepDirectCopy: true, ...options };
    const holder: { current?: DirectBroker } = {};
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
      reportFileProgress: async (request) => {
        const broker = holder.current!;
        const ended = broker.endedResults.get(request.offerId);
        if (ended !== undefined) {
          if (ended.outcome === "cancelled") {
            throw new ConnectError("ended", ConnectCode.Canceled);
          }
          if (ended.outcome === "expired") {
            throw new ConnectError("ended", ConnectCode.DeadlineExceeded);
          }
          throw ErrorStatus(ErrorCode.CONNECTION_LOST, "ended");
        }
        broker.progress.push(request);
        await broker.options.onProgress?.(request, broker.progress.length);
        return {};
      },
      ...(effective.transfer === undefined ? {} : { transfer: effective.transfer }),
      send: async (request) => {
        const broker = holder.current!;
        if (request.file === undefined) {
          return {};
        }
        if (broker.options.send === "record") {
          return {};
        }
        if (
          request.file.kind.case === "accept" &&
          request.file.kind.value.localDirectCopy !== undefined &&
          broker.options.mutateAccept !== undefined
        ) {
          broker.options.mutateAccept(request.file.kind.value);
        }
        if (
          broker.options.keepDirectCopy !== true &&
          request.file.kind.case === "accept" &&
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
        const target = broker.byAddress.get(request.toAddress);
        if (target === undefined) {
          throw ErrorStatus(ErrorCode.NOT_FOUND, `no such agent ${request.toAddress}`);
        }
        const sender = broker.byAgentId.get(request.agentId);
        const deliver = async (): Promise<void> => {
          await target.engine.deliverFile(
            {
              deliveryId: 1n,
              messageId: "00000000-0000-4000-8000-000000000001",
              sender: "",
              text: "",
              timeLimitMs: 30_000,
              file: request.file,
              senderUniqueAddress: sender?.uniqueAddressOf() ?? "",
              senderAllowed: true,
            },
            new AbortController().signal,
          );
        };
        if (request.file.kind.case === "result") {
          broker.endedResults.set(request.file.offerId, {
            outcome: request.file.kind.value.outcome,
            reason: request.file.kind.value.reason,
          });
          if (broker.options.holdResultDelivery !== undefined) {
            void broker.options.holdResultDelivery.then(deliver).catch(() => undefined);
            return {};
          }
        }
        await deliver();
        return {};
      },
    });
    holder.current = new DirectBroker(fake, policy, effective);
    return holder.current;
  }

  register(spec: {
    agentId: string;
    uniqueAddress: string;
    workDir: string;
    engineOptions?: EngineOptions;
  }): Harness {
    const events: RecordedEvent[] = [];
    const security: Harness["security"] = [];
    const aborter = new AbortController();
    const client = clientFor(this.fake.socketPath);
    const engine = new Engine(
      {
        local: () => client,
        agentId: () => spec.agentId,
        logger: silent,
        workDir: spec.workDir,
        signal: aborter.signal,
        fileEvent: (kind, transfer, notice) => events.push({ kind, transfer, notice }),
        securityEvent: (kind, detail, offerId) => {
          security.push({ kind, detail, offerId });
          this.securityEvents.push({ kind, detail, offerId });
          return Promise.resolve();
        },
      },
      { hasFileHandler: true, ...spec.engineOptions },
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

  sends(from: Harness): { file?: FileMessage; toAddress?: string }[] {
    return this.fake.calls
      .filter(
        (call) =>
          call.method === "Send" &&
          this.byAgentId.get((call.request as { agentId?: string }).agentId ?? "") === from,
      )
      .map((call) => call.request as { file?: FileMessage; toAddress?: string });
  }

  async stop(): Promise<void> {
    for (const harness of [...this.byAddress.values()]) {
      await harness.engine.close().catch(() => undefined);
    }
    await this.fake.close();
  }
}

const cleanups: (() => Promise<void> | void)[] = [];
afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

async function setup(
  policy = testPolicy(),
  options: BrokerOptions = {},
): Promise<{ broker: DirectBroker; work: string; a: Harness; b: Harness }> {
  const work = await mkdtemp(join(tmpdir(), "peers-direct-"));
  const broker = await DirectBroker.start(policy, options);
  cleanups.push(async () => {
    await broker.stop();
    await rm(work, { recursive: true, force: true });
  });
  const a = broker.register({ agentId: "agent-a", uniqueAddress: UNIQUE_A, workDir: work });
  const b = broker.register({ agentId: "agent-b", uniqueAddress: UNIQUE_B, workDir: work });
  return { broker, work, a, b };
}

function patternBytes(size: number): Buffer {
  const content = Buffer.alloc(size);
  const pattern = Buffer.from("PEERS-DIRECT-COPY-PATTERN-0123456789-abcdefghijklmnopqrstuvwxyz");
  for (let i = 0; i < content.length; i += 1) {
    content[i] = pattern[i % pattern.length]!;
  }
  return content;
}

function waitFor(condition: () => boolean, what: string, timeoutMs = 8_000): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = Date.now() + timeoutMs;
    const step = (): void => {
      if (condition()) {
        resolve();
        return;
      }
      if (Date.now() > deadline) {
        reject(new Error(`${what} did not become true`));
        return;
      }
      setTimeout(step, 2);
    };
    step();
  });
}

describe("direct copy between same-uid agents", () => {
  it("copies a channel file directly with progress and no sealed records", { timeout: 20_000 }, async () => {
    const records: Uint8Array[] = [];
    const { broker, work, a, b } = await setup(testPolicy(), {
      transfer: recordingSplice(records),
    });
    const content = patternBytes(800_123);
    const path = join(work, "direct.bin");
    await writeFile(path, content);
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    expect(offer.delivery).toBe("channel");
    await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
    const directory = await b.engine.acceptFile(offer.offerId);
    const acceptSend = broker
      .sends(b)
      .find((send) => send.file?.kind.case === "accept");
    const localDirectCopy = acceptSend?.file?.kind.case === "accept"
      ? acceptSend.file.kind.value.localDirectCopy
      : undefined;
    expect(localDirectCopy).toBeDefined();
    expect(Buffer.byteLength(localDirectCopy!.socketPath)).toBeLessThanOrEqual(103);
    expect(localDirectCopy!.token).toHaveLength(32);

    await waitFor(() => b.events.some((event) => event.kind === "received"), "the received event");
    await waitFor(() => a.events.some((event) => event.kind === "completed"), "the completed event");
    const received = b.events.find((event) => event.kind === "received")!;
    expect(readFileSync(received.transfer.localPath).equals(content)).toBe(true);
    expect(received.transfer.bytes).toBe(content.length);
    expect(a.engine.transfers().outgoing[0]?.state).toBe("completed");
    expect(a.engine.transfers().outgoing[0]?.bytes).toBe(content.length);
    expect(broker.securityEvents).toEqual([]);
    expect(records).toHaveLength(0);
    expect(existsSync(localDirectCopy!.socketPath)).toBe(false);
    expect(existsSync(join(localDirectCopy!.socketPath, ".."))).toBe(false);

    const progress = broker.progress.map((request) => Number(request.verifiedOffset));
    expect(progress.length).toBeGreaterThan(0);
    for (let i = 1; i < progress.length; i += 1) {
      expect(progress[i]!).toBeGreaterThan(progress[i - 1]!);
    }
    expect(progress[progress.length - 1]).toBe(content.length);
    expect(broker.progress.every((request) => request.agentId === "agent-b")).toBe(true);
    expect(readdirSync(directory).length).toBe(1);
  });

  it("falls back to the sealed path when the direct socket is missing", { timeout: 20_000 }, async () => {
    const records: Uint8Array[] = [];
    const missing = join(tmpdir(), `missing-${randomUUID()}.sock`);
    const { broker, work, a, b } = await setup(testPolicy(), {
      transfer: recordingSplice(records),
      mutateAccept: (accept) => {
        accept.localDirectCopy = create(LocalDirectCopySchema, {
          socketPath: missing,
          token: new Uint8Array(accept.localDirectCopy!.token),
        });
      },
    });
    const content = patternBytes(800_000);
    const path = join(work, "missing.bin");
    await writeFile(path, content);
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => b.events.some((event) => event.kind === "received"), "the received event");
    await waitFor(() => a.events.some((event) => event.kind === "completed"), "the completed event");
    const received = b.events.find((event) => event.kind === "received")!;
    expect(readFileSync(received.transfer.localPath).equals(content)).toBe(true);
    expect(records.length).toBeGreaterThan(0);
    expect(broker.progress).toHaveLength(0);
  });

  it("falls back to the sealed path when the receiver refuses the token", { timeout: 20_000 }, async () => {
    const records: Uint8Array[] = [];
    const { broker, work, a, b } = await setup(testPolicy(), {
      transfer: recordingSplice(records),
      mutateAccept: (accept) => {
        accept.localDirectCopy!.token[0]! ^= 0xff;
      },
    });
    const content = patternBytes(800_000);
    const path = join(work, "token.bin");
    await writeFile(path, content);
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => b.events.some((event) => event.kind === "received"), "the received event");
    await waitFor(() => a.events.some((event) => event.kind === "completed"), "the completed event");
    const received = b.events.find((event) => event.kind === "received")!;
    expect(readFileSync(received.transfer.localPath).equals(content)).toBe(true);
    expect(records.length).toBeGreaterThan(0);
    expect(broker.progress).toHaveLength(0);
  });
});

function channelOfferForFile(offerId: string, path: string): FileMessage {
  const content = readFileSync(path);
  const st = statSync(path, { bigint: true });
  const name = "direct.bin";
  return create(FileMessageSchema, {
    offerId,
    kind: {
      case: "offer",
      value: {
        path: `/home/alice/${name}`,
        realPath: `/home/alice/${name}`,
        name,
        pathType: "file",
        size: BigInt(content.length),
        sha256: createHash("sha256").update(content).digest("hex"),
        mode: Number(st.mode & 0o7777n),
        owner: { uid: Number(st.uid), name: "" },
        modified: "2026-12-14T01:02:03Z",
        delivery: "channel",
        key: randomBytes(32),
        note: "",
        mediaType: "application/octet-stream",
        expiresInMs: 1_800_000n,
      },
    },
  });
}

function rawSourceFor(
  offerId: string,
  offer: FileMessage,
  token: Uint8Array,
  path: string,
  mutate?: (source: { token: Uint8Array; blockSha256: Uint8Array[] }) => void,
): { messageBytes: Buffer; fd: number } {
  const content = readFileSync(path);
  const st = statSync(path, { bigint: true });
  const blocks: Buffer[] = [];
  for (let offset = 0; offset < content.length; offset += BLOCK_SIZE) {
    blocks.push(createHash("sha256").update(content.subarray(offset, offset + BLOCK_SIZE)).digest());
  }
  const second = 1_000_000_000n;
  const offerValue = offer.kind.case === "offer" ? offer.kind.value : undefined;
  const source = create(DirectCopySourceSchema, {
    offerId,
    token: new Uint8Array(token),
    size: BigInt(content.length),
    sha256: offerValue?.sha256 ?? "",
    blockSha256: blocks,
    stat: {
      dev: st.dev,
      ino: st.ino,
      size: st.size,
      mode: Number(st.mode & 0o7777n),
      uid: Number(st.uid),
      gid: Number(st.gid),
      mtimeSec: st.mtimeNs / second,
      mtimeNsec: Number(st.mtimeNs % second),
      ctimeSec: st.ctimeNs / second,
      ctimeNsec: Number(st.ctimeNs % second),
    },
  });
  mutate?.(source as unknown as { token: Uint8Array; blockSha256: Uint8Array[] });
  const message = create(DirectCopyMessageSchema, {
    msg: { case: "source", value: source },
  });
  const fd = openSync(path, "r");
  return { messageBytes: frameOf(message), fd };
}

async function rawConnect(path: string): Promise<number> {
  const io = nativeDirectFunctions;
  if (io === undefined) {
    throw new Error("the native addon lacks direct-copy functions");
  }
  const connection = await io.connect(path, 5_000);
  return connection.fd;
}

async function expectClosed(fd: number): Promise<void> {
  const io = nativeDirectFunctions!;
  let failed = false;
  try {
    const frame = await io.recvFrame(fd, 3_000, DIRECT_MAX_FRAME_BYTES);
    if (frame === null) {
      throw new Error("recvFrame timed out");
    }
  } catch (error) {
    failed = !(error instanceof Error && error.message === "recvFrame timed out");
  }
  expect(failed).toBe(true);
  io.close(fd);
}

async function readOutcome(fd: number): Promise<{ outcome: string; reason: string; bytes: number }> {
  const io = nativeDirectFunctions!;
  const progress: number[] = [];
  for (;;) {
    const frame = await io.recvFrame(fd, 5_000, DIRECT_MAX_FRAME_BYTES);
    if (frame === null) {
      throw new Error("no direct frame arrived");
    }
    if (frame.fd >= 0) {
      closeSync(frame.fd);
    }
    const message = fromBinary(DirectCopyMessageSchema, frame.data);
    if (message.msg.case === "progress") {
      progress.push(Number(message.msg.value.verifiedOffset));
      continue;
    }
    if (message.msg.case === "outcome") {
      return {
        outcome: message.msg.value.outcome,
        reason: message.msg.value.reason,
        bytes: Number(message.msg.value.bytes),
      };
    }
  }
}

async function receiverFixture(
  path: string,
  options: BrokerOptions = {},
): Promise<{
  broker: DirectBroker;
  b: Harness;
  offerId: string;
  offer: FileMessage;
  directCopy: { socketPath: string; token: Uint8Array };
  directory: string;
}> {
  const work = await mkdtemp(join(tmpdir(), "peers-direct-recv-"));
  const broker = await DirectBroker.start(testPolicy(), {
    send: "record",
    transfer: transferSplice(),
    ...options,
  });
  cleanups.push(async () => {
    await broker.stop();
    await rm(work, { recursive: true, force: true });
  });
  const b = broker.register({ agentId: "agent-b", uniqueAddress: UNIQUE_B, workDir: work });
  const offerId = randomUUID();
  const offer = channelOfferForFile(offerId, path);
  await b.engine.deliverFile(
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
  await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
  const directory = await b.engine.acceptFile(offerId);
  const acceptSend = broker.sends(b).find((send) => send.file?.kind.case === "accept");
  const directCopy = acceptSend?.file?.kind.case === "accept"
    ? acceptSend.file.kind.value.localDirectCopy
    : undefined;
  if (directCopy === undefined) {
    throw new Error("the accept carried no direct-copy block");
  }
  return { broker, b, offerId, offer, directCopy, directory };
}

async function sendRawSource(
  connFd: number,
  sourceBytes: Buffer,
  sourceFd: number,
): Promise<void> {
  await nativeDirectFunctions!.sendFrame(connFd, sourceBytes, sourceFd, 5_000);
}

async function waitResult(broker: DirectBroker, from: Harness): Promise<FileMessage | undefined> {
  await waitFor(
    () => broker.sends(from).some((send) => send.file?.kind.case === "result"),
    "the result",
  );
  return broker.sends(from).find((send) => send.file?.kind.case === "result")?.file;
}

describe("the direct-copy receiver", () => {
  it("refuses bad handshakes and descriptors, then copies a valid source", { timeout: 20_000 }, async () => {
    const path = join(await mkdtemp(join(tmpdir(), "peers-direct-src-")), "src.bin");
    const content = patternBytes(800_000);
    writeFileSync(path, content);
    const fixture = await receiverFixture(path);
    const valid = rawSourceFor(fixture.offerId, fixture.offer, fixture.directCopy.token, path);
    try {
      // Wrong token.
      {
        const bad = rawSourceFor(
          fixture.offerId,
          fixture.offer,
          fixture.directCopy.token,
          path,
          (source) => {
            source.token[0]! ^= 0xff;
          },
        );
        try {
          const conn = await rawConnect(fixture.directCopy.socketPath);
          await sendRawSource(conn, bad.messageBytes, bad.fd);
          await expectClosed(conn);
        } finally {
          closeSync(bad.fd);
        }
      }
      // No descriptor.
      {
        const conn = await rawConnect(fixture.directCopy.socketPath);
        await sendRawSource(conn, valid.messageBytes, -1);
        await expectClosed(conn);
      }
      // Directory descriptor.
      {
        const dirFd = openSync(join(path, ".."), "r");
        try {
          const conn = await rawConnect(fixture.directCopy.socketPath);
          await sendRawSource(conn, valid.messageBytes, dirFd);
          await expectClosed(conn);
        } finally {
          closeSync(dirFd);
        }
      }
      expect(fixture.b.engine.transfers().incoming[0]?.state).toBe("accepted");
      expect(fixture.broker.sends(fixture.b).some((send) => send.file?.kind.case === "result")).toBe(
        false,
      );

      // A valid handshake after the refused ones still copies.
      const conn = await rawConnect(fixture.directCopy.socketPath);
      await sendRawSource(conn, valid.messageBytes, valid.fd);
      const outcome = await readOutcome(conn);
      expect(outcome).toEqual({ outcome: "completed", reason: "", bytes: content.length });
      nativeDirectFunctions!.close(conn);
      const result = await waitResult(fixture.broker, fixture.b);
      expect(result?.kind.case === "result" && result.kind.value.outcome).toBe("completed");
      expect(fixture.b.events.some((event) => event.kind === "received")).toBe(true);
      const received = fixture.b.events.find((event) => event.kind === "received")!;
      expect(readFileSync(received.transfer.localPath).equals(content)).toBe(true);
      expect(fixture.broker.progress.map((request) => Number(request.verifiedOffset)).pop()).toBe(
        content.length,
      );
      expect(fixture.broker.securityEvents).toEqual([]);
    } finally {
      closeSync(valid.fd);
    }
  });

  it("ends a source_changed transfer on a block digest mismatch", { timeout: 20_000 }, async () => {
    const path = join(await mkdtemp(join(tmpdir(), "peers-direct-digest-")), "src.bin");
    const content = patternBytes(800_000);
    writeFileSync(path, content);
    const fixture = await receiverFixture(path);
    const corrupted = rawSourceFor(
      fixture.offerId,
      fixture.offer,
      fixture.directCopy.token,
      path,
      (source) => {
        source.blockSha256[0]![0]! ^= 0x01;
      },
    );
    try {
      const conn = await rawConnect(fixture.directCopy.socketPath);
      await sendRawSource(conn, corrupted.messageBytes, corrupted.fd);
      const outcome = await readOutcome(conn);
      expect(outcome.outcome).toBe("failed");
      expect(outcome.reason).toBe("source_changed");
      nativeDirectFunctions!.close(conn);
      const result = await waitResult(fixture.broker, fixture.b);
      expect(result?.kind.case === "result" && result.kind.value).toMatchObject({
        outcome: "failed",
        reason: "source_changed",
        securityWarning: false,
      });
      expect(fixture.b.engine.transfers().incoming[0]?.reason).toBe("source_changed");
      expect(fixture.broker.securityEvents).toEqual([]);
      expect(existsSync(fixture.directory) ? readdirSync(fixture.directory) : []).toEqual([]);
    } finally {
      closeSync(corrupted.fd);
    }
  });

  it("reports checksum_mismatch with the content-mismatch security event", { timeout: 20_000 }, async () => {
    const dir = await mkdtemp(join(tmpdir(), "peers-direct-checksum-"));
    const pathA = join(dir, "a.bin");
    const pathB = join(dir, "b.bin");
    writeFileSync(pathA, patternBytes(800_000));
    const other = Buffer.alloc(800_000, 0x5a);
    writeFileSync(pathB, other);
    const fixture = await receiverFixture(pathA);
    const source = rawSourceFor(fixture.offerId, fixture.offer, fixture.directCopy.token, pathB);
    try {
      const conn = await rawConnect(fixture.directCopy.socketPath);
      await sendRawSource(conn, source.messageBytes, source.fd);
      const outcome = await readOutcome(conn);
      expect(outcome.outcome).toBe("failed");
      expect(outcome.reason).toBe("checksum_mismatch");
      nativeDirectFunctions!.close(conn);
      const result = await waitResult(fixture.broker, fixture.b);
      expect(result?.kind.case === "result" && result.kind.value).toMatchObject({
        outcome: "failed",
        reason: "checksum_mismatch",
        securityWarning: true,
      });
      expect(fixture.b.engine.transfers().incoming[0]?.securityWarning).toBe(true);
      expect(
        fixture.broker.securityEvents.some(
          (event) =>
            event.kind === AuditEventKind.FILE_CONTENT_MISMATCH &&
            event.offerId === fixture.offerId,
        ),
      ).toBe(true);
      expect(existsSync(fixture.directory) ? readdirSync(fixture.directory) : []).toEqual([]);
    } finally {
      closeSync(source.fd);
    }
  });
});

describe("direct-copy outcomes and lifetimes", () => {
  it("ends both sides source_changed when the source changes during copy", { timeout: 20_000 }, async () => {
    const records: Uint8Array[] = [];
    const path = join(await mkdtemp(join(tmpdir(), "peers-direct-change-")), "src.bin");
    const content = patternBytes(800_000);
    writeFileSync(path, content);
    let changed = false;
    const { broker, a, b } = await setup(testPolicy(), {
      transfer: recordingSplice(records),
      onProgress: (request) => {
        if (!changed && Number(request.verifiedOffset) >= BLOCK_SIZE) {
          changed = true;
          writeFileSync(path, Buffer.alloc(content.length, 0x5a));
        }
      },
    });
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
    await b.engine.acceptFile(offer.offerId);
    await waitFor(() => a.events.some((event) => event.kind === "failed"), "the sender failure");
    await waitFor(() => b.events.some((event) => event.kind === "failed"), "the receiver failure");
    expect(a.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "source_changed",
    );
    expect(b.events.find((event) => event.kind === "failed")?.transfer.reason).toBe(
      "source_changed",
    );
    expect(records).toHaveLength(0);
    expect(broker.securityEvents).toEqual([]);
  });

  for (const testCase of [
    {
      name: "cancelled",
      error: (): Error => new ConnectError("ended", ConnectCode.Canceled),
      state: "cancelled",
      reason: "cancelled",
    },
    {
      name: "expired",
      error: (): Error => new ConnectError("ended", ConnectCode.DeadlineExceeded),
      state: "expired",
      reason: "expired",
    },
    {
      name: "lost",
      error: (): Error => ErrorStatus(ErrorCode.CONNECTION_LOST, "ended"),
      state: "failed",
      reason: "connection_lost",
    },
  ]) {
    it(`tells the sender when the Broker ends the offer ${testCase.name}`, { timeout: 20_000 }, async () => {
      const records: Uint8Array[] = [];
      const { broker, work, a, b } = await setup(testPolicy(), {
        transfer: recordingSplice(records),
        onProgress: () => {
          throw testCase.error();
        },
      });
      const path = join(work, "ended.bin");
      await writeFile(path, patternBytes(800_000));
      const offer = await a.engine.sendFile(UNIQUE_B, path);
      await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
      await b.engine.acceptFile(offer.offerId);
      await waitFor(
        () => a.engine.transfers().outgoing[0]?.state === testCase.state,
        "the sender state",
      );
      await waitFor(
        () => b.engine.transfers().incoming[0]?.state === testCase.state,
        "the receiver state",
      );
      expect(a.engine.transfers().outgoing[0]?.reason).toBe(testCase.reason);
      expect(b.engine.transfers().incoming[0]?.reason).toBe(testCase.reason);
      expect(records).toHaveLength(0);
      expect(broker.sends(b).some((send) => send.file?.kind.case === "result")).toBe(false);
    });
  }

  for (const canceler of ["sender", "receiver"] as const) {
    it(`cancels a direct copy from the ${canceler} without a failed event`, { timeout: 20_000 }, async () => {
      const records: Uint8Array[] = [];
      let releaseProgress: (() => void) | undefined;
      let releaseResult: (() => void) | undefined;
      const progressGate = new Promise<void>((resolve) => {
        releaseProgress = resolve;
      });
      const resultGate = new Promise<void>((resolve) => {
        releaseResult = resolve;
      });
      const { broker, work, a, b } = await setup(testPolicy(), {
        transfer: recordingSplice(records),
        holdResultDelivery: resultGate,
        onProgress: async (_request, index) => {
          if (index === 1) {
            await progressGate;
          }
        },
      });
      cleanups.push(() => {
        releaseProgress?.();
        releaseResult?.();
      });
      const path = join(work, "cancel.bin");
      await writeFile(path, patternBytes(1_200_000));
      const offer = await a.engine.sendFile(UNIQUE_B, path);
      await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
      await b.engine.acceptFile(offer.offerId);
      await waitFor(() => broker.progress.length >= 1, "the first progress report");
      if (canceler === "sender") {
        await a.engine.cancelTransfer(offer.offerId);
        releaseProgress?.();
      } else {
        await b.engine.cancelTransfer(offer.offerId);
      }
      await waitFor(
        () => a.engine.transfers().outgoing[0]?.state === "cancelled",
        "the sender cancellation",
      );
      await waitFor(
        () => b.engine.transfers().incoming[0]?.state === "cancelled",
        "the receiver cancellation",
      );
      releaseProgress?.();
      releaseResult?.();
      expect(records).toHaveLength(0);
      expect(a.events.filter((event) => event.kind === "failed")).toEqual([]);
      expect(b.events.filter((event) => event.kind === "failed")).toEqual([]);
      expect(a.engine.transfers().outgoing[0]?.reason).toBe("cancelled");
      expect(b.engine.transfers().incoming[0]?.reason).toBe("cancelled");
    });
  }

  it("falls back to the sealed path when the sender leaves before progress(0)", { timeout: 20_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const records: Uint8Array[] = [];
    const proxyDir = await socketDir();
    const proxyPath = join(proxyDir, "s");
    const proxyListener = io.listen(proxyPath);
    let receiverPath = "";
    try {
      const { broker, work, a, b } = await setup(testPolicy(), {
        transfer: recordingSplice(records),
        mutateAccept: (accept) => {
          receiverPath = accept.localDirectCopy!.socketPath;
          accept.localDirectCopy = create(LocalDirectCopySchema, {
            socketPath: proxyPath,
            token: new Uint8Array(accept.localDirectCopy!.token),
          });
        },
      });
      const path = join(work, "preack.bin");
      const content = patternBytes(800_000);
      await writeFile(path, content);
      const offer = await a.engine.sendFile(UNIQUE_B, path);
      await waitFor(() => b.events.some((event) => event.kind === "offered"), "the offer");
      await b.engine.acceptFile(offer.offerId);
      const proxySide = await io.accept(proxyListener, 5_000);
      expect(proxySide).not.toBeNull();
      const source = await io.recvFrame(proxySide!.fd, 5_000, DIRECT_MAX_FRAME_BYTES);
      expect(source).not.toBeNull();
      const toReceiver = await io.connect(receiverPath, 5_000);
      await io.sendFrame(toReceiver.fd, source!.data, source!.fd, 5_000);
      if (source!.fd >= 0) {
        closeSync(source!.fd);
      }
      // Close both connections before the receiver's progress(0) can arrive.
      io.close(toReceiver.fd);
      io.close(proxySide!.fd);
      await waitFor(() => b.events.some((event) => event.kind === "received"), "the received event");
      await waitFor(() => a.events.some((event) => event.kind === "completed"), "the completion");
      const received = b.events.find((event) => event.kind === "received")!;
      expect(readFileSync(received.transfer.localPath).equals(content)).toBe(true);
      expect(records.length).toBeGreaterThan(0);
      expect(broker.progress).toHaveLength(0);
    } finally {
      io.close(proxyListener);
      try {
        unlinkSync(proxyPath);
      } catch {
        // Already removed.
      }
      try {
        rmdirSync(proxyDir);
      } catch {
        // Already removed.
      }
    }
  });

  it("sets a security warning when a direct outcome fails with checksum_mismatch", { timeout: 20_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const work = await mkdtemp(join(tmpdir(), "peers-direct-warning-"));
    const broker = await DirectBroker.start(testPolicy(), { send: "record" });
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const a = broker.register({ agentId: "agent-a", uniqueAddress: UNIQUE_A, workDir: work });
    const path = join(work, "warning.bin");
    const content = patternBytes(800_000);
    writeFileSync(path, content);
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");
    const dir = await socketDir();
    const socketPath = join(dir, "s");
    const listenerFd = io.listen(socketPath);
    const token = randomBytes(32);
    const accept = create(FileMessageSchema, {
      offerId: offer.offerId,
      kind: {
        case: "accept",
        value: {
          token: randomBytes(32),
          key: randomBytes(32),
          localDirectCopy: { socketPath, token },
        },
      },
    });
    try {
      await a.engine.deliverFile(
        {
          deliveryId: 1n,
          messageId: "00000000-0000-4000-8000-000000000003",
          sender: "",
          text: "",
          timeLimitMs: 30_000,
          file: accept,
          senderUniqueAddress: UNIQUE_B,
          senderAllowed: false,
        },
        new AbortController().signal,
      );
      const connection = await io.accept(listenerFd, 5_000);
      expect(connection).not.toBeNull();
      const sourceFrame = await io.recvFrame(connection!.fd, 5_000, DIRECT_MAX_FRAME_BYTES);
      expect(sourceFrame).not.toBeNull();
      if (sourceFrame!.fd >= 0) {
        closeSync(sourceFrame!.fd);
      }
      const send = async (message: unknown): Promise<void> => {
        await io.sendFrame(connection!.fd, frameOf(message), -1, 5_000);
      };
      await send(create(DirectCopyMessageSchema, {
        msg: { case: "progress", value: { verifiedOffset: 0n } },
      }));
      await send(create(DirectCopyMessageSchema, {
        msg: {
          case: "outcome",
          value: { outcome: "failed", reason: "checksum_mismatch", bytes: 0n },
        },
      }));
      await waitFor(
        () => a.engine.transfers().outgoing[0]?.state === "failed",
        "the sender failure",
      );
      expect(a.engine.transfers().outgoing[0]?.reason).toBe("checksum_mismatch");
      expect(a.engine.transfers().outgoing[0]?.securityWarning).toBe(true);
      const failed = a.events.find((event) => event.kind === "failed");
      expect(failed?.transfer.securityWarning).toBe(true);
      io.close(connection!.fd);
    } finally {
      io.close(listenerFd);
      try {
        unlinkSync(socketPath);
      } catch {
        // Already removed.
      }
      try {
        rmdirSync(dir);
      } catch {
        // Already removed.
      }
    }
  });

  it("tells the peer the expired result before closing the direct socket", { timeout: 15_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const work = await mkdtemp(join(tmpdir(), "peers-direct-expire-"));
    const broker = await DirectBroker.start(testPolicy(250), { send: "record" });
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const a = broker.register({ agentId: "agent-a", uniqueAddress: UNIQUE_A, workDir: work });
    const path = join(work, "expire.bin");
    writeFileSync(path, patternBytes(800_000));
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");
    const dir = await socketDir();
    const socketPath = join(dir, "s");
    const listenerFd = io.listen(socketPath);
    const token = randomBytes(32);
    const accept = create(FileMessageSchema, {
      offerId: offer.offerId,
      kind: {
        case: "accept",
        value: {
          token: randomBytes(32),
          key: randomBytes(32),
          localDirectCopy: { socketPath, token },
        },
      },
    });
    try {
      await a.engine.deliverFile(
        {
          deliveryId: 1n,
          messageId: "00000000-0000-4000-8000-000000000004",
          sender: "",
          text: "",
          timeLimitMs: 30_000,
          file: accept,
          senderUniqueAddress: UNIQUE_B,
          senderAllowed: false,
        },
        new AbortController().signal,
      );
      const connection = await io.accept(listenerFd, 5_000);
      expect(connection).not.toBeNull();
      const sourceFrame = await io.recvFrame(connection!.fd, 5_000, DIRECT_MAX_FRAME_BYTES);
      expect(sourceFrame).not.toBeNull();
      if (sourceFrame!.fd >= 0) {
        closeSync(sourceFrame!.fd);
      }
      await waitFor(
        () => a.engine.transfers().outgoing[0]?.state === "expired",
        "the sender expiry",
      );
      expect(a.engine.transfers().outgoing[0]?.reason).toBe("expired");
      expect(a.events.filter((event) => event.kind === "failed")).toEqual([]);
      expect(a.events.some((event) => event.kind === "expired")).toBe(true);
      await waitFor(
        () =>
          broker
            .sends(a)
            .some(
              (send) =>
                send.file?.kind.case === "result" &&
                send.file.kind.value.outcome === "expired",
            ),
        "the expired result",
      );
      io.close(connection!.fd);
    } finally {
      io.close(listenerFd);
      try {
        unlinkSync(socketPath);
      } catch {
        // Already removed.
      }
      try {
        rmdirSync(dir);
      } catch {
        // Already removed.
      }
    }
  });

  it("keeps waiting for the result after full-size progress", { timeout: 20_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const work = await mkdtemp(join(tmpdir(), "peers-direct-wait-"));
    const broker = await DirectBroker.start(testPolicy(50), { send: "record" });
    cleanups.push(async () => {
      await broker.stop();
      await rm(work, { recursive: true, force: true });
    });
    const a = broker.register({ agentId: "agent-a", uniqueAddress: UNIQUE_A, workDir: work });
    const path = join(work, "wait.bin");
    const content = patternBytes(800_000);
    writeFileSync(path, content);
    const offer = await a.engine.sendFile(UNIQUE_B, path);
    await waitFor(() => a.events.some((event) => event.kind === "offer_sent"), "the offer");

    const dir = await socketDir();
    const socketPath = join(dir, "s");
    expect(Buffer.byteLength(socketPath)).toBeLessThanOrEqual(103);
    const listenerFd = io.listen(socketPath);
    const token = randomBytes(32);
    const accept = create(FileMessageSchema, {
      offerId: offer.offerId,
      kind: {
        case: "accept",
        value: {
          token: randomBytes(32),
          key: randomBytes(32),
          localDirectCopy: { socketPath, token },
        },
      },
    });
    try {
      await a.engine.deliverFile(
        {
          deliveryId: 1n,
          messageId: "00000000-0000-4000-8000-000000000002",
          sender: "",
          text: "",
          timeLimitMs: 30_000,
          file: accept,
          senderUniqueAddress: UNIQUE_B,
          senderAllowed: false,
        },
        new AbortController().signal,
      );
      const connection = await io.accept(listenerFd, 5_000);
      expect(connection).not.toBeNull();
      const sourceFrame = await io.recvFrame(connection!.fd, 5_000, DIRECT_MAX_FRAME_BYTES);
      expect(sourceFrame).not.toBeNull();
      if (sourceFrame!.fd >= 0) {
        closeSync(sourceFrame!.fd);
      }
      const writeFrame = async (offset: number): Promise<void> => {
        const body = toBinary(
          DirectCopyMessageSchema,
          create(DirectCopyMessageSchema, {
            msg: { case: "progress", value: { verifiedOffset: BigInt(offset) } },
          }),
        );
        const frame = Buffer.alloc(4 + body.length);
        frame.writeUInt32BE(body.length, 0);
        frame.set(body, 4);
        await io.sendFrame(connection!.fd, frame, -1, 5_000);
      };
      await writeFrame(0);
      await writeFrame(content.length);
      await waitFor(
        () => a.engine.transfers().outgoing[0]?.state === "transferring",
        "the transferring state",
      );
      await waitFor(
        () => a.engine.transfers().outgoing[0]?.bytes === content.length,
        "the full-size progress",
      );
      // Several resume windows pass while the result is away.
      await new Promise((resolve) => setTimeout(resolve, 250));
      expect(a.engine.transfers().outgoing[0]?.state).toBe("transferring");
      const outcome = toBinary(
        DirectCopyMessageSchema,
        create(DirectCopyMessageSchema, {
          msg: {
            case: "outcome",
            value: { outcome: "completed", reason: "", bytes: BigInt(content.length) },
          },
        }),
      );
      const frame = Buffer.alloc(4 + outcome.length);
      frame.writeUInt32BE(outcome.length, 0);
      frame.set(outcome, 4);
      await io.sendFrame(connection!.fd, frame, -1, 5_000);
      await waitFor(
        () => a.engine.transfers().outgoing[0]?.state === "completed",
        "the completed state",
      );
      expect(a.events.some((event) => event.kind === "completed")).toBe(true);
      io.close(connection!.fd);
    } finally {
      io.close(listenerFd);
      try {
        unlinkSync(socketPath);
      } catch {
        // Already removed.
      }
      try {
        rmdirSync(dir);
      } catch {
        // Already removed.
      }
    }
  });
});

describe("the direct-copy socket primitives", () => {
  it("carries a DirectCopySource frame larger than 8 MiB with its descriptor", { timeout: 20_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const dir = await socketDir();
    const socketPath = join(dir, "s");
    const listenerFd = io.listen(socketPath);
    const path = join(await mkdtemp(join(tmpdir(), "peers-direct-large-")), "src.bin");
    const content = Buffer.from("large-frame-source");
    writeFileSync(path, content);
    const sourceFd = openSync(path, "r");
    try {
      const accepting = io.accept(listenerFd, 5_000);
      const connecting = io.connect(socketPath, 5_000);
      const [connection, accepted] = await Promise.all([connecting, accepting]);
      expect(accepted).not.toBeNull();
      const digest = Buffer.alloc(32, 0x5a);
      const blocks = Array.from({ length: 300_000 }, () => digest);
      const message = create(DirectCopyMessageSchema, {
        msg: {
          case: "source",
          value: create(DirectCopySourceSchema, {
            offerId: randomUUID(),
            token: randomBytes(32),
            size: BigInt(300_000 * BLOCK_SIZE),
            sha256: "ab".repeat(32),
            blockSha256: blocks,
          }),
        },
      });
      const frame = frameOf(message);
      expect(frame.length).toBeGreaterThan(8 << 20);
      const sending = io.sendFrame(connection.fd, frame, sourceFd, 15_000);
      const receiving = io.recvFrame(accepted!.fd, 15_000, DIRECT_MAX_FRAME_BYTES);
      const [, received] = await Promise.all([sending, receiving]);
      expect(received).not.toBeNull();
      expect(received!.data.length).toBe(frame.length - 4);
      expect(received!.data.readUInt32BE(0) & 0xff).toBeGreaterThanOrEqual(0);
      expect(received!.fd).toBeGreaterThanOrEqual(0);
      const read = Buffer.alloc(content.length);
      const { readSync } = await import("node:fs");
      expect(readSync(received!.fd, read, 0, read.length, 0)).toBe(content.length);
      expect(read.equals(content)).toBe(true);
      closeSync(received!.fd);
      io.close(connection.fd);
      io.close(accepted!.fd);
    } finally {
      closeSync(sourceFd);
      io.close(listenerFd);
      try {
        unlinkSync(socketPath);
      } catch {
        // Already removed.
      }
      try {
        rmdirSync(dir);
      } catch {
        // Already removed.
      }
    }
  });

  it(
    "completes a frame whose bytes arrive after the poll timeout",
    { timeout: 10_000 },
    async () => {
      const io = nativeDirectFunctions;
      if (io === undefined) {
        throw new Error("the native addon lacks direct-copy functions");
      }
      const dir = await socketDir();
      const socketPath = join(dir, "s");
      const listener = io.listen(socketPath);
      try {
        const accepting = io.accept(listener, 5_000);
        const connecting = io.connect(socketPath, 5_000);
        const [connection, accepted] = await Promise.all([connecting, accepting]);
        expect(accepted).not.toBeNull();
        try {
          const body = Buffer.from("delayed-body");
          const frame = Buffer.alloc(4 + body.length);
          frame.writeUInt32BE(body.length, 0);
          frame.set(body, 4);
          const receiving = io.recvFrame(accepted!.fd, 80, MAX_DATA_RECORD);
          let settled = false;
          void receiving.then(
            () => {
              settled = true;
            },
            () => {
              settled = true;
            },
          );
          await io.sendFrame(connection.fd, frame.subarray(0, 2), -1, 5_000);
          await new Promise((resolve) => setTimeout(resolve, 150));
          expect(settled).toBe(false);
          await io.sendFrame(connection.fd, frame.subarray(2, 4), -1, 5_000);
          await new Promise((resolve) => setTimeout(resolve, 150));
          expect(settled).toBe(false);
          await io.sendFrame(connection.fd, frame.subarray(4), -1, 5_000);
          const received = await receiving;
          expect(received).not.toBeNull();
          expect(Buffer.from(received!.data).equals(body)).toBe(true);

          const second = Buffer.from("second");
          const secondFrame = Buffer.alloc(4 + second.length);
          secondFrame.writeUInt32BE(second.length, 0);
          secondFrame.set(second, 4);
          await io.sendFrame(connection.fd, secondFrame, -1, 5_000);
          const next = await io.recvFrame(accepted!.fd, 2_000, MAX_DATA_RECORD);
          expect(next).not.toBeNull();
          expect(Buffer.from(next!.data).equals(second)).toBe(true);
        } finally {
          io.close(connection.fd);
          io.close(accepted!.fd);
        }
      } finally {
        io.close(listener);
        await rm(dir, { recursive: true, force: true });
      }
    },
  );

  it(
    "rejects zero and forged oversized frame lengths before allocating",
    { timeout: 10_000 },
    async () => {
      const io = nativeDirectFunctions;
      if (io === undefined) {
        throw new Error("the native addon lacks direct-copy functions");
      }
      const dir = await socketDir();
      const socketPath = join(dir, "s");
      const listener = io.listen(socketPath);
      try {
        const accepting = io.accept(listener, 5_000);
        const connecting = io.connect(socketPath, 5_000);
        const [connection, accepted] = await Promise.all([connecting, accepting]);
        expect(accepted).not.toBeNull();
        try {
          await expect(io.recvFrame(accepted!.fd, 50, MAX_DATA_RECORD)).resolves.toBeNull();
          await expect(io.recvFrame(accepted!.fd, 50, 0)).rejects.toThrow(/maxFrame/);
          await expect(io.recvFrame(accepted!.fd, 50, -1)).rejects.toThrow(/maxFrame/);
          await expect(
            io.recvFrame(accepted!.fd, 50, DIRECT_MAX_FRAME_BYTES + 1),
          ).rejects.toThrow(/maxFrame/);

          const oversized = Buffer.alloc(4);
          oversized.writeUInt32BE(0xffffffff, 0);
          await io.sendFrame(connection.fd, oversized, -1, 5_000);
          const started = Date.now();
          await expect(
            io.recvFrame(accepted!.fd, 1_000, MAX_DATA_RECORD),
          ).rejects.toMatchObject({ code: "EMSGSIZE" });
          expect(Date.now() - started).toBeLessThan(1_000);

          const zero = Buffer.alloc(4);
          await io.sendFrame(connection.fd, zero, -1, 5_000);
          await expect(
            io.recvFrame(accepted!.fd, 1_000, MAX_DATA_RECORD),
          ).rejects.toMatchObject({ code: "EMSGSIZE" });
        } finally {
          io.close(connection.fd);
          io.close(accepted!.fd);
        }
      } finally {
        io.close(listener);
        await rm(dir, { recursive: true, force: true });
      }
    },
  );

  it(
    "clears the descriptor-seen state when a slot is reused",
    { timeout: 10_000 },
    async () => {
      const io = nativeDirectFunctions;
      if (io === undefined || io.recvFdSeen === undefined) {
        throw new Error("the native addon lacks direct-copy descriptor queries");
      }
      const dir = await socketDir();
      const socketPath = join(dir, "s");
      const listener = io.listen(socketPath);
      let connection: DirectConnection | undefined;
      let acceptedFd = -1;
      try {
        connection = await io.connect(socketPath, 5_000);
        const accepted = await io.accept(listener, 5_000);
        expect(accepted).not.toBeNull();
        acceptedFd = accepted!.fd;
        const source = openSync("/dev/null", "r");
        try {
          const frame = Buffer.from([0, 0, 0, 1, 0x78]);
          await io.sendFrame(connection.fd, frame, source, 5_000);
          const received = await io.recvFrame(acceptedFd, 2_000, 4096);
          expect(received).not.toBeNull();
          expect(received!.fd).toBeGreaterThanOrEqual(0);
          if (received!.fd >= 0) {
            closeSync(received!.fd);
          }
          expect(io.recvFdSeen(acceptedFd)).toBe(true);
          io.close(acceptedFd);
          acceptedFd = -1;
          const reusePath = join(dir, "t");
          const reused = io.listen(reusePath);
          try {
            expect(io.recvFdSeen(reused)).toBe(false);
          } finally {
            io.close(reused);
          }
        } finally {
          closeSync(source);
        }
      } finally {
        if (acceptedFd >= 0) {
          io.close(acceptedFd);
        }
        if (connection !== undefined) {
          io.close(connection.fd);
        }
        io.close(listener);
        await rm(dir, { recursive: true, force: true });
      }
    },
  );
});

describe("native direct-copy cancellation and cleanup", () => {
  it("interrupts a pending receive when its socket is closed", { timeout: 10_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const dir = await socketDir();
    const socketPath = join(dir, "s");
    const listener = io.listen(socketPath);
    try {
      const accepting = io.accept(listener, 5_000);
      const connecting = io.connect(socketPath, 5_000);
      const [connection, accepted] = await Promise.all([connecting, accepting]);
      expect(accepted).not.toBeNull();
      const pending = io.recvFrame(accepted!.fd, 30_000, DIRECT_MAX_FRAME_BYTES);
      const expectation = expect(pending).rejects.toMatchObject({ code: "ECANCELED" });
      await new Promise((resolve) => setTimeout(resolve, 50));
      const started = Date.now();
      io.close(accepted!.fd);
      await expectation;
      expect(Date.now() - started).toBeLessThan(1_000);
      io.close(connection.fd);
    } finally {
      io.close(listener);
      try {
        unlinkSync(socketPath);
      } catch {
        // Already removed.
      }
      try {
        rmdirSync(dir);
      } catch {
        // Already removed.
      }
    }
  });

  it("removes the socket path when no descriptor slot is free", { timeout: 20_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const dir = await socketDir();
    const fds: number[] = [];
    const paths: string[] = [];
    try {
      let failure: unknown;
      let failedPath = "";
      for (let i = 0; i < 2048; i += 1) {
        const path = join(dir, `s${i.toString(36)}`);
        try {
          fds.push(io.listen(path));
          paths.push(path);
        } catch (error) {
          failure = error;
          failedPath = path;
          break;
        }
      }
      expect(failure).toMatchObject({ code: "ENFILE" });
      expect(failedPath).not.toBe("");
      expect(existsSync(failedPath)).toBe(false);
    } finally {
      for (const fd of fds) {
        io.close(fd);
      }
      for (const path of paths) {
        try {
          unlinkSync(path);
        } catch {
          // Already removed.
        }
      }
      try {
        rmdirSync(dir);
      } catch {
        // Already removed.
      }
    }
  });

  it("closes an engine during a pending direct handshake within the bound", { timeout: 15_000 }, async () => {
    const io = nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const srcDir = await mkdtemp(join(tmpdir(), "peers-direct-close-"));
    cleanups.push(() => rm(srcDir, { recursive: true, force: true }));
    const path = join(srcDir, "src.bin");
    writeFileSync(path, patternBytes(800_000));
    const fixture = await receiverFixture(path);
    const raw = await rawConnect(fixture.directCopy.socketPath);
    try {
      await new Promise((resolve) => setTimeout(resolve, 50));
      const started = Date.now();
      const outcome = await Promise.race([
        fixture.b.engine.close().then(() => "closed"),
        new Promise<string>((resolve) => setTimeout(() => resolve("timeout"), 3_000)),
      ]);
      expect(outcome).toBe("closed");
      expect(Date.now() - started).toBeLessThan(2_000);
    } finally {
      io.close(raw);
    }
  });
});

type ScriptStep<T> = T | { error: unknown; before?: () => void };

function isScriptError<T>(step: ScriptStep<T>): step is { error: unknown; before?: () => void } {
  return typeof step === "object" && step !== null && "error" in step;
}

function errnoError(code: string): Error {
  return Object.assign(new Error(code), { code });
}

function namedError(name: string): Error {
  const error = new Error(name);
  error.name = name;
  return error;
}

class ScriptedIo implements DirectFunctions {
  acceptSteps: ScriptStep<DirectConnection | null>[] = [];
  connectSteps: ScriptStep<DirectConnection>[] = [];
  recvSteps: ScriptStep<DirectFrame | null>[] = [];
  sent: { fd: number; data: Buffer; passFd: number }[] = [];
  closed: number[] = [];
  listenPath = "";
  listenResult = 70;
  readOnly = true;
  sendHook?: (call: number, fd: number, data: Uint8Array, passFd: number) => void | Promise<void>;
  closeHook?: (fd: number) => void;

  listen(path: string): number {
    this.listenPath = path;
    return this.listenResult;
  }

  close(fd: number): void {
    this.closed.push(fd);
    this.closeHook?.(fd);
  }

  async accept(): Promise<DirectConnection | null> {
    const step = this.acceptSteps.shift();
    if (step === undefined) {
      throw errnoError("ECANCELED");
    }
    if (isScriptError(step)) {
      step.before?.();
      throw step.error;
    }
    return step;
  }

  async connect(): Promise<DirectConnection> {
    const step = this.connectSteps.shift();
    if (step === undefined) {
      throw errnoError("ECONNREFUSED");
    }
    if (isScriptError(step)) {
      step.before?.();
      throw step.error;
    }
    return step;
  }

  async sendFrame(fd: number, data: Uint8Array, passFd: number): Promise<void> {
    const call = this.sent.length + 1;
    this.sent.push({ fd, data: Buffer.from(data), passFd });
    await this.sendHook?.(call, fd, data, passFd);
  }

  async recvFrame(): Promise<DirectFrame | null> {
    const step = this.recvSteps.shift();
    if (step === undefined) {
      throw errnoError("ECANCELED");
    }
    if (isScriptError(step)) {
      step.before?.();
      throw step.error;
    }
    return step;
  }

  isReadOnly(): boolean {
    return this.readOnly;
  }
}

function decodeSent(data: Buffer) {
  const length = data.readUInt32BE(0);
  return fromBinary(DirectCopyMessageSchema, data.subarray(4, 4 + length));
}

function sourcePayload(source: UnderTestSource): Buffer {
  return Buffer.from(
    toBinary(
      DirectCopyMessageSchema,
      create(DirectCopyMessageSchema, { msg: { case: "source", value: source } }),
    ),
  );
}

interface UnderTestSource {
  offerId: string;
  token: Uint8Array;
  size: bigint;
  sha256: string;
  blockSha256: Uint8Array[];
  stat?: {
    dev: bigint;
    ino: bigint;
    size: bigint;
    mode: number;
    uid: number;
    gid: number;
    mtimeSec: bigint;
    mtimeNsec: number;
    ctimeSec: bigint;
    ctimeNsec: number;
  };
}

function progressPayload(offset: number | bigint): Buffer {
  return Buffer.from(
    toBinary(
      DirectCopyMessageSchema,
      create(DirectCopyMessageSchema, {
        msg: { case: "progress", value: { verifiedOffset: BigInt(offset) } },
      }),
    ),
  );
}

function outcomePayload(outcome: string, reason = "", bytes = 0n): Buffer {
  return Buffer.from(
    toBinary(
      DirectCopyMessageSchema,
      create(DirectCopyMessageSchema, {
        msg: { case: "outcome", value: { outcome, reason, bytes } },
      }),
    ),
  );
}

function emptyPayload(): Buffer {
  return Buffer.from(toBinary(DirectCopyMessageSchema, create(DirectCopyMessageSchema, {})));
}

interface FakeSourceFixture {
  readonly dir: string;
  readonly path: string;
  readonly content: Buffer;
  readonly sha: string;
  readonly blocks: Buffer[];
  readonly offer: FileOffer;
  payloadFor(offerId: string, token: Uint8Array, mutate?: (source: UnderTestSource) => void): Buffer;
  openFd(): number;
}

async function fakeSourceFixture(
  given: Uint8Array = Buffer.from("0123456789"),
): Promise<FakeSourceFixture> {
  const content = Buffer.from(given);
  const dir = await mkdtemp(join(tmpdir(), "peers-fake-src-"));
  cleanups.push(async () => {
    await rm(dir, { recursive: true, force: true });
  });
  const path = join(dir, "src.bin");
  await writeFile(path, content);
  const st = statSync(path, { bigint: true });
  const blocks: Buffer[] = [];
  for (let offset = 0; offset < content.length; offset += BLOCK_SIZE) {
    blocks.push(createHash("sha256").update(content.subarray(offset, offset + BLOCK_SIZE)).digest());
  }
  const sha = createHash("sha256").update(content).digest("hex");
  const offer = create(FileOfferSchema, {
    size: BigInt(content.length),
    sha256: sha,
    mode: Number(st.mode & 0o7777n),
    owner: { uid: Number(st.uid), name: "" },
  });
  const second = 1_000_000_000n;
  const payloadFor = (
    offerId: string,
    token: Uint8Array,
    mutate?: (source: UnderTestSource) => void,
  ): Buffer => {
    const source: UnderTestSource = {
      offerId,
      token: new Uint8Array(token),
      size: BigInt(content.length),
      sha256: sha,
      blockSha256: blocks.map((block) => new Uint8Array(block)),
      stat: {
        dev: st.dev,
        ino: st.ino,
        size: st.size,
        mode: Number(st.mode & 0o7777n),
        uid: Number(st.uid),
        gid: Number(st.gid),
        mtimeSec: st.mtimeNs / second,
        mtimeNsec: Number(st.mtimeNs % second),
        ctimeSec: st.ctimeNs / second,
        ctimeNsec: Number(st.ctimeNs % second),
      },
    };
    mutate?.(source);
    return sourcePayload(source);
  };
  return {
    dir,
    path,
    content,
    sha,
    blocks,
    offer,
    payloadFor,
    openFd: () => openSync(path, "r"),
  };
}

interface RecvEvents {
  writes: { offset: number; data: Buffer }[];
  reports: string[];
  progress: number[];
  progressReports: number[];
  transfers: number;
  claims: number;
  finishes: number;
}

interface ReceiverContext {
  fixture: FakeSourceFixture;
  io: ScriptedIo;
  state: DirectState;
  events: RecvEvents;
  controller: AbortController;
  token: Uint8Array;
  sourceFd: number;
  readonly offerId: string;
}

async function runReceiverCase(
  configure?: (context: ReceiverContext) => Partial<DirectRecvOptions> | void,
  content?: Uint8Array,
) {
  const fixture = await fakeSourceFixture(content);
  const io = new ScriptedIo();
  const token = randomBytes(32);
  const state: DirectState = {
    io,
    token,
    socketPath: "/virtual/s",
    socketDir: "",
    listenerFd: 70,
    closed: false,
    abort: new AbortController(),
  };
  const controller = new AbortController();
  const sourceFd = fixture.openFd();
  const offerId = "offer-1";
  io.acceptSteps = [{ fd: 300, uid: process.geteuid!() }];
  io.recvSteps = [{ data: fixture.payloadFor(offerId, token), fd: sourceFd }];
  const events: RecvEvents = {
    writes: [],
    reports: [],
    progress: [],
    progressReports: [],
    transfers: 0,
    claims: 0,
    finishes: 0,
  };
  let verified = 0;
  const base: DirectRecvOptions = {
    offerId,
    offer: fixture.offer,
    size: fixture.content.length,
    sha256: fixture.sha,
    direct: state,
    signal: controller.signal,
    now: () => 0,
    verified: () => verified,
    writeAt: (offset, data) => {
      events.writes.push({ offset, data: Buffer.from(data) });
      verified = offset + data.length;
    },
    finish: () => {
      events.finishes += 1;
      return "/published";
    },
    report: (kind) => {
      events.reports.push(kind);
    },
    reportProgress: async (offset) => {
      events.progressReports.push(offset);
    },
    claimDirect: () => {
      events.claims += 1;
      return true;
    },
    onTransferring: () => {
      events.transfers += 1;
    },
    onProgress: (offset) => {
      events.progress.push(offset);
    },
  };
  const context: ReceiverContext = {
    fixture,
    io,
    state,
    events,
    controller,
    token,
    sourceFd,
    offerId,
  };
  const patch = configure?.(context) ?? {};
  const result = await runDirectReceiver({ ...base, ...patch });
  let sourceClosed = false;
  try {
    closeSync(sourceFd);
  } catch {
    sourceClosed = true;
  }
  return { result, events, io, fixture, state, sourceClosed };
}

function lastOutcome(io: ScriptedIo): {
  outcome?: string;
  reason?: string;
  bytes?: number;
} {
  const last = io.sent[io.sent.length - 1];
  if (last === undefined) {
    return {};
  }
  const message = decodeSent(last.data);
  if (message.msg.case !== "outcome") {
    return {};
  }
  return {
    outcome: message.msg.value.outcome,
    reason: message.msg.value.reason,
    bytes: Number(message.msg.value.bytes),
  };
}

describe("runDirectReceiver failure and refusal paths", () => {
  it("refuses bad handshakes and keeps listening", async () => {
    const fixture = await fakeSourceFixture();
    const io = new ScriptedIo();
    const token = randomBytes(32);
    const offerId = "offer-1";
    const state: DirectState = {
      io,
      token,
      socketPath: "/virtual/s",
      socketDir: "",
      listenerFd: 70,
      closed: false,
      abort: new AbortController(),
    };
    const euid = process.geteuid!();
    const opened: number[] = [];
    const withFd = () => {
      const fd = fixture.openFd();
      opened.push(fd);
      return fd;
    };
    const valid = fixture.payloadFor(offerId, token);
    io.acceptSteps.push({ fd: 901, uid: euid + 1 });
    io.acceptSteps.push(null);
    io.acceptSteps.push({ error: errnoError("EINTR") });
    io.acceptSteps.push({ fd: 902, uid: euid });
    io.recvSteps.push(null);
    io.acceptSteps.push({ fd: 903, uid: euid });
    io.recvSteps.push({ error: errnoError("EIO") });
    io.acceptSteps.push({ fd: 904, uid: euid });
    io.recvSteps.push({ data: valid, fd: -1 });
    io.acceptSteps.push({ fd: 905, uid: euid });
    io.recvSteps.push({ data: Buffer.from([0x07]), fd: withFd() });
    io.acceptSteps.push({ fd: 906, uid: euid });
    io.recvSteps.push({ data: progressPayload(0), fd: withFd() });
    const badSource = (payload: Buffer, fd = withFd()) => {
      io.acceptSteps.push({ fd: 907, uid: euid });
      io.recvSteps.push({ data: payload, fd });
    };
    badSource(fixture.payloadFor("other-offer", token));
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.token = new Uint8Array(16);
      }),
    );
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.token[0]! ^= 0xff;
      }),
    );
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.sha256 = "cd".repeat(32);
      }),
    );
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.size = 11n;
      }),
    );
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.blockSha256 = [];
      }),
    );
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.blockSha256 = [new Uint8Array(16)];
      }),
    );
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.stat!.ino += 1n;
      }),
    );
    badSource(
      fixture.payloadFor(offerId, token, (source) => {
        source.stat = undefined;
      }),
    );
    const dirFd = openSync(fixture.dir, "r");
    opened.push(dirFd);
    badSource(valid, dirFd);
    io.acceptSteps.push({ fd: 950, uid: euid });
    io.recvSteps.push({ error: errnoError("ECANCELED") });
    const claims: number[] = [];
    let transfers = 0;
    const result = await runDirectReceiver({
      offerId,
      offer: fixture.offer,
      size: fixture.content.length,
      sha256: fixture.sha,
      direct: state,
      signal: new AbortController().signal,
      now: () => 0,
      verified: () => 0,
      writeAt: () => undefined,
      finish: () => "/published",
      report: () => undefined,
      reportProgress: async () => undefined,
      claimDirect: () => {
        claims.push(1);
        return true;
      },
      onTransferring: () => {
        transfers += 1;
      },
      onProgress: () => undefined,
    });
    expect(result).toEqual({ state: "stopped" });
    expect(claims).toEqual([]);
    expect(transfers).toBe(0);
    for (const fd of opened) {
      expect(() => closeSync(fd)).toThrow();
    }
    expect(io.closed).toContain(904);
    expect(io.closed).toContain(950);
  });

  it("keeps listening after handshake resets and copies a valid source", async () => {
    const { result, events, io, sourceClosed } = await runReceiverCase((context) => {
      const euid = process.geteuid!();
      context.io.acceptSteps = [
        { fd: 301, uid: euid },
        { fd: 302, uid: euid },
        { fd: 303, uid: euid },
        { fd: 304, uid: euid },
      ];
      context.io.recvSteps = [
        { error: errnoError("ECONNRESET") },
        { error: errnoError("EPIPE") },
        { error: errnoError("EBADF") },
        { data: context.fixture.payloadFor(context.offerId, context.token), fd: context.sourceFd },
      ];
    });
    expect(result).toEqual({ state: "completed", localPath: "/published" });
    expect(events.claims).toBe(1);
    expect(events.transfers).toBe(1);
    expect(io.closed).toEqual(expect.arrayContaining([301, 302, 303, 304]));
    expect(sourceClosed).toBe(true);
  });

  it("keeps listening after a failed acknowledgement and copies a later source", async () => {
    let secondFd = -1;
    const { result, events, io, sourceClosed } = await runReceiverCase((context) => {
      const euid = process.geteuid!();
      secondFd = context.fixture.openFd();
      context.io.acceptSteps = [
        { fd: 310, uid: euid },
        { fd: 311, uid: euid },
      ];
      context.io.recvSteps = [
        { data: context.fixture.payloadFor(context.offerId, context.token), fd: context.sourceFd },
        { data: context.fixture.payloadFor(context.offerId, context.token), fd: secondFd },
      ];
      context.io.sendHook = (call) => {
        if (call === 1) {
          throw errnoError("EPIPE");
        }
      };
    });
    expect(result).toEqual({ state: "completed", localPath: "/published" });
    expect(events.claims).toBe(1);
    expect(events.transfers).toBe(1);
    expect(io.closed).toContain(310);
    expect(io.closed).toContain(311);
    expect(sourceClosed).toBe(true);
    expect(() => closeSync(secondFd)).toThrow();
  });

  it("refuses a read-only descriptor check that fails and stops on canceled accept", async () => {
    const { result, events, io, sourceClosed } = await runReceiverCase((context) => {
      context.io.readOnly = false;
    });
    expect(result).toEqual({ state: "stopped" });
    expect(events.claims).toBe(0);
    expect(sourceClosed).toBe(true);
    expect(io.closed).toContain(300);
  });

  it("stops when the signal is already aborted or the listener is gone", async () => {
    const aborted = await runReceiverCase((context) => {
      context.controller.abort();
    });
    expect(aborted.result).toEqual({ state: "stopped" });
    expect(aborted.events.claims).toBe(0);
    expect(aborted.sourceClosed).toBe(false);
    const noListener = await runReceiverCase((context) => {
      context.state.listenerFd = undefined;
    });
    expect(noListener.result).toEqual({ state: "stopped" });
    expect(noListener.sourceClosed).toBe(false);
  });

  for (const testCase of [
    { name: "SizeMismatchError", reason: "size_mismatch", security: true },
    { name: "NoSpaceError", reason: "no_space", security: false },
    { name: "OtherError", reason: "write_failed", security: false },
  ]) {
    it(`reports ${testCase.reason} when writeAt throws ${testCase.name}`, async () => {
      const { result, events, io, sourceClosed } = await runReceiverCase(() => ({
        writeAt: () => {
          throw namedError(testCase.name);
        },
      }));
      expect(result).toEqual({
        state: "failed",
        reason: testCase.reason,
        security: testCase.security,
      });
      expect(events.reports).toEqual(testCase.security ? ["content_mismatch"] : []);
      expect(lastOutcome(io)).toMatchObject({ outcome: "failed", reason: testCase.reason });
      expect(io.closed).toContain(300);
      expect(sourceClosed).toBe(true);
    });
  }

  for (const testCase of [
    { name: "ChecksumMismatchError", reason: "checksum_mismatch", security: true },
    { name: "SizeMismatchError", reason: "size_mismatch", security: true },
    { name: "NoSpaceError", reason: "no_space", security: false },
    { name: "OtherError", reason: "write_failed", security: false },
  ]) {
    it(`reports ${testCase.reason} when finish throws ${testCase.name}`, async () => {
      const { result, events, io, fixture, sourceClosed } = await runReceiverCase(() => ({
        finish: () => {
          throw namedError(testCase.name);
        },
      }));
      expect(result).toEqual({
        state: "failed",
        reason: testCase.reason,
        security: testCase.security,
      });
      expect(events.reports).toEqual(testCase.security ? ["content_mismatch"] : []);
      expect(events.writes).toHaveLength(1);
      expect(events.writes[0]!.data.equals(fixture.content)).toBe(true);
      expect(lastOutcome(io)).toMatchObject({ outcome: "failed", reason: testCase.reason });
      expect(io.closed).toContain(300);
      expect(sourceClosed).toBe(true);
    });
  }

  it("keeps listening when sending the acknowledgement fails", async () => {
    const { result, events, io, sourceClosed } = await runReceiverCase((context) => {
      context.io.sendHook = () => {
        throw errnoError("EPIPE");
      };
    });
    expect(result).toEqual({ state: "stopped" });
    expect(events.claims).toBe(0);
    expect(events.transfers).toBe(0);
    expect(events.writes).toHaveLength(0);
    expect(io.closed).toContain(300);
    expect(sourceClosed).toBe(true);
  });

  it("ends a direct copy when a progress frame cannot be sent", async () => {
    const { result, events, io, sourceClosed } = await runReceiverCase((context) => {
      context.io.sendHook = (call) => {
        if (call >= 2) {
          throw errnoError("EPIPE");
        }
      };
    });
    expect(result).toEqual({
      state: "failed",
      reason: "connection_lost",
      security: false,
    });
    expect(events.writes).toHaveLength(1);
    expect(io.closed).toContain(300);
    expect(sourceClosed).toBe(true);
  });

  it("ends cancelled when a progress frame fails after the Broker ended the offer", async () => {
    let reports = 0;
    const { result, io, sourceClosed } = await runReceiverCase((context) => {
      context.io.sendHook = (call) => {
        if (call === 2) {
          throw errnoError("EPIPE");
        }
      };
      return {
        reportProgress: async (offset) => {
          reports += 1;
          context.events.progressReports.push(offset);
          if (reports === 2) {
            throw new ConnectError("ended", ConnectCode.Canceled);
          }
        },
      };
    });
    expect(result).toEqual({ state: "cancelled" });
    expect(lastOutcome(io)).toMatchObject({ outcome: "cancelled" });
    expect(reports).toBe(2);
    expect(io.closed).toContain(300);
    expect(sourceClosed).toBe(true);
  });

  it("stops copying when the transfer is cancelled between blocks", async () => {
    const content = Buffer.alloc(BLOCK_SIZE + 10, 0x21);
    const { result, events, io, sourceClosed } = await runReceiverCase(
      (context) => ({
        onProgress: (offset) => {
          context.events.progress.push(offset);
          if (offset >= BLOCK_SIZE) {
            context.controller.abort();
          }
        },
      }),
      content,
    );
    expect(result).toEqual({ state: "stopped" });
    expect(events.progress).toEqual([BLOCK_SIZE]);
    expect(events.writes).toHaveLength(1);
    expect(io.closed).toContain(300);
    expect(sourceClosed).toBe(true);
  });

  it("reports source_changed when the source descriptor becomes unreadable", async () => {
    const { result, io, sourceClosed } = await runReceiverCase((context) => ({
      beforeBlockRead: () => {
        closeSync(context.sourceFd);
      },
    }));
    expect(result).toEqual({
      state: "failed",
      reason: "source_changed",
      security: false,
    });
    expect(lastOutcome(io)).toMatchObject({ outcome: "failed", reason: "source_changed" });
    expect(io.closed).toContain(300);
    expect(sourceClosed).toBe(true);
  });

  it("reports source_changed when the final stat cannot be read", async () => {
    const { result, io, sourceClosed } = await runReceiverCase((context) => ({
      reportProgress: async (offset) => {
        context.events.progressReports.push(offset);
        closeSync(context.sourceFd);
      },
    }));
    expect(result).toEqual({
      state: "failed",
      reason: "source_changed",
      security: false,
    });
    expect(lastOutcome(io)).toMatchObject({ outcome: "failed", reason: "source_changed" });
    expect(sourceClosed).toBe(true);
  });

  it("reports source_changed when the final stat identity differs", async () => {
    const { result, io, fixture, sourceClosed } = await runReceiverCase((context) => ({
      reportProgress: async (offset) => {
        context.events.progressReports.push(offset);
        writeFileSync(
          context.fixture.path,
          Buffer.alloc(context.fixture.content.length + 1, 0x5a),
        );
      },
    }));
    expect(result).toEqual({
      state: "failed",
      reason: "source_changed",
      security: false,
    });
    expect(lastOutcome(io)).toMatchObject({ outcome: "failed", reason: "source_changed" });
    expect(fixture.content.length).toBeGreaterThan(0);
    expect(sourceClosed).toBe(true);
  });

  it("stops when the sealed path wins before the acknowledgement", async () => {
    const { result, events, sourceClosed } = await runReceiverCase((context) => ({
      claimDirect: () => {
        context.events.claims += 1;
        return false;
      },
    }));
    expect(result).toEqual({ state: "stopped" });
    expect(events.claims).toBe(1);
    expect(events.writes).toHaveLength(0);
    expect(sourceClosed).toBe(true);
  });

  it("completes a valid copy and sends its outcome", async () => {
    const { result, events, io, fixture, sourceClosed } = await runReceiverCase((context) => {
      context.io.closeHook = () => {
        throw errnoError("EBADF");
      };
    });
    expect(result).toEqual({ state: "completed", localPath: "/published" });
    expect(events.finishes).toBe(1);
    expect(events.transfers).toBe(1);
    expect(events.reports).toEqual([]);
    expect(events.writes).toHaveLength(1);
    expect(events.writes[0]!.data.equals(fixture.content)).toBe(true);
    expect(events.progress).toEqual([fixture.content.length]);
    expect(events.progressReports).toEqual([fixture.content.length]);
    expect(io.sent).toHaveLength(3);
    expect(decodeSent(io.sent[0]!.data).msg).toMatchObject({
      case: "progress",
      value: { verifiedOffset: 0n },
    });
    expect(lastOutcome(io)).toEqual({
      outcome: "completed",
      reason: "",
      bytes: fixture.content.length,
    });
    expect(io.closed).toContain(300);
    expect(sourceClosed).toBe(true);
  });

  for (const testCase of [
    {
      name: "cancelled",
      make: () => new ConnectError("ended", ConnectCode.Canceled),
      result: { state: "cancelled" },
      outcome: "cancelled",
    },
    {
      name: "expired",
      make: () => new ConnectError("ended", ConnectCode.DeadlineExceeded),
      result: { state: "expired" },
      outcome: "expired",
    },
    {
      name: "connection_lost",
      make: () => ErrorStatus(ErrorCode.CONNECTION_LOST, "ended"),
      result: {
        state: "failed",
        reason: "connection_lost",
        security: false,
        silent: true,
      },
      outcome: "failed",
    },
  ]) {
    it(`handles a Broker report ending ${testCase.name}`, async () => {
      const { result, io, sourceClosed } = await runReceiverCase(() => ({
        reportProgress: async () => {
          throw testCase.make();
        },
      }));
      expect(result).toEqual(testCase.result);
      expect(lastOutcome(io)).toMatchObject({ outcome: testCase.outcome });
      expect(io.closed).toContain(300);
      expect(sourceClosed).toBe(true);
    });
  }

  it("stops when the adapter closes while reporting progress", async () => {
    const { result, io, sourceClosed } = await runReceiverCase((context) => ({
      reportProgress: async () => {
        context.state.closed = true;
        throw new Error("closed");
      },
    }));
    expect(result).toEqual({ state: "stopped" });
    expect(lastOutcome(io)).toEqual({});
    expect(io.closed).toContain(300);
    expect(sourceClosed).toBe(true);
  });
});

interface SenderEvents {
  transfers: number;
  progress: number[];
  sourceCalls: number;
  releases: number;
}

interface SenderContext {
  io: ScriptedIo;
  state: DirectState;
  controller: AbortController;
  events: SenderEvents;
  readonly offerId: string;
}

async function runSenderCase(configure?: (context: SenderContext) => Partial<DirectSendOptions> | void) {
  const io = new ScriptedIo();
  const token = randomBytes(32);
  const state: DirectState = {
    io,
    token,
    socketPath: "/virtual/s",
    socketDir: "",
    closed: false,
    abort: new AbortController(),
  };
  const controller = new AbortController();
  const events: SenderEvents = { transfers: 0, progress: [], sourceCalls: 0, releases: 0 };
  const offerId = "offer-1";
  io.connectSteps = [{ fd: 201, uid: process.geteuid!() }];
  const source = {
    directSource: (id: string, value: Uint8Array) => {
      events.sourceCalls += 1;
      return {
        message: create(DirectCopySourceSchema, {
          offerId: id,
          token: new Uint8Array(value),
          size: 10n,
          sha256: "ab".repeat(32),
          blockSha256: [],
        }),
        fd: 42,
      };
    },
    releaseDirect: () => {
      events.releases += 1;
    },
  } as unknown as Source;
  const base: DirectSendOptions = {
    offerId,
    size: 10,
    direct: state,
    source,
    signal: controller.signal,
    onTransferring: () => {
      events.transfers += 1;
    },
    onProgress: (acknowledged) => {
      events.progress.push(acknowledged);
    },
  };
  const context: SenderContext = { io, state, controller, events, offerId };
  const patch = configure?.(context) ?? {};
  const result = await runDirectSender({ ...base, ...patch });
  return { result, events, io, state };
}

describe("runDirectSender handshake and outcome paths", () => {
  it("returns cancelled when already stopped before connecting", async () => {
    const { result, events, io } = await runSenderCase((context) => {
      context.controller.abort();
      context.io.connectSteps = [];
    });
    expect(result).toEqual({ state: "cancelled" });
    expect(events.sourceCalls).toBe(0);
    expect(io.closed).toEqual([]);
  });

  it("falls back when connecting fails", async () => {
    const { result, events, io } = await runSenderCase((context) => {
      context.io.connectSteps = [{ error: errnoError("ENOENT") }];
    });
    expect(result).toEqual({ state: "fallback" });
    expect(events.sourceCalls).toBe(0);
    expect(io.closed).toEqual([]);
  });

  it("returns cancelled when stopped during connect", async () => {
    const { result, events } = await runSenderCase((context) => {
      context.io.connectSteps = [
        {
          error: errnoError("ECANCELED"),
          before: () => context.controller.abort(),
        },
      ];
    });
    expect(result).toEqual({ state: "cancelled" });
    expect(events.sourceCalls).toBe(0);
  });

  it("returns cancelled when stopped after connecting before sending the source", async () => {
    const { result, events, io } = await runSenderCase((context) => {
      context.io.connect = async () => {
        context.controller.abort();
        return { fd: 201, uid: process.geteuid!() };
      };
    });
    expect(result).toEqual({ state: "cancelled" });
    expect(events.sourceCalls).toBe(0);
    expect(io.closed).toEqual([201]);
  });

  it("releases the source descriptor after sending or failing to send the source", async () => {
    const sent = await runSenderCase((context) => {
      context.io.recvSteps = [
        { data: progressPayload(0), fd: -1 },
        { data: outcomePayload("completed", "", 10n), fd: -1 },
      ];
    });
    expect(sent.result).toEqual({ state: "completed", bytes: 10 });
    expect(sent.events.releases).toBe(1);
    const failed = await runSenderCase((context) => {
      context.io.sendHook = () => {
        throw errnoError("EPIPE");
      };
    });
    expect(failed.result).toEqual({ state: "fallback" });
    expect(failed.events.releases).toBe(1);
  });

  it("falls back when the server runs under another uid", async () => {
    const { result, events, io } = await runSenderCase((context) => {
      context.io.connectSteps = [{ fd: 201, uid: process.geteuid!() + 1 }];
    });
    expect(result).toEqual({ state: "fallback" });
    expect(events.sourceCalls).toBe(0);
    expect(io.closed).toEqual([201]);
  });

  it("falls back when the source cannot be described", async () => {
    const { result, io } = await runSenderCase(() => ({
      source: {
        directSource: () => {
          throw new Error("source closed");
        },
      } as unknown as Source,
    }));
    expect(result).toEqual({ state: "fallback" });
    expect(io.closed).toEqual([201]);
  });

  it("falls back when sending the source frame fails", async () => {
    const { result, io } = await runSenderCase((context) => {
      context.io.sendHook = () => {
        throw errnoError("EPIPE");
      };
    });
    expect(result).toEqual({ state: "fallback" });
    expect(io.closed).toEqual([201]);
  });

  it("returns cancelled when stopped while sending the source frame", async () => {
    const { result, io } = await runSenderCase((context) => {
      context.io.sendHook = () => {
        context.controller.abort();
        throw errnoError("EPIPE");
      };
    });
    expect(result).toEqual({ state: "cancelled" });
    expect(io.closed).toEqual([201]);
  });

  it("returns cancelled when stopped after sending the source frame", async () => {
    const { result, io } = await runSenderCase((context) => {
      context.io.sendHook = () => {
        context.controller.abort();
      };
    });
    expect(result).toEqual({ state: "cancelled" });
    expect(io.closed).toEqual([201]);
  });

  it("falls back when the receiver closes before acknowledging", async () => {
    const { result, events, io } = await runSenderCase((context) => {
      context.io.recvSteps = [{ error: errnoError("ECONNRESET") }];
    });
    expect(result).toEqual({ state: "fallback" });
    expect(events.transfers).toBe(0);
    expect(io.closed).toEqual([201]);
  });

  it("fails the transfer when the receiver closes after acknowledging", async () => {
    const { result, events, io } = await runSenderCase((context) => {
      context.io.recvSteps = [
        { data: progressPayload(0), fd: -1 },
        { error: errnoError("ECONNRESET") },
      ];
    });
    expect(result).toEqual({ state: "failed", reason: "connection_lost" });
    expect(events.transfers).toBe(1);
    expect(events.progress).toEqual([0]);
    expect(io.closed).toEqual([201]);
  });

  it("returns cancelled when stopped during a receive error after acknowledging", async () => {
    const { result, io } = await runSenderCase((context) => {
      context.io.recvSteps = [
        { data: progressPayload(0), fd: -1 },
        {
          error: errnoError("ECONNRESET"),
          before: () => context.controller.abort(),
        },
      ];
    });
    expect(result).toEqual({ state: "cancelled" });
    expect(io.closed).toEqual([201]);
  });

  it("falls back on a malformed frame before acknowledging", async () => {
    const { result, io } = await runSenderCase((context) => {
      context.io.recvSteps = [{ data: Buffer.from([0x07]), fd: -1 }];
    });
    expect(result).toEqual({ state: "fallback" });
    expect(io.closed).toEqual([201]);
  });

  it("fails with protocol_error on a malformed frame after acknowledging", async () => {
    const { result, io } = await runSenderCase((context) => {
      context.io.recvSteps = [
        { data: progressPayload(0), fd: -1 },
        { data: Buffer.from([0x07]), fd: -1 },
      ];
    });
    expect(result).toEqual({ state: "failed", reason: "protocol_error" });
    expect(io.closed).toEqual([201]);
  });

  it("handles timeouts, received descriptors, progress and a zero-byte completion", async () => {
    const dir = await mkdtemp(join(tmpdir(), "peers-sender-fd-"));
    cleanups.push(() => rm(dir, { recursive: true, force: true }));
    const receivedPath = join(dir, "received.bin");
    writeFileSync(receivedPath, "x");
    const receivedFd = openSync(receivedPath, "r");
    const { result, events, io, state } = await runSenderCase((context) => {
      context.io.closeHook = () => {
        throw errnoError("EBADF");
      };
      context.io.recvSteps = [
        null,
        { data: progressPayload(0), fd: receivedFd },
        { data: progressPayload(10), fd: -1 },
        { data: outcomePayload("completed", "", 0n), fd: -1 },
      ];
    });
    expect(result).toEqual({ state: "completed", bytes: 10 });
    expect(events.transfers).toBe(1);
    expect(events.progress).toEqual([0, 10]);
    expect(io.closed).toEqual([201]);
    expect(state.connFd).toBeUndefined();
    expect(() => closeSync(receivedFd)).toThrow();
  });

  for (const offset of [11n, 10n ** 18n]) {
    it(`fails with protocol_error on an invalid progress offset ${String(offset)}`, async () => {
      const { result, events, io } = await runSenderCase((context) => {
        context.io.recvSteps = [{ data: progressPayload(offset), fd: -1 }];
      });
      expect(result).toEqual({ state: "failed", reason: "protocol_error" });
      expect(events.transfers).toBe(1);
      expect(io.closed).toEqual([201]);
    });
  }

  it("falls back when an outcome arrives before acknowledgment", async () => {
    const { result, io } = await runSenderCase((context) => {
      context.io.recvSteps = [{ data: outcomePayload("completed", "", 10n), fd: -1 }];
    });
    expect(result).toEqual({ state: "fallback" });
    expect(io.closed).toEqual([201]);
  });

  for (const testCase of [
    {
      outcome: "failed",
      reason: "checksum_mismatch",
      expected: { state: "failed", reason: "checksum_mismatch" },
    },
    { outcome: "cancelled", reason: "", expected: { state: "cancelled" } },
    { outcome: "expired", reason: "", expected: { state: "expired" } },
    { outcome: "unknown", reason: "", expected: { state: "failed", reason: "protocol_error" } },
  ]) {
    it(`maps receiver outcome ${testCase.outcome}`, async () => {
      const { result, io } = await runSenderCase((context) => {
        context.io.recvSteps = [
          { data: progressPayload(0), fd: -1 },
          { data: outcomePayload(testCase.outcome, testCase.reason), fd: -1 },
        ];
      });
      expect(result).toEqual(testCase.expected);
      expect(io.closed).toEqual([201]);
    });
  }

  for (const acknowledged of [false, true]) {
    it(`handles an unknown message ${acknowledged ? "after" : "before"} acknowledgment`, async () => {
      const { result, io } = await runSenderCase((context) => {
        context.io.recvSteps = [
          ...(acknowledged ? [{ data: progressPayload(0), fd: -1 }] : []),
          { data: emptyPayload(), fd: -1 },
        ];
      });
      expect(result).toEqual(
        acknowledged
          ? { state: "failed", reason: "protocol_error" }
          : { state: "fallback" },
      );
      expect(io.closed).toEqual([201]);
    });
  }
});
