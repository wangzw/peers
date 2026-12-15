import { createHash, randomBytes } from "node:crypto";
import { closeSync, fstatSync, openSync } from "node:fs";
import net from "node:net";

import { createClient, ConnectError, Code as ConnectCode, type Client } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  ErrorCode,
  Local,
  TransferPath,
  type TransferDown,
  type TransferUp,
} from "../../src/gen/pkg/peers/localpb/local_pb.js";
import {
  FakeBroker,
  ErrorStatus,
  transferSplice,
} from "../../src/testing.js";
import {
  channelOpener,
  runReceiver,
  runSender,
  STREAM_QUEUE_CAPACITY,
  type ChannelStream,
} from "../../src/transfer/channel.js";
import type { LocalClient } from "../../src/localclient/connector.js";
import {
  BLOCK_SIZE,
  MAX_DATA_RECORD,
  ackLimit,
  marshalRecord,
  unmarshalBody,
  unmarshalRecord,
} from "../../src/transfer/records.js";
import { nativeDirectFunctions, type DirectFrame, type DirectFunctions } from "../../src/native.js";
import { DirectHandoffBroker, type DirectHandoffOptions } from "./support.js";
import { MAX_TIMEOUT_MS } from "../../src/transfer/timers.js";
import { SealSession, agreeSecret, ephemeralKeyPair, publicKeyOf } from "../../src/transfer/seal.js";
import {
  DIRECTION_RECEIVER_TO_SENDER,
  DIRECTION_SENDER_TO_RECEIVER,
  aeadOpen,
  aeadSeal,
  deriveSealKey,
  sealAAD,
  sealNonce,
} from "../../src/transfer/seal.js";

vi.mock("node:crypto", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:crypto")>();
  return { ...actual, timingSafeEqual: vi.fn(actual.timingSafeEqual) };
});

vi.mock("../../src/transfer/records.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../src/transfer/records.js")>();
  return { ...actual, byteCapExceeded: vi.fn(actual.byteCapExceeded) };
});

const OFFER_ID = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47";

function clientFor(socketPath: string): Client<typeof Local> {
  const transport = createGrpcTransport({
    baseUrl: "http://localhost",
    nodeOptions: { createConnection: () => net.connect(socketPath) },
  });
  return createClient(Local, transport);
}

function opener(client: Client<typeof Local>, agentId: string) {
  return channelOpener(() => client, () => agentId);
}

let brokers: FakeBroker[] = [];
let handoffs: DirectHandoffBroker[] = [];
afterEach(async () => {
  for (const broker of brokers) {
    await broker.close();
  }
  brokers = [];
  for (const handoff of handoffs) {
    await handoff.close();
  }
  handoffs = [];
});

async function waitUntil(
  condition: () => boolean,
  what: string,
  timeoutMs = 5000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`${what} did not become true`);
    }
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}

async function directPair(
  options: Partial<DirectHandoffOptions> = {},
  directTransport = true,
  clientOptions: {
    senderIo?: DirectFunctions;
    receiverIo?: DirectFunctions;
    senderHandoffStepTimeoutMs?: number;
  } = {},
): Promise<{
  senderOpen: ReturnType<typeof opener>;
  receiverOpen: ReturnType<typeof opener>;
  senderPublic: Uint8Array;
  receiverPrivate: Uint8Array;
  senderSecret: Uint8Array;
  token: Uint8Array;
  handoff: DirectHandoffBroker;
}> {
  const handoff = await DirectHandoffBroker.start({
    ...options,
    roleOf:
      options.roleOf ??
      ((open) => (open.agentId === "sender" ? "sender" : "receiver")),
  });
  handoffs.push(handoff);
  const broker = await FakeBroker.start({ transfer: handoff.handler });
  brokers.push(broker);
  const client = clientFor(broker.socketPath);
  const senderKey = ephemeralKeyPair();
  const receiverKey = ephemeralKeyPair();
  const senderSecret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
  return {
    senderOpen: channelOpener(() => client, () => "sender", {
      directTransport,
      ...(clientOptions.senderIo === undefined ? {} : { io: clientOptions.senderIo }),
      ...(clientOptions.senderHandoffStepTimeoutMs === undefined
        ? {}
        : { handoffStepTimeoutMs: clientOptions.senderHandoffStepTimeoutMs }),
    }),
    receiverOpen: channelOpener(() => client, () => "receiver", {
      directTransport,
      ...(clientOptions.receiverIo === undefined ? {} : { io: clientOptions.receiverIo }),
    }),
    senderPublic: senderKey.publicKey,
    receiverPrivate: receiverKey.privateKey,
    senderSecret,
    token: randomBytes(32),
    handoff,
  };
}

async function pair(): Promise<{
  senderOpen: ReturnType<typeof opener>;
  receiverOpen: ReturnType<typeof opener>;
  senderPublic: Uint8Array;
  receiverPrivate: Uint8Array;
  senderSecret: Uint8Array;
  token: Uint8Array;
  close(): Promise<void>;
}> {
  const broker = await FakeBroker.start({ transfer: transferSplice() });
  brokers.push(broker);
  const client = clientFor(broker.socketPath);
  const senderKey = ephemeralKeyPair();
  const receiverKey = ephemeralKeyPair();
  const senderSecret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
  return {
    senderOpen: opener(client, "sender"),
    receiverOpen: opener(client, "receiver"),
    senderPublic: senderKey.publicKey,
    receiverPrivate: receiverKey.privateKey,
    senderSecret,
    token: randomBytes(32),
    close: () => Promise.resolve(),
  };
}

describe("a channel transfer over Transfer streams", () => {
  it("carries a few blocks and a partial block end to end", async () => {
    const context = await pair();
    try {
      const bytes = new Uint8Array(2 * BLOCK_SIZE + 1000);
      for (let i = 0; i < bytes.length; i += 1) {
        bytes[i] = i % 251;
      }
      const expected = createHash("sha256").update(bytes).digest("hex");
      const part = new Uint8Array(bytes.length);
      let verified = 0;
      const sender = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: bytes.length,
        token: context.token,
        secret: context.senderSecret,
        open: context.senderOpen,
        signal: new AbortController().signal,
        readBlock(offset, buffer) {
          const count = Math.min(buffer.length, bytes.length - offset);
          buffer.set(bytes.subarray(offset, offset + count));
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress() {},
      });
      const receiver = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: bytes.length,
        sha256: expected,
        token: context.token,
        privateKey: context.receiverPrivate,
        senderPublic: context.senderPublic,
        open: context.receiverOpen,
        signal: new AbortController().signal,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        verified: () => verified,
        writeAt(offset, data) {
          part.set(data, offset);
          verified = offset + data.length;
        },
        finish() {
          expect(createHash("sha256").update(part).digest("hex")).toBe(expected);
          return "/tmp/received";
        },
        report() {},
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      const [sent, received] = await Promise.all([sender, receiver]);
      expect(sent.state).toBe("completed");
      expect(received.state).toBe("completed");
      expect(verified).toBe(bytes.length);
    } finally {
      await context.close();
    }
  });
});

async function senderAgainst(
  ending: ConnectError,
  options: { clockStep?: number; resumeWindowMs?: number } = {},
): Promise<Awaited<ReturnType<typeof runSender>>> {
  const broker = await FakeBroker.start({
    // eslint-disable-next-line require-yield
    transfer: async function* () {
      throw ending;
    },
  });
  brokers.push(broker);
  const client = clientFor(broker.socketPath);
  let clock = 0;
  return runSender({
    offerId: OFFER_ID,
    peer: "receiver",
    size: 10,
    token: randomBytes(32),
    secret: new Uint8Array(32).fill(1),
    open: opener(client, "sender"),
    signal: new AbortController().signal,
    readBlock() {
      return 0;
    },
    unchanged: () => true,
    now: () => (clock += options.clockStep ?? 0),
    resumeWindowMs: options.resumeWindowMs ?? 5000,
    stallTimeoutMs: 5000,
    onTransferring() {},
    onProgress() {},
  });
}

describe("the stream endings", () => {
  it("ends cancelled on Canceled", async () => {
    const outcome = await senderAgainst(new ConnectError("cancelled", ConnectCode.Canceled));
    expect(outcome).toEqual({ state: "cancelled" });
  });

  it("ends expired on DeadlineExceeded", async () => {
    const outcome = await senderAgainst(
      new ConnectError("expired", ConnectCode.DeadlineExceeded),
    );
    expect(outcome).toEqual({ state: "expired" });
  });

  it("fails connection_lost on Unavailable after the resume window", async () => {
    const outcome = await senderAgainst(
      new ConnectError("the other side ended", ConnectCode.Unavailable),
      { clockStep: 10, resumeWindowMs: 1 },
    );
    expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
  });

  it("fails connection_lost on a refused stream", async () => {
    const outcome = await senderAgainst(
      new ConnectError("refused", ConnectCode.FailedPrecondition),
    );
    expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
  });

  it("fails protocol_error on an invalid message", async () => {
    const outcome = await senderAgainst(
      new ConnectError("malformed", ConnectCode.InvalidArgument),
    );
    expect(outcome).toEqual({ state: "failed", reason: "protocol_error" });
  });
});


describe("a rule breach a test peer drives", () => {
  it("ends size_mismatch on an oversized Data and writes nothing", async () => {
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    let writes = 0;
    const broker = await FakeBroker.start({
      transfer: async function* (requests) {
        const iterator = requests[Symbol.asyncIterator]();
        await iterator.next();
        yield { msg: { case: "opened", value: { path: TransferPath.LOCAL } } };
        const startNonce = randomBytes(16);
        yield {
          msg: {
            case: "record",
            value: marshalRecord({
              record: {
                case: "start",
                value: { offerId: OFFER_ID, token, nonce: startNonce },
              },
            }),
          },
        };
        const ready = await iterator.next();
        if (ready.done || ready.value.msg.case !== "record") {
          return;
        }
        const readyRecord = unmarshalRecord(ready.value.msg.value);
        if (readyRecord.record.case !== "ready") {
          return;
        }
        const secret = agreeSecret(senderKey.privateKey, publicKeyOf(receiverKey.privateKey));
        const session = new SealSession(
          secret,
          OFFER_ID,
          startNonce,
          readyRecord.record.value.nonce,
          true,
        );
        const data = session.sealBody({
          body: {
            case: "data",
            value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) },
          },
        });
        yield {
          msg: {
            case: "record",
            value: marshalRecord({ record: { case: "sealed", value: data } }),
          },
        };
      },
    });
    brokers.push(broker);
    const client = clientFor(broker.socketPath);
    const outcome = await runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 10,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: opener(client, "receiver"),
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {
        writes += 1;
      },
      finish() {
        throw new Error("the receiver must not finish");
      },
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    expect(outcome).toEqual({ state: "failed", reason: "size_mismatch" });
    expect(writes).toBe(0);
  });
});

interface ScriptedStream {
  readonly stream: ChannelStream;
  readonly sent: Uint8Array[];
  opened(): void;
  record(bytes: Uint8Array): void;
  end(error?: unknown): void;
  closed(): boolean;
}

function scripted(): ScriptedStream {
  const sent: Uint8Array[] = [];
  const queue: TransferDown[] = [];
  const waiters: { resolve(value: TransferDown): void; reject(error: unknown): void }[] = [];
  let ended = false;
  let failure: unknown;
  let closed = false;
  const deliver = (down: TransferDown): void => {
    const waiter = waiters.shift();
    if (waiter === undefined) {
      queue.push(down);
    } else {
      waiter.resolve(down);
    }
  };
  return {
    stream: {
      sendRecord(record: Uint8Array): void | Promise<void> {
        if (failure !== undefined) {
          return Promise.reject(failure);
        }
        if (ended) {
          return Promise.reject(
            new ConnectError("the Transfer stream ended", ConnectCode.Unavailable),
          );
        }
        sent.push(record);
        return;
      },
      next(): Promise<TransferDown> {
        const down = queue.shift();
        if (down !== undefined) {
          return Promise.resolve(down);
        }
        if (failure !== undefined) {
          return Promise.reject(failure);
        }
        if (ended) {
          return Promise.resolve({
            msg: { case: undefined },
          } as unknown as TransferDown);
        }
        return new Promise((resolve, reject) => waiters.push({ resolve, reject }));
      },
      poll(): TransferDown | undefined {
        const down = queue.shift();
        if (down !== undefined) {
          return down;
        }
        if (failure !== undefined) {
          throw failure;
        }
        if (ended) {
          throw new ConnectError("the Transfer stream ended", ConnectCode.Unavailable);
        }
        return undefined;
      },
      close(): void {
        closed = true;
      },
    },
    sent,
    opened(): void {
      deliver({
        msg: { case: "opened", value: { path: TransferPath.LOCAL } },
      } as unknown as TransferDown);
    },
    record(bytes: Uint8Array): void {
      deliver({
        msg: { case: "record", value: bytes },
      } as unknown as TransferDown);
    },
    end(error?: unknown): void {
      ended = true;
      failure = error;
      for (const waiter of waiters.splice(0)) {
        if (error === undefined) {
          waiter.resolve({ msg: { case: undefined } } as unknown as TransferDown);
        } else {
          waiter.reject(error);
        }
      }
    },
    closed(): boolean {
      return closed;
    },
  };
}

function startRecord(sent: Uint8Array): { nonce: Uint8Array; token: Uint8Array } {
  const parsed = unmarshalRecord(sent);
  if (parsed.record.case !== "start") {
    throw new Error("the first record is not a Start");
  }
  return { nonce: parsed.record.value.nonce, token: parsed.record.value.token };
}

describe("a scripted receiver peer", () => {
  const receiverKey = ephemeralKeyPair();
  const senderKey = ephemeralKeyPair();

  function run(
    handle: (s: ScriptedStream) => void,
    options: { token?: Uint8Array; size?: number; stall?: number } = {},
  ) {
    const s = scripted();
    const token = options.token ?? randomBytes(32);
    const reports: string[] = [];
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: options.size ?? 100,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: options.stall ?? 5000,
      verified: () => 0,
      writeAt() {},
      finish() {
        throw new Error("must not finish");
      },
      report(kind) {
        reports.push(kind);
      },
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    handle(s);
    return { promise, reports, sent: s.sent };
  }

  it("rejects a token never issued", async () => {
    const { promise, reports } = run((s) => {
      s.record(
        marshalRecord({
          record: {
            case: "start",
            value: { offerId: OFFER_ID, token: randomBytes(32), nonce: randomBytes(16) },
          },
        }),
      );
    });
    expect(await promise).toEqual({ state: "failed", reason: "token_rejected" });
    expect(reports).toEqual(["token_rejected"]);
  });

  it("rejects a Start for another offer", async () => {
    const { promise } = run((s) => {
      s.record(
        marshalRecord({
          record: {
            case: "start",
            value: {
              offerId: "11111111-1111-4111-8111-111111111111",
              token: randomBytes(32),
              nonce: randomBytes(16),
            },
          },
        }),
      );
    });
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("ends on a clear Abort before the keys exist", async () => {
    const { promise } = run((s) => {
      s.record(
        marshalRecord({ record: { case: "abort", value: { reason: "token_rejected", detail: "" } } }),
      );
    });
    expect(await promise).toEqual({ state: "aborted", reason: "token_rejected" });
  });

  it("rejects an unauthenticated sealed body after Start", async () => {
    const token = randomBytes(32);
    const { promise } = run(
      (s) => {
        s.record(
          marshalRecord({
            record: {
              case: "start",
              value: { offerId: OFFER_ID, token, nonce: randomBytes(16) },
            },
          }),
        );
        s.record(
          marshalRecord({ record: { case: "sealed", value: new Uint8Array(40).fill(7) } }),
        );
      },
      { token },
    );
    expect(await promise).toEqual({ state: "failed", reason: "checksum_mismatch" });
  });

  it("rejects a sealed record before Start", async () => {
    const { promise } = run((s) => {
      s.record(
        marshalRecord({ record: { case: "sealed", value: new Uint8Array(40).fill(7) } }),
      );
    });
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("rejects a second Start on one connection", async () => {
    const token = randomBytes(32);
    const { promise } = run(
      (s) => {
        const start = marshalRecord({
          record: { case: "start", value: { offerId: OFFER_ID, token, nonce: randomBytes(16) } },
        });
        s.record(start);
        s.record(start);
      },
      { token },
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("rejects a Start whose nonce is not 16 bytes", async () => {
    const token = randomBytes(32);
    const { promise } = run(
      (s) => {
        s.record(
          marshalRecord({
            record: {
              case: "start",
              value: { offerId: OFFER_ID, token, nonce: new Uint8Array(8) },
            },
          }),
        );
      },
      { token },
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("ends connection_lost when an open stream stalls", async () => {
    const { promise } = run(() => {}, { stall: 50 });
    expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
  });

  it("rejects a stream that ends before any record", async () => {
    const { promise } = run((s) => {
      s.end();
    });
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("rejects a downstream message that is not a record", async () => {
    const { promise } = run((s) => {
      s.opened();
    });
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("rejects a record whose bytes do not parse", async () => {
    const { promise } = run((s) => {
      s.record(new Uint8Array([0xff, 0xff, 0xff, 0xff]));
    });
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("rejects a Start whose token has another length", async () => {
    const { promise } = run(
      (s) => {
        s.record(
          marshalRecord({
            record: {
              case: "start",
              value: {
                offerId: OFFER_ID,
                token: new Uint8Array(31),
                nonce: new Uint8Array(16),
              },
            },
          }),
        );
      },
      { token: randomBytes(32) },
    );
    expect(await promise).toEqual({ state: "failed", reason: "token_rejected" });
  });
});

describe("a scripted sender peer", () => {
  async function setup(options: {
    size?: number;
    unchanged?: () => boolean;
    clock?: () => number;
    readBlock?: (offset: number, buffer: Uint8Array) => number;
    stall?: number;
    resumeWindow?: number;
  } = {}) {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const size = options.size ?? 10;
    const source = new Uint8Array(size);
    for (let i = 0; i < size; i += 1) {
      source[i] = i % 251;
    }
    const readBlock =
      options.readBlock ??
      ((offset: number, buffer: Uint8Array): number => {
        const count = Math.min(buffer.length, size - offset);
        buffer.set(source.subarray(offset, offset + count));
        return count;
      });
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock,
      unchanged: options.unchanged ?? (() => true),
      now: options.clock ?? (() => 0),
      resumeWindowMs: options.resumeWindow ?? 5000,
      stallTimeoutMs: options.stall ?? 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 5; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    const ready = (offset: bigint): void => {
      const resume = session.sealBody({ body: { case: "resume", value: { offset } } });
      s.record(marshalRecord({ record: { case: "ready", value: { nonce: readyNonce, resume } } }));
    };
    return { s, promise, session, ready };
  }

  it("fails source_changed when the file changed before End", async () => {
    let calls = 0;
    const { promise, ready } = await setup({
      unchanged: () => {
        calls += 1;
        return calls <= 1;
      },
    });
    ready(0n);
    expect(await promise).toEqual({ state: "failed", reason: "source_changed" });
  });

  it("fails protocol_error on an out-of-rule Ready offset", async () => {
    const { promise, ready } = await setup({ size: 100 });
    ready(50n);
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("fails protocol_error on an Ack past what was sent", async () => {
    const { promise, ready, session, s } = await setup({ size: 0 });
    ready(0n);
    for (let i = 0; i < 5; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const ack = session.sealBody({ body: { case: "ack", value: { offset: 1n } } });
    s.record(marshalRecord({ record: { case: "sealed", value: ack } }));
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("fails protocol_error on a sealed Abort with a reason outside the set", async () => {
    const { promise, ready, session, s } = await setup({ size: 0 });
    ready(0n);
    for (let i = 0; i < 5; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const abort = session.sealBody({
      body: { case: "abort", value: { reason: "bogus", detail: "" } },
    });
    s.record(marshalRecord({ record: { case: "sealed", value: abort } }));
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("completes when the receiver confirms with Done", async () => {
    const { promise, ready, session, s } = await setup({ size: 0 });
    ready(0n);
    for (let i = 0; i < 5; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const done = session.sealBody({ body: { case: "done", value: {} } });
    s.record(marshalRecord({ record: { case: "sealed", value: done } }));
    expect(await promise).toEqual({ state: "completed", localPath: "" });
  });

  it("accepts an Ack that moves the acknowledged offset", async () => {
    const { promise, ready, session, s } = await setup({ size: BLOCK_SIZE });
    ready(0n);
    for (let i = 0; i < 5; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const ack = session.sealBody({
      body: { case: "ack", value: { offset: BigInt(BLOCK_SIZE) } },
    });
    s.record(marshalRecord({ record: { case: "sealed", value: ack } }));
    const done = session.sealBody({ body: { case: "done", value: {} } });
    s.record(marshalRecord({ record: { case: "sealed", value: done } }));
    expect(await promise).toEqual({ state: "completed", localPath: "" });
  });

  it("ends failed on a clear Abort instead of Ready", async () => {
    const s = scripted();
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock() {
        return 0;
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 5; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    s.record(
      marshalRecord({ record: { case: "abort", value: { reason: "token_rejected", detail: "" } } }),
    );
    expect(await promise).toEqual({ state: "aborted", reason: "token_rejected" });
  });

  it("fails protocol_error when Ready carries no Resume", async () => {
    const { promise, session, s } = await setup({ size: 0 });
    const notResume = session.sealBody({ body: { case: "ack", value: { offset: 0n } } });
    s.record(
      marshalRecord({
        record: { case: "ready", value: { nonce: randomBytes(16), resume: notResume } },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("fails source_changed when the file changed before Start", async () => {
    const s = scripted();
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 10,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock() {
        return 0;
      },
      unchanged: () => false,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    expect(await promise).toEqual({ state: "failed", reason: "source_changed" });
  });

  it("fails connection_lost when a read block exceeds the data allowance", async () => {
    const { promise, ready } = await setup({
      size: 10,
      readBlock: () => 100 * 1024 * 1024,
    });
    ready(0n);
    expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
  });

  it("fails connection_lost when the stream stalls after End", async () => {
    const { promise, ready } = await setup({ size: 0, stall: 50 });
    ready(0n);
    expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
  });

  it("fails protocol_error when the answer after Start is not a record", async () => {
    const { promise, s } = await setup({ size: 0 });
    s.end();
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("fails protocol_error on a record that is neither Ready nor Abort", async () => {
    const { promise, s } = await setup({ size: 0 });
    s.record(marshalRecord({ record: { case: "sealed", value: new Uint8Array(40) } }));
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("fails protocol_error on a clear Abort with a reason outside the set", async () => {
    const { promise, s } = await setup({ size: 0 });
    s.record(
      marshalRecord({ record: { case: "abort", value: { reason: "bogus", detail: "" } } }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });
});


describe("the production opener", () => {
  it("opens a pair, carries a record and closes", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const openA = channelOpener(() => client, () => "a");
    const openB = channelOpener(() => client, () => "b");
    const [a, b] = await Promise.all([
      openA(OFFER_ID, "b", new AbortController().signal),
      openB(OFFER_ID, "a", new AbortController().signal),
    ]);
    const record = marshalRecord({ record: { case: "sealed", value: new Uint8Array([1, 2]) } });
    a.sendRecord(record);
    const down = await b.next();
    expect(down.msg.case).toBe("record");
    a.close();
    b.close();
  });

  it("refuses a stream whose first answer is not TransferOpened", async () => {
    const fake = await FakeBroker.start({
      transfer: async function* () {
        yield { msg: { case: "record", value: new Uint8Array([1]) } };
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const open = channelOpener(() => client, () => "a");
    await expect(open(OFFER_ID, "b", new AbortController().signal)).rejects.toThrow(
      "not opened",
    );
  });

  it("throws when the stream ends while reading", async () => {
    const fake = await FakeBroker.start({
      transfer: async function* () {
        yield { msg: { case: "opened", value: { path: TransferPath.LOCAL } } };
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const open = channelOpener(() => client, () => "a");
    const stream = await open(OFFER_ID, "b", new AbortController().signal);
    await expect(stream.next()).rejects.toThrow("ended");
    stream.close();
  });

  it("refuses when no local client is available", async () => {
    const open = channelOpener(() => undefined, () => "a");
    await expect(open(OFFER_ID, "b", new AbortController().signal)).rejects.toMatchObject({
      code: ConnectCode.Unavailable,
    });
  });
});

describe("a sender that reopens a dropped stream", () => {
  it("reopens and completes on the second connection", { timeout: 15_000 }, async () => {
    const first = scripted();
    const second = scripted();
    const streams = [first, second];
    let attempt = 0;
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret,
      open: async () => {
        const stream = streams[attempt]!;
        attempt += 1;
        return stream.stream;
      },
      signal: new AbortController().signal,
      readBlock() {
        return 0;
      },
      unchanged: () => true,
      now: () => Date.now(),
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    const settle = async (): Promise<void> => {
      for (let i = 0; i < 5; i += 1) {
        await new Promise((resolve) => setImmediate(resolve));
      }
    };
    await settle();
    const firstStart = startRecord(first.sent[0]!);
    const firstReadyNonce = randomBytes(16);
    const firstSession = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      firstStart.nonce,
      firstReadyNonce,
      false,
    );
    first.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: firstReadyNonce,
            resume: firstSession.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    await settle();
    first.end(new ConnectError("dropped", ConnectCode.Unavailable));
    await new Promise((resolve) => setTimeout(resolve, 2_500));
    await settle();
    expect(attempt).toBe(2);
    const secondStart = startRecord(second.sent[0]!);
    const secondReadyNonce = randomBytes(16);
    const secondSession = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      secondStart.nonce,
      secondReadyNonce,
      false,
    );
    second.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: secondReadyNonce,
            resume: secondSession.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    await settle();
    second.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: secondSession.sealBody({ body: { case: "done", value: {} } }),
        },
      }),
    );
    expect(await promise).toEqual({ state: "completed", localPath: "" });
  });
});

describe("a receiver that reopens a dropped stream", () => {
  it("resumes from the verified offset and completes", { timeout: 25_000 }, async () => {
    const first = scripted();
    const second = scripted();
    const streams = [first, second];
    let attempt = 0;
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const token = randomBytes(32);
    const size = BLOCK_SIZE + 500;
    const source = new Uint8Array(size);
    for (let i = 0; i < size; i += 1) {
      source[i] = i % 251;
    }
    const part = new Uint8Array(size);
    let verified = 0;
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size,
      sha256: createHash("sha256").update(source).digest("hex"),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => {
        const stream = streams[attempt]!;
        attempt += 1;
        return stream.stream;
      },
      signal: new AbortController().signal,
      now: () => Date.now(),
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => verified,
      writeAt(offset, data) {
        part.set(data, offset);
        verified = offset + data.length;
      },
      finish: () => "/tmp/resumed-recv",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    const settle = async (): Promise<void> => {
      for (let i = 0; i < 5; i += 1) {
        await new Promise((resolve) => setImmediate(resolve));
      }
    };
    const readyNonce = (sent: Uint8Array): { nonce: Uint8Array } => {
      const parsed = unmarshalRecord(sent);
      if (parsed.record.case !== "ready") {
        throw new Error("expected a Ready");
      }
      return { nonce: parsed.record.value.nonce };
    };

    const startNonce1 = randomBytes(16);
    first.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce1 } },
      }),
    );
    await settle();
    const session1 = new SealSession(
      secret,
      OFFER_ID,
      startNonce1,
      readyNonce(first.sent[0]!).nonce,
      true,
    );
    first.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: session1.sealBody({
            body: { case: "data", value: { offset: 0n, data: source.subarray(0, BLOCK_SIZE) } },
          }),
        },
      }),
    );
    await settle();
    expect(verified).toBe(BLOCK_SIZE);
    first.end(new ConnectError("dropped", ConnectCode.Unavailable));

    await new Promise((resolve) => setTimeout(resolve, 2_500));
    await settle();
    expect(attempt).toBe(2);
    const startNonce2 = randomBytes(16);
    second.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce2 } },
      }),
    );
    await settle();
    const session2 = new SealSession(
      secret,
      OFFER_ID,
      startNonce2,
      readyNonce(second.sent[0]!).nonce,
      true,
    );
    const secondReady = unmarshalRecord(second.sent[0]!);
    if (secondReady.record.case !== "ready") {
      throw new Error("expected a second Ready");
    }
    const recvKey = deriveSealKey(
      secret,
      OFFER_ID,
      startNonce2,
      secondReady.record.value.nonce,
      DIRECTION_RECEIVER_TO_SENDER,
    );
    const resumed = unmarshalBody(
      aeadOpen(
        recvKey,
        sealNonce(0),
        secondReady.record.value.resume,
        sealAAD(OFFER_ID, DIRECTION_RECEIVER_TO_SENDER),
      ),
    );
    expect(resumed.body.case).toBe("resume");
    if (resumed.body.case === "resume") {
      expect(Number(resumed.body.value.offset)).toBe(BLOCK_SIZE);
    }
    second.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: session2.sealBody({
            body: {
              case: "data",
              value: { offset: BigInt(BLOCK_SIZE), data: source.subarray(BLOCK_SIZE) },
            },
          }),
        },
      }),
    );
    second.record(
      marshalRecord({
        record: { case: "sealed", value: session2.sealBody({ body: { case: "end", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "completed", localPath: "/tmp/resumed-recv" });
    expect(verified).toBe(size);
    expect(createHash("sha256").update(part).digest("hex")).toBe(
      createHash("sha256").update(source).digest("hex"),
    );
  });
});

describe("a receiver's write and finish failures", () => {
  async function peer(options: {
    size: number;
    verified: () => number;
    writeAt: (offset: number, data: Uint8Array) => void;
    finish: () => string;
  }) {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: options.size,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: options.verified,
      writeAt: options.writeAt,
      finish: options.finish,
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    const settle = async (): Promise<void> => {
      for (let i = 0; i < 5; i += 1) {
        await new Promise((resolve) => setImmediate(resolve));
      }
    };
    const startNonce = randomBytes(16);
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    await settle();
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const session = new SealSession(
      agreeSecret(senderKey.privateKey, receiverKey.publicKey),
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      true,
    );
    return {
      record(body: Parameters<SealSession["sealBody"]>[0]): void {
        s.record(marshalRecord({ record: { case: "sealed", value: session.sealBody(body) } }));
      },
      promise,
    };
  }

  it("maps a write failure to size_mismatch", async () => {
    const { record, promise } = await peer({
      size: BLOCK_SIZE,
      verified: () => 0,
      writeAt() {
        throw Object.assign(new Error("x"), { name: "SizeMismatchError" });
      },
      finish() {
        throw new Error("unused");
      },
    });
    record({
      body: { case: "data", value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) } },
    });
    expect(await promise).toEqual({ state: "failed", reason: "size_mismatch" });
  });

  it("maps a checksum failure at finish to checksum_mismatch", async () => {
    const { record, promise } = await peer({
      size: 0,
      verified: () => 0,
      writeAt() {},
      finish() {
        throw Object.assign(new Error("x"), { name: "ChecksumMismatchError" });
      },
    });
    record({ body: { case: "end", value: {} } });
    expect(await promise).toEqual({ state: "failed", reason: "checksum_mismatch" });
  });

  it("maps a no-space failure at finish to no_space", async () => {
    const { record, promise } = await peer({
      size: 0,
      verified: () => 0,
      writeAt() {},
      finish() {
        throw Object.assign(new Error("x"), { name: "NoSpaceError" });
      },
    });
    record({ body: { case: "end", value: {} } });
    expect(await promise).toEqual({ state: "failed", reason: "no_space" });
  });

  it("maps an unknown finish failure to write_failed", async () => {
    const { record, promise } = await peer({
      size: 0,
      verified: () => 0,
      writeAt() {},
      finish() {
        throw new Error("x");
      },
    });
    record({ body: { case: "end", value: {} } });
    expect(await promise).toEqual({ state: "failed", reason: "write_failed" });
  });

  it("rejects a Data at an unexpected offset", async () => {
    let verified = 0;
    const { record, promise } = await peer({
      size: 2 * BLOCK_SIZE,
      verified: () => verified,
      writeAt(offset, data) {
        verified = offset + data.length;
      },
      finish() {
        throw new Error("unused");
      },
    });
    record({
      body: {
        case: "data",
        value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) },
      },
    });
    record({
      body: {
        case: "data",
        value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) },
      },
    });
    const outcome = await promise;
    expect(outcome).toEqual({ state: "failed", reason: "checksum_mismatch" });
  });

  it("maps a no-space write failure to no_space", async () => {
    const { record, promise } = await peer({
      size: BLOCK_SIZE,
      verified: () => 0,
      writeAt() {
        throw Object.assign(new Error("x"), { name: "NoSpaceError" });
      },
      finish() {
        throw new Error("unused");
      },
    });
    record({
      body: { case: "data", value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) } },
    });
    expect(await promise).toEqual({ state: "failed", reason: "no_space" });
  });

  it("maps an unknown write failure to write_failed", async () => {
    const { record, promise } = await peer({
      size: BLOCK_SIZE,
      verified: () => 0,
      writeAt() {
        throw new Error("x");
      },
      finish() {
        throw new Error("unused");
      },
    });
    record({
      body: { case: "data", value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) } },
    });
    expect(await promise).toEqual({ state: "failed", reason: "write_failed" });
  });
});

describe("the ErrorDetail endings and the total bound", () => {
  it("ends when the total lifetime passes before the first attempt", async () => {
    const outcome = await senderAgainst(new ConnectError("x", ConnectCode.Unavailable), {
      clockStep: 100_000,
      resumeWindowMs: 5_000,
    });
    expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
  });

  it("reads a REFUSED detail as a refusal", async () => {
    const outcome = await senderAgainst(ErrorStatus(ErrorCode.REFUSED, "refused"));
    expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
  });

  it("reads an INVALID_ARGUMENT detail as invalid", async () => {
    const outcome = await senderAgainst(ErrorStatus(ErrorCode.INVALID_ARGUMENT, "bad"));
    expect(outcome).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it.each([ErrorCode.BUSY, ErrorCode.PEER_UNREACHABLE, ErrorCode.CONNECTION_LOST])(
    "reads the %i detail as a dropped stream",
    async (code) => {
      const outcome = await senderAgainst(ErrorStatus(code, "drop"), {
        clockStep: 10,
        resumeWindowMs: 1,
      });
      expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
    },
  );
});

describe("the ack timer and the Ready deadline", () => {
  const flush = async (): Promise<void> => {
    for (let i = 0; i < 20; i += 1) {
      await Promise.resolve();
    }
  };

  it("acknowledges a risen offset ten seconds after Ready", { timeout: 10_000 }, async () => {
    vi.useFakeTimers();
    try {
      const s = scripted();
      const receiverKey = ephemeralKeyPair();
      const senderKey = ephemeralKeyPair();
      const token = randomBytes(32);
      const size = BLOCK_SIZE;
      const source = new Uint8Array(size);
      for (let i = 0; i < size; i += 1) {
        source[i] = i % 251;
      }
      let verified = 0;
      const promise = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size,
        sha256: "0".repeat(64),
        token,
        privateKey: receiverKey.privateKey,
        senderPublic: senderKey.publicKey,
        open: async () => s.stream,
        signal: new AbortController().signal,
        now: () => 0,
        resumeWindowMs: 600_000,
        stallTimeoutMs: 600_000,
        verified: () => verified,
        writeAt(offset, data) {
          verified = offset + data.length;
        },
        finish: () => "/tmp/ack",
        report() {},
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      const startNonce = randomBytes(16);
      s.record(
        marshalRecord({
          record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
        }),
      );
      await flush();
      const ready = unmarshalRecord(s.sent[0]!);
      if (ready.record.case !== "ready") {
        throw new Error("expected a Ready");
      }
      const session = new SealSession(
        agreeSecret(senderKey.privateKey, receiverKey.publicKey),
        OFFER_ID,
        startNonce,
        ready.record.value.nonce,
        true,
      );
      // The Ready's sealed Resume is the receiver's first sealed body.
      session.openSealed(ready.record.value.resume);
      s.record(
        marshalRecord({
          record: {
            case: "sealed",
            value: session.sealBody({
              body: { case: "data", value: { offset: 0n, data: source } },
            }),
          },
        }),
      );
      await flush();
      expect(verified).toBe(size);
      await vi.advanceTimersByTimeAsync(10_000);
      await flush();
      const acked = session.open(s.sent.at(-1)!);
      expect(acked.body.case).toBe("ack");
      if (acked.body.case === "ack") {
        expect(Number(acked.body.value.offset)).toBe(size);
      }
      s.record(
        marshalRecord({
          record: { case: "sealed", value: session.sealBody({ body: { case: "end", value: {} } }) },
        }),
      );
      await flush();
      expect(await promise).toEqual({ state: "completed", localPath: "/tmp/ack" });
    } finally {
      vi.useRealTimers();
    }
  });

  it("reopens after the Ready deadline passes", { timeout: 20_000 }, async () => {
    vi.useFakeTimers();
    try {
      const first = scripted();
      const second = scripted();
      const streams = [first, second];
      let attempt = 0;
      const senderKey = ephemeralKeyPair();
      const receiverKey = ephemeralKeyPair();
      const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
      const promise = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: 0,
        token: randomBytes(32),
        secret,
        open: async () => {
          const stream = streams[attempt]!;
          attempt += 1;
          return stream.stream;
        },
        signal: new AbortController().signal,
        readBlock() {
          return 0;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 600_000,
        stallTimeoutMs: 600_000,
        onTransferring() {},
        onProgress() {},
      });
      await flush();
      expect(first.sent.length).toBeGreaterThan(0);
      await vi.advanceTimersByTimeAsync(30_000);
      await flush();
      await vi.advanceTimersByTimeAsync(2_000);
      await flush();
      expect(attempt).toBe(2);
      const start2 = startRecord(second.sent[0]!);
      const readyNonce = randomBytes(16);
      const session = new SealSession(
        agreeSecret(receiverKey.privateKey, senderKey.publicKey),
        OFFER_ID,
        start2.nonce,
        readyNonce,
        false,
      );
      second.record(
        marshalRecord({
          record: {
            case: "ready",
            value: {
              nonce: readyNonce,
              resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
            },
          },
        }),
      );
      await flush();
      second.record(
        marshalRecord({
          record: {
            case: "sealed",
            value: session.sealBody({ body: { case: "done", value: {} } }),
          },
        }),
      );
      await flush();
      expect(await promise).toEqual({ state: "completed", localPath: "" });
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("distinguishable stream endings", () => {
  async function ending(error: ConnectError, options: { clockStep?: number; resumeWindowMs?: number } = {}) {
    let opens = 0;
    const broker = await FakeBroker.start({
      // eslint-disable-next-line require-yield
      transfer: async function* () {
        opens += 1;
        throw error;
      },
    });
    brokers.push(broker);
    const client = clientFor(broker.socketPath);
    let clock = 0;
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: channelOpener(() => client, () => "a"),
      signal: new AbortController().signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => (clock += options.clockStep ?? 0),
      resumeWindowMs: options.resumeWindowMs ?? 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    return { promise, opens: () => opens };
  }

  it("reopens and then fails connection_lost on a dropped stream", async () => {
    const { promise, opens } = await ending(new ConnectError("x", ConnectCode.Unavailable), {
      clockStep: 2500,
      resumeWindowMs: 6000,
    });
    expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
    expect(opens()).toBe(2);
  });

  it("fails without reopening on a refused stream", async () => {
    const { promise, opens } = await ending(new ConnectError("x", ConnectCode.FailedPrecondition));
    expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
    expect(opens()).toBe(1);
  });

  it("fails before the first attempt when the total lifetime passed", async () => {
    const { promise, opens } = await ending(new ConnectError("x", ConnectCode.Unavailable), {
      clockStep: 100_000,
      resumeWindowMs: 5000,
    });
    expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
    expect(opens()).toBe(0);
  });
});

describe("additional protocol checks", () => {
  const flush = async (): Promise<void> => {
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
  };

  it("ends checksum_mismatch when a Data has both a wrong offset and length", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const startNonce = randomBytes(16);
    let verified = 0;
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 2 * BLOCK_SIZE,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => verified,
      writeAt(offset, data) {
        verified = offset + data.length;
      },
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    await flush();
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const session = new SealSession(
      agreeSecret(senderKey.privateKey, receiverKey.publicKey),
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      true,
    );
    session.openSealed(ready.record.value.resume);
    s.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: session.sealBody({
            body: { case: "data", value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) } },
          }),
        },
      }),
    );
    await flush();
    // Wrong offset and wrong length: the offset is checked first.
    s.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: session.sealBody({
            body: { case: "data", value: { offset: 0n, data: new Uint8Array(10) } },
          }),
        },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "checksum_mismatch" });
  });

  it("ends protocol_error on a sealed body that authenticates but does not parse", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const startNonce = randomBytes(16);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 0,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    await flush();
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const key = deriveSealKey(
      secret,
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      DIRECTION_SENDER_TO_RECEIVER,
    );
    const ciphertext = aeadSeal(
      key,
      sealNonce(0),
      new Uint8Array([0xff, 0xff, 0xff]),
      sealAAD(OFFER_ID, DIRECTION_SENDER_TO_RECEIVER),
    );
    s.record(marshalRecord({ record: { case: "sealed", value: ciphertext } }));
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("ends protocol_error on the sender when a sealed body arrives before Ready", async () => {
    const s = scripted();
    const secret = new Uint8Array(32).fill(1);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    await flush();
    s.record(marshalRecord({ record: { case: "sealed", value: new Uint8Array(40).fill(7) } }));
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("ends size_mismatch when End arrives short of size", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 100,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    const startNonce = randomBytes(16);
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    await flush();
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const session = new SealSession(
      agreeSecret(senderKey.privateKey, receiverKey.publicKey),
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      true,
    );
    session.openSealed(ready.record.value.resume);
    s.record(
      marshalRecord({
        record: { case: "sealed", value: session.sealBody({ body: { case: "end", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "size_mismatch" });
  });

  it("fails source_changed when readBlock throws", async () => {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 10,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock() {
        throw new Error("x");
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    await flush();
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "source_changed" });
  });

  it("fails protocol_error when Acks exceed the count limit", async () => {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 3 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        const count = Math.min(buffer.length, 3 * BLOCK_SIZE - offset);
        buffer.fill(1, 0, count);
        return count;
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    await flush();
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    await flush();
    for (const blocks of [1, 2, 3]) {
      s.record(
        marshalRecord({
          record: {
            case: "sealed",
            value: session.sealBody({
              body: { case: "ack", value: { offset: BigInt(blocks * BLOCK_SIZE) } },
            }),
          },
        }),
      );
    }
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("ends cancelled when the signal aborts before it starts", async () => {
    const s = scripted();
    const controller = new AbortController();
    controller.abort();
    const outcome = await runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: async () => s.stream,
      signal: controller.signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    expect(outcome).toEqual({ state: "cancelled" });
  });
});

describe("more receiver and sender branches", () => {
  const flush = async (): Promise<void> => {
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
  };

  it("answers a clear Abort when the part file is not available", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 10,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      partAvailable: () => false,
      verified: () => 0,
      writeAt() {},
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: randomBytes(16) } },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("ends protocol_error on an all-zero shared secret", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 10,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: new Uint8Array(32),
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: randomBytes(16) } },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("fails source_changed when readBlock returns nothing", async () => {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 10,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    await flush();
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "source_changed" });
  });

  it("acknowledges after 4 MiB of written data", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const size = 4 * 1024 * 1024 + BLOCK_SIZE;
    let verified = 0;
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 600000,
      stallTimeoutMs: 600000,
      verified: () => verified,
      writeAt(offset, data) {
        verified = offset + data.length;
      },
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    const startNonce = randomBytes(16);
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    await flush();
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const session = new SealSession(
      agreeSecret(senderKey.privateKey, receiverKey.publicKey),
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      true,
    );
    session.openSealed(ready.record.value.resume);
    let offset = 0;
    while (offset < size) {
      const count = Math.min(BLOCK_SIZE, size - offset);
      s.record(
        marshalRecord({
          record: {
            case: "sealed",
            value: session.sealBody({
              body: {
                case: "data",
                value: { offset: BigInt(offset), data: new Uint8Array(count) },
              },
            }),
          },
        }),
      );
      offset += count;
    }
    await flush();
    // The receiver sent an Ack after 4 MiB; open the sender's sealed bodies in order.
    const sealed: Uint8Array[] = [];
    for (const record of s.sent.slice(1)) {
      const parsed = unmarshalRecord(record);
      if (parsed.record.case === "sealed") {
        sealed.push(parsed.record.value);
      }
    }
    let sawAck = false;
    for (const ciphertext of sealed) {
      const body = session.openSealed(ciphertext);
      if (body.body.case === "ack" && Number(body.body.value.offset) >= 4 * 1024 * 1024) {
        sawAck = true;
      }
    }
    expect(sawAck).toBe(true);
    s.record(
      marshalRecord({
        record: { case: "sealed", value: session.sealBody({ body: { case: "end", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "completed", localPath: "/tmp/x" });
  });
});

describe("mid-transfer abort and opener endings", () => {
  it("ends on an Abort that arrived before the first block", async () => {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 100 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        buffer.fill(1, 0, buffer.length);
        return buffer.length;
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    s.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: session.sealBody({
            body: { case: "abort", value: { reason: "cancelled", detail: "" } },
          }),
        },
      }),
    );
    expect(await promise).toEqual({ state: "aborted", reason: "cancelled" });
    // The sender stopped before sending the whole file.
    expect(s.sent.length).toBeLessThan(10);
  });

  it("rejects when the stream ends before TransferOpened", async () => {
    const fake = await FakeBroker.start({
      // eslint-disable-next-line require-yield
      transfer: async function* () {
        return;
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const open = channelOpener(() => client, () => "a");
    await expect(open(OFFER_ID, "b", new AbortController().signal)).rejects.toMatchObject({
      code: ConnectCode.Unavailable,
    });
  });
});

describe("the production opener's poll", () => {
  it("returns a record that already arrived", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const [a, b] = await Promise.all([
      channelOpener(() => client, () => "a")(OFFER_ID, "b", new AbortController().signal),
      channelOpener(() => client, () => "b")(OFFER_ID, "a", new AbortController().signal),
    ]);
    a.sendRecord(marshalRecord({ record: { case: "sealed", value: new Uint8Array([4, 5]) } }));
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const polled = b.poll();
    expect(polled?.msg.case).toBe("record");
    a.close();
    b.close();
  });
});

describe("sealed Aborts with a valid reason", () => {
  it("ends the sender aborted on a sealed Abort after End", async () => {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    s.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: session.sealBody({
            body: { case: "abort", value: { reason: "cancelled", detail: "" } },
          }),
        },
      }),
    );
    expect(await promise).toEqual({ state: "aborted", reason: "cancelled" });
  });

  it("ends the receiver aborted on a sealed Abort after Start", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const startNonce = randomBytes(16);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 0,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const session = new SealSession(secret, OFFER_ID, startNonce, ready.record.value.nonce, true);
    const aborted = session.sealBody({
      body: { case: "abort", value: { reason: "cancelled", detail: "" } },
    });
    s.record(marshalRecord({ record: { case: "sealed", value: aborted } }));
    expect(await promise).toEqual({ state: "aborted", reason: "cancelled" });
  });
});

describe("a size mismatch at finish", () => {
  it("maps a size failure at finish to size_mismatch", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const startNonce = randomBytes(16);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 0,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish() {
        throw Object.assign(new Error("x"), { name: "SizeMismatchError" });
      },
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const session = new SealSession(
      agreeSecret(senderKey.privateKey, receiverKey.publicKey),
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      true,
    );
    session.openSealed(ready.record.value.resume);
    s.record(
      marshalRecord({
        record: { case: "sealed", value: session.sealBody({ body: { case: "end", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "size_mismatch" });
  });
});

describe("the production opener after close", () => {
  it("rejects a record and ignores a second close", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const [a, b] = await Promise.all([
      channelOpener(() => client, () => "a")(OFFER_ID, "b", new AbortController().signal),
      channelOpener(() => client, () => "b")(OFFER_ID, "a", new AbortController().signal),
    ]);
    a.close();
    a.close();
    await expect(
      Promise.resolve(
        a.sendRecord(marshalRecord({ record: { case: "sealed", value: new Uint8Array([1]) } })),
      ),
    ).rejects.toBeTruthy();
    b.close();
  });
});

describe("aborting during the reopen backoff", () => {
  it("ends cancelled when the signal aborts during the wait", async () => {
    const broker = await FakeBroker.start({
      // eslint-disable-next-line require-yield
      transfer: async function* () {
        throw new ConnectError("x", ConnectCode.Unavailable);
      },
    });
    brokers.push(broker);
    const client = clientFor(broker.socketPath);
    const controller = new AbortController();
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: channelOpener(() => client, () => "a"),
      signal: controller.signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 600000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    controller.abort();
    expect(await promise).toEqual({ state: "cancelled" });
  });
});


describe("a sender whose request stream ends after the first Data", () => {
  it("ends cancelled on the pump's Canceled and does not reopen", { timeout: 15_000 }, async () => {
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    let opens = 0;
    const fakeClient = {
      transfer(frames: AsyncIterable<TransferUp>): AsyncIterable<TransferDown> {
        const iterator = frames[Symbol.asyncIterator]();
        async function* respond(): AsyncGenerator<TransferDown> {
          const open = await iterator.next();
          if (open.done || open.value.msg.case !== "open") {
            return;
          }
          yield {
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          } as unknown as TransferDown;
          const startStep = await iterator.next();
          if (startStep.done || startStep.value.msg.case !== "record") {
            return;
          }
          const start = unmarshalRecord(startStep.value.msg.value);
          if (start.record.case !== "start") {
            return;
          }
          const readyNonce = randomBytes(16);
          const session = new SealSession(
            agreeSecret(receiverKey.privateKey, senderKey.publicKey),
            start.record.value.offerId,
            start.record.value.nonce,
            readyNonce,
            false,
          );
          yield {
            msg: {
              case: "record",
              value: marshalRecord({
                record: {
                  case: "ready",
                  value: {
                    nonce: readyNonce,
                    resume: session.sealBody({
                      body: { case: "resume", value: { offset: 0n } },
                    }),
                  },
                },
              }),
            },
          } as unknown as TransferDown;
          const data = await iterator.next();
          if (data.done || data.value.msg.case !== "record") {
            return;
          }
          // Connect cancels the request body before the response error reaches
          // the pump.
          void iterator.return?.(undefined);
          await new Promise((resolve) => setTimeout(resolve, 0));
          throw new ConnectError("cancelled", ConnectCode.Canceled);
        }
        return respond();
      },
    } as unknown as LocalClient;
    const realOpen = channelOpener(() => fakeClient, () => "sender");
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 8 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: (offerId, peer, signal) => {
        opens += 1;
        return realOpen(offerId, peer, signal);
      },
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        buffer.fill(1, 0, buffer.length);
        return buffer.length;
      },
      unchanged: () => true,
      now: () => Date.now(),
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    expect(await promise).toEqual({ state: "cancelled" });
    expect(opens).toBe(1);
  });

  it(
    "ends expired on the pump's DeadlineExceeded and does not reopen",
    { timeout: 15_000 },
    async () => {
      const receiverKey = ephemeralKeyPair();
      const senderKey = ephemeralKeyPair();
      const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
      let opens = 0;
      const fakeClient = {
        transfer(frames: AsyncIterable<TransferUp>): AsyncIterable<TransferDown> {
          const iterator = frames[Symbol.asyncIterator]();
          async function* respond(): AsyncGenerator<TransferDown> {
            const open = await iterator.next();
            if (open.done || open.value.msg.case !== "open") {
              return;
            }
            yield {
              msg: { case: "opened", value: { path: TransferPath.LOCAL } },
            } as unknown as TransferDown;
            const startStep = await iterator.next();
            if (startStep.done || startStep.value.msg.case !== "record") {
              return;
            }
            const start = unmarshalRecord(startStep.value.msg.value);
            if (start.record.case !== "start") {
              return;
            }
            const readyNonce = randomBytes(16);
            const session = new SealSession(
              agreeSecret(receiverKey.privateKey, senderKey.publicKey),
              start.record.value.offerId,
              start.record.value.nonce,
              readyNonce,
              false,
            );
            yield {
              msg: {
                case: "record",
                value: marshalRecord({
                  record: {
                    case: "ready",
                    value: {
                      nonce: readyNonce,
                      resume: session.sealBody({
                        body: { case: "resume", value: { offset: 0n } },
                      }),
                    },
                  },
                }),
              },
            } as unknown as TransferDown;
            const data = await iterator.next();
            if (data.done || data.value.msg.case !== "record") {
              return;
            }
            void iterator.return?.(undefined);
            await new Promise((resolve) => setTimeout(resolve, 0));
            throw new ConnectError("deadline exceeded", ConnectCode.DeadlineExceeded);
          }
          return respond();
        },
      } as unknown as LocalClient;
      const realOpen = channelOpener(() => fakeClient, () => "sender");
      const promise = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: 8 * BLOCK_SIZE,
        token: randomBytes(32),
        secret,
        open: (offerId, peer, signal) => {
          opens += 1;
          return realOpen(offerId, peer, signal);
        },
        signal: new AbortController().signal,
        readBlock(offset, buffer) {
          buffer.fill(1, 0, buffer.length);
          return buffer.length;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress() {},
      });
      expect(await promise).toEqual({ state: "expired" });
      expect(opens).toBe(1);
    },
  );
});

describe("a Done that arrives before End was sent", () => {
  it("ends protocol_error when Done is drained mid-send", async () => {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 2 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        const count = Math.min(buffer.length, 2 * BLOCK_SIZE - offset);
        buffer.fill(2, 0, count);
        return count;
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    s.record(
      marshalRecord({
        record: { case: "sealed", value: session.sealBody({ body: { case: "done", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("ends protocol_error when Done arrives while the last Data is being sent", async () => {
    const base = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const receiver: { session?: SealSession } = {};
    let sends = 0;
    const stream = {
      sendRecord(record: Uint8Array): void | Promise<void> {
        sends += 1;
        const result = base.stream.sendRecord(record);
        if (sends === 2) {
          base.record(
            marshalRecord({
              record: {
                case: "sealed",
                value: receiver.session!.sealBody({ body: { case: "done", value: {} } }),
              },
            }),
          );
        }
        return result;
      },
      next: () => base.stream.next(),
      poll: () => base.stream.poll(),
      close: () => base.stream.close(),
    };
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        const count = Math.min(buffer.length, BLOCK_SIZE - offset);
        buffer.fill(3, 0, count);
        return count;
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 10 && base.sent.length < 1; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(base.sent[0]!);
    const readyNonce = randomBytes(16);
    receiver.session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    base.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: receiver.session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
    expect(base.sent).toHaveLength(2);
  });
});

describe("a plain error from the opener", () => {
  it("is treated as a dropped stream", async () => {
    let clock = 0;
    const outcome = await runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 0,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: async () => {
        throw new Error("plain");
      },
      signal: new AbortController().signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => (clock += 2500),
      resumeWindowMs: 6000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
  });
});

describe("failed opens back off and a mid-send ending stops the sender", () => {
  it("waits one second then two before reopening after failed opens", async () => {
    vi.useFakeTimers();
    try {
      const opens: number[] = [];
      const controller = new AbortController();
      const promise = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: 0,
        token: randomBytes(32),
        secret: new Uint8Array(32).fill(1),
        open: async () => {
          opens.push(Date.now());
          throw new ConnectError("x", ConnectCode.Unavailable);
        },
        signal: controller.signal,
        readBlock: () => 0,
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 600000,
        stallTimeoutMs: 600000,
        onTransferring() {},
        onProgress() {},
      });
      await vi.advanceTimersByTimeAsync(0);
      expect(opens).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1000);
      expect(opens).toHaveLength(2);
      expect(opens[1]! - opens[0]!).toBeGreaterThanOrEqual(1000);
      await vi.advanceTimersByTimeAsync(2000);
      expect(opens).toHaveLength(3);
      expect(opens[2]! - opens[1]!).toBeGreaterThanOrEqual(2000);
      controller.abort();
      await promise;
    } finally {
      vi.useRealTimers();
    }
  });

  it("stops after a known stream end before reading the rest", async () => {
    const base = scripted();
    let calls = 0;
    const stream = {
      sendRecord(record: Uint8Array): void | Promise<void> {
        const result = base.stream.sendRecord(record);
        calls += 1;
        if (calls === 2) {
          base.end(new ConnectError("gone", ConnectCode.Unavailable));
        }
        return result;
      },
      next: () => base.stream.next(),
      poll: () => base.stream.poll(),
      close: () => base.stream.close(),
    };
    let reads = 0;
    let opened = 0;
    let readsAtSecondOpen = -1;
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const controller = new AbortController();
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 100 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => {
        opened += 1;
        if (opened === 2) {
          readsAtSecondOpen = reads;
        }
        return stream;
      },
      signal: controller.signal,
      readBlock(offset, buffer) {
        reads += 1;
        buffer.fill(1, 0, buffer.length);
        return buffer.length;
      },
      unchanged: () => true,
      now: () => Date.now(),
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(base.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    base.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    await new Promise((resolve) => setTimeout(resolve, 1500));
    expect(readsAtSecondOpen).toBeGreaterThanOrEqual(0);
    expect(readsAtSecondOpen).toBeLessThanOrEqual(2);
    controller.abort();
    await promise;
  });

  it("ends cancelled when the stream ends with Canceled mid-send", async () => {
    const base = scripted();
    let calls = 0;
    const stream = {
      sendRecord(record: Uint8Array): void | Promise<void> {
        const result = base.stream.sendRecord(record);
        calls += 1;
        if (calls === 2) {
          base.end(new ConnectError("cancelled", ConnectCode.Canceled));
        }
        return result;
      },
      next: () => base.stream.next(),
      poll: () => base.stream.poll(),
      close: () => base.stream.close(),
    };
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 100 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        buffer.fill(1, 0, buffer.length);
        return buffer.length;
      },
      unchanged: () => true,
      now: () => Date.now(),
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(base.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    base.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    expect(await promise).toEqual({ state: "cancelled" });
  });
});

describe("ack cap across drains, timers and reporting", () => {
  it("counts Acks across drains and fails on the third", async () => {
    const base = scripted();
    const sessionRef: { session?: SealSession } = {};
    let sends = 0;
    const acks: TransferDown[] = [];
    const progress: number[] = [];
    const stream = {
      sendRecord(record: Uint8Array): void | Promise<void> {
        const result = base.stream.sendRecord(record);
        sends += 1;
        if (sends > 2 && sessionRef.session !== undefined) {
          const offset = BigInt((sends - 2) * BLOCK_SIZE);
          const sealed = sessionRef.session.sealBody({
            body: { case: "ack", value: { offset } },
          });
          acks.push({
            msg: { case: "record", value: marshalRecord({ record: { case: "sealed", value: sealed } }) },
          } as unknown as TransferDown);
        }
        return result;
      },
      next: () => base.stream.next(),
      poll: () => acks.shift() ?? base.stream.poll(),
      close: () => base.stream.close(),
    };
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 10 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        buffer.fill(1, 0, buffer.length);
        return buffer.length;
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress(acknowledged) {
        progress.push(acknowledged);
      },
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(base.sent[0]!);
    const readyNonce = randomBytes(16);
    sessionRef.session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    const session = sessionRef.session;
    base.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
    expect(progress).toEqual([BLOCK_SIZE, 2 * BLOCK_SIZE]);
  });

  it("steps a thirty-day stall down to the setTimeout bound", async () => {
    const delays: number[] = [];
    const realSetTimeout = globalThis.setTimeout;
    const spy = vi.spyOn(globalThis, "setTimeout").mockImplementation(((fn: () => void, ms?: number) => {
      delays.push(ms ?? 0);
      return realSetTimeout(fn, ms ?? 0);
    }) as unknown as typeof setTimeout);
    try {
      const s = scripted();
      const receiverKey = ephemeralKeyPair();
      const senderKey = ephemeralKeyPair();
      const token = randomBytes(32);
      const startNonce = randomBytes(16);
      const promise = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: 10,
        sha256: "0".repeat(64),
        token,
        privateKey: receiverKey.privateKey,
        senderPublic: senderKey.publicKey,
        open: async () => s.stream,
        signal: new AbortController().signal,
        now: () => 0,
        resumeWindowMs: 30 * 24 * 3600 * 1000,
        stallTimeoutMs: 30 * 24 * 3600 * 1000,
        verified: () => 0,
        writeAt() {},
        finish: () => "/tmp/x",
        report() {},
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      s.record(
        marshalRecord({
          record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
        }),
      );
      for (let i = 0; i < 10; i += 1) {
        await new Promise((resolve) => setImmediate(resolve));
      }
      expect(Math.max(...delays)).toBeLessThanOrEqual(2 ** 31 - 1);
      s.end(new ConnectError("x", ConnectCode.Canceled));
      await promise;
    } finally {
      spy.mockRestore();
    }
  });

  it("does not report a security event for a no_space finish failure", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const startNonce = randomBytes(16);
    const report = vi.fn();
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 0,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish() {
        throw Object.assign(new Error("x"), { name: "NoSpaceError" });
      },
      report,
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const session = new SealSession(
      agreeSecret(senderKey.privateKey, receiverKey.publicKey),
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      true,
    );
    session.openSealed(ready.record.value.resume);
    s.record(
      marshalRecord({
        record: { case: "sealed", value: session.sealBody({ body: { case: "end", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "no_space" });
    expect(report).not.toHaveBeenCalled();
  });

  it("uses integer division for the total bound", async () => {
    let calls = 0;
    let opens = 0;
    const outcome = await runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 2 * BLOCK_SIZE + 1,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: async () => {
        opens += 1;
        throw new ConnectError("x", ConnectCode.Unavailable);
      },
      signal: new AbortController().signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => {
        calls += 1;
        return calls === 1 ? 0 : 3000.01;
      },
      resumeWindowMs: 1000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
    expect(opens).toBe(0);
  });
});

describe("the opener surfaces a downstream failure", () => {
  it("rejects a send and a poll once the stream failed", async () => {
    const fake = await FakeBroker.start({
      transfer: async function* () {
        yield { msg: { case: "opened", value: { path: TransferPath.LOCAL } } };
        throw new ConnectError("gone", ConnectCode.Unavailable);
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const stream = await channelOpener(() => client, () => "a")(
      OFFER_ID,
      "b",
      new AbortController().signal,
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect(() => stream.poll()).toThrow();
    await expect(
      Promise.resolve(stream.sendRecord(marshalRecord({ record: { case: "sealed", value: new Uint8Array([1]) } }))),
    ).rejects.toBeTruthy();
    stream.close();
  });
});

describe("the opener surfaces a clean end", () => {
  it("rejects a send and a poll after the stream ended", async () => {
    const fake = await FakeBroker.start({
      transfer: async function* () {
        yield { msg: { case: "opened", value: { path: TransferPath.LOCAL } } };
        return;
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const stream = await channelOpener(() => client, () => "a")(
      OFFER_ID,
      "b",
      new AbortController().signal,
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect(() => stream.poll()).toThrow();
    await expect(
      Promise.resolve(stream.sendRecord(marshalRecord({ record: { case: "sealed", value: new Uint8Array([2]) } }))),
    ).rejects.toBeTruthy();
    stream.close();
  });
});

describe("the opener's bounded queue", () => {
  it("blocks a send after STREAM_QUEUE_CAPACITY in-flight records", async () => {
    const openedDown = {
      msg: { case: "opened", value: { path: TransferPath.LOCAL } },
    } as unknown as TransferDown;
    const fakeClient = {
      transfer() {
        return {
          [Symbol.asyncIterator]: () => {
            let first = true;
            return {
              next: () => {
                if (first) {
                  first = false;
                  return Promise.resolve({ value: openedDown, done: false });
                }
                return new Promise(() => undefined);
              },
            };
          },
        };
      },
    } as unknown as LocalClient;
    const stream = await channelOpener(() => fakeClient, () => "a")(
      OFFER_ID,
      "b",
      new AbortController().signal,
    );
    let blockedAt = -1;
    for (let i = 0; i < 40; i += 1) {
      const result = stream.sendRecord(
        marshalRecord({ record: { case: "sealed", value: new Uint8Array([1]) } }),
      );
      if (result !== undefined) {
        blockedAt = i;
        break;
      }
    }
    expect(blockedAt).toBeGreaterThanOrEqual(0);
    expect(blockedAt).toBe(STREAM_QUEUE_CAPACITY - 2);
    stream.close();
  });
});

describe("sender-side protocol checks", () => {
  async function harness(size: number) {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const progress: number[] = [];
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        const count = Math.min(buffer.length, size - offset);
        buffer.fill(3, 0, count);
        return count;
      },
      unchanged: () => true,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress(offset) {
        progress.push(offset);
      },
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    return { s, promise, session, readyNonce, secret, startNonce: start.nonce, progress };
  }

  it("rejects a sealed body that authenticates but does not parse", async () => {
    const { s, promise, session, readyNonce, secret, startNonce } = await harness(0);
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const key = deriveSealKey(
      secret,
      OFFER_ID,
      startNonce,
      readyNonce,
      DIRECTION_RECEIVER_TO_SENDER,
    );
    const ciphertext = aeadSeal(
      key,
      sealNonce(1),
      new Uint8Array([0xff, 0xff, 0xff]),
      sealAAD(OFFER_ID, DIRECTION_RECEIVER_TO_SENDER),
    );
    s.record(marshalRecord({ record: { case: "sealed", value: ciphertext } }));
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });

  it("rejects a sealed body that does not authenticate after End", async () => {
    const { s, promise, session, readyNonce } = await harness(0);
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    s.record(marshalRecord({ record: { case: "sealed", value: new Uint8Array(40).fill(9) } }));
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
  });
});

describe("resuming from a non-zero offset", () => {
  it("accepts a Ready at the resumed offset and completes", async () => {
    const first = scripted();
    const second = scripted();
    const streams = [first, second];
    let attempt = 0;
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const progress: number[] = [];
    const firstStream = {
      sendRecord(record: Uint8Array): void | Promise<void> {
        const result = first.stream.sendRecord(record);
        if (first.sent.length === 4) {
          first.end(new ConnectError("gone", ConnectCode.Unavailable));
        }
        return result;
      },
      next: () => first.stream.next(),
      poll: () => first.stream.poll(),
      close: () => first.stream.close(),
    };
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 2 * BLOCK_SIZE,
      token: randomBytes(32),
      secret,
      open: async () => {
        const chosen = streams[attempt]!;
        attempt += 1;
        return chosen === first ? firstStream : second.stream;
      },
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        const count = Math.min(buffer.length, 2 * BLOCK_SIZE - offset);
        buffer.fill(4, 0, count);
        return count;
      },
      unchanged: () => true,
      now: () => Date.now(),
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress(offset) {
        progress.push(offset);
      },
    });
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start1 = startRecord(first.sent[0]!);
    const ready1 = randomBytes(16);
    const session1 = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start1.nonce,
      ready1,
      false,
    );
    first.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: ready1,
            resume: session1.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    await new Promise((resolve) => setTimeout(resolve, 1500));
    expect(attempt).toBe(2);
    const start2 = startRecord(second.sent[0]!);
    const ready2 = randomBytes(16);
    const session2 = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start2.nonce,
      ready2,
      false,
    );
    second.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: ready2,
            resume: session2.sealBody({
              body: { case: "resume", value: { offset: BigInt(2 * BLOCK_SIZE) } },
            }),
          },
        },
      }),
    );
    await new Promise((resolve) => setTimeout(resolve, 100));
    second.record(
      marshalRecord({
        record: { case: "sealed", value: session2.sealBody({ body: { case: "done", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "completed", localPath: "" });
    expect(progress).toContain(2 * BLOCK_SIZE);
  });

  it("resumes from a mid-file Ready offset and completes", async () => {
    vi.useFakeTimers();
    try {
      const first = scripted();
      const second = scripted();
      const senderKey = ephemeralKeyPair();
      const receiverKey = ephemeralKeyPair();
      const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
      const size = 3 * BLOCK_SIZE;
      const resumeAt = BLOCK_SIZE;
      const readsByAttempt: number[][] = [[], []];
      const progress: number[] = [];
      let attempts = 0;
      const firstStream = {
        sendRecord(record: Uint8Array): void | Promise<void> {
          const result = first.stream.sendRecord(record);
          if (first.sent.length === 4) {
            first.end(new ConnectError("gone", ConnectCode.Unavailable));
          }
          return result;
        },
        next: () => first.stream.next(),
        poll: () => first.stream.poll(),
        close: () => first.stream.close(),
      };
      const promise = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size,
        token: randomBytes(32),
        secret,
        open: async () => {
          const chosen = attempts;
          attempts += 1;
          return chosen === 0 ? firstStream : second.stream;
        },
        signal: new AbortController().signal,
        readBlock(offset, buffer) {
          readsByAttempt[attempts - 1]?.push(offset);
          const count = Math.min(buffer.length, size - offset);
          buffer.fill(5, 0, count);
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress(offset) {
          progress.push(offset);
        },
      });
      const flush = async (): Promise<void> => {
        for (let i = 0; i < 20; i += 1) {
          await Promise.resolve();
        }
      };
      await flush();
      const start1 = startRecord(first.sent[0]!);
      const ready1 = randomBytes(16);
      const session1 = new SealSession(
        agreeSecret(receiverKey.privateKey, senderKey.publicKey),
        OFFER_ID,
        start1.nonce,
        ready1,
        false,
      );
      first.record(
        marshalRecord({
          record: {
            case: "ready",
            value: {
              nonce: ready1,
              resume: session1.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
            },
          },
        }),
      );
      await flush();
      expect(attempts).toBe(1);
      await vi.advanceTimersByTimeAsync(1000);
      await flush();
      expect(attempts).toBe(2);
      const start2 = startRecord(second.sent[0]!);
      const ready2 = randomBytes(16);
      const session2 = new SealSession(
        agreeSecret(receiverKey.privateKey, senderKey.publicKey),
        OFFER_ID,
        start2.nonce,
        ready2,
        false,
      );
      second.record(
        marshalRecord({
          record: {
            case: "ready",
            value: {
              nonce: ready2,
              resume: session2.sealBody({
                body: { case: "resume", value: { offset: BigInt(resumeAt) } },
              }),
            },
          },
        }),
      );
      await flush();
      const offsets: number[] = [];
      let dataBytes = 0;
      let sawEnd = false;
      for (const raw of second.sent.slice(1)) {
        const record = unmarshalRecord(raw);
        if (record.record.case !== "sealed") {
          continue;
        }
        const body = session2.openSealed(record.record.value);
        if (body.body.case === "data") {
          offsets.push(Number(body.body.value.offset));
          dataBytes += body.body.value.data.length;
        } else if (body.body.case === "end") {
          sawEnd = true;
        }
      }
      expect(readsByAttempt[1]).toEqual([resumeAt, 2 * BLOCK_SIZE]);
      expect(offsets).toEqual([resumeAt, 2 * BLOCK_SIZE]);
      expect(dataBytes).toBe(size - resumeAt);
      expect(sawEnd).toBe(true);
      expect(progress).toEqual([resumeAt]);
      const done = session2.sealBody({ body: { case: "done", value: {} } });
      second.record(marshalRecord({ record: { case: "sealed", value: done } }));
      await flush();
      expect(await promise).toEqual({ state: "completed", localPath: "" });
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("the Ack cap counted from Start", () => {
  it("allows the fourth Ack after End with 20 seconds since Start and refuses the fifth", async () => {
    const s = scripted();
    const senderKey = ephemeralKeyPair();
    const receiverKey = ephemeralKeyPair();
    const secret = agreeSecret(senderKey.privateKey, receiverKey.publicKey);
    const size = 5 * BLOCK_SIZE;
    let now = 0;
    let unchangedCalls = 0;
    let settled = false;
    const progress: number[] = [];
    const promise = runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size,
      token: randomBytes(32),
      secret,
      open: async () => s.stream,
      signal: new AbortController().signal,
      readBlock(offset, buffer) {
        const count = Math.min(buffer.length, size - offset);
        buffer.fill(1, 0, count);
        return count;
      },
      unchanged: () => {
        unchangedCalls += 1;
        if (unchangedCalls === 2) {
          // Move the clock 20 seconds after Start just before End is sent.
          now = 20_000;
        }
        return true;
      },
      now: () => now,
      resumeWindowMs: 600_000,
      stallTimeoutMs: 600_000,
      onTransferring() {},
      onProgress(offset) {
        progress.push(offset);
      },
    });
    promise.then(
      () => {
        settled = true;
      },
      () => {
        settled = true;
      },
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const start = startRecord(s.sent[0]!);
    const readyNonce = randomBytes(16);
    const session = new SealSession(
      agreeSecret(receiverKey.privateKey, senderKey.publicKey),
      OFFER_ID,
      start.nonce,
      readyNonce,
      false,
    );
    s.record(
      marshalRecord({
        record: {
          case: "ready",
          value: {
            nonce: readyNonce,
            resume: session.sealBody({ body: { case: "resume", value: { offset: 0n } } }),
          },
        },
      }),
    );
    for (let i = 0; i < 40 && s.sent.length < 7; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect(s.sent).toHaveLength(7);
    expect(now).toBe(20_000);
    expect(ackLimit(5 * BLOCK_SIZE, 20_000)).toBe(4);
    for (let blocks = 1; blocks <= 4; blocks += 1) {
      s.record(
        marshalRecord({
          record: {
            case: "sealed",
            value: session.sealBody({
              body: { case: "ack", value: { offset: BigInt(blocks * BLOCK_SIZE) } },
            }),
          },
        }),
      );
    }
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect(settled).toBe(false);
    expect(progress).toEqual([1, 2, 3, 4].map((blocks) => blocks * BLOCK_SIZE));
    s.record(
      marshalRecord({
        record: {
          case: "sealed",
          value: session.sealBody({
            body: { case: "ack", value: { offset: BigInt(5 * BLOCK_SIZE) } },
          }),
        },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "protocol_error" });
    expect(progress).toEqual([1, 2, 3, 4].map((blocks) => blocks * BLOCK_SIZE));
  });
});

describe("a thirty-day stall timeout", () => {
  it("fires only after thirty days, stepping a delay above the setTimeout bound", async () => {
    const day = 24 * 60 * 60 * 1000;
    const stall = 30 * day;
    vi.useFakeTimers();
    const timeoutSpy = vi.spyOn(globalThis, "setTimeout");
    try {
      const s = scripted();
      const receiverKey = ephemeralKeyPair();
      const senderKey = ephemeralKeyPair();
      const promise = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: 10,
        sha256: "0".repeat(64),
        token: randomBytes(32),
        privateKey: receiverKey.privateKey,
        senderPublic: senderKey.publicKey,
        open: async () => s.stream,
        signal: new AbortController().signal,
        now: () => 0,
        resumeWindowMs: stall,
        stallTimeoutMs: stall,
        verified: () => 0,
        writeAt() {},
        finish() {
          throw new Error("must not finish");
        },
        report() {},
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      let settled = false;
      promise.then(
        () => {
          settled = true;
        },
        () => {
          settled = true;
        },
      );
      await Promise.resolve();
      await vi.advanceTimersByTimeAsync(stall - 1);
      expect(settled).toBe(false);
      expect(vi.getTimerCount()).toBeGreaterThan(0);
      await vi.advanceTimersByTimeAsync(1);
      expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
      const delays = timeoutSpy.mock.calls.map((call) => Number(call[1] ?? 0));
      expect(delays.length).toBeGreaterThan(0);
      expect(Math.max(...delays)).toBeLessThanOrEqual(MAX_TIMEOUT_MS);
    } finally {
      timeoutSpy.mockRestore();
      vi.useRealTimers();
    }
  });
});

describe("the resume cap refuses the next Start", () => {
  it("writes seventeen Starts and refuses the eighteenth", async () => {
    vi.useFakeTimers();
    try {
      const starts: Uint8Array[] = [];
      const promise = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: 0,
        token: randomBytes(32),
        secret: new Uint8Array(32).fill(1),
        open: async () => ({
          sendRecord(record: Uint8Array): void {
            starts.push(record);
          },
          next: () => Promise.reject(new ConnectError("x", ConnectCode.Unavailable)),
          poll: () => undefined,
          close: () => undefined,
        }),
        signal: new AbortController().signal,
        readBlock: () => 0,
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 1_000_000_000,
        stallTimeoutMs: 1_000_000_000,
        onTransferring() {},
        onProgress() {},
      });
      await vi.advanceTimersByTimeAsync(2_000_000);
      expect(await promise).toEqual({ state: "failed", reason: "connection_lost" });
      expect(starts).toHaveLength(17);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("token comparison", () => {
  it("compares the receive token with crypto.timingSafeEqual", async () => {
    const crypto = await import("node:crypto");
    const spy = crypto.timingSafeEqual as unknown as ReturnType<typeof vi.fn>;
    spy.mockClear();
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 10,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish: () => "/tmp/x",
      report() {},
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: randomBytes(16) } },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect(spy.mock.calls.length).toBeGreaterThan(0);
    s.end(new ConnectError("x", ConnectCode.Canceled));
    await promise;
  });
});

describe("reporting and lifetime after a failed open", () => {
  it("does not report a security event for a write_failed finish failure", async () => {
    const s = scripted();
    const receiverKey = ephemeralKeyPair();
    const senderKey = ephemeralKeyPair();
    const token = randomBytes(32);
    const startNonce = randomBytes(16);
    const report = vi.fn();
    const promise = runReceiver({
      offerId: OFFER_ID,
      peer: "sender",
      size: 0,
      sha256: "0".repeat(64),
      token,
      privateKey: receiverKey.privateKey,
      senderPublic: senderKey.publicKey,
      open: async () => s.stream,
      signal: new AbortController().signal,
      now: () => 0,
      resumeWindowMs: 5000,
      stallTimeoutMs: 5000,
      verified: () => 0,
      writeAt() {},
      finish() {
        throw new Error("generic");
      },
      report,
      onTransferring() {},
      onProgress() {},
      onCompleted() {},
    });
    s.record(
      marshalRecord({
        record: { case: "start", value: { offerId: OFFER_ID, token, nonce: startNonce } },
      }),
    );
    for (let i = 0; i < 10; i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const ready = unmarshalRecord(s.sent[0]!);
    if (ready.record.case !== "ready") {
      throw new Error("expected a Ready");
    }
    const session = new SealSession(
      agreeSecret(senderKey.privateKey, receiverKey.publicKey),
      OFFER_ID,
      startNonce,
      ready.record.value.nonce,
      true,
    );
    session.openSealed(ready.record.value.resume);
    s.record(
      marshalRecord({
        record: { case: "sealed", value: session.sealBody({ body: { case: "end", value: {} } }) },
      }),
    );
    expect(await promise).toEqual({ state: "failed", reason: "write_failed" });
    expect(report).not.toHaveBeenCalled();
  });

  it("checks the resume window after a failed open", async () => {
    let calls = 0;
    let opens = 0;
    const outcome = await runSender({
      offerId: OFFER_ID,
      peer: "receiver",
      size: 2 * BLOCK_SIZE,
      token: randomBytes(32),
      secret: new Uint8Array(32).fill(1),
      open: async () => {
        opens += 1;
        throw new ConnectError("x", ConnectCode.Unavailable);
      },
      signal: new AbortController().signal,
      readBlock: () => 0,
      unchanged: () => true,
      now: () => {
        calls += 1;
        return calls === 1 ? 0 : 2000;
      },
      resumeWindowMs: 1000,
      stallTimeoutMs: 5000,
      onTransferring() {},
      onProgress() {},
    });
    expect(outcome).toEqual({ state: "failed", reason: "connection_lost" });
    expect(opens).toBe(1);
  });
});

describe("a direct-transport channel transfer", () => {
  function patternBytes(length: number): Uint8Array {
    const bytes = new Uint8Array(length);
    for (let i = 0; i < bytes.length; i += 1) {
      bytes[i] = i % 251;
    }
    return bytes;
  }

  it(
    "carries a file over the Broker's socketpair and reports receiver progress",
    { timeout: 15_000 },
    async () => {
      const context = await directPair();
      const bytes = patternBytes(2 * BLOCK_SIZE + 1000);
      const expected = createHash("sha256").update(bytes).digest("hex");
      const part = new Uint8Array(bytes.length);
      const reports: number[] = [];
      let verified = 0;
      let clock = 0;
      const sender = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: bytes.length,
        token: context.token,
        secret: context.senderSecret,
        open: context.senderOpen,
        signal: new AbortController().signal,
        readBlock(offset, buffer) {
          const count = Math.min(buffer.length, bytes.length - offset);
          buffer.set(bytes.subarray(offset, offset + count));
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress() {},
      });
      const receiver = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: bytes.length,
        sha256: expected,
        token: context.token,
        privateKey: context.receiverPrivate,
        senderPublic: context.senderPublic,
        open: context.receiverOpen,
        signal: new AbortController().signal,
        now: () => clock,
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        verified: () => verified,
        writeAt(offset, data) {
          part.set(data, offset);
          verified = offset + data.length;
          clock += 1500;
        },
        finish() {
          expect(createHash("sha256").update(part).digest("hex")).toBe(expected);
          return "/received/direct";
        },
        report() {},
        reportProgress: async (offset) => {
          reports.push(offset);
        },
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      const [sent, received] = await Promise.all([sender, receiver]);
      expect(sent).toEqual({ state: "completed", localPath: "" });
      expect(received).toEqual({ state: "completed", localPath: "/received/direct" });
      expect(verified).toBe(bytes.length);

      expect(context.handoff.attempts).toHaveLength(1);
      const attempt = context.handoff.attempts[0]!;
      expect(attempt.sender?.records).toEqual([]);
      expect(attempt.receiver?.records).toEqual([]);
      expect(context.handoff.opens).toHaveLength(2);
      expect(context.handoff.opens.every((open) => open.directTransport)).toBe(true);
      const senderHello = attempt.sender?.session.hello;
      const receiverHello = attempt.receiver?.session.hello;
      expect(senderHello?.offerId).toBe(OFFER_ID);
      expect(senderHello?.agentId).toBe("sender");
      expect(senderHello?.role).toBe("sender");
      expect(receiverHello?.agentId).toBe("receiver");
      expect(receiverHello?.role).toBe("receiver");
      expect(Buffer.from(senderHello!.token)).toEqual(
        Buffer.from(attempt.sender!.session.token),
      );
      expect(context.handoff.listener.hellos).toHaveLength(2);

      expect(reports[0]).toBe(0);
      expect(reports[reports.length - 1]).toBe(bytes.length);
      expect(reports.some((offset) => offset > 0 && offset < bytes.length)).toBe(true);
      for (let i = 1; i < reports.length; i += 1) {
        expect(reports[i]!).toBeGreaterThanOrEqual(reports[i - 1]!);
      }
    },
  );

  it.each(["none", "no-fd"] as const)(
    "falls back to the sealed Transfer stream when the handoff fails with %s",
    { timeout: 15_000 },
    async (grant) => {
      const context = await directPair({ fallback: true, grant });
      const bytes = patternBytes(BLOCK_SIZE + 17);
      const expected = createHash("sha256").update(bytes).digest("hex");
      const part = new Uint8Array(bytes.length);
      const reports: number[] = [];
      let verified = 0;
      const sender = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: bytes.length,
        token: context.token,
        secret: context.senderSecret,
        open: context.senderOpen,
        signal: new AbortController().signal,
        readBlock(offset, buffer) {
          const count = Math.min(buffer.length, bytes.length - offset);
          buffer.set(bytes.subarray(offset, offset + count));
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress() {},
      });
      const receiver = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: bytes.length,
        sha256: expected,
        token: context.token,
        privateKey: context.receiverPrivate,
        senderPublic: context.senderPublic,
        open: context.receiverOpen,
        signal: new AbortController().signal,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        verified: () => verified,
        writeAt(offset, data) {
          part.set(data, offset);
          verified = offset + data.length;
        },
        finish() {
          expect(createHash("sha256").update(part).digest("hex")).toBe(expected);
          return "/received/sealed";
        },
        report() {},
        reportProgress: async (offset) => {
          reports.push(offset);
        },
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      const [sent, received] = await Promise.all([sender, receiver]);
      expect(sent.state).toBe("completed");
      expect(received.state).toBe("completed");
      expect(verified).toBe(bytes.length);
      expect(context.handoff.attempts).toHaveLength(1);
      const attempt = context.handoff.attempts[0]!;
      expect(attempt.sender?.records.length).toBeGreaterThan(0);
      expect(attempt.receiver?.records.length).toBeGreaterThan(0);
      expect(context.handoff.opens.every((open) => open.directTransport)).toBe(true);
      expect(reports).toEqual([]);
    },
  );

  it.each([
    { code: ConnectCode.Canceled, expected: "cancelled" as const },
    { code: ConnectCode.DeadlineExceeded, expected: "expired" as const },
  ])(
    "ends $expected promptly when the control stream ends that way and closes the direct socket",
    { timeout: 10_000 },
    async ({ code, expected }) => {
      const context = await directPair({ mode: "single" });
      const io = nativeDirectFunctions!;
      const registered: number[] = [];
      const closed: number[] = [];
      const originalRegister = io.registerFd!.bind(io);
      const originalClose = io.close.bind(io);
      const registerSpy = vi.spyOn(io, "registerFd").mockImplementation((fd: number) => {
        registered.push(fd);
        originalRegister(fd);
      });
      const closeSpy = vi.spyOn(io, "close").mockImplementation((fd: number) => {
        closed.push(fd);
        originalClose(fd);
      });
      try {
        const receiver = runReceiver({
          offerId: OFFER_ID,
          peer: "sender",
          size: 100,
          sha256: "ab".repeat(32),
          token: context.token,
          privateKey: context.receiverPrivate,
          senderPublic: context.senderPublic,
          open: context.receiverOpen,
          signal: new AbortController().signal,
          now: () => Date.now(),
          resumeWindowMs: 5000,
          stallTimeoutMs: 5000,
          verified: () => 0,
          writeAt() {},
          finish: () => "/unused",
          report() {},
          onTransferring() {},
          onProgress() {},
          onCompleted() {},
        });
        await waitUntil(
          () => registered.length > 0 && context.handoff.attempts.length > 0,
          "the direct socket",
        );
        const side = context.handoff.attempts[0]!.receiver!;
        side.triggerError(new ConnectError(expected, code));
        await expect(receiver).resolves.toEqual({ state: expected });
        await waitUntil(() => closed.includes(registered[0]!), "the direct socket close");
        expect(context.handoff.attempts).toHaveLength(1);
      } finally {
        registerSpy.mockRestore();
        closeSpy.mockRestore();
      }
    },
  );

  it(
    "keeps the direct socket when the control stream ends as connection_lost",
    { timeout: 15_000 },
    async () => {
      const context = await directPair();
      const bytes = patternBytes(3 * BLOCK_SIZE + 99);
      const expected = createHash("sha256").update(bytes).digest("hex");
      const part = new Uint8Array(bytes.length);
      let verified = 0;
      const sender = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: bytes.length,
        token: context.token,
        secret: context.senderSecret,
        open: context.senderOpen,
        signal: new AbortController().signal,
        readBlock(offset, buffer) {
          const count = Math.min(buffer.length, bytes.length - offset);
          buffer.set(bytes.subarray(offset, offset + count));
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress() {},
      });
      const receiver = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: bytes.length,
        sha256: expected,
        token: context.token,
        privateKey: context.receiverPrivate,
        senderPublic: context.senderPublic,
        open: context.receiverOpen,
        signal: new AbortController().signal,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        verified: () => verified,
        writeAt(offset, data) {
          part.set(data, offset);
          verified = offset + data.length;
        },
        finish() {
          expect(createHash("sha256").update(part).digest("hex")).toBe(expected);
          return "/received/lost";
        },
        report() {},
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      await waitUntil(() => context.handoff.attempts.length > 0, "the direct attempt");
      const attempt = context.handoff.attempts[0]!;
      const lost = ErrorStatus(ErrorCode.CONNECTION_LOST, "the offer ended (completed)");
      attempt.sender!.triggerError(lost);
      attempt.receiver!.triggerError(lost);
      const [sent, received] = await Promise.all([sender, receiver]);
      expect(sent.state).toBe("completed");
      expect(received.state).toBe("completed");
      expect(context.handoff.attempts).toHaveLength(1);
    },
  );

  it(
    "reopens and resumes from the verified offset after the direct socket drops",
    { timeout: 25_000 },
    async () => {
      const context = await directPair();
      const size = 32 * BLOCK_SIZE;
      const bytes = new Uint8Array(size).fill(0x5a);
      const expected = createHash("sha256").update(bytes).digest("hex");
      const part = new Uint8Array(size);
      const writes: { offset: number; length: number }[] = [];
      const registered: number[] = [];
      let verified = 0;
      let dropped = false;
      const io = nativeDirectFunctions!;
      const originalRegister = io.registerFd!.bind(io);
      const registerSpy = vi.spyOn(io, "registerFd").mockImplementation((fd: number) => {
        registered.push(fd);
        originalRegister(fd);
      });
      try {
        const sender = runSender({
          offerId: OFFER_ID,
          peer: "receiver",
          size,
          token: context.token,
          secret: context.senderSecret,
          open: context.senderOpen,
          signal: new AbortController().signal,
          readBlock(offset, buffer) {
            const count = Math.min(buffer.length, size - offset);
            buffer.set(bytes.subarray(offset, offset + count));
            return count;
          },
          unchanged: () => true,
          now: () => Date.now(),
          resumeWindowMs: 10_000,
          stallTimeoutMs: 10_000,
          onTransferring() {},
          onProgress() {},
        });
        const receiver = runReceiver({
          offerId: OFFER_ID,
          peer: "sender",
          size,
          sha256: expected,
          token: context.token,
          privateKey: context.receiverPrivate,
          senderPublic: context.senderPublic,
          open: context.receiverOpen,
          signal: new AbortController().signal,
          now: () => Date.now(),
          resumeWindowMs: 10_000,
          stallTimeoutMs: 10_000,
          verified: () => verified,
          writeAt(offset, data) {
            writes.push({ offset, length: data.length });
            part.set(data, offset);
            verified = offset + data.length;
            if (!dropped && verified >= BLOCK_SIZE) {
              dropped = true;
              for (const fd of [...registered]) {
                io.close(fd);
              }
            }
          },
          finish() {
            expect(createHash("sha256").update(part).digest("hex")).toBe(expected);
            return "/received/resumed";
          },
          report() {},
          onTransferring() {},
          onProgress() {},
          onCompleted() {},
        });
        const [sent, received] = await Promise.all([sender, receiver]);
        expect(sent.state).toBe("completed");
        expect(received.state).toBe("completed");
        expect(verified).toBe(size);
        expect(context.handoff.attempts.length).toBeGreaterThanOrEqual(2);
        let nextOffset = 0;
        for (const write of writes) {
          expect(write.offset).toBe(nextOffset);
          nextOffset += write.length;
        }
        expect(nextOffset).toBe(size);
      } finally {
        registerSpy.mockRestore();
      }
    },
  );

  it(
    "treats an unexpected control message as dropped and reopens",
    { timeout: 15_000 },
    async () => {
      const context = await directPair();
      const bytes = patternBytes(BLOCK_SIZE + 50);
      const expected = createHash("sha256").update(bytes).digest("hex");
      const part = new Uint8Array(bytes.length);
      let verified = 0;
      let triggered = false;
      const senderOpen: typeof context.senderOpen = async (offerId, peer, signal, role) => {
        const stream = await context.senderOpen(offerId, peer, signal, role);
        if (!triggered) {
          triggered = true;
          context.handoff.attempts[0]!.sender!.triggerMessage({
            msg: { case: "opened", value: { path: TransferPath.LOCAL } },
          });
          await stream.next().catch(() => undefined);
        }
        return stream;
      };
      const sender = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: bytes.length,
        token: context.token,
        secret: context.senderSecret,
        open: senderOpen,
        signal: new AbortController().signal,
        readBlock(offset, buffer) {
          const count = Math.min(buffer.length, bytes.length - offset);
          buffer.set(bytes.subarray(offset, offset + count));
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress() {},
      });
      const receiver = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: bytes.length,
        sha256: expected,
        token: context.token,
        privateKey: context.receiverPrivate,
        senderPublic: context.senderPublic,
        open: context.receiverOpen,
        signal: new AbortController().signal,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        verified: () => verified,
        writeAt(offset, data) {
          part.set(data, offset);
          verified = offset + data.length;
        },
        finish() {
          expect(createHash("sha256").update(part).digest("hex")).toBe(expected);
          return "/received/reopened";
        },
        report() {},
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      const [sent, received] = await Promise.all([sender, receiver]);
      expect(sent.state).toBe("completed");
      expect(received.state).toBe("completed");
      expect(verified).toBe(bytes.length);
      expect(context.handoff.attempts.length).toBeGreaterThanOrEqual(2);
    },
  );

  it(
    "frames direct records and refuses records outside the bounds",
    { timeout: 10_000 },
    async () => {
      const context = await directPair({ mode: "single" });
      const io = nativeDirectFunctions!;
      const stream = await context.senderOpen(
        OFFER_ID,
        "receiver",
        new AbortController().signal,
        "sender",
      );
      expect(stream.direct).toBe(true);
      try {
        await waitUntil(
          () =>
            context.handoff.attempts.length > 0 &&
            context.handoff.attempts[0]!.peerFd !== undefined,
          "the fixture peer end",
        );
        const peerFd = context.handoff.attempts[0]!.peerFd!;
        const record = new Uint8Array([1, 2, 3, 4, 5]);
        await stream.sendRecord(record);
        const frame = await io.recvFrame(peerFd, 2_000, MAX_DATA_RECORD);
        expect(frame).not.toBeNull();
        expect(Array.from(frame!.data)).toEqual([1, 2, 3, 4, 5]);
        expect(frame!.fd).toBe(-1);

        await expect(stream.sendRecord(new Uint8Array(0))).rejects.toThrow(/malformed/);
        await expect(
          stream.sendRecord(new Uint8Array(MAX_DATA_RECORD + 1)),
        ).rejects.toThrow(/larger/);

        const oversized = Buffer.alloc(4 + MAX_DATA_RECORD + 1);
        oversized.writeUInt32BE(MAX_DATA_RECORD + 1, 0);
        await io.sendFrame(peerFd, oversized.subarray(0, 4), -1, 2_000);
        const failure = await stream.next().catch((error: unknown) => error);
        expect(failure).toBeInstanceOf(ConnectError);
        expect((failure as ConnectError).code).toBe(ConnectCode.InvalidArgument);
      } finally {
        await stream.close();
      }
    },
  );

  it.each([
    {
      code: ConnectCode.Canceled,
      expected: { state: "cancelled" as const },
    },
    {
      code: ConnectCode.DeadlineExceeded,
      expected: { state: "expired" as const },
    },
    {
      code: ConnectCode.Unavailable,
      expected: { state: "failed" as const, reason: "connection_lost" },
    },
  ])(
    "maps a failed End progress report for Connect code $code",
    { timeout: 15_000 },
    async ({ code, expected }) => {
      const context = await directPair();
      const bytes = new Uint8Array(100).fill(9);
      const expectedDigest = createHash("sha256").update(bytes).digest("hex");
      const part = new Uint8Array(bytes.length);
      let verified = 0;
      const reports: number[] = [];
      const senderAbort = new AbortController();
      const sender = runSender({
        offerId: OFFER_ID,
        peer: "receiver",
        size: bytes.length,
        token: context.token,
        secret: context.senderSecret,
        open: context.senderOpen,
        signal: senderAbort.signal,
        readBlock(offset, buffer) {
          const count = Math.min(buffer.length, bytes.length - offset);
          buffer.set(bytes.subarray(offset, offset + count));
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        onTransferring() {},
        onProgress() {},
      });
      const receiver = runReceiver({
        offerId: OFFER_ID,
        peer: "sender",
        size: bytes.length,
        sha256: expectedDigest,
        token: context.token,
        privateKey: context.receiverPrivate,
        senderPublic: context.senderPublic,
        open: context.receiverOpen,
        signal: new AbortController().signal,
        now: () => Date.now(),
        resumeWindowMs: 5000,
        stallTimeoutMs: 5000,
        verified: () => verified,
        writeAt(offset, data) {
          part.set(data, offset);
          verified = offset + data.length;
        },
        finish: () => "/unused",
        report() {},
        reportProgress: async (offset) => {
          reports.push(offset);
          if (offset === bytes.length) {
            throw new ConnectError("the offer ended", code);
          }
        },
        onTransferring() {},
        onProgress() {},
        onCompleted() {},
      });
      const received = await receiver;
      expect(received).toEqual(expected);
      expect(reports).toEqual([0, bytes.length]);
      senderAbort.abort();
      await expect(sender).resolves.toEqual({ state: "cancelled" });
    },
  );

  it(
    "completes a direct record whose body arrives after the poll timeout",
    { timeout: 10_000 },
    async () => {
      const context = await directPair({ mode: "single" });
      const io = nativeDirectFunctions!;
      const stream = await context.senderOpen(
        OFFER_ID,
        "receiver",
        new AbortController().signal,
        "sender",
      );
      expect(stream.direct).toBe(true);
      try {
        await waitUntil(
          () =>
            context.handoff.attempts.length > 0 &&
            context.handoff.attempts[0]!.peerFd !== undefined,
          "the fixture peer end",
        );
        const peerFd = context.handoff.attempts[0]!.peerFd!;
        const first = Buffer.from([1, 2, 3, 4]);
        const firstFrame = Buffer.alloc(4 + first.length);
        firstFrame.writeUInt32BE(first.length, 0);
        firstFrame.set(first, 4);
        await io.sendFrame(peerFd, firstFrame.subarray(0, 2), -1, 2_000);
        await new Promise((resolve) => setTimeout(resolve, 200));
        await io.sendFrame(peerFd, firstFrame.subarray(2), -1, 2_000);
        const message = await stream.next();
        if (message.msg.case !== "record") {
          throw new Error("expected a direct record");
        }
        expect(Array.from(message.msg.value)).toEqual([1, 2, 3, 4]);

        const second = Buffer.from([5, 6]);
        const secondFrame = Buffer.alloc(4 + second.length);
        secondFrame.writeUInt32BE(second.length, 0);
        secondFrame.set(second, 4);
        await io.sendFrame(peerFd, secondFrame, -1, 2_000);
        const next = await stream.next();
        if (next.msg.case !== "record") {
          throw new Error("expected the next direct record");
        }
        expect(Array.from(next.msg.value)).toEqual([5, 6]);
      } finally {
        await stream.close();
      }
    },
  );

  it.each(["wrong-uid", "unreadable"] as const)(
    "fails the handoff without sending the hello when the peer uid is %s",
    async (mode) => {
      const base = nativeDirectFunctions;
      if (base === undefined) {
        throw new Error("the native addon lacks direct-copy functions");
      }
      const euid = process.geteuid!();
      const wrong =
        mode === "wrong-uid" ? (euid === 0 ? 1 : euid === 1 ? 2 : euid + 1) : Number.NaN;
      const fakeFd = 987_654;
      const sent: number[] = [];
      const received: number[] = [];
      const closed: number[] = [];
      const io: DirectFunctions = {
        ...base,
        async connect() {
          return { fd: fakeFd, uid: wrong };
        },
        sendFrame(fd, data, passFd, timeoutMs) {
          sent.push(fd);
          return base.sendFrame(fd, data, passFd, timeoutMs);
        },
        recvFrame(fd, timeoutMs, maxFrame) {
          received.push(fd);
          return base.recvFrame(fd, timeoutMs, maxFrame);
        },
        close(fd) {
          closed.push(fd);
          if (fd !== fakeFd) {
            base.close(fd);
          }
        },
      };
      const context = await directPair({ mode: "single", fallback: true }, true, {
        senderIo: io,
      });
      const stream = await context.senderOpen(
        OFFER_ID,
        "receiver",
        new AbortController().signal,
        "sender",
      );
      try {
        expect(stream.direct).toBe(false);
        expect(sent).toEqual([]);
        expect(received).toEqual([]);
        expect(closed).toContain(fakeFd);
        expect(context.handoff.listener.hellos).toEqual([]);
      } finally {
        await stream.close();
      }
    },
  );

  it("accepts a handoff whose peer uid is root", async () => {
    const base = nativeDirectFunctions;
    if (base === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const io: DirectFunctions = {
      ...base,
      async connect(path, timeoutMs) {
        const connection = await base.connect(path, timeoutMs);
        return { fd: connection.fd, uid: 0 };
      },
    };
    const context = await directPair({ mode: "single" }, true, { senderIo: io });
    const stream = await context.senderOpen(
      OFFER_ID,
      "receiver",
      new AbortController().signal,
      "sender",
    );
    try {
      expect(stream.direct).toBe(true);
      await waitUntil(() => context.handoff.listener.hellos.length > 0, "the handoff hello");
      const hello = context.handoff.listener.hellos[0]!;
      expect(hello.offerId).toBe(OFFER_ID);
      expect(hello.agentId).toBe("sender");
      expect(hello.role).toBe("sender");
    } finally {
      await stream.close();
    }
  });

  it("does not declare direct transport when the addon lacks registerFd", async () => {
    const base = nativeDirectFunctions;
    if (base === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const oldAddon: DirectFunctions = {
      listen: base.listen,
      close: base.close,
      accept: base.accept,
      connect: base.connect,
      sendFrame: base.sendFrame,
      recvFrame: base.recvFrame,
      isReadOnly: base.isReadOnly,
    };
    const opens: boolean[] = [];
    const fake = await FakeBroker.start({
      transfer: async function* (requests) {
        const iterator = requests[Symbol.asyncIterator]();
        const first = await iterator.next();
        if (!first.done && first.value.msg.case === "open") {
          opens.push(first.value.msg.value.directTransport);
        }
        yield { msg: { case: "opened", value: { path: TransferPath.LOCAL } } };
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const started = Date.now();
    const stream = await channelOpener(() => client, () => "a", {
      directTransport: true,
      io: oldAddon,
    })(OFFER_ID, "b", new AbortController().signal, "sender");
    try {
      expect(opens).toEqual([false]);
      expect(Date.now() - started).toBeLessThan(1_000);
    } finally {
      await stream.close();
    }
  });

  it.each([
    {
      name: "a short token",
      handoff: { token: randomBytes(31), offerId: OFFER_ID, agentId: "a", role: "sender" },
      role: "sender" as const,
    },
    {
      name: "a long token",
      handoff: { token: randomBytes(33), offerId: OFFER_ID, agentId: "a", role: "sender" },
      role: "sender" as const,
    },
    {
      name: "a different offer id",
      handoff: {
        token: randomBytes(32),
        offerId: "8c2f0a12-5d7b-4e9c-a1b3-7d9e0f2a4c68",
        agentId: "a",
        role: "sender",
      },
      role: "sender" as const,
    },
    {
      name: "a different agent id",
      handoff: { token: randomBytes(32), offerId: OFFER_ID, agentId: "other", role: "sender" },
      role: "sender" as const,
    },
    {
      name: "a different role",
      handoff: { token: randomBytes(32), offerId: OFFER_ID, agentId: "a", role: "receiver" },
      role: "sender" as const,
    },
    {
      name: "an unknown role",
      handoff: { token: randomBytes(32), offerId: OFFER_ID, agentId: "a", role: "middle" },
      role: undefined,
    },
  ])("rejects a handoff with $name before connecting or writing", async ({ handoff, role }) => {
    const calls: string[] = [];
    const io: DirectFunctions = {
      listen() {
        calls.push("listen");
        return -1;
      },
      close(fd) {
        calls.push(`close:${fd}`);
      },
      async accept() {
        calls.push("accept");
        return null;
      },
      async connect() {
        calls.push("connect");
        return { fd: 1, uid: process.geteuid!() };
      },
      async sendFrame() {
        calls.push("sendFrame");
      },
      async recvFrame() {
        calls.push("recvFrame");
        return null;
      },
      isReadOnly() {
        calls.push("isReadOnly");
        return true;
      },
      registerFd(fd) {
        calls.push(`registerFd:${fd}`);
      },
    };
    const fake = await FakeBroker.start({
      transfer: async function* () {
        yield {
          msg: {
            case: "handoff",
            value: { endpoint: "/nonexistent/handoff.sock", ...handoff },
          },
        };
        throw new ConnectError("the handoff failed", ConnectCode.Unavailable);
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    await expect(
      channelOpener(() => client, () => "a", { directTransport: true, io })(
        OFFER_ID,
        "b",
        new AbortController().signal,
        role,
      ),
    ).rejects.toMatchObject({ code: ConnectCode.Unavailable });
    expect(calls).toEqual([]);
  });

  it.each(["not-ready", "bad-header", "bad-body", "truncated"] as const)(
    "returns a retryable error promptly after a post-grant %s failure",
    { timeout: 10_000 },
    async (grant) => {
      const context = await directPair({ mode: "single", grant });
      const started = Date.now();
      await expect(
        context.senderOpen(OFFER_ID, "receiver", new AbortController().signal, "sender"),
      ).rejects.toMatchObject({ code: ConnectCode.Unavailable });
      expect(Date.now() - started).toBeLessThan(1_500);
    },
  );

  it(
    "falls back when a handoff grant frame stalls after its first bytes",
    { timeout: 5_000 },
    async () => {
      const context = await directPair(
        { mode: "single", fallback: true, grant: "partial" },
        true,
        { senderHandoffStepTimeoutMs: 80 },
      );
      const started = Date.now();
      const stream = await context.senderOpen(
        OFFER_ID,
        "receiver",
        new AbortController().signal,
        "sender",
      );
      try {
        expect(stream.direct).toBe(false);
        const elapsed = Date.now() - started;
        expect(elapsed).toBeGreaterThanOrEqual(50);
        expect(elapsed).toBeLessThan(1_000);
      } finally {
        await stream.close();
      }
    },
  );

  it(
    "returns a retryable error when a grant stalls in its body after the descriptor arrived",
    { timeout: 5_000 },
    async () => {
      const context = await directPair(
        { mode: "single", fallback: true, grant: "partial-body" },
        true,
        { senderHandoffStepTimeoutMs: 80 },
      );
      const started = Date.now();
      await expect(
        context.senderOpen(OFFER_ID, "receiver", new AbortController().signal, "sender"),
      ).rejects.toMatchObject({ code: ConnectCode.Unavailable });
      const elapsed = Date.now() - started;
      expect(elapsed).toBeGreaterThanOrEqual(50);
      expect(elapsed).toBeLessThan(1_000);
    },
  );

  it.each(["connect", "send", "recv"] as const)(
    "falls back when the handoff %s stalls before a descriptor",
    { timeout: 5_000 },
    async (stage) => {
      const base = nativeDirectFunctions;
      if (base === undefined) {
        throw new Error("the native addon lacks direct-copy functions");
      }
      const fakeFd = 424_243;
      const closed: number[] = [];
      const io: DirectFunctions = {
        ...base,
        connect() {
          if (stage === "connect") {
            return new Promise(() => undefined);
          }
          return Promise.resolve({ fd: fakeFd, uid: process.geteuid!() });
        },
        sendFrame() {
          if (stage === "send") {
            return new Promise(() => undefined);
          }
          return Promise.resolve();
        },
        recvFrame() {
          if (stage === "recv") {
            return new Promise<null>((resolve) => {
              setTimeout(() => resolve(null), 1_000);
            });
          }
          return Promise.resolve(null);
        },
        close(fd) {
          closed.push(fd);
          if (fd !== fakeFd) {
            base.close(fd);
          }
        },
      };
      const context = await directPair({ mode: "single", fallback: true }, true, {
        senderIo: io,
        senderHandoffStepTimeoutMs: 80,
      });
      const started = Date.now();
      const stream = await context.senderOpen(
        OFFER_ID,
        "receiver",
        new AbortController().signal,
        "sender",
      );
      try {
        expect(stream.direct).toBe(false);
        const elapsed = Date.now() - started;
        expect(elapsed).toBeGreaterThanOrEqual(40);
        expect(elapsed).toBeLessThan(300);
        if (stage !== "connect") {
          expect(closed).toContain(fakeFd);
        }
      } finally {
        await stream.close();
      }
    },
  );

  it("closes a grant descriptor when cancellation races its adoption", async () => {
    const base = nativeDirectFunctions;
    if (base === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const fakeFd = 424_244;
    const grantFd = openSync("/dev/null", "r");
    const closed: number[] = [];
    const controller = new AbortController();
    const io: DirectFunctions = {
      ...base,
      connect() {
        return Promise.resolve({ fd: fakeFd, uid: process.geteuid!() });
      },
      sendFrame() {
        return Promise.resolve();
      },
      recvFrame() {
        return new Promise<DirectFrame>((resolve) => {
          queueMicrotask(() => {
            resolve({ data: Buffer.from([0x08, 0x01]), fd: grantFd });
            queueMicrotask(() => controller.abort());
          });
        });
      },
      close(fd) {
        closed.push(fd);
        if (fd !== fakeFd) {
          base.close(fd);
        }
      },
    };
    const context = await directPair({ mode: "single" }, true, { senderIo: io });
    try {
      await expect(
        context.senderOpen(OFFER_ID, "receiver", controller.signal, "sender"),
      ).rejects.toMatchObject({ code: ConnectCode.Canceled });
      expect(closed).toContain(fakeFd);
      expect(() => fstatSync(grantFd)).toThrow();
    } finally {
      try {
        closeSync(grantFd);
      } catch {
        // The descriptor is already closed.
      }
    }
  });

  it("aborts a handoff connect wait promptly", async () => {
    const base = nativeDirectFunctions;
    if (base === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    let connectCalled = false;
    const io: DirectFunctions = {
      ...base,
      connect() {
        connectCalled = true;
        return new Promise(() => undefined);
      },
    };
    const context = await directPair({ mode: "single" }, true, { senderIo: io });
    const controller = new AbortController();
    const pending = context.senderOpen(OFFER_ID, "receiver", controller.signal, "sender");
    await waitUntil(() => connectCalled, "the handoff connect");
    const started = Date.now();
    controller.abort();
    await expect(pending).rejects.toMatchObject({ code: ConnectCode.Canceled });
    expect(Date.now() - started).toBeLessThan(1_000);
  });

  it("aborts a handoff grant wait promptly and closes the handoff socket", async () => {
    const base = nativeDirectFunctions;
    if (base === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const fakeFd = 424_242;
    let recvStarted = false;
    const closed: number[] = [];
    const io: DirectFunctions = {
      ...base,
      async connect() {
        return { fd: fakeFd, uid: process.geteuid!() };
      },
      async sendFrame() {},
      recvFrame() {
        recvStarted = true;
        return new Promise(() => undefined);
      },
      close(fd) {
        closed.push(fd);
        if (fd !== fakeFd) {
          base.close(fd);
        }
      },
    };
    const context = await directPair({ mode: "single" }, true, { senderIo: io });
    const controller = new AbortController();
    const pending = context.senderOpen(OFFER_ID, "receiver", controller.signal, "sender");
    await waitUntil(() => recvStarted, "the grant wait");
    const started = Date.now();
    controller.abort();
    await expect(pending).rejects.toMatchObject({ code: ConnectCode.Canceled });
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(closed).toContain(fakeFd);
  });

  it("bounds the open wait after a failed handoff and returns a retryable error", async () => {
    const base = nativeDirectFunctions;
    if (base === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const io: DirectFunctions = {
      ...base,
      async connect() {
        throw new Error("refused");
      },
    };
    const fake = await FakeBroker.start({
      transfer: async function* () {
        yield {
          msg: {
            case: "handoff",
            value: {
              endpoint: "/nonexistent/handoff.sock",
              token: randomBytes(32),
              offerId: OFFER_ID,
              agentId: "a",
              role: "sender",
            },
          },
        };
        await new Promise(() => undefined);
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    const open = channelOpener(() => client, () => "a", {
      directTransport: true,
      io,
      handoffTimeoutMs: 80,
    });
    const started = Date.now();
    await expect(
      open(OFFER_ID, "b", new AbortController().signal, "sender"),
    ).rejects.toMatchObject({ code: ConnectCode.Unavailable });
    const elapsed = Date.now() - started;
    expect(elapsed).toBeGreaterThanOrEqual(40);
    expect(elapsed).toBeLessThan(1_000);
  });

  it("returns a retryable error when the stream ends after a failed handoff", async () => {
    const base = nativeDirectFunctions;
    if (base === undefined) {
      throw new Error("the native addon lacks direct-copy functions");
    }
    const io: DirectFunctions = {
      ...base,
      async connect() {
        throw new Error("refused");
      },
    };
    const fake = await FakeBroker.start({
      transfer: async function* () {
        yield {
          msg: {
            case: "handoff",
            value: {
              endpoint: "/nonexistent/handoff.sock",
              token: randomBytes(32),
              offerId: OFFER_ID,
              agentId: "a",
              role: "sender",
            },
          },
        };
        return;
      },
    });
    brokers.push(fake);
    const client = clientFor(fake.socketPath);
    await expect(
      channelOpener(() => client, () => "a", { directTransport: true, io })(
        OFFER_ID,
        "b",
        new AbortController().signal,
        "sender",
      ),
    ).rejects.toMatchObject({ code: ConnectCode.Unavailable });
  });

  it.each([ConnectCode.Canceled, ConnectCode.DeadlineExceeded, ConnectCode.Unavailable])(
    "keeps the control stream ending %s after a failed handoff",
    async (code) => {
      const base = nativeDirectFunctions;
      if (base === undefined) {
        throw new Error("the native addon lacks direct-copy functions");
      }
      const io: DirectFunctions = {
        ...base,
        async connect() {
          throw new Error("refused");
        },
      };
      const fake = await FakeBroker.start({
        transfer: async function* () {
          yield {
            msg: {
              case: "handoff",
              value: {
                endpoint: "/nonexistent/handoff.sock",
                token: randomBytes(32),
                offerId: OFFER_ID,
                agentId: "a",
                role: "sender",
              },
            },
          };
          throw new ConnectError("the stream ended", code);
        },
      });
      brokers.push(fake);
      const client = clientFor(fake.socketPath);
      await expect(
        channelOpener(() => client, () => "a", { directTransport: true, io })(
          OFFER_ID,
          "b",
          new AbortController().signal,
          "sender",
        ),
      ).rejects.toMatchObject({ code });
    },
  );

  it(
    "returns a retryable error immediately when a local step fails after the grant",
    { timeout: 15_000 },
    async () => {
      const base = nativeDirectFunctions;
      if (base === undefined) {
        throw new Error("the native addon lacks direct-copy functions");
      }
      let grantedFd = -1;
      const closed: number[] = [];
      const io: DirectFunctions = {
        ...base,
        registerFd(fd) {
          grantedFd = fd;
          throw new Error("register failed");
        },
        close(fd) {
          closed.push(fd);
          base.close(fd);
        },
      };
      const context = await directPair({ mode: "single" }, true, { senderIo: io });
      const started = Date.now();
      await expect(
        context.senderOpen(OFFER_ID, "receiver", new AbortController().signal, "sender"),
      ).rejects.toMatchObject({ code: ConnectCode.Unavailable });
      expect(grantedFd).toBeGreaterThanOrEqual(0);
      expect(closed.length).toBeGreaterThan(0);
      expect(Date.now() - started).toBeLessThan(1_500);
    },
  );
});
