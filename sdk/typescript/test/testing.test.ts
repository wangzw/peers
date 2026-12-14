import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

import type { MessageInitShape } from "@bufbuild/protobuf";
import {
  Code as ConnectCode,
  ConnectError,
  createClient,
  type Client,
} from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { describe, expect, it } from "vitest";

import { create } from "@bufbuild/protobuf";
import {
  AgentDownSchema,
  AgentStatus,
  AgentUpSchema,
  FileMessageSchema,
  FileOfferSchema,
  AuditEventKind,
  ErrorCode,
  ErrorDetailSchema,
  Local,
  DeliveryOutcome,
  NotRegisteredReason,
  RegisterRequestSchema,
  TransferPath,
  TransferUpSchema,
  type TransferDown,
} from "../src/gen/pkg/peers/localpb/local_pb.js";
import {
  Client as PeersClient,
  Code as BrokerCode,
  DeliveryUnknownError,
  NotFoundError,
  type FileEvent,
  type Outcome,
  type Record as StoredRecord,
  type Store,
  type Topic,
} from "../src/index.js";
import {
  DEFAULT_NEVER_SEND,
  DEFAULT_NO_WRITE_DIRS,
  ErrorStatus,
  FakeBroker,
  defaultFilePolicy,
  filePolicyAnswer,
  socketDir,
  transferSplice,
} from "../src/testing.js";

type AgentUpInit = MessageInitShape<typeof AgentUpSchema>;

const accept = (): Outcome => "accepted";

class RecordingStore implements Store {
  readonly saved: Topic[][] = [];
  readonly records: StoredRecord[] = [];

  async loadTopics(): Promise<Topic[]> {
    return [];
  }

  async saveTopics(topics: Topic[]): Promise<void> {
    this.saved.push(topics.map((topic) => ({ ...topic })));
  }

  async appendRecord(record: StoredRecord): Promise<void> {
    this.records.push(record);
  }
}

function withTimeout<T>(promise: Promise<T>, milliseconds = 5000): Promise<T> {
  return new Promise<T>((resolveTimed, rejectTimed) => {
    const timer = setTimeout(() => rejectTimed(new Error("timed out")), milliseconds);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolveTimed(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        rejectTimed(error);
      },
    );
  });
}

function clientFor(socketPath: string): Client<typeof Local> {
  const transport = createGrpcTransport({
    baseUrl: "http://localhost",
    nodeOptions: {
      createConnection: () => net.connect(socketPath),
    },
  });
  return createClient(Local, transport);
}

interface Channel<T> {
  readonly frames: AsyncIterable<T>;
  send(frame: T): void;
  end(): void;
}

function channel<T>(): Channel<T> {
  const queue: T[] = [];
  const waiters: ((result: IteratorResult<T>) => void)[] = [];
  let ended = false;
  const end = (): void => {
    if (ended) {
      return;
    }
    ended = true;
    for (const waiter of waiters.splice(0)) {
      waiter({ value: undefined, done: true });
    }
  };
  return {
    frames: {
      [Symbol.asyncIterator]() {
        return {
          next(): Promise<IteratorResult<T>> {
            const frame = queue.shift();
            if (frame !== undefined) {
              return Promise.resolve({ value: frame, done: false });
            }
            if (ended) {
              return Promise.resolve({ value: undefined, done: true });
            }
            return new Promise((resolveFrame) => waiters.push(resolveFrame));
          },
          return(): Promise<IteratorResult<T>> {
            end();
            return Promise.resolve({ value: undefined, done: true });
          },
          throw(error: unknown): Promise<IteratorResult<T>> {
            end();
            return Promise.reject(error);
          },
        };
      },
    },
    send(frame: T): void {
      const waiter = waiters.shift();
      if (waiter === undefined) {
        queue.push(frame);
      } else {
        waiter({ value: frame, done: false });
      }
    },
    end,
  };
}

function registration(): AgentUpInit {
  return {
    event: {
      case: "registration",
      value: { name: "bot", stableId: "id-1", inboxSocketPath: "" },
    },
  };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolveSleep) => setTimeout(resolveSleep, ms));
}

async function waitFor(condition: () => boolean): Promise<void> {
  for (let attempts = 0; attempts < 500; attempts += 1) {
    if (condition()) {
      return;
    }
    await sleep(1);
  }
  throw new Error("the condition did not become true");
}

async function streamError(source: AsyncIterable<unknown>): Promise<unknown> {
  try {
    await source[Symbol.asyncIterator]().next();
    return undefined;
  } catch (reason) {
    return reason;
  }
}

describe("the fake Local server", () => {
  it("answers Hello with the SDK's protocol version and records the call", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const response = await client.hello({ protocolVersion: 1 });
      expect(response.protocolVersion).toBe(1);
      expect(fake.calls.map((call) => call.method)).toEqual(["Hello"]);
      expect(fake.calls[0]?.request).toMatchObject({ protocolVersion: 1 });
    } finally {
      await fake.close();
    }
  });

  it("answers from the handlers, including one set after start, and records calls in order", async () => {
    const fake = await FakeBroker.start({
      send: () => ({}),
      joinTopic: () => ({ topics: ["t1"] }),
    });
    try {
      const client = clientFor(fake.socketPath);
      await client.hello({ protocolVersion: 1 });
      await client.send({ agentId: "a", toAddress: "b", message: "hi" });
      const joined = await client.joinTopic({ agentId: "a", name: "t1" });
      fake.handlers.status = () => ({ alias: "hostA" });
      const status = await client.status({});
      expect(joined.topics).toEqual(["t1"]);
      expect(status.alias).toBe("hostA");
      expect(fake.calls.map((call) => call.method)).toEqual([
        "Hello",
        "Send",
        "JoinTopic",
        "Status",
      ]);
      expect(fake.calls[1]?.request).toMatchObject({ message: "hi" });
    } finally {
      await fake.close();
    }
  });

  it("answers a method with no handler as unimplemented", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const error = await client
        .listTopics({ agentId: "a" })
        .catch((reason: unknown) => reason);
      expect(error).toBeInstanceOf(ConnectError);
      expect((error as ConnectError).code).toBe(ConnectCode.Unimplemented);
      expect((error as ConnectError).rawMessage).toBe(
        "peerstest: ListTopics not implemented",
      );
      expect(fake.calls.at(-1)?.method).toBe("ListTopics");
    } finally {
      await fake.close();
    }
  });

  it("answers every other method with no handler as unimplemented", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const unary: [string, () => Promise<unknown>][] = [
        ["ListAgents", () => client.listAgents({ agentId: "a" })],
        ["LeaveTopic", () => client.leaveTopic({ agentId: "a", name: "t" })],
        ["ListBrokers", () => client.listBrokers({})],
        ["Connect", () => client.connect({ address: "peer.example" })],
        ["Disconnect", () => client.disconnect({ broker: "hostB", agentId: "a" })],
        ["CreatePairingKey", () => client.createPairingKey({ agentId: "a" })],
        ["GetConfig", () => client.getConfig({ key: "broker.alias" })],
        ["SetConfig", () => client.setConfig({ key: "broker.alias", value: "hostA" })],
        ["UpdateStatus", () => client.updateStatus({})],
        ["GetFilePolicy", () => client.getFilePolicy({ agentId: "a" })],
        ["ReportFileEvent", () => client.reportFileEvent({ agentId: "a" })],
      ];
      for (const [method, call] of unary) {
        const error = await call().catch((reason: unknown) => reason);
        expect(error).toBeInstanceOf(ConnectError);
        expect((error as ConnectError).code).toBe(ConnectCode.Unimplemented);
        expect((error as ConnectError).rawMessage).toBe(
          `peerstest: ${method} not implemented`,
        );
        expect(fake.calls.at(-1)?.method).toBe(method);
      }
      expect(fake.calls.map((call) => call.method)).toEqual(
        expect.arrayContaining(["GetFilePolicy", "ReportFileEvent"]),
      );
      const streams: [string, AsyncIterable<unknown>][] = [
        [
          "Register",
          client.register(
            channel<MessageInitShape<typeof RegisterRequestSchema>>().frames,
          ),
        ],
        ["Audit", client.audit({})],
        [
          "Transfer",
          client.transfer(channel<MessageInitShape<typeof TransferUpSchema>>().frames),
        ],
      ];
      for (const [method, source] of streams) {
        const error = await streamError(source);
        expect(error).toBeInstanceOf(ConnectError);
        expect((error as ConnectError).code).toBe(ConnectCode.Unimplemented);
        expect((error as ConnectError).rawMessage).toBe(
          `peerstest: ${method} not implemented`,
        );
      }
    } finally {
      await fake.close();
    }
  });

  it("lets a send handler refuse with an error built by ErrorStatus", async () => {
    const fake = await FakeBroker.start({
      send: () => {
        throw ErrorStatus(BrokerCode.NotFound, "no such agent");
      },
    });
    const client = new PeersClient({ socketPath: fake.socketPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id-1" },
        accept,
      );
      const conn = await fake.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      const failure = await agent
        .send("a@host", "hello")
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(NotFoundError);
      expect((failure as NotFoundError).message).toBe("not_found: no such agent");
      await agent.close();
    } finally {
      await client.close();
      await fake.close();
    }
  });

  it("maps Broker error codes to their gRPC statuses", () => {
    expect(ErrorStatus(BrokerCode.NotFound, "x").code).toBe(ConnectCode.NotFound);
    expect(ErrorStatus(BrokerCode.PermissionDenied, "x").code).toBe(
      ConnectCode.PermissionDenied,
    );
    expect(ErrorStatus(BrokerCode.QuotaExceeded, "x").code).toBe(
      ConnectCode.ResourceExhausted,
    );
    expect(ErrorStatus(BrokerCode.NotRegistered, "x").code).toBe(
      ConnectCode.FailedPrecondition,
    );
    expect(ErrorStatus(BrokerCode.ConnectionLost, "x").code).toBe(
      ConnectCode.Unavailable,
    );
    expect(ErrorStatus(BrokerCode.Refused, "x").code).toBe(
      ConnectCode.FailedPrecondition,
    );
    expect(ErrorStatus(BrokerCode.Busy, "x").code).toBe(
      ConnectCode.ResourceExhausted,
    );
    expect(ErrorStatus(99, "x").code).toBe(ConnectCode.Internal);
  });

  it("serves Audit events from the handler", async () => {
    const fake = await FakeBroker.start({
      audit: async function* () {
        yield { event: AuditEventKind.CONFIG_SET, actor: "someone" };
      },
    });
    try {
      const client = clientFor(fake.socketPath);
      const events = client.audit({ limit: 1 })[Symbol.asyncIterator]();
      const first = await events.next();
      expect(first.value?.actor).toBe("someone");
      expect(first.value?.event).toBe(AuditEventKind.CONFIG_SET);
      await events.return?.(undefined);
    } finally {
      await fake.close();
    }
  });

  it("serves a registration stream the test reads and answers in order", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();
      expect(agent.first.event.case).toBe("registration");
      expect(agent.first.event.value).toMatchObject({
        name: "bot",
        stableId: "id-1",
      });
      expect(fake.calls.at(-1)?.method).toBe("RegisterAgent");

      upstream.send({ event: { case: "nameReport", value: { name: "x" } } });
      upstream.send({
        event: { case: "statusReport", value: { status: AgentStatus.IDLE } },
      });
      expect(await agent.recv()).toMatchObject({ event: { case: "nameReport" } });
      expect(await agent.recv()).toMatchObject({
        event: { case: "statusReport" },
      });

      await agent.complete("agent-1", "bot@hostA", true);
      const completed = await responses.next();
      expect(completed.value?.event).toMatchObject({
        case: "registrationComplete",
        value: { agentId: "agent-1", agentAddress: "bot@hostA", autoJoin: true },
      });

      await agent.deliver({
        deliveryId: 1n,
        messageId: "m-1",
        sender: "sender@hostA#abcd",
        text: "hello",
        timeLimitMs: 1000,
      });
      const delivered = await responses.next();
      expect(delivered.value?.event).toMatchObject({
        case: "delivery",
        value: { text: "hello" },
      });

      agent.end();
      await expect(responses.next()).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
      upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("sends not_registered and agent_changed events", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();

      await agent.notRegistered(
        NotRegisteredReason.NAME_UNUSABLE,
        "the name contains a control character",
      );
      const refused = await responses.next();
      expect(refused.value?.event).toMatchObject({
        case: "notRegistered",
        value: {
          reason: NotRegisteredReason.NAME_UNUSABLE,
          detail: "the name contains a control character",
        },
      });

      await agent.changed({
        agentId: "agent-1",
        agentAddress: "bot@hostA",
        status: AgentStatus.BUSY,
        previousName: "old",
      });
      const changed = await responses.next();
      expect(changed.value?.event).toMatchObject({
        case: "agentChanged",
        value: { agentId: "agent-1", status: AgentStatus.BUSY },
      });

      agent.end();
      await expect(responses.next()).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
      upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("refuses a stream with one decodable ErrorDetail", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();

      agent.refuse(ConnectCode.FailedPrecondition, {
        code: ErrorCode.NOT_FOUND,
        message: "no such agent",
      });
      const error = await responses.next().catch((reason: unknown) => reason);
      expect(error).toBeInstanceOf(ConnectError);
      const connectError = error as ConnectError;
      expect(connectError.code).toBe(ConnectCode.FailedPrecondition);
      const details = connectError.findDetails(ErrorDetailSchema);
      expect(details).toHaveLength(1);
      expect(details[0]?.code).toBe(ErrorCode.NOT_FOUND);
      expect(details[0]?.message).toBe("no such agent");

      agent.refuse(ConnectCode.FailedPrecondition, {
        code: ErrorCode.NOT_FOUND,
        message: "again",
      });
      upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("ends a stream with Unavailable and no ErrorDetail", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();
      agent.end();

      const error = await responses.next().catch((reason: unknown) => reason);
      expect(error).toBeInstanceOf(ConnectError);
      const connectError = error as ConnectError;
      expect(connectError.code).toBe(ConnectCode.Unavailable);
      expect(connectError.findDetails(ErrorDetailSchema)).toHaveLength(0);
      expect(
        connectError.rawMessage,
      ).toBe("peerstest: server ended the register agent stream");

      await expect(agent.complete("agent-1", "bot@hostA")).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
      agent.end();
      agent.end();
      upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("queues upstream frames that arrive before recv is called", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();
      upstream.send({ event: { case: "nameReport", value: { name: "one" } } });
      upstream.send({ event: { case: "nameReport", value: { name: "two" } } });
      await sleep(20);

      expect(await agent.recv()).toMatchObject({
        event: { case: "nameReport", value: { name: "one" } },
      });
      expect(await agent.recv()).toMatchObject({
        event: { case: "nameReport", value: { name: "two" } },
      });

      upstream.end();
      await sleep(20);
      expect(await agent.recv()).toBeNull();
      expect(await agent.recv()).toBeNull();

      agent.end();
      await expect(responses.next()).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
    } finally {
      await fake.close();
    }
  });

  it("queues downstream frames sent together with the ending", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();
      void agent.complete("agent-1", "bot@hostA");
      void agent.deliver({
        deliveryId: 3n,
        messageId: "m-3",
        sender: "sender@hostA#abcd",
        text: "queued",
        timeLimitMs: 1000,
      });
      agent.end();

      const completed = await responses.next();
      expect(completed.value?.event).toMatchObject({
        case: "registrationComplete",
      });
      const delivered = await responses.next();
      expect(delivered.value?.event).toMatchObject({
        case: "delivery",
        value: { text: "queued" },
      });
      await expect(responses.next()).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
      upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("hands out a registration that arrived before nextAgent was called", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      await waitFor(() =>
        fake.calls.some((call) => call.method === "RegisterAgent"),
      );
      const agent = await fake.nextAgent();
      expect(agent.first.event.case).toBe("registration");

      agent.end();
      await expect(responses.next()).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
      upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("serves a registration stream that ends before its first frame", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.end();
      const first = await responses.next();
      expect(first.done).toBe(true);
      expect(fake.calls.some((call) => call.method === "RegisterAgent")).toBe(false);
      const fresh = clientFor(fake.socketPath);
      expect((await fresh.hello({ protocolVersion: 1 })).protocolVersion).toBe(1);
    } finally {
      await fake.close();
    }
  });

  it("stops serving a registration stream when its call is aborted", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const controller = new AbortController();
      const responses = client.registerAgent(upstream.frames, {
        signal: controller.signal,
      })[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();
      controller.abort(new Error("the test ended the call"));
      await expect(responses.next()).rejects.toBeInstanceOf(ConnectError);
      await expect
        .poll(
          async () => {
            try {
              await agent.complete("agent-1", "bot@hostA");
              return "sent";
            } catch {
              return "ended";
            }
          },
          { timeout: 2000 },
        )
        .toBe("ended");
      upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("keeps the downstream open after the client ends its sending side", async () => {
    const fake = await FakeBroker.start();
    try {
      const client = clientFor(fake.socketPath);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();

      upstream.send(registration());
      const agent = await fake.nextAgent();
      upstream.end();
      expect(await agent.recv()).toBeNull();

      await agent.deliver({
        deliveryId: 2n,
        messageId: "m-2",
        sender: "sender@hostA#abcd",
        text: "still open",
        timeLimitMs: 500,
      });
      const delivered = await responses.next();
      expect(delivered.value?.event).toMatchObject({
        case: "delivery",
        value: { text: "still open" },
      });

      agent.end();
      await expect(responses.next()).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
    } finally {
      await fake.close();
    }
  });

  it("returns from stop() while a send handler is still pending", async () => {
    const broker = await FakeBroker.start();
    let received: (() => void) | undefined;
    const gotRequest = new Promise<void>((resolveRequest) => {
      received = resolveRequest;
    });
    broker.handlers.send = () => {
      received?.();
      return new Promise<never>(() => {});
    };
    const store = new RecordingStore();
    const client = new PeersClient({ socketPath: broker.socketPath });
    const agent = await client.register(
      { name: "bot", stableId: "id-1", store },
      accept,
    );
    try {
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      const pending = agent
        .send("a@host", "hello")
        .catch((error: unknown) => error);
      await gotRequest;

      await withTimeout(broker.stop(), 3000);
      const failure = await withTimeout(pending, 3000);
      expect(failure).toBeInstanceOf(DeliveryUnknownError);
      expect((failure as DeliveryUnknownError).brokerAnswered).toBe(false);
      expect(store.records.at(-1)?.result).toBe("unknown");
    } finally {
      await agent.close();
      await client.close();
      await broker.close();
    }
  });

  it("stop() ends streams and restart() serves again on the same path", async () => {
    const fake = await FakeBroker.start();
    try {
      const path = fake.socketPath;
      const client = clientFor(path);
      const upstream = channel<AgentUpInit>();
      const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();
      // The bidi call starts its transport request eagerly, so this read must
      // observe the session's loss; a read left unclaimed until after stop()
      // lets the canceled request reject unhandled.
      const firstRead = responses.next().then(
        () => undefined,
        (error: unknown) => error,
      );

      upstream.send(registration());
      await fake.nextAgent();

      await fake.stop();
      await expect(withTimeout(firstRead, 3000)).resolves.toBeInstanceOf(ConnectError);
      upstream.end();

      await fake.restart();
      expect(fake.socketPath).toBe(path);
      const restarted = clientFor(fake.socketPath);
      expect((await restarted.hello({ protocolVersion: 1 })).protocolVersion).toBe(1);
    } finally {
      await fake.close();
    }
  });

  it("rejects nextAgent when the server stops", async () => {
    const fake = await FakeBroker.start();
    try {
      const waiting = fake.nextAgent();
      const rejected = expect(waiting).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
      await fake.stop();
      await rejected;
      await expect(fake.nextAgent()).rejects.toMatchObject({
        code: ConnectCode.Unavailable,
      });
    } finally {
      await fake.close();
    }
  });

  it("removes the socket directory on close", async () => {
    const fake = await FakeBroker.start();
    const path = fake.socketPath;
    expect(existsSync(path)).toBe(true);
    await fake.close();
    await fake.close();
    expect(() => fake.socketPath).toThrow("the fake Broker is not started");
    expect(existsSync(path)).toBe(false);
    expect(existsSync(dirname(path))).toBe(false);
  });

  it("falls back to /tmp when the given base makes the path too long", async () => {
    const base = await mkdtemp(join(tmpdir(), "peers-long-"));
    try {
      const deep = join(base, "x".repeat(60));
      await mkdir(deep);
      const directory = await socketDir(deep);
      try {
        expect(directory.startsWith(deep)).toBe(false);
        expect(directory.length).toBeLessThanOrEqual(78);
      } finally {
        await rm(directory, { recursive: true, force: true });
      }
    } finally {
      await rm(base, { recursive: true, force: true });
    }
  });
});

describe("the fake file policy", () => {
  it("returns the defaults of design-config.md", () => {
    const policy = defaultFilePolicy();
    expect(policy.receiveDir).toBe("");
    expect(policy.receiveQuotaMib).toBe(10240n);
    expect(policy.minFreeMib).toBe(1024n);
    expect(policy.offerLifetime?.seconds).toBe(1800n);
    expect(policy.resumeWindow?.seconds).toBe(300n);
    expect(policy.stallTimeout?.seconds).toBe(120n);
    expect([...policy.noWriteDirs]).toEqual([...DEFAULT_NO_WRITE_DIRS]);
    expect([...policy.neverSend]).toEqual([...DEFAULT_NEVER_SEND]);
    expect(policy.noWriteDirs).toContain(".git");
    expect(policy.neverSend).toContain("/proc");
  });

  it("hands a fresh copy of the list defaults", () => {
    const first = defaultFilePolicy();
    const second = defaultFilePolicy();
    expect(first.noWriteDirs).not.toBe(second.noWriteDirs);
  });

  it("answers GetFilePolicy with the policy", async () => {
    const policy = defaultFilePolicy();
    policy.receiveQuotaMib = 7n;
    const fake = await FakeBroker.start({ getFilePolicy: filePolicyAnswer(policy) });
    try {
      const client = clientFor(fake.socketPath);
      const answer = await client.getFilePolicy({ agentId: "a" });
      expect(answer.receiveQuotaMib).toBe(7n);
      expect(fake.calls.at(-1)?.method).toBe("GetFilePolicy");
    } finally {
      await fake.close();
    }
  });
});

describe("the fake Broker's file relay", () => {
  function offer(offerId: string) {
    return create(FileMessageSchema, {
      offerId,
      kind: {
        case: "offer",
        value: create(FileOfferSchema, {
          path: "/home/a/f.txt",
          realPath: "/home/a/f.txt",
          name: "f.txt",
          pathType: "file",
          size: 3n,
          sha256: "ab".repeat(32),
          mode: 0o644,
          owner: { uid: 1000, name: "a" },
          modified: "2026-12-14T01:02:03Z",
          delivery: "inline",
          mediaType: "text/plain",
          expiresInMs: 1_800_000n,
        }),
      },
    });
  }

  async function attach(
    fake: FakeBroker,
    agentId: string,
    address: string,
  ): Promise<{
    client: Client<typeof Local>;
    conn: Awaited<ReturnType<FakeBroker["nextAgent"]>>;
    responses: AsyncIterator<MessageInitShape<typeof AgentDownSchema>>;
    upstream: Channel<AgentUpInit>;
  }> {
    const client = clientFor(fake.socketPath);
    const upstream = channel<AgentUpInit>();
    const responses = client.registerAgent(upstream.frames)[Symbol.asyncIterator]();
    upstream.send(registration());
    const conn = await fake.nextAgent();
    await conn.complete(agentId, address);
    await responses.next();
    return { client, conn, responses, upstream };
  }

  function report(
    upstream: Channel<AgentUpInit>,
    deliveryId: bigint,
  ): void {
    upstream.send({
      event: {
        case: "deliveryReport",
        value: { deliveryId, outcome: DeliveryOutcome.ACCEPTED, detail: "" },
      },
    });
  }

  it("relays a file message with the sender's unique address and sender_allowed", async () => {
    const fake = await FakeBroker.start();
    fake.relayFiles();
    try {
      const a = await attach(fake, "agent-a", "alice@hostA");
      const b = await attach(fake, "agent-b", "bob@hostB");
      expect(b.conn.uniqueAddress).toMatch(/^bob \[[0-9a-f]{6}\]@[0-9a-f]{64}$/);
      const file = offer("11111111-1111-4111-8111-111111111111");
      const sending = a.client.send({
        agentId: "agent-a",
        toAddress: b.conn.uniqueAddress,
        message: "",
        file,
        messageId: "00000000-0000-4000-8000-000000000001",
      });
      const delivered = await b.responses.next();
      expect(delivered.value?.event.case).toBe("delivery");
      if (delivered.value?.event.case !== "delivery") {
        throw new Error("no delivery");
      }
      const value = delivered.value.event.value;
      expect(value.file?.offerId).toBe(file.offerId);
      expect(value.senderUniqueAddress).toBe(a.conn.uniqueAddress);
      expect(value.senderAllowed).toBe(true);
      report(b.upstream, value.deliveryId);
      await sending;
      a.upstream.end();
      b.upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("answers a repeated message id with the stored outcome and delivers once", async () => {
    const fake = await FakeBroker.start();
    fake.relayFiles();
    try {
      const a = await attach(fake, "agent-a", "alice@hostA");
      const b = await attach(fake, "agent-b", "bob@hostB");
      const first = offer("22222222-2222-4222-8222-222222222222");
      const second = offer("33333333-3333-4333-8333-333333333333");
      const base = {
        agentId: "agent-a",
        toAddress: b.conn.uniqueAddress,
        message: "",
      };
      const sendingFirst = a.client.send({
        ...base,
        file: first,
        messageId: "00000000-0000-4000-8000-000000000002",
      });
      const firstDelivery = await b.responses.next();
      if (firstDelivery.value?.event.case !== "delivery") {
        throw new Error("no delivery");
      }
      report(b.upstream, firstDelivery.value.event.value.deliveryId);
      await sendingFirst;
      await a.client.send({ ...base, file: first, messageId: "00000000-0000-4000-8000-000000000002" });
      const sendingSecond = a.client.send({
        ...base,
        file: second,
        messageId: "00000000-0000-4000-8000-000000000003",
      });
      const delivered = await b.responses.next();
      if (delivered.value?.event.case !== "delivery") {
        throw new Error("no delivery");
      }
      expect(delivered.value.event.value.file?.offerId).toBe(second.offerId);
      report(b.upstream, delivered.value.event.value.deliveryId);
      await sendingSecond;
      a.upstream.end();
      b.upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("answers a send to an unknown address with not_found", async () => {
    const fake = await FakeBroker.start();
    fake.relayFiles();
    try {
      const a = await attach(fake, "agent-a", "alice@hostA");
      const failure = await a.client
        .send({
          agentId: "agent-a",
          toAddress: "nobody@nowhere",
          message: "",
          file: offer("44444444-4444-4444-8444-444444444444"),
          messageId: "00000000-0000-4000-8000-000000000004",
        })
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(ConnectError);
      expect((failure as ConnectError).code).toBe(ConnectCode.NotFound);
      const [detail] = (failure as ConnectError).findDetails(ErrorDetailSchema);
      expect(detail?.code).toBe(ErrorCode.NOT_FOUND);
      a.upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("answers a text send without delivering", async () => {
    const fake = await FakeBroker.start();
    fake.relayFiles();
    try {
      const a = await attach(fake, "agent-a", "alice@hostA");
      const b = await attach(fake, "agent-b", "bob@hostB");
      await a.client.send({
        agentId: "agent-a",
        toAddress: b.conn.uniqueAddress,
        message: "hi",
      });
      expect(fake.calls.filter((call) => call.method === "Send")).toHaveLength(1);
      a.upstream.end();
      b.upstream.end();
    } finally {
      await fake.close();
    }
  });

  it("relays an inline file between two real agents", { timeout: 15_000 }, async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-e2e-"));
    const receiveDir = join(work, "received");
    const policy = defaultFilePolicy();
    policy.minFreeMib = 0n;
    policy.noWriteDirs = [];
    policy.receiveDir = receiveDir;
    const fake = await FakeBroker.start({ getFilePolicy: filePolicyAnswer(policy) });
    fake.relayFiles();
    const client = new PeersClient({ socketPath: fake.socketPath });
    try {
      const path = join(work, "report.txt");
      await writeFile(path, "hello file");
      const received: FileEvent[] = [];
      const sent: FileEvent[] = [];
      let textCalls = 0;
      const agentA = await client.register(
        {
          name: "alice",
          stableId: "a-1",
          fileHandler: (event: FileEvent) => {
            sent.push(event);
          },
        },
        () => {
          textCalls += 1;
          return "accepted";
        },
      );
      const connA = await fake.nextAgent();
      await connA.complete("agent-a", "alice@hostA");
      await agentA.waitRegistered();
      const agentB = await client.register(
        {
          name: "bob",
          stableId: "b-1",
          fileHandler: (event: FileEvent) => {
            received.push(event);
            if (event.kind === "offered") {
              void agentB.acceptFile(event.transfer.offerId);
            }
          },
        },
        () => {
          textCalls += 1;
          return "accepted";
        },
      );
      const connB = await fake.nextAgent();
      await connB.complete("agent-b", "bob@hostB");
      await agentB.waitRegistered();

      await agentA.sendFile(connB.uniqueAddress, path, { note: "the report" });
      const deadline = performance.now() + 8000;
      while (
        !received.some(
          (event) => event.kind === "received" && event.transfer.localPath !== "",
        )
      ) {
        if (performance.now() > deadline) {
          throw new Error("the file did not arrive");
        }
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      const delivered = received.find((event) => event.kind === "received");
      expect(delivered?.transfer.state).toBe("completed");
      expect(await readFile(delivered!.transfer.localPath, "utf8")).toBe("hello file");
      const senderDeadline = performance.now() + 5000;
      while (!sent.some((event) => event.kind === "completed")) {
        if (performance.now() > senderDeadline) {
          throw new Error("the sender did not complete");
        }
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      expect(sent.find((event) => event.kind === "completed")?.transfer.state).toBe(
        "completed",
      );
      expect(textCalls).toBe(0);
      await agentA.close();
      await agentB.close();
    } finally {
      await client.close();
      await fake.close();
      await rm(work, { recursive: true, force: true });
    }
  });
});

interface TransferRun {
  readonly down: AsyncIterator<TransferDown>;
  readonly up: Channel<MessageInitShape<typeof TransferUpSchema>>;
}

function openTransfer(
  client: Client<typeof Local>,
  open: { agentId: string; offerId: string; peerAddress: string },
): TransferRun {
  const up = channel<MessageInitShape<typeof TransferUpSchema>>();
  const down = client.transfer(up.frames)[Symbol.asyncIterator]();
  up.send({ msg: { case: "open", value: open } });
  return { down, up };
}

function recordFrame(bytes: Uint8Array): MessageInitShape<typeof TransferUpSchema> {
  return { msg: { case: "record", value: bytes } };
}

describe("the fake Broker's transfer splice", () => {
  it("opens both streams with TRANSFER_PATH_LOCAL once both have opened", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    try {
      const client = clientFor(fake.socketPath);
      const a = openTransfer(client, { agentId: "a", offerId: "o1", peerAddress: "b" });
      const b = openTransfer(client, { agentId: "b", offerId: "o1", peerAddress: "a" });
      const [aOpened, bOpened] = await Promise.all([a.down.next(), b.down.next()]);
      expect(aOpened.done).toBe(false);
      expect(bOpened.done).toBe(false);
      const aMsg = aOpened.value?.msg;
      const bMsg = bOpened.value?.msg;
      expect(aMsg?.case).toBe("opened");
      expect(bMsg?.case).toBe("opened");
      if (aMsg?.case === "opened") {
        expect(aMsg.value.path).toBe(TransferPath.LOCAL);
      }
      if (bMsg?.case === "opened") {
        expect(bMsg.value.path).toBe(TransferPath.LOCAL);
      }
      a.up.end();
      b.up.end();
      await a.down.return?.(undefined);
      await b.down.return?.(undefined);
    } finally {
      await fake.close();
    }
  });

  it("copies records from each stream to the other", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    try {
      const client = clientFor(fake.socketPath);
      const a = openTransfer(client, { agentId: "a", offerId: "o2", peerAddress: "b" });
      const b = openTransfer(client, { agentId: "b", offerId: "o2", peerAddress: "a" });
      await Promise.all([a.down.next(), b.down.next()]);

      const fromA = new Uint8Array([1, 2, 3]);
      a.up.send(recordFrame(fromA));
      const atB = await b.down.next();
      expect(atB.value?.msg.case).toBe("record");
      if (atB.value?.msg.case === "record") {
        expect(atB.value.msg.value).toEqual(fromA);
      }

      const fromB = new Uint8Array([4, 5, 6]);
      b.up.send(recordFrame(fromB));
      const atA = await a.down.next();
      expect(atA.value?.msg.case).toBe("record");
      if (atA.value?.msg.case === "record") {
        expect(atA.value.msg.value).toEqual(fromB);
      }

      a.up.end();
      b.up.end();
      await a.down.return?.(undefined);
      await b.down.return?.(undefined);
    } finally {
      await fake.close();
    }
  });

  it("ends the partner with connection_lost when one stream ends", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    try {
      const client = clientFor(fake.socketPath);
      const a = openTransfer(client, { agentId: "a", offerId: "o3", peerAddress: "b" });
      const b = openTransfer(client, { agentId: "b", offerId: "o3", peerAddress: "a" });
      await Promise.all([a.down.next(), b.down.next()]);

      a.up.end();
      const aEnd = await a.down.next();
      expect(aEnd.done).toBe(true);

      const failure = await b.down.next().catch((reason: unknown) => reason);
      expect(failure).toBeInstanceOf(ConnectError);
      const connectError = failure as ConnectError;
      expect(connectError.code).toBe(ConnectCode.Unavailable);
      const [detail] = connectError.findDetails(ErrorDetailSchema);
      expect(detail?.code).toBe(ErrorCode.CONNECTION_LOST);
    } finally {
      await fake.close();
    }
  });

  it("delivers a queued record before the partner's ending", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    try {
      const client = clientFor(fake.socketPath);
      const a = openTransfer(client, { agentId: "a", offerId: "o5", peerAddress: "b" });
      const b = openTransfer(client, { agentId: "b", offerId: "o5", peerAddress: "a" });
      await Promise.all([a.down.next(), b.down.next()]);

      a.up.send(recordFrame(new Uint8Array([9])));
      a.up.end();
      const atB = await b.down.next();
      expect(atB.value?.msg.case).toBe("record");
      if (atB.value?.msg.case === "record") {
        expect(Array.from(atB.value.msg.value)).toEqual([9]);
      }
      const after = await b.down.next().catch((reason: unknown) => reason);
      expect(after).toBeInstanceOf(ConnectError);
      expect((after as ConnectError).code).toBe(ConnectCode.Unavailable);
    } finally {
      await fake.close();
    }
  });

  it("leaves a lone stream open and clears it when it ends", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    try {
      const client = clientFor(fake.socketPath);
      const lone = openTransfer(client, { agentId: "a", offerId: "o4", peerAddress: "b" });
      lone.up.end();
      const end = await lone.down.next();
      expect(end.done).toBe(true);
      expect(end.value).toBeUndefined();

      // The ended lone stream left no waiting entry: a later pair still opens.
      const a = openTransfer(client, { agentId: "a", offerId: "o4", peerAddress: "b" });
      const b = openTransfer(client, { agentId: "b", offerId: "o4", peerAddress: "a" });
      const [aOpened, bOpened] = await Promise.all([a.down.next(), b.down.next()]);
      expect(aOpened.value?.msg.case).toBe("opened");
      expect(bOpened.value?.msg.case).toBe("opened");
      a.up.end();
      b.up.end();
      await a.down.return?.(undefined);
      await b.down.return?.(undefined);
    } finally {
      await fake.close();
    }
  });
});

describe("the transfer splice keeps offer ids apart", () => {
  it("pairs each offer id with its own partner", async () => {
    const fake = await FakeBroker.start({ transfer: transferSplice() });
    try {
      const client = clientFor(fake.socketPath);
      const a1 = openTransfer(client, { agentId: "a", offerId: "o-a", peerAddress: "b" });
      const a2 = openTransfer(client, { agentId: "a", offerId: "o-b", peerAddress: "b" });
      const b1 = openTransfer(client, { agentId: "b", offerId: "o-a", peerAddress: "a" });
      const b2 = openTransfer(client, { agentId: "b", offerId: "o-b", peerAddress: "a" });
      const opened = await Promise.all([a1.down.next(), a2.down.next(), b1.down.next(), b2.down.next()]);
      for (const frame of opened) {
        expect(frame.value?.msg.case).toBe("opened");
      }
      a1.up.send(recordFrame(new Uint8Array([1])));
      a2.up.send(recordFrame(new Uint8Array([2])));
      const [one, two] = await Promise.all([b1.down.next(), b2.down.next()]);
      expect(one.value?.msg.case).toBe("record");
      expect(two.value?.msg.case).toBe("record");
      if (one.value?.msg.case === "record") {
        expect(Array.from(one.value.msg.value)).toEqual([1]);
      }
      if (two.value?.msg.case === "record") {
        expect(Array.from(two.value.msg.value)).toEqual([2]);
      }
      for (const run of [a1, a2, b1, b2]) {
        run.up.end();
        await run.down.return?.(undefined);
      }
    } finally {
      await fake.close();
    }
  });
});
