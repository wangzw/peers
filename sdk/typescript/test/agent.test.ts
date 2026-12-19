/**
 * Tests of one agent's registration lifecycle, delivery dispatch, typed
 * operations and topic memory against the fake Broker.
 */

import { createHash } from "node:crypto";
import { getEventListeners } from "node:events";
import net from "node:net";
import { performance } from "node:perf_hooks";

import {
  Code as ConnectCode,
  ConnectError,
  createClient,
} from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import { describe, expect, it } from "vitest";

import {
  BrokerDegradedError,
  BrokerUnavailableError,
  DeliveryUnknownError,
  EARLIER_SESSION_ID_TEXT,
  EMPTY_TOPIC_NAME_TEXT,
  InvalidArgumentError,
  LISTING_NOT_MADE_TEXT,
  NO_DEFAULT_TOPIC_TEXT,
  NotFoundError,
  NotRegisteredError,
  PeersError,
  PermissionDeniedError,
  QuotaExceededError,
  REMEMBERED_SESSION_ID_TEXT,
  REPORT_SESSION_PLAIN_TEXT,
  SEND_NOT_MADE_TEXT,
  SESSION_FAILED_TEXT,
  SESSION_ID_TEXT,
  SESSION_PROCESS_TEXT,
  SESSION_SAME_PROCESS_TEXT,
  VersionMismatchError,
} from "../src/errors.js";
import {
  AgentStatus,
  DeliveryOutcome,
  ErrorCode,
  ErrorDetailSchema,
  Local,
  NotRegisteredReason,
  type JoinTopicRequest,
  type LeaveTopicRequest,
} from "../src/gen/pkg/peers/localpb/local_pb.js";
import {
  Client,
  NotFoundError as PublicNotFoundError,
  type Agent,
  type AgentOptions,
  type FileEvent,
} from "../src/index.js";
import type { SessionReport, SessionValue } from "../src/session.js";
import { Code, type Outcome, type Phase } from "../src/status.js";
import type { Record as StoredRecord, Store } from "../src/store.js";
import type { Logger, Topic } from "../src/topics.js";
import {
  FakeBroker,
  ErrorStatus,
  defaultFilePolicy,
  filePolicyAnswer,
  transferSplice,
  type FakeAgentConn,
} from "../src/testing.js";
import { channelOpener, runSender } from "../src/transfer/channel.js";
import { agreeSecret, ephemeralKeyPair } from "../src/transfer/seal.js";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const accept = (): Outcome => "accepted";

async function sleep(milliseconds: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function waitUntil(condition: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!condition()) {
    if (performance.now() > deadline) {
      throw new Error("the condition did not become true");
    }
    await sleep(5);
  }
}

function withTimeout<T>(promise: Promise<T>, milliseconds = 5000): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("timed out")), milliseconds);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

class RecordingStore implements Store {
  readonly saved: Topic[][] = [];
  readonly records: StoredRecord[] = [];
  readonly loaded: Topic[];

  constructor(loaded: Topic[] = []) {
    this.loaded = loaded;
  }

  async loadTopics(): Promise<Topic[]> {
    return this.loaded;
  }

  async saveTopics(topics: Topic[]): Promise<void> {
    this.saved.push(topics.map((topic) => ({ ...topic })));
  }

  async appendRecord(record: StoredRecord): Promise<void> {
    this.records.push(record);
  }
}

function brokerRefusal(
  connectCode: ConnectCode,
  code: ErrorCode,
  message: string,
): ConnectError {
  return new ConnectError("refused", connectCode, undefined, [
    { desc: ErrorDetailSchema, value: { code, message } },
  ]);
}

function delivery(id: number, text = "hi", limitMs = 4000) {
  return {
    deliveryId: BigInt(id),
    messageId: `m-${id}`,
    sender: "sender@hostA#abcd",
    text,
    timeLimitMs: limitMs,
  };
}

async function nextUp(conn: FakeAgentConn) {
  const up = await withTimeout(conn.recv());
  if (up === null) {
    throw new Error("the stream ended before the expected frame");
  }
  return up;
}

async function nextReport(conn: FakeAgentConn) {
  for (;;) {
    const up = await nextUp(conn);
    if (up.event.case === "deliveryReport") {
      return up.event.value;
    }
  }
}

async function startAgent(
  broker: FakeBroker,
  client: Client,
  extra: Partial<AgentOptions> = {},
): Promise<{ agent: Agent; conn: FakeAgentConn }> {
  const agent = await client.register(
    { name: "bot", stableId: "id-1", ...extra },
    accept,
  );
  const conn = await broker.nextAgent();
  await conn.complete("agent-1", "bot@hostA");
  await agent.waitRegistered();
  return { agent, conn };
}

const STARTED_AT = 1_700_000_000_000;

function sessionReport(overrides: Partial<SessionReport> = {}): SessionReport {
  return {
    pid: 4242,
    startedAt: new Date(STARTED_AT),
    sessionId: "session-a",
    ...overrides,
  };
}

function sessionValue(overrides: Partial<SessionValue> = {}): SessionValue {
  return {
    sessionId: "session-a",
    name: "bot",
    topics: [{ name: "t1", public: true, description: "d1" }],
    updatedAt: new Date(STARTED_AT + 500),
    ...overrides,
  };
}

function valueInit(overrides: {
  sessionId?: string;
  name?: string;
  topics?: { name: string; isPublic?: boolean; description?: string }[];
  updatedAtMs?: bigint;
} = {}) {
  return {
    sessionId: overrides.sessionId ?? "session-a",
    name: overrides.name ?? "bot",
    topics: overrides.topics ?? [],
    updatedAtMs: overrides.updatedAtMs ?? BigInt(STARTED_AT + 500),
  };
}

function firstSession(): SessionReport | Promise<SessionReport> {
  return sessionReport();
}

function holdBackoff(agent: Agent): {
  readonly waits: number[];
  next(): Promise<void>;
} {
  const waits: number[] = [];
  let release: (() => void) | undefined;
  agent.registrationWait = (milliseconds, signal) => {
    waits.push(milliseconds);
    return new Promise<void>((resolve, reject) => {
      if (signal.aborted) {
        reject(signal.reason);
        return;
      }
      const onAbort = (): void => {
        reject(signal.reason);
      };
      signal.addEventListener("abort", onAbort, { once: true });
      release = () => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      };
    });
  };
  return {
    waits,
    async next(): Promise<void> {
      await waitUntil(() => release !== undefined, 5000);
      const run = release;
      release = undefined;
      run?.();
    },
  };
}

function expectSessionFailedError(
  error: unknown,
  causeText: string,
  cause: unknown,
): void {
  expect(error).toBeInstanceOf(InvalidArgumentError);
  const err = error as InvalidArgumentError & { cause?: unknown };
  expect(err.code).toBe(Code.InvalidArgument);
  expect(err.text).toBe(SESSION_FAILED_TEXT.replace("{cause}", () => causeText));
  expect(err.message).toBe(
    `invalid_argument: ${SESSION_FAILED_TEXT.replace("{cause}", () => causeText)}`,
  );
  expect(err.cause).toBe(cause);
}

function errorOf(run: () => void): unknown {
  try {
    run();
  } catch (error) {
    return error;
  }
  throw new Error("the call did not throw");
}

const noBrokerPath = "/nonexistent/peers-test/broker.sock";

describe("the client's register", () => {
  it("keeps dollar patterns in a loadTopics cause", async () => {
    const client = new Client({ socketPath: noBrokerPath });
    const cause = new Error("a$&b$$c");
    const store: Store = {
      loadTopics: async () => {
        throw cause;
      },
      saveTopics: async () => undefined,
      appendRecord: async () => undefined,
    };
    try {
      const failure = await client
        .register({ name: "bot", stableId: "id", store }, accept)
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PeersError);
      expect((failure as Error).message).toBe("loading the agent's topics: a$&b$$c");
      expect((failure as Error).cause).toBe(cause);
    } finally {
      await client.close();
    }
  });
});

describe("the agent's registration state", () => {
  it("reports a degraded Broker as waiting", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      await conn.notRegistered(
        NotRegisteredReason.BROKER_DEGRADED,
        "diagnostics only",
      );
      await waitUntil(() => agent.state.phase === "waiting");
      const err = agent.state.err;
      expect(err).toBeInstanceOf(BrokerDegradedError);
      expect((err as BrokerDegradedError).code).toBe(19);
      expect((err as BrokerDegradedError).reason).toBe("broker_degraded");
      expect((err as BrokerDegradedError).text).toBe("diagnostics only");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports another not_registered reason", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      await conn.notRegistered(NotRegisteredReason.NAME_UNUSABLE, "pick another name");
      await waitUntil(() => agent.state.phase === "waiting");
      const err = agent.state.err;
      expect(err).toBeInstanceOf(NotRegisteredError);
      expect((err as NotRegisteredError).reason).toBe("name_unusable");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("stays refused for a refusal of the statement until the agent is renamed", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      conn.refuse(
        ConnectCode.InvalidArgument,
        { code: ErrorCode.INVALID_ARGUMENT, message: "bad name" },
      );
      await waitUntil(() => agent.state.phase === "refused");
      const err = agent.state.err;
      expect(err).toBeInstanceOf(InvalidArgumentError);
      expect((err as InvalidArgumentError).message).toBe("invalid_argument: bad name");

      agent.rename("newbot");
      const second = await broker.nextAgent();
      expect(second.first.event.case).toBe("registration");
      expect(
        second.first.event.case === "registration" ? second.first.event.value.name : "",
      ).toBe("newbot");
      await second.complete("agent-2", "newbot@hostA");
      await agent.waitRegistered();
      expect(agent.state.agentId).toBe("agent-2");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports an unimplemented RegisterAgent as a version mismatch", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      conn.refuse(ConnectCode.Unimplemented);
      await waitUntil(() => agent.state.err instanceof VersionMismatchError);
      expect(agent.state.phase).toBe("connecting");
      expect((agent.state.err as VersionMismatchError).message).toBe(
        "version_mismatch: the running Broker is an older peers than this adapter; " +
          "restart it with the installed peers",
      );
      await expect(agent.waitRegistered({ timeoutMs: 500 })).rejects.toBeInstanceOf(
        VersionMismatchError,
      );
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports a Hello version mismatch with its unavailable reason", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => ({ protocolVersion: 2 });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      await waitUntil(() => agent.state.err instanceof VersionMismatchError);
      const err = agent.state.err as VersionMismatchError;
      expect(agent.state.phase).toBe("connecting");
      expect(err.unavailable).toBeInstanceOf(BrokerUnavailableError);
      expect(err.unavailable?.phase).toBe("version_mismatch");
      expect(err.message).toBe(
        "the running Broker speaks local protocol version 2; this program speaks version 1. " +
          "To fix it, restart the Broker of this account with the same peers version as this " +
          "program, either with `peers-broker install` or by running `peers-broker run` in a " +
          "terminal; this program reconnects by itself",
      );
      await expect(agent.waitRegistered({ timeoutMs: 500 })).rejects.toBeInstanceOf(
        VersionMismatchError,
      );
      // A retry reports the same mismatch again, which leaves the state equal.
      await sleep(400);
      expect(agent.state.err).toBeInstanceOf(VersionMismatchError);
      await withTimeout(agent.close(), 3000);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("ends a version-mismatch wait when the agent closes", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => ({ protocolVersion: 2 });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      await waitUntil(() => agent.state.err instanceof VersionMismatchError);
      await withTimeout(agent.close(), 1000);
      expect(agent.state.phase).toBe("closed");
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("updates a registered state from agent_changed", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent, conn } = await startAgent(broker, client);
      await conn.changed({
        agentId: "agent-1",
        agentAddress: "renamed@hostA",
        agentUniqueAddress: "renamed [x]@fp",
        status: AgentStatus.BUSY,
        previousName: "bot",
      });
      await waitUntil(() => agent.state.address === "renamed@hostA");
      expect(agent.state.uniqueAddress).toBe("renamed [x]@fp");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("takes the sender field from registration_complete and agent_changed", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const senderFields: string[] = [];
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          onState: (state) => senderFields.push(state.senderField),
        },
        accept,
      );
      const conn = await broker.nextAgent();
      expect(agent.state.senderField).toBe("");
      await conn.complete("agent-1", "bot@hostA", false, "", "bot@hostA#0123456789ab");
      await agent.waitRegistered();
      expect(agent.state.senderField).toBe("bot@hostA#0123456789ab");

      await conn.changed({
        agentId: "agent-1",
        agentAddress: "bot@hostA",
        agentSenderField: "bot@hostA#fedcba987654",
      });
      await waitUntil(() => agent.state.senderField === "bot@hostA#fedcba987654");
      expect(senderFields).toContain("bot@hostA#fedcba987654");

      await conn.changed({
        agentId: "agent-1",
        agentAddress: "renamed@hostA",
        agentSenderField: "",
      });
      await waitUntil(() => agent.state.address === "renamed@hostA");
      expect(agent.state.senderField).toBe("bot@hostA#fedcba987654");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("leaves the sender field empty when registration_complete omits it", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      await (conn as unknown as { write(frame: unknown): Promise<void> }).write({
        event: {
          case: "registrationComplete",
          value: {
            agentId: "agent-1",
            agentAddress: "bot@hostA",
            agentUniqueAddress: "bot [0]@" + "0".repeat(64),
            autoJoin: false,
          },
        },
      });
      await agent.waitRegistered();
      expect(agent.state.senderField).toBe("");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports a rename and a status while registered", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent, conn } = await startAgent(broker, client);
      agent.rename("newname");
      const name = await nextUp(conn);
      expect(name.event.case).toBe("nameReport");
      expect(name.event.case === "nameReport" ? name.event.value.name : "").toBe("newname");

      agent.setStatus("busy");
      const status = await nextUp(conn);
      expect(status.event.case).toBe("statusReport");
      expect(
        status.event.case === "statusReport" ? status.event.value.status : undefined,
      ).toBe(AgentStatus.BUSY);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("records the closed phase without calling onState", async () => {
    const broker = await FakeBroker.start();
    const phases: Phase[] = [];
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", onState: (state) => phases.push(state.phase) },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
      expect(agent.state.phase).toBe("closed");
      expect(phases).toEqual(["connecting", "registered"]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("does not grow the backoff while a version mismatch holds", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => ({ protocolVersion: 2 });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      await waitUntil(() => agent.state.err instanceof VersionMismatchError);
      const waits: number[] = [];
      agent.registrationWait = (milliseconds, signal) =>
        new Promise<void>((resolve, reject) => {
          waits.push(milliseconds);
          if (signal.aborted) {
            reject(signal.reason);
            return;
          }
          const onAbort = (): void => {
            clearTimeout(timer);
            reject(signal.reason);
          };
          const timer = setTimeout(() => {
            signal.removeEventListener("abort", onAbort);
            resolve();
          }, milliseconds);
          signal.addEventListener("abort", onAbort, { once: true });
        });
      await sleep(1500);
      expect(waits).toEqual([]);
      await broker.stop();
      await waitUntil(() => waits.length >= 1, 5000);
      expect(waits[0]).toBe(250);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("returns the current client while a stream is open", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      await conn.notRegistered(NotRegisteredReason.BROKER_DEGRADED, "diagnostics only");
      await waitUntil(() => agent.state.phase === "waiting");
      expect(agent.local()).toBeDefined();
      await broker.stop();
      await waitUntil(() => agent.local() === undefined, 5000);
      expect(agent.local()).toBeUndefined();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's session-bound registration", () => {
  it("calls session with a fresh signal before each registration", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const signals: AbortSignal[] = [];
    let calls = 0;
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: (signal) => {
            calls += 1;
            signals.push(signal);
            return sessionReport();
          },
        },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn1 = await broker.nextAgent();
      expect(calls).toBe(1);
      expect(signals).toHaveLength(1);
      expect(signals[0]?.aborted).toBe(false);
      expect(conn1.sessionReports).toHaveLength(1);
      await conn1.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();

      await broker.stop();
      await broker.restart();
      await backoff.next();
      const conn2 = await broker.nextAgent();
      expect(calls).toBe(2);
      expect(signals).toHaveLength(2);
      expect(signals[1]?.aborted).toBe(false);
      expect(conn2.sessionReports[0]?.sessionId).toBe("session-a");
      await conn2.complete("agent-2", "bot@hostA");
      await agent.waitRegistered();
      expect(calls).toBe(2);

      expect(signals[0]).not.toBe(signals[1]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("releases each session call's signal so abort listeners do not accumulate", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const warnings: string[] = [];
    const onWarning = (warning: Error): void => {
      if (warning.name === "MaxListenersExceededWarning") {
        warnings.push(warning.message);
      }
    };
    process.on("warning", onWarning);
    let calls = 0;
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: (signal) => {
            calls += 1;
            signal.addEventListener("abort", () => undefined, { once: true });
            return sessionReport({ sessionId: "" });
          },
        },
        accept,
      );
      const backoff = holdBackoff(agent);
      for (let index = 0; index < 20; index += 1) {
        await waitUntil(() => backoff.waits.length === index + 1);
        await backoff.next();
      }
      await waitUntil(() => calls === 21 && backoff.waits.length === 21);
      const stop = (agent as unknown as { stop: AbortController }).stop;
      expect(getEventListeners(stop.signal, "abort").length).toBeLessThanOrEqual(2);
      expect(warnings).toEqual([]);
      await agent.close();
    } finally {
      process.off("warning", onWarning);
      await client.close();
      await broker.close();
    }
  });

  it("waits for an asynchronous session before sending the registration frame", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let release: ((report: SessionReport) => void) | undefined;
    let calls = 0;
    const session = (): Promise<SessionReport> => {
      calls += 1;
      if (calls === 1) {
        return new Promise<SessionReport>((resolve) => {
          release = resolve;
        });
      }
      return Promise.resolve(sessionReport());
    };
    try {
      const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
      await waitUntil(() => release !== undefined);
      let arrived = false;
      const pending = broker.nextAgent().then((conn) => {
        arrived = true;
        return conn;
      });
      await sleep(30);
      expect(arrived).toBe(false);
      expect(broker.agentStreams).toBe(0);
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toEqual([]);
      release?.(sessionReport());
      const conn = await withTimeout(pending);
      expect(arrived).toBe(true);
      expect(conn.first.event.case).toBe("registration");
      expect(conn.sessionReports).toHaveLength(1);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("aborts the session signal at close and waits for the pending session to settle", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let rejectSession: ((error: unknown) => void) | undefined;
    let signalSeen: AbortSignal | undefined;
    let calls = 0;
    const session = (signal: AbortSignal): Promise<SessionReport> => {
      calls += 1;
      signalSeen = signal;
      return new Promise<SessionReport>((_resolve, reject) => {
        rejectSession = reject;
      });
    };
    try {
      const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
      await waitUntil(() => rejectSession !== undefined);
      let closed = false;
      const closing = agent.close().then(() => {
        closed = true;
      });
      await waitUntil(() => signalSeen?.aborted === true);
      await sleep(20);
      expect(closed).toBe(false);
      rejectSession?.(new Error("after close"));
      await withTimeout(closing);
      expect(closed).toBe(true);
      expect(agent.state.phase).toBe("closed");
      expect(calls).toBe(1);
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("discards a session result that resolves after close", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let release: ((report: SessionReport) => void) | undefined;
    let signalSeen: AbortSignal | undefined;
    const session = (signal: AbortSignal): Promise<SessionReport> => {
      signalSeen = signal;
      return new Promise<SessionReport>((resolve) => {
        release = resolve;
      });
    };
    try {
      const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
      await waitUntil(() => release !== undefined);
      let closed = false;
      const closing = agent.close().then(() => {
        closed = true;
      });
      await waitUntil(() => signalSeen?.aborted === true);
      await sleep(20);
      expect(closed).toBe(false);
      release?.(sessionReport());
      await withTimeout(closing);
      expect(closed).toBe(true);
      expect(agent.state.phase).toBe("closed");
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("refuses each invalid session report without a frame and retries after the backoff", async () => {
    const cases: { name: string; bad: SessionReport; text: string }[] = [
      { name: "empty session id", bad: sessionReport({ sessionId: "" }), text: SESSION_ID_TEXT },
      {
        name: "bad earlier session id",
        bad: sessionReport({ continuedFrom: "a\u0000b" }),
        text: EARLIER_SESSION_ID_TEXT,
      },
      {
        name: "non-positive process id",
        bad: sessionReport({ pid: 0 }),
        text: SESSION_PROCESS_TEXT,
      },
      {
        name: "epoch start time",
        bad: sessionReport({ startedAt: new Date(0) }),
        text: SESSION_PROCESS_TEXT,
      },
    ];
    for (const entry of cases) {
      const broker = await FakeBroker.start();
      const client = new Client({ socketPath: broker.socketPath });
      try {
        let calls = 0;
        let deliver: (() => void) | undefined;
        const session = (): Promise<SessionReport> => {
          calls += 1;
          if (calls === 1) {
            return new Promise<SessionReport>((resolve) => {
              deliver = () => resolve(entry.bad);
            });
          }
          return Promise.resolve(sessionReport());
        };
        const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
        const backoff = holdBackoff(agent);
        await waitUntil(() => deliver !== undefined);
        deliver?.();
        await waitUntil(() => backoff.waits.length === 1);
        expect(backoff.waits).toEqual([250]);
        expect(agent.state.phase).toBe("connecting");
        expect(agent.state.err).toBeInstanceOf(InvalidArgumentError);
        const err = agent.state.err as InvalidArgumentError;
        expect(err.text).toBe(entry.text);
        expect(err.message).toBe(`invalid_argument: ${entry.text}`);
        await expect(agent.waitRegistered({ timeoutMs: 20 })).rejects.toMatchObject({
          name: "TimeoutError",
        });
        expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toEqual([]);
        const next = broker.nextAgent();
        await backoff.next();
        const conn = await withTimeout(next);
        expect(calls).toBe(2);
        expect(conn.sessionReports[0]?.sessionId).toBe("session-a");
        await conn.complete("agent-1", "bot@hostA");
        await agent.waitRegistered();
        await agent.close();
      } finally {
        await client.close();
        await broker.close();
      }
    }
  }, 20000);

  it("counts a failed session attempt in the registration backoff", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      let calls = 0;
      const session = () => {
        calls += 1;
        return calls < 3 ? sessionReport({ sessionId: "" }) : sessionReport();
      };
      const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
      const backoff = holdBackoff(agent);
      await waitUntil(() => backoff.waits.length === 1);
      expect(backoff.waits).toEqual([250]);
      expect(agent.state.err).toBeInstanceOf(InvalidArgumentError);
      await backoff.next();
      await waitUntil(() => backoff.waits.length === 2);
      expect(backoff.waits).toEqual([250, 500]);
      const next = broker.nextAgent();
      await backoff.next();
      const conn = await withTimeout(next);
      expect(calls).toBe(3);
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports a failed session and retries after the backoff", async () => {
    const thrown = new Error("boom");
    const rejected = "rejected reason";
    const wrongShape = { sessionId: "session-a" };
    const unstringifiable = Object.create(null) as object;
    const cases: {
      name: string;
      run: () => SessionReport | Promise<SessionReport>;
      cause: unknown;
      causeText: string;
    }[] = [
      {
        name: "throws",
        run: () => {
          throw thrown;
        },
        cause: thrown,
        causeText: "boom",
      },
      {
        name: "rejects",
        run: () => Promise.reject(rejected),
        cause: rejected,
        causeText: "rejected reason",
      },
      {
        name: "returns null",
        run: () => null as unknown as SessionReport,
        cause: null,
        causeText: "null",
      },
      {
        name: "returns a value without the report members",
        run: () => wrongShape as unknown as SessionReport,
        cause: wrongShape,
        causeText: "[object Object]",
      },
      {
        name: "throws a value that cannot be converted to a string",
        run: () => {
          throw unstringifiable;
        },
        cause: unstringifiable,
        causeText: "object",
      },
      {
        name: "returns a value that cannot be converted to a string",
        run: () => unstringifiable as unknown as SessionReport,
        cause: unstringifiable,
        causeText: "object",
      },
    ];
    for (const entry of cases) {
      const broker = await FakeBroker.start();
      const client = new Client({ socketPath: broker.socketPath });
      try {
        let calls = 0;
        const session = (): SessionReport | Promise<SessionReport> => {
          calls += 1;
          return calls === 1 ? entry.run() : sessionReport();
        };
        const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
        const backoff = holdBackoff(agent);
        await waitUntil(() => backoff.waits.length === 1);
        expect(agent.state.phase).toBe("connecting");
        expectSessionFailedError(agent.state.err, entry.causeText, entry.cause);
        await expect(agent.waitRegistered({ timeoutMs: 20 })).rejects.toMatchObject({
          name: "TimeoutError",
        });
        expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toEqual([]);
        const next = broker.nextAgent();
        await backoff.next();
        const conn = await withTimeout(next);
        expect(calls).toBe(2);
        expect(conn.sessionReports).toHaveLength(1);
        await conn.complete("agent-1", "bot@hostA");
        await agent.waitRegistered();
        await agent.close();
      } finally {
        await client.close();
        await broker.close();
      }
    }
  }, 20000);

  it("checks the memory the Broker sent before another registration", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", session: firstSession },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.sessionValue(valueInit({ sessionId: "" }));
      await waitUntil(() => agent.sessionMemory !== undefined);
      expect(agent.sessionMemory?.sessionId).toBe("");
      await broker.stop();
      await broker.restart();
      await backoff.next();
      await waitUntil(
        () =>
          agent.state.err instanceof InvalidArgumentError &&
          (agent.state.err as InvalidArgumentError).text === REMEMBERED_SESSION_ID_TEXT,
      );
      expect(agent.state.phase).toBe("connecting");
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toHaveLength(1);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("keeps the first report's process for the life of the agent", async () => {
    const cases: { name: string; changed: Partial<SessionReport> }[] = [
      { name: "another pid", changed: { pid: 4243 } },
      { name: "another start time", changed: { startedAt: new Date(STARTED_AT + 1) } },
    ];
    for (const entry of cases) {
      const broker = await FakeBroker.start();
      const client = new Client({ socketPath: broker.socketPath });
      try {
        let calls = 0;
        const session = () => {
          calls += 1;
          return calls === 1 ? sessionReport() : sessionReport(entry.changed);
        };
        const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
        const backoff = holdBackoff(agent);
        const conn1 = await broker.nextAgent();
        await conn1.complete("agent-1", "bot@hostA");
        await agent.waitRegistered();
        await broker.stop();
        await broker.restart();
        await backoff.next();
        await waitUntil(
          () =>
            agent.state.err instanceof InvalidArgumentError &&
            (agent.state.err as InvalidArgumentError).text === SESSION_SAME_PROCESS_TEXT,
        );
        expect(agent.state.phase).toBe("connecting");
        expect(calls).toBe(2);
        expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toHaveLength(1);
        await agent.close();
      } finally {
        await client.close();
        await broker.close();
      }
    }
  }, 15000);

  it("retries a session-bound agent refused with invalid_argument without a rename", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const states: { phase: Phase; interval: number }[] = [];
    let calls = 0;
    try {
      const session = () => {
        calls += 1;
        return sessionReport();
      };
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session,
          onState: (state) =>
            states.push({ phase: state.phase, interval: state.sessionScanInterval }),
        },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn = await broker.nextAgent();
      conn.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "bad session report",
      });
      await waitUntil(() => backoff.waits.length === 1);
      expect(backoff.waits).toEqual([250]);
      expect(agent.state.phase).toBe("refused");
      expect(agent.state.sessionScanInterval).toBe(0);
      const err = agent.state.err;
      expect(err).toBeInstanceOf(InvalidArgumentError);
      expect((err as InvalidArgumentError).message).toBe(
        "invalid_argument: bad session report",
      );
      await expect(agent.waitRegistered()).rejects.toBe(err);
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toHaveLength(1);
      const refusedIndex = states.findIndex((state) => state.phase === "refused");
      expect(refusedIndex).toBeGreaterThanOrEqual(0);
      const next = broker.nextAgent();
      await backoff.next();
      await waitUntil(() => agent.state.phase === "connecting" && agent.state.err === undefined);
      expect(states[refusedIndex + 1]?.phase).toBe("connecting");
      expect(states[refusedIndex + 1]).toEqual(
        expect.objectContaining({ phase: "connecting", interval: 0 }),
      );
      const conn2 = await withTimeout(next);
      expect(calls).toBe(2);
      expect(conn2.sessionReports).toHaveLength(1);
      await conn2.complete("agent-2", "bot@hostA");
      await agent.waitRegistered();
      expect(agent.state.phase).toBe("registered");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("enters Refused on invalid_argument after a rename while registered", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const states: Phase[] = [];
    let calls = 0;
    try {
      const session = () => {
        calls += 1;
        return sessionReport();
      };
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session,
          onState: (state) => states.push(state.phase),
        },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      agent.rename("bot2");
      conn.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "another agent of this user id runs this process and session id",
      });
      await waitUntil(() => backoff.waits.length === 1);
      expect(backoff.waits).toEqual([250]);
      expect(agent.state.phase).toBe("refused");
      expect(states.at(-1)).toBe("refused");
      const err = agent.state.err;
      expect(err).toBeInstanceOf(InvalidArgumentError);
      expect((err as InvalidArgumentError).text).toBe(
        "another agent of this user id runs this process and session id",
      );
      await expect(agent.waitRegistered()).rejects.toBe(err);
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toHaveLength(1);
      const next = broker.nextAgent();
      await backoff.next();
      const conn2 = await withTimeout(next);
      expect(calls).toBe(2);
      expect(conn2.first.event.case).toBe("registration");
      if (conn2.first.event.case === "registration") {
        expect(conn2.first.event.value.name).toBe("bot2");
      }
      await conn2.complete("agent-2", "bot2@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("refuses after completion with the Broker's error, clears the interval and retries without a rename", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let calls = 0;
    try {
      const session = () => {
        calls += 1;
        return sessionReport();
      };
      const agent = await client.register(
        { name: "bot", stableId: "id", session },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA", false, "", "", 30_000);
      await agent.waitRegistered();
      expect(agent.state.sessionScanInterval).toBe(30_000);
      agent.reportSession(sessionReport({ sessionId: "session-b" }));
      await waitUntil(() => conn.sessionReports.length === 2);
      expect(conn.sessionReports[1]?.sessionId).toBe("session-b");
      conn.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "bad session report",
      });
      await waitUntil(() => backoff.waits.length === 1);
      expect(backoff.waits).toEqual([250]);
      expect(agent.state.phase).toBe("refused");
      expect(agent.state.sessionScanInterval).toBe(0);
      const err = agent.state.err;
      expect(err).toBeInstanceOf(InvalidArgumentError);
      expect((err as InvalidArgumentError).text).toBe("bad session report");
      await expect(agent.waitRegistered()).rejects.toBe(err);
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toHaveLength(1);
      const next = broker.nextAgent();
      await backoff.next();
      const conn2 = await withTimeout(next);
      expect(calls).toBe(2);
      expect(broker.calls.filter((call) => call.method === "RegisterAgent")).toHaveLength(2);
      await conn2.complete("agent-2", "bot@hostA");
      await agent.waitRegistered();
      expect(agent.state.phase).toBe("registered");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("doubles the invalid_argument refusal backoff across refusals and resets it after completion", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let calls = 0;
    try {
      const session = () => {
        calls += 1;
        return sessionReport();
      };
      const agent = await client.register(
        { name: "bot", stableId: "id", session },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn1 = await broker.nextAgent();
      conn1.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "first refusal",
      });
      await waitUntil(() => backoff.waits.length === 1);
      expect(backoff.waits).toEqual([250]);
      expect(agent.state.phase).toBe("refused");
      expect((agent.state.err as InvalidArgumentError).text).toBe("first refusal");

      const next2 = broker.nextAgent();
      await backoff.next();
      const conn2 = await withTimeout(next2);
      expect(calls).toBe(2);
      conn2.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "second refusal",
      });
      await waitUntil(() => backoff.waits.length === 2);
      expect(backoff.waits).toEqual([250, 500]);
      expect(agent.state.phase).toBe("refused");
      expect((agent.state.err as InvalidArgumentError).text).toBe("second refusal");

      const next3 = broker.nextAgent();
      await backoff.next();
      const conn3 = await withTimeout(next3);
      expect(calls).toBe(3);
      await conn3.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      conn3.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "after completion",
      });
      await waitUntil(() => backoff.waits.length === 3);
      expect(backoff.waits).toEqual([250, 500, 250]);
      expect(agent.state.phase).toBe("refused");
      expect((agent.state.err as InvalidArgumentError).text).toBe("after completion");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("keeps a plain agent refused until it is renamed", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const backoff = holdBackoff(agent);
      const conn = await broker.nextAgent();
      conn.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "bad name",
      });
      await waitUntil(() => agent.state.phase === "refused");
      await sleep(50);
      expect(backoff.waits).toEqual([]);
      const next = broker.nextAgent();
      agent.rename("newbot");
      const conn2 = await withTimeout(next);
      expect(conn2.first.event.case).toBe("registration");
      expect(
        conn2.first.event.case === "registration" ? conn2.first.event.value.name : "",
      ).toBe("newbot");
      await conn2.complete("agent-2", "newbot@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("keeps a session-bound agent refused on permission_denied until it is renamed", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", session: firstSession },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn = await broker.nextAgent();
      conn.refuse(ConnectCode.PermissionDenied, {
        code: ErrorCode.PERMISSION_DENIED,
        message: "not allowed",
      });
      await waitUntil(() => agent.state.phase === "refused");
      const err = agent.state.err;
      expect(err).toBeInstanceOf(PermissionDeniedError);
      expect((err as PermissionDeniedError).text).toBe("not allowed");
      expect(agent.state.sessionScanInterval).toBe(0);
      await sleep(50);
      expect(backoff.waits).toEqual([]);
      const next = broker.nextAgent();
      agent.rename("newbot");
      const conn2 = await withTimeout(next);
      expect(conn2.first.event.case).toBe("registration");
      if (conn2.first.event.case === "registration") {
        expect(conn2.first.event.value.name).toBe("newbot");
        expect(conn2.first.event.value.session?.sessionId).toBe("session-a");
      }
      await conn2.complete("agent-2", "newbot@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's session-bound registration frames", () => {
  it("normalizes continuedFrom and leaves default topics empty in the registration report", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let calls = 0;
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: () => {
            calls += 1;
            return sessionReport({ continuedFrom: calls === 1 ? "session-a" : "earlier" });
          },
        },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn1 = await broker.nextAgent();
      expect(conn1.sessionReports[0]?.continuedFrom).toBe("");
      expect(conn1.sessionReports[0]?.defaultTopics).toEqual([]);
      await conn1.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await broker.stop();
      await broker.restart();
      await backoff.next();
      const conn2 = await broker.nextAgent();
      expect(conn2.sessionReports[0]?.continuedFrom).toBe("earlier");
      expect(conn2.sessionReports[0]?.defaultTopics).toEqual([]);
      await conn2.complete("agent-2", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("carries the memory in every registration frame across stop and restart", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", session: firstSession },
        accept,
      );
      const backoff = holdBackoff(agent);
      const conn1 = await broker.nextAgent();
      expect(conn1.sessionReports[0]?.memory).toBeUndefined();
      await conn1.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();

      await conn1.sessionValue(
        valueInit({
          sessionId: "session-a",
          name: "bot",
          topics: [{ name: "t1", isPublic: true, description: "d1" }],
          updatedAtMs: BigInt(STARTED_AT + 100),
        }),
      );
      await waitUntil(() => agent.sessionMemory !== undefined);

      await broker.stop();
      await broker.restart();
      await backoff.next();
      const conn2 = await broker.nextAgent();
      expect(conn2.sessionReports[0]?.memory).toMatchObject({
        sessionId: "session-a",
        name: "bot",
        updatedAtMs: BigInt(STARTED_AT + 100),
        topics: [{ name: "t1", isPublic: true, description: "d1" }],
      });
      await conn2.complete("agent-2", "bot@hostA");
      await agent.waitRegistered();

      await conn2.sessionValue(
        valueInit({
          sessionId: "session-a",
          name: "robot",
          topics: [{ name: "t2", isPublic: false, description: "" }],
          updatedAtMs: BigInt(STARTED_AT + 200),
        }),
      );
      await waitUntil(() => agent.sessionMemory?.name === "robot");

      await broker.stop();
      await broker.restart();
      await backoff.next();
      const conn3 = await broker.nextAgent();
      expect(conn3.sessionReports[0]?.memory).toMatchObject({
        sessionId: "session-a",
        name: "robot",
        updatedAtMs: BigInt(STARTED_AT + 200),
        topics: [{ name: "t2", isPublic: false, description: "" }],
      });
      await conn3.complete("agent-3", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's session values and reportSession", () => {
  it("replaces the memory and calls onSessionValue then onMembership for each value", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.leaveTopic = () => ({ topics: [] });
    const client = new Client({ socketPath: broker.socketPath });
    const events: string[] = [];
    let held: Agent | undefined;
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          onSessionValue: (value) => {
            events.push(
              `value:${value.sessionId}:${value.name}:${held?.sessionMemory?.sessionId ?? "none"}:${value.topics.map((topic) => topic.name).join(",")}`,
            );
          },
          onMembership: (topics) => {
            events.push(`membership:${topics.map((topic) => topic.name).join(",")}`);
          },
        },
        accept,
      );
      held = agent;
      expect(agent.sessionMemory).toBeUndefined();
      const conn = await broker.nextAgent();
      const frame = conn.first.event;
      expect(frame.case).toBe("registration");
      if (frame.case === "registration") {
        expect(frame.value.session?.memory).toBeUndefined();
        expect(frame.value.session?.defaultTopics).toEqual([]);
      }
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(events).toEqual([]);
      expect(agent.sessionMemory).toBeUndefined();

      await conn.sessionValue(
        valueInit({
          sessionId: "session-a",
          name: "bot",
          topics: [
            { name: "t1", isPublic: true, description: "d1" },
            { name: "t2", isPublic: false, description: "" },
          ],
          updatedAtMs: BigInt(STARTED_AT + 500),
        }),
      );
      await waitUntil(() => events.length === 2);
      expect(events).toEqual([
        "value:session-a:bot:session-a:t1,t2",
        "membership:t1,t2",
      ]);
      const expected: SessionValue = {
        sessionId: "session-a",
        name: "bot",
        topics: [
          { name: "t1", public: true, description: "d1" },
          { name: "t2", public: false, description: "" },
        ],
        updatedAt: new Date(STARTED_AT + 500),
      };
      expect(agent.sessionMemory).toEqual(expected);
      const copy = agent.sessionMemory!;
      copy.topics[0]!.name = "mutated";
      copy.updatedAt.setTime(0);
      expect(agent.sessionMemory).toEqual(expected);

      await agent.leaveJoined(["t2"]);
      expect(
        broker.calls
          .filter((call) => call.method === "LeaveTopic")
          .map((call) => (call.request as LeaveTopicRequest).name),
      ).toEqual(["t2"]);
      expect(events).toHaveLength(2);

      await conn.sessionValue(
        valueInit({
          sessionId: "session-a",
          name: "renamed",
          topics: [],
          updatedAtMs: BigInt(STARTED_AT + 900),
        }),
      );
      await waitUntil(() => events.length === 4);
      expect(events.slice(2)).toEqual([
        "value:session-a:renamed:session-a:",
        "membership:",
      ]);
      expect(agent.sessionMemory).toEqual({
        sessionId: "session-a",
        name: "renamed",
        topics: [],
        updatedAt: new Date(STARTED_AT + 900),
      });
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("serializes a session value's topic memory with an in-flight join", async () => {
    const broker = await FakeBroker.start();
    let releaseJoin: (() => void) | undefined;
    const joinGate = new Promise<void>((resolve) => {
      releaseJoin = resolve;
    });
    broker.handlers.joinTopic = async (request) => {
      if (request.name === "t1") {
        await joinGate;
      }
      return { topics: [request.name] };
    };
    broker.handlers.leaveTopic = () => ({ topics: [] });
    const client = new Client({ socketPath: broker.socketPath });
    const values: string[][] = [];
    const memberships: string[][] = [];
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          onSessionValue: (value) => values.push(value.topics.map((topic) => topic.name)),
          onMembership: (topics) => memberships.push(topics.map((topic) => topic.name)),
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      const joining = agent.join({ name: "t1" });
      await waitUntil(() => broker.calls.some((call) => call.method === "JoinTopic"));
      await conn.sessionValue(
        valueInit({
          topics: [{ name: "t1" }],
          updatedAtMs: BigInt(STARTED_AT + 700),
        }),
      );
      await conn.sessionValue(
        valueInit({
          topics: [],
          updatedAtMs: BigInt(STARTED_AT + 800),
        }),
      );
      await waitUntil(() => agent.sessionMemory?.updatedAt.getTime() === STARTED_AT + 800);
      expect(values).toEqual([]);
      expect(memberships).toEqual([]);
      releaseJoin?.();
      await joining;
      await waitUntil(() => values.length === 2 && memberships.length === 2);
      expect(values).toEqual([["t1"], []]);
      expect(memberships).toEqual([["t1"], []]);
      expect(agent.sessionMemory?.topics).toEqual([]);
      await expect(agent.leaveJoined(["t1"])).resolves.toEqual([]);
      expect(broker.calls.filter((call) => call.method === "LeaveTopic")).toEqual([]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("queues twelve session values behind an in-flight join without adding abort listeners", async () => {
    const broker = await FakeBroker.start();
    let releaseJoin: (() => void) | undefined;
    const joinGate = new Promise<void>((resolve) => {
      releaseJoin = resolve;
    });
    broker.handlers.joinTopic = async (request) => {
      if (request.name === "t1") {
        await joinGate;
      }
      return { topics: [request.name] };
    };
    const client = new Client({ socketPath: broker.socketPath });
    const values: number[] = [];
    const warnings: string[] = [];
    const onWarning = (warning: Error): void => {
      if (warning.name === "MaxListenersExceededWarning") {
        warnings.push(warning.message);
      }
    };
    process.on("warning", onWarning);
    let joining: Promise<string[]> | undefined;
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          onSessionValue: (value) => values.push(value.updatedAt.getTime()),
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      joining = agent.join({ name: "t1" });
      await waitUntil(() => broker.calls.some((call) => call.method === "JoinTopic"));
      for (let index = 0; index < 12; index += 1) {
        await conn.sessionValue(
          valueInit({
            topics: [{ name: "t1" }],
            updatedAtMs: BigInt(STARTED_AT + 100 + index),
          }),
        );
      }
      await waitUntil(() => agent.sessionMemory?.updatedAt.getTime() === STARTED_AT + 111);
      await sleep(10);
      const stop = (agent as unknown as { stop: AbortController }).stop;
      expect(getEventListeners(stop.signal, "abort").length).toBeLessThanOrEqual(2);
      expect(warnings).toEqual([]);
      expect(values).toEqual([]);
      releaseJoin?.();
      await joining;
      await waitUntil(() => values.length === 12);
      expect(values).toEqual(
        Array.from({ length: 12 }, (_, index) => STARTED_AT + 100 + index),
      );
      await agent.close();
    } finally {
      releaseJoin?.();
      await joining?.catch(() => undefined);
      process.off("warning", onWarning);
      await client.close();
      await broker.close();
    }
  });

  it("discards a queued session value when the agent closes behind an in-flight join", async () => {
    const broker = await FakeBroker.start();
    let releaseJoin: (() => void) | undefined;
    const joinGate = new Promise<void>((resolve) => {
      releaseJoin = resolve;
    });
    broker.handlers.joinTopic = async (request) => {
      if (request.name === "t1") {
        await joinGate;
      }
      return { topics: [request.name] };
    };
    const client = new Client({ socketPath: broker.socketPath });
    const values: SessionValue[] = [];
    const memberships: Topic[][] = [];
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          onSessionValue: (value) => values.push(value),
          onMembership: (topics) => memberships.push(topics),
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      const joining = agent.join({ name: "t1" }).catch(() => undefined);
      await waitUntil(() => broker.calls.some((call) => call.method === "JoinTopic"));
      await conn.sessionValue(
        valueInit({
          topics: [{ name: "t2" }],
          updatedAtMs: BigInt(STARTED_AT + 700),
        }),
      );
      await waitUntil(() => agent.sessionMemory?.updatedAt.getTime() === STARTED_AT + 700);
      await agent.close();
      releaseJoin?.();
      await joining;
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(values).toEqual([]);
      expect(memberships).toEqual([]);
    } finally {
      releaseJoin?.();
      await client.close();
      await broker.close();
    }
  });

  it("ignores a session value on a plain agent", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => ({});
    const client = new Client({ socketPath: broker.socketPath });
    const values: SessionValue[] = [];
    const memberships: Topic[][] = [];
    try {
      const { agent, conn } = await startAgent(broker, client, {
        onSessionValue: (value) => values.push(value),
        onMembership: (topics) => memberships.push(topics),
      });
      await conn.sessionValue(valueInit({ topics: [{ name: "t1" }] }));
      await sleep(50);
      expect(values).toEqual([]);
      expect(memberships).toEqual([]);
      expect(agent.sessionMemory).toBeUndefined();
      expect(agent.state.phase).toBe("registered");
      await agent.send("worker@hostA", "still here");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("runs no restoring round for a session-bound agent and still calls onRegistered", async () => {
    const broker = await FakeBroker.start();
    const joins: string[] = [];
    broker.handlers.joinTopic = (request) => {
      joins.push(request.name);
      return { topics: [request.name] };
    };
    const client = new Client({ socketPath: broker.socketPath });
    const registered: { first: boolean; autoJoin: boolean; aborted: boolean }[] = [];
    const memberships: string[][] = [];
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          onRegistered: (_agent, first, autoJoin, signal) => {
            registered.push({ first, autoJoin, aborted: signal.aborted });
          },
          onMembership: (topics) => memberships.push(topics.map((topic) => topic.name)),
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA", true);
      await agent.waitRegistered();
      await waitUntil(() => registered.length === 1);
      expect(registered[0]).toEqual({ first: true, autoJoin: true, aborted: false });
      expect(joins).toEqual([]);
      await conn.sessionValue(valueInit({ topics: [{ name: "t1" }] }));
      await waitUntil(() => agent.sessionMemory !== undefined && memberships.length === 1);
      expect(joins).toEqual([]);
      await conn.complete("agent-2", "bot@hostA");
      await waitUntil(() => registered.length === 2);
      expect(registered[1]?.first).toBe(false);
      await agent.join({ name: "t2" });
      expect(joins).toEqual(["t2"]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("saves no topics for a session-bound agent while still recording messages", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.joinTopic = (request) => ({ topics: [request.name] });
    broker.handlers.leaveTopic = () => ({ topics: [] });
    broker.handlers.send = () => ({});
    const client = new Client({ socketPath: broker.socketPath });
    const store = new RecordingStore();
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", store, session: firstSession },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(store.saved).toEqual([]);
      await agent.join({ name: "t1", public: true, description: "d" });
      await agent.joinIf({ name: "t2" }, () => true);
      await agent.leave("t1");
      await agent.leaveJoined(["t2"]);
      expect(store.saved).toEqual([]);
      expect(broker.calls.filter((call) => call.method === "JoinTopic")).toHaveLength(2);
      expect(broker.calls.filter((call) => call.method === "LeaveTopic")).toHaveLength(2);

      await agent.send("worker@hostA", "hi");
      await conn.deliver(delivery(1, "hello"));
      await nextReport(conn);
      await waitUntil(() => store.records.length === 2);
      expect(store.records.map((record) => record.dir)).toEqual(["outgoing", "incoming"]);
      expect(store.saved).toEqual([]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("refuses reportSession on a plain agent and for a report that fails the checks", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const plain = await client.register({ name: "plain", stableId: "id-plain" }, accept);
      const plainConn = await broker.nextAgent();
      await plainConn.complete("agent-1", "plain@hostA");
      await plain.waitRegistered();
      const plainError = errorOf(() => plain.reportSession(sessionReport())) as InvalidArgumentError;
      expect(plainError).toBeInstanceOf(InvalidArgumentError);
      expect(plainError.code).toBe(Code.InvalidArgument);
      expect(plainError.text).toBe(REPORT_SESSION_PLAIN_TEXT);
      expect(plainError.message).toBe(`invalid_argument: ${REPORT_SESSION_PLAIN_TEXT}`);
      await plain.close();

      const agent = await client.register(
        { name: "bot", stableId: "id", session: firstSession },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-2", "bot@hostA");
      await agent.waitRegistered();
      const cases: { report: SessionReport; text: string }[] = [
        { report: sessionReport({ sessionId: "" }), text: SESSION_ID_TEXT },
        { report: sessionReport({ pid: 4243 }), text: SESSION_SAME_PROCESS_TEXT },
        { report: sessionReport({ startedAt: new Date(0) }), text: SESSION_PROCESS_TEXT },
      ];
      for (const entry of cases) {
        const error = errorOf(() => agent.reportSession(entry.report)) as InvalidArgumentError;
        expect(error).toBeInstanceOf(InvalidArgumentError);
        expect(error.text).toBe(entry.text);
      }
      await sleep(30);
      expect(conn.sessionReports).toHaveLength(1);
      expect(conn.sessionReports[0]?.sessionId).toBe("session-a");
      expect(agent.state.phase).toBe("registered");
      expect(agent.state.agentId).toBe("agent-2");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("sends session_report only when the normalized ids change, carrying the memory", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const initial = sessionValue({
      sessionId: "session-a",
      name: "bot",
      topics: [{ name: "t1", public: true, description: "d1" }],
      updatedAt: new Date(STARTED_AT),
    });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", session: firstSession, sessionMemory: initial },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(conn.sessionReports).toHaveLength(1);
      expect(conn.sessionReports[0]?.memory?.sessionId).toBe("session-a");

      agent.reportSession(sessionReport());
      agent.reportSession(sessionReport({ continuedFrom: "session-a" }));
      await sleep(30);
      expect(conn.sessionReports).toHaveLength(1);

      agent.reportSession(sessionReport({ continuedFrom: "earlier" }));
      await waitUntil(() => conn.sessionReports.length === 2);
      expect(conn.sessionReports[1]).toMatchObject({
        pid: 4242,
        startedAtMs: BigInt(STARTED_AT),
        sessionId: "session-a",
        continuedFrom: "earlier",
        defaultTopics: [],
      });
      expect(conn.sessionReports[1]?.memory?.sessionId).toBe("session-a");
      expect(conn.sessionReports[1]?.memory?.updatedAtMs).toBe(BigInt(STARTED_AT));

      agent.reportSession(sessionReport({ continuedFrom: "earlier" }));
      await sleep(30);
      expect(conn.sessionReports).toHaveLength(2);

      await conn.sessionValue(
        valueInit({
          sessionId: "session-b",
          name: "bot",
          topics: [{ name: "t2", isPublic: true, description: "d2" }],
          updatedAtMs: BigInt(STARTED_AT + 700),
        }),
      );
      await waitUntil(() => agent.sessionMemory?.sessionId === "session-b");

      agent.reportSession(sessionReport({ sessionId: "session-b", continuedFrom: "session-b" }));
      await waitUntil(() => conn.sessionReports.length === 3);
      expect(conn.sessionReports[2]).toMatchObject({
        pid: 4242,
        startedAtMs: BigInt(STARTED_AT),
        sessionId: "session-b",
        continuedFrom: "",
      });
      expect(conn.sessionReports[2]?.memory?.sessionId).toBe("session-b");
      expect(conn.sessionReports[2]?.memory?.updatedAtMs).toBe(BigInt(STARTED_AT + 700));
      expect(conn.sessionReports[2]?.memory?.topics).toMatchObject([
        { name: "t2", isPublic: true, description: "d2" },
      ]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("sends nothing from reportSession while unregistered and checks only 1 to 4 before the first frame", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let release: ((report: SessionReport) => void) | undefined;
    const session = (): Promise<SessionReport> =>
      new Promise<SessionReport>((resolve) => {
        release = resolve;
      });
    try {
      const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
      await waitUntil(() => release !== undefined);
      expect(() => agent.reportSession(sessionReport())).not.toThrow();
      const invalid = errorOf(() =>
        agent.reportSession(sessionReport({ sessionId: "" })),
      ) as InvalidArgumentError;
      expect(invalid.text).toBe(SESSION_ID_TEXT);
      expect(() => agent.reportSession(sessionReport({ pid: 9999 }))).not.toThrow();
      const first = broker.nextAgent();
      release?.(sessionReport());
      const conn = await withTimeout(first);
      expect(conn.sessionReports).toHaveLength(1);
      expect(conn.sessionReports[0]?.sessionId).toBe("session-a");
      expect(conn.sessionReports[0]?.pid).toBe(4242);
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(conn.sessionReports).toHaveLength(1);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("sends nothing from reportSession while the stream is gone and checks the known process", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let calls = 0;
    const session = () => {
      calls += 1;
      return sessionReport();
    };
    try {
      const agent = await client.register({ name: "bot", stableId: "id", session }, accept);
      const backoff = holdBackoff(agent);
      const conn1 = await broker.nextAgent();
      await conn1.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await broker.stop();
      await waitUntil(() => backoff.waits.length === 1);
      expect(agent.state.phase).toBe("connecting");
      expect(() => agent.reportSession(sessionReport({ sessionId: "from-report" }))).not.toThrow();
      const processError = errorOf(() =>
        agent.reportSession(sessionReport({ pid: 9999 })),
      ) as InvalidArgumentError;
      expect(processError.text).toBe(SESSION_SAME_PROCESS_TEXT);
      const checkError = errorOf(() =>
        agent.reportSession(sessionReport({ sessionId: "" })),
      ) as InvalidArgumentError;
      expect(checkError.text).toBe(SESSION_ID_TEXT);
      await broker.restart();
      const next = broker.nextAgent();
      await backoff.next();
      const conn2 = await withTimeout(next);
      expect(calls).toBe(2);
      expect(conn2.sessionReports).toHaveLength(1);
      expect(conn2.sessionReports[0]?.sessionId).toBe("session-a");
      await conn2.complete("agent-2", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("sends nothing from reportSession on a live registration outside the registered phase", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const streamCasesUntilNameReport = async (
      conn: FakeAgentConn,
    ): Promise<(string | undefined)[]> => {
      const cases: (string | undefined)[] = [];
      for (;;) {
        const frame = await withTimeout(conn.recv());
        if (frame === null) {
          throw new Error("the stream ended before the name report");
        }
        cases.push(frame.event.case);
        if (frame.event.case === "nameReport") {
          return cases;
        }
      }
    };
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", session: firstSession },
        accept,
      );
      const conn = await broker.nextAgent();
      await waitUntil(() => agent.local() !== undefined);
      expect(agent.state.phase).toBe("connecting");
      expect(() => agent.reportSession(sessionReport({ sessionId: "session-b" }))).not.toThrow();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      agent.rename("bot2");
      expect(await streamCasesUntilNameReport(conn)).toEqual(["nameReport"]);
      expect(conn.sessionReports).toHaveLength(1);
      agent.reportSession(sessionReport({ sessionId: "session-b" }));
      await waitUntil(() => conn.sessionReports.length === 2);
      expect(conn.sessionReports[1]?.sessionId).toBe("session-b");
      expect((await withTimeout(conn.recv()))?.event.case).toBe("sessionReport");

      await conn.notRegistered(NotRegisteredReason.BROKER_DEGRADED, "waiting");
      await waitUntil(() => agent.state.phase === "waiting");
      expect(() => agent.reportSession(sessionReport({ sessionId: "session-c" }))).not.toThrow();
      await conn.complete("agent-1", "bot@hostA");
      await waitUntil(() => agent.state.phase === "registered");
      expect(await streamCasesUntilNameReport(conn)).toEqual(["nameReport"]);
      expect(conn.sessionReports).toHaveLength(2);
      agent.reportSession(sessionReport({ sessionId: "session-c" }));
      await waitUntil(() => conn.sessionReports.length === 3);
      expect(conn.sessionReports.map((report) => report.sessionId)).toEqual([
        "session-a",
        "session-b",
        "session-c",
      ]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("returns a copy of the session memory and answers after close", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const initial = sessionValue({
      topics: [{ name: "t1", public: true, description: "d1" }],
      updatedAt: new Date(STARTED_AT),
    });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", session: firstSession, sessionMemory: initial },
        accept,
      );
      initial.topics[0]!.name = "caller-changed";
      initial.updatedAt.setTime(0);
      const expected: SessionValue = {
        sessionId: "session-a",
        name: "bot",
        topics: [{ name: "t1", public: true, description: "d1" }],
        updatedAt: new Date(STARTED_AT),
      };
      expect(agent.sessionMemory).toEqual(expected);
      const copy = agent.sessionMemory!;
      copy.topics[0]!.name = "copy-changed";
      copy.topics.push({ name: "t2" });
      copy.updatedAt.setTime(0);
      expect(agent.sessionMemory).toEqual(expected);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
      expect(agent.sessionMemory).toEqual(expected);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("runs no session callback after close resolves", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const events: string[] = [];
    let closed = false;
    let late = 0;
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          onSessionValue: () => {
            events.push("value");
            if (closed) {
              late += 1;
            }
          },
          onMembership: () => {
            events.push("membership");
            if (closed) {
              late += 1;
            }
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.sessionValue(valueInit({ updatedAtMs: BigInt(STARTED_AT + 1) }));
      await waitUntil(() => events.length === 2);
      const closing = agent.close().then(() => {
        closed = true;
      });
      for (let index = 0; index < 5; index += 1) {
        void conn
          .sessionValue(valueInit({ updatedAtMs: BigInt(STARTED_AT + 2 + index) }))
          .catch(() => undefined);
      }
      await withTimeout(closing);
      await sleep(50);
      expect(closed).toBe(true);
      expect(late).toBe(0);
      expect(events.length % 2).toBe(0);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("carries the completion's session scan interval in the registered state only", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const observed: number[] = [];
    const states: { phase: Phase; interval: number }[] = [];
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          onState: (state) => states.push({ phase: state.phase, interval: state.sessionScanInterval }),
          onRegistered: (registered) => {
            observed.push(registered.state.sessionScanInterval);
          },
        },
        accept,
      );
      expect(agent.state.sessionScanInterval).toBe(0);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA", false, "", "", 1500.5);
      await agent.waitRegistered();
      await waitUntil(() => observed.length === 1);
      expect(observed[0]).toBe(1500.5);
      expect(agent.state.sessionScanInterval).toBe(1500.5);
      const registeredStates = states.filter((state) => state.phase === "registered");
      expect(registeredStates).toHaveLength(1);
      expect(registeredStates[0]?.interval).toBe(1500.5);

      await conn.complete("agent-1", "bot@hostA");
      await waitUntil(() => observed.length === 2);
      expect(observed[1]).toBe(0);
      expect(agent.state.sessionScanInterval).toBe(0);

      await conn.complete("agent-1", "bot@hostA", false, "", "", -1500.5);
      await waitUntil(() => observed.length === 3);
      expect(observed[2]).toBe(0);
      expect(agent.state.sessionScanInterval).toBe(0);

      await conn.complete("agent-1", "bot@hostA", false, "", "", 0);
      await waitUntil(() => observed.length === 4);
      expect(observed[3]).toBe(0);

      await conn.complete("agent-1", "bot@hostA", false, "", "", 30_000);
      await waitUntil(() => observed.length === 5);
      expect(observed[4]).toBe(30_000);
      expect(agent.state.sessionScanInterval).toBe(30_000);

      await conn.notRegistered(NotRegisteredReason.BROKER_DEGRADED, "diagnostics only");
      await waitUntil(() => agent.state.phase === "waiting");
      expect(agent.state.sessionScanInterval).toBe(0);

      await agent.close();
      expect(agent.state.sessionScanInterval).toBe(0);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("carries the session scan interval for a plain agent too", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let inside: number | undefined;
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          onRegistered: (registered) => {
            inside = registered.state.sessionScanInterval;
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA", false, "", "", 250.25);
      await agent.waitRegistered();
      await waitUntil(() => inside !== undefined);
      expect(inside).toBe(250.25);
      expect(agent.state.sessionScanInterval).toBe(250.25);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("registers against a Broker without session values or an interval, without topics", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const memberships: Topic[][] = [];
    try {
      const initial = sessionValue({
        sessionId: "session-a",
        name: "bot",
        topics: [],
        updatedAt: new Date(STARTED_AT),
      });
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          session: firstSession,
          sessionMemory: initial,
          onMembership: (topics) => memberships.push(topics),
        },
        accept,
      );
      const conn = await broker.nextAgent();
      const frame = conn.first.event;
      expect(frame.case).toBe("registration");
      if (frame.case === "registration") {
        expect(frame.value.session?.sessionId).toBe("session-a");
        expect(frame.value.session?.memory?.sessionId).toBe("session-a");
      }
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(agent.state.phase).toBe("registered");
      expect(agent.state.sessionScanInterval).toBe(0);
      expect(agent.state.err).toBeUndefined();
      expect(agent.sessionMemory).toEqual(initial);
      expect(memberships).toEqual([]);
      expect(broker.calls.filter((call) => call.method === "JoinTopic")).toEqual([]);
      expect(broker.calls.filter((call) => call.method === "LeaveTopic")).toEqual([]);
      await expect(agent.join({ name: "" })).rejects.toMatchObject({
        message: `invalid_argument: ${NO_DEFAULT_TOPIC_TEXT}`,
      });
      await expect(agent.joinIf({ name: "" }, () => true)).rejects.toMatchObject({
        message: `invalid_argument: ${NO_DEFAULT_TOPIC_TEXT}`,
      });
      await expect(agent.leave("")).rejects.toMatchObject({
        message: `invalid_argument: ${NO_DEFAULT_TOPIC_TEXT}`,
      });
      expect(broker.calls.filter((call) => call.method === "JoinTopic")).toEqual([]);
      expect(broker.calls.filter((call) => call.method === "LeaveTopic")).toEqual([]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's read loop", () => {
  it("removes its abort listener after every read", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const warnings: string[] = [];
    const onWarning = (warning: Error): void => {
      if (warning.name === "MaxListenersExceededWarning") {
        warnings.push(warning.message);
      }
    };
    process.on("warning", onWarning);
    try {
      const { agent, conn } = await startAgent(broker, client);
      const stop = (agent as unknown as { stop: AbortController }).stop;
      for (let index = 0; index < 50; index += 1) {
        const address = `bot${index}@hostA`;
        await conn.changed({ agentId: "agent-1", agentAddress: address });
        await waitUntil(() => agent.state.address === address);
      }
      await sleep(10);
      expect(warnings).toEqual([]);
      expect(getEventListeners(stop.signal, "abort").length).toBeLessThanOrEqual(2);
      await agent.close();
    } finally {
      process.off("warning", onWarning);
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's re-registration", () => {
  it("backs off from 250 ms to 5 s and resets only on a completion", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      const waits: number[] = [];
      agent.registrationWait = async (milliseconds) => {
        waits.push(milliseconds);
      };
      await broker.stop();
      await waitUntil(() => waits.length >= 7, 10000);
      expect(waits.slice(0, 7)).toEqual([250, 500, 1000, 2000, 4000, 5000, 5000]);

      await broker.restart();
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();

      const count = waits.length;
      await broker.stop();
      await waitUntil(() => waits.length > count, 10000);
      expect(waits[count]).toBe(250);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("backs off when a stream ends before a completion", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const waits: number[] = [];
      agent.registrationWait = async (milliseconds) => {
        waits.push(milliseconds);
      };
      const first = await broker.nextAgent();
      first.end();
      while (waits.length < 4) {
        const conn = await withTimeout(broker.nextAgent());
        conn.end();
      }
      expect(waits.slice(0, 4)).toEqual([250, 500, 1000, 2000]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("keeps waiting for registration after a lost stream", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      await broker.stop();
      await waitUntil(
        () =>
          agent.state.phase === "connecting" &&
          agent.state.err instanceof BrokerUnavailableError,
        10000,
      );
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's delivery dispatch", () => {
  it("records an accepted message before reporting it", async () => {
    const broker = await FakeBroker.start();
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent, conn } = await startAgent(broker, client, { store });
      await conn.deliver(delivery(1, "hello"));
      const report = await nextReport(conn);
      expect(report.deliveryId).toBe(1n);
      expect(report.detail).toBe("");
      expect(store.records).toHaveLength(1);
      expect(store.records[0]).toMatchObject({
        dir: "incoming",
        id: "m-1",
        peer: "sender@hostA#abcd",
        text: "hello",
        result: "",
      });
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports not accepted, a panic and a late handler without records", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const notAccepted = new RecordingStore();
      const first = await client.register(
        { name: "one", stableId: "id-one", store: notAccepted },
        () => "not_accepted",
      );
      const conn1 = await broker.nextAgent();
      await conn1.complete("agent-1", "one@hostA");
      await first.waitRegistered();
      await conn1.deliver(delivery(1));
      const report1 = await nextReport(conn1);
      expect(report1.outcome).toBe(2);
      expect(notAccepted.records).toEqual([]);
      await first.close();

      const panicking = new RecordingStore();
      const second = await client.register(
        { name: "two", stableId: "id-two", store: panicking },
        () => {
          throw new Error("boom");
        },
      );
      const conn2 = await broker.nextAgent();
      await conn2.complete("agent-2", "two@hostA");
      await second.waitRegistered();
      await conn2.deliver(delivery(1));
      const report2 = await nextReport(conn2);
      expect(report2.outcome).toBe(3);
      expect(report2.detail).toBe("handler panicked");
      expect(panicking.records).toEqual([]);
      await second.close();

      const late = new RecordingStore();
      const third = await client.register(
        { name: "three", stableId: "id-three", store: late },
        async (): Promise<Outcome> => {
          await sleep(1000);
          return "accepted";
        },
      );
      const conn3 = await broker.nextAgent();
      await conn3.complete("agent-3", "three@hostA");
      await third.waitRegistered();
      await conn3.deliver(delivery(1, "late", 20));
      const report3 = await nextReport(conn3);
      expect(report3.outcome).toBe(3);
      expect(report3.detail).toBe("time limit reached");
      expect(late.records).toEqual([]);
      await third.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports a delivery queued past its deadline as waited past its time limit", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let started: (() => void) | undefined;
    const running = new Promise<void>((resolve) => {
      started = resolve;
    });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id" },
        async (): Promise<Outcome> => {
          started?.();
          await sleep(200);
          return "accepted";
        },
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.deliver(delivery(1, "first", 5000));
      await running;
      await conn.deliver(delivery(2, "second", 10));
      const first = await nextReport(conn);
      const second = await nextReport(conn);
      expect(first.deliveryId).toBe(1n);
      expect(second.deliveryId).toBe(2n);
      expect(second.outcome).toBe(2);
      expect(second.detail).toBe("waited past its time limit");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports a delivery that arrives during close as closing", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let started: (() => void) | undefined;
    const running = new Promise<void>((resolve) => {
      started = resolve;
    });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id" },
        async (): Promise<Outcome> => {
          started?.();
          await sleep(5000);
          return "accepted";
        },
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.deliver(delivery(1, "running", 1000));
      await running;

      const closing = agent.close();
      await sleep(20);
      await conn.deliver(delivery(2, "late", 1000));
      let report = await nextReport(conn);
      while (report.deliveryId !== 2n) {
        report = await nextReport(conn);
      }
      expect(report.outcome).toBe(2);
      expect(report.detail).toBe("closing");

      const first = performance.now();
      await withTimeout(closing, 5000);
      const elapsed = performance.now() - first;
      expect(elapsed).toBeLessThan(4000);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("returns from close after the running handler at most at its deadline", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let started: (() => void) | undefined;
    const running = new Promise<void>((resolve) => {
      started = resolve;
    });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id" },
        async (): Promise<Outcome> => {
          started?.();
          await sleep(5000);
          return "accepted";
        },
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.deliver(delivery(1, "running", 200));
      await running;
      const first = performance.now();
      await withTimeout(agent.close(), 5000);
      const elapsed = performance.now() - first;
      expect(elapsed).toBeGreaterThanOrEqual(150);
      expect(elapsed).toBeLessThan(3000);
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's typed operations", () => {
  it("sends a message and records it", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => ({});
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      await agent.send("a@host", "hello");
      const call = broker.calls.find((entry) => entry.method === "Send");
      expect(call?.request).toMatchObject({
        agentId: "agent-1",
        toAddress: "a@host",
        message: "hello",
      });
      expect(store.records.at(-1)).toMatchObject({
        dir: "outgoing",
        peer: "a@host",
        text: "hello",
        result: "sent",
      });
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("passes the call's timeout to the fake as its deadline", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => ({});
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      await agent.send("a@host", "hello", { timeoutMs: 5000 });
      const call = broker.calls.find((entry) => entry.method === "Send");
      expect(call?.timeoutMs).toBeGreaterThan(4000);
      expect(call?.timeoutMs).toBeLessThanOrEqual(5000);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("sends an integer grpc-timeout when the remaining time is fractional", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.listAgents = async () => {
      await sleep(3.5);
      return { agents: [{ uniqueAddress: "one [1]@fp" }] };
    };
    broker.handlers.send = () => ({});
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      const results = await agent.sendTopic("t", "hello", { timeoutMs: 5000 });
      expect(results).toEqual([{ to: "one [1]@fp" }]);
      const listing = broker.calls.find((entry) => entry.method === "ListAgents");
      const send = broker.calls.find((entry) => entry.method === "Send");
      expect(listing?.timeoutMs).toBeDefined();
      expect(send?.timeoutMs).toBeDefined();
      expect(Number.isInteger(listing!.timeoutMs)).toBe(true);
      expect(Number.isInteger(send!.timeoutMs)).toBe(true);
      expect(listing!.timeoutMs!).toBeGreaterThan(0);
      expect(send!.timeoutMs!).toBeGreaterThan(0);
      expect(send!.timeoutMs!).toBeLessThanOrEqual(listing!.timeoutMs!);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("gives every typed call an integer grpc-timeout for a fractional timeout", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => ({});
    broker.handlers.listAgents = () => ({ agents: [] });
    broker.handlers.listTopics = () => ({ joinedTopics: ["t"], publicTopics: [] });
    broker.handlers.joinTopic = () => ({ topics: ["t"] });
    broker.handlers.leaveTopic = () => ({ topics: [] });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      await agent.send("a@host", "hello", { timeoutMs: 500.9 });
      await agent.listAgents({}, { timeoutMs: 500.9 });
      await agent.listTopics({ timeoutMs: 500.9 });
      await agent.join({ name: "t" }, { timeoutMs: 500.9 });
      await agent.leave("t", { timeoutMs: 500.9 });
      const calls = broker.calls.filter((entry) =>
        ["Send", "ListAgents", "ListTopics", "JoinTopic", "LeaveTopic"].includes(entry.method),
      );
      expect(calls.map((entry) => entry.method)).toEqual([
        "Send",
        "ListAgents",
        "ListTopics",
        "JoinTopic",
        "LeaveTopic",
      ]);
      for (const call of calls) {
        const timeout = call.timeoutMs!;
        expect(Number.isInteger(timeout)).toBe(true);
        expect(timeout).toBeGreaterThan(0);
        expect(timeout).toBeLessThanOrEqual(500);
      }
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("records a send while not registered as not sent", async () => {
    const store = new RecordingStore();
    const client = new Client({ socketPath: noBrokerPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", store },
        accept,
      );
      await expect(agent.send("a@host", "hello")).rejects.toBeInstanceOf(
        NotRegisteredError,
      );
      expect(store.records.at(-1)).toMatchObject({
        dir: "outgoing",
        peer: "a@host",
        result: "not_sent",
      });
      await agent.close();
    } finally {
      await client.close();
    }
  });

  it("refuses an already-aborted send and sends nothing", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => ({});
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      const controller = new AbortController();
      controller.abort(new Error("stopped before the write"));
      const failure = await agent
        .send("a@host", "hello", { signal: controller.signal })
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PeersError);
      expect((failure as PeersError).message).toBe(
        SEND_NOT_MADE_TEXT.replace("{cause}", "stopped before the write"),
      );
      expect(broker.calls.some((entry) => entry.method === "Send")).toBe(false);
      expect(store.records.at(-1)?.result).toBe("not_sent");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("carries the aborted signal's reason as the not-made cause", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      const reason = new Error("the test stopped the call");
      const controller = new AbortController();
      controller.abort(reason);
      for (const call of [
        () => agent.send("a@host", "hello", { signal: controller.signal }),
        () => agent.listAgents({}, { signal: controller.signal }),
        () => agent.listTopics({ signal: controller.signal }),
        () => agent.sendTopic("t", "hello", { signal: controller.signal }),
      ]) {
        const failure = await call().catch((error: unknown) => error);
        expect(failure).toBeInstanceOf(PeersError);
        expect((failure as Error).cause).toBe(reason);
      }
      expect(
        broker.calls.some((entry) =>
          ["Send", "ListAgents", "ListTopics"].includes(entry.method),
        ),
      ).toBe(false);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("keeps dollar patterns in a not-made cause", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      const controller = new AbortController();
      controller.abort(new Error("a$&b$$c"));
      const send = await agent
        .send("a@host", "hello", { signal: controller.signal })
        .catch((error: unknown) => error);
      expect((send as Error).message).toBe("the send was not made: a$&b$$c");
      const listing = await agent
        .listAgents({}, { signal: controller.signal })
        .catch((error: unknown) => error);
      expect((listing as Error).message).toBe("the listing was not made: a$&b$$c");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports a send aborted after the write as delivery unknown", async () => {
    const broker = await FakeBroker.start();
    let received: (() => void) | undefined;
    const gotRequest = new Promise<void>((resolve) => {
      received = resolve;
    });
    let release: (() => void) | undefined;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    broker.handlers.send = async () => {
      received?.();
      await held;
      return {};
    };
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      const controller = new AbortController();
      const pending = agent
        .send("a@host", "hello", { signal: controller.signal })
        .catch((error: unknown) => error);
      await gotRequest;
      controller.abort(new Error("stopped after the write"));
      const failure = await pending;
      expect(failure).toBeInstanceOf(DeliveryUnknownError);
      expect((failure as DeliveryUnknownError).brokerAnswered).toBe(false);
      expect((failure as DeliveryUnknownError).message).toContain(
        "stopped after the write",
      );
      expect(store.records.at(-1)?.result).toBe("unknown");
      release?.();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports the Broker's delivery_unknown answer as answered", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => {
      throw brokerRefusal(
        ConnectCode.FailedPrecondition,
        ErrorCode.DELIVERY_UNKNOWN,
        "outcome unknown",
      );
    };
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      const failure = await agent
        .send("a@host", "hello")
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(DeliveryUnknownError);
      expect((failure as DeliveryUnknownError).brokerAnswered).toBe(true);
      expect((failure as DeliveryUnknownError).message).toBe(
        "delivery_unknown: outcome unknown",
      );
      expect(store.records.at(-1)?.result).toBe("unknown");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("maps a Broker refusal and an unanswered send", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => {
      throw brokerRefusal(ConnectCode.NotFound, ErrorCode.NOT_FOUND, "no such agent");
    };
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      const failure = await agent
        .send("a@host", "hello")
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(NotFoundError);
      expect((failure as NotFoundError).message).toBe("not_found: no such agent");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }

    const lost = await FakeBroker.start();
    lost.handlers.send = () => {
      throw new ConnectError("connection lost", ConnectCode.Unavailable);
    };
    const second = new Client({ socketPath: lost.socketPath });
    try {
      const { agent } = await startAgent(lost, second);
      const failure = await agent
        .send("a@host", "hello")
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(DeliveryUnknownError);
      expect((failure as DeliveryUnknownError).brokerAnswered).toBe(false);
      await agent.close();
    } finally {
      await second.close();
      await lost.close();
    }
  });

  it("refuses sendTopic's errors in order", async () => {
    const store = new RecordingStore();
    const client = new Client({ socketPath: noBrokerPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", store },
        accept,
      );
      await expect(agent.sendTopic("", "x")).rejects.toBeInstanceOf(
        NotRegisteredError,
      );
      await agent.close();
    } finally {
      await client.close();
    }

    const broker = await FakeBroker.start();
    const second = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, second);
      const empty = await agent.sendTopic("", "x").catch((error: unknown) => error);
      expect(empty).toBeInstanceOf(InvalidArgumentError);
      expect((empty as InvalidArgumentError).message).toBe(
        `invalid_argument: ${EMPTY_TOPIC_NAME_TEXT}`,
      );

      const controller = new AbortController();
      controller.abort(new Error("stopped before the listing"));
      const aborted = await agent
        .sendTopic("t", "x", { signal: controller.signal })
        .catch((error: unknown) => error);
      expect(aborted).toBeInstanceOf(PeersError);
      expect((aborted as PeersError).message).toBe(
        LISTING_NOT_MADE_TEXT.replace("{cause}", "stopped before the listing"),
      );
      expect(broker.calls.some((entry) => entry.method === "ListAgents")).toBe(false);

      broker.handlers.listAgents = () => {
        throw brokerRefusal(ConnectCode.NotFound, ErrorCode.NOT_FOUND, "no topic");
      };
      await expect(agent.sendTopic("t", "x")).rejects.toBeInstanceOf(NotFoundError);
      await agent.close();
    } finally {
      await second.close();
      await broker.close();
    }
  });

  it("sends once per recipient in listing order", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.listAgents = () => ({
      agents: [
        { uniqueAddress: "one [1]@fp" },
        { uniqueAddress: "two [2]@fp" },
      ],
    });
    broker.handlers.send = () => ({});
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      const results = await agent.sendTopic("t", "hello");
      expect(results).toEqual([{ to: "one [1]@fp" }, { to: "two [2]@fp" }]);
      const sends = broker.calls.filter((entry) => entry.method === "Send");
      expect(sends.map((entry) => (entry.request as unknown as { toAddress: string }).toAddress)).toEqual([
        "one [1]@fp",
        "two [2]@fp",
      ]);
      const outgoing = store.records.filter((record) => record.dir === "outgoing");
      expect(outgoing.map((record) => record.peer)).toEqual([
        "one [1]@fp",
        "two [2]@fp",
      ]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("converts the listings", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.listAgents = () => ({
      selfAddress: "me@host",
      selfUniqueAddress: "me [1]@fp",
      agents: [
        {
          address: "a@host",
          uniqueAddress: "a [2]@fp",
          previousName: "old",
          account: "u",
          sharedTopics: ["t"],
          status: AgentStatus.IDLE,
        },
      ],
    });
    broker.handlers.listTopics = () => ({
      joinedTopics: ["t"],
      publicTopics: [
        {
          name: "pub",
          description: "d",
          publisherFingerprint: "fp",
          publisherAlias: "hostA",
          declarers: 1,
        },
      ],
    });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      expect(await agent.listAgents({ topic: "t" })).toEqual({
        self: "me@host",
        selfUnique: "me [1]@fp",
        selfSender: "",
        agents: [
          {
            address: "a@host",
            uniqueAddress: "a [2]@fp",
            previousName: "old",
            account: "u",
            sharedTopics: ["t"],
            status: "idle",
          },
        ],
      });
      expect(await agent.listTopics()).toEqual({
        joined: ["t"],
        public: [
          {
            name: "pub",
            description: "d",
            publisherFingerprint: "fp",
            publisherAlias: "hostA",
            declarers: 1,
          },
        ],
      });

      const controller = new AbortController();
      controller.abort(new Error("stopped before the listing"));
      await expect(
        agent.listAgents({}, { signal: controller.signal }),
      ).rejects.toBeInstanceOf(PeersError);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("maps the listing's sender field", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.listAgents = () => ({
      selfAddress: "me@host",
      selfUniqueAddress: "me [1]@fp",
      selfSenderField: "me@host#0123456789ab",
      agents: [],
    });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      expect((await agent.listAgents()).selfSender).toBe("me@host#0123456789ab");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("refuses an empty join or leave name with the default-topic text", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      for (const call of [
        () => agent.join({ name: "" }),
        () => agent.joinIf({ name: "" }, () => true),
        () => agent.leave(""),
      ]) {
        const failure = await call().catch((error: unknown) => error);
        expect(failure).toBeInstanceOf(InvalidArgumentError);
        expect((failure as InvalidArgumentError).message).toBe(
          `invalid_argument: ${NO_DEFAULT_TOPIC_TEXT}`,
        );
      }
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's topic memory", () => {
  it("makes the join and leave calls with the agent id", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.joinTopic = (request) => ({ topics: [request.name] });
    broker.handlers.leaveTopic = () => ({ topics: [] });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      expect(await agent.join({ name: "t1", public: true, description: "d" })).toEqual([
        "t1",
      ]);
      const join = broker.calls.find((entry) => entry.method === "JoinTopic");
      expect(join?.request).toMatchObject({
        agentId: "agent-1",
        name: "t1",
        isPublic: true,
        description: "d",
      } as Partial<JoinTopicRequest>);

      expect(await agent.leave("t1")).toEqual([]);
      const leave = broker.calls.find((entry) => entry.method === "LeaveTopic");
      expect(leave?.request).toMatchObject({
        agentId: "agent-1",
        name: "t1",
      } as Partial<LeaveTopicRequest>);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("rejects a topic operation while the agent is not registered", async () => {
    const client = new Client({ socketPath: noBrokerPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      await expect(agent.join({ name: "t1" })).rejects.toBeInstanceOf(
        NotRegisteredError,
      );
      await expect(agent.leave("t1")).rejects.toBeInstanceOf(NotRegisteredError);
      await agent.close();
    } finally {
      await client.close();
    }
  });

  it("restores the remembered topics on every completion", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.joinTopic = (request) => ({ topics: [request.name] });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent, conn } = await startAgent(broker, client);
      await agent.join({ name: "t1" });
      const before = broker.calls.filter((entry) => entry.method === "JoinTopic").length;
      await conn.complete("agent-1", "bot@hostA");
      await waitUntil(
        () => broker.calls.filter((entry) => entry.method === "JoinTopic").length > before,
      );
      const joins = broker.calls.filter((entry) => entry.method === "JoinTopic");
      expect(joins.at(-1)?.request).toMatchObject({
        agentId: "agent-1",
        name: "t1",
      });
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's callbacks", () => {
  it("rejects waitRegistered with the signal's reason", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      await broker.nextAgent();
      const controller = new AbortController();
      const waiting = agent.waitRegistered({ signal: controller.signal });
      const reason = new Error("the test ended the wait");
      controller.abort(reason);
      await expect(waiting).rejects.toBe(reason);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("aborts onRegistered's signal and calls it one at a time", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const signals: AbortSignal[] = [];
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          onRegistered: async (_agent, _first, _auto, signal) => {
            signals.push(signal);
            if (signals.length === 1) {
              await gate;
            }
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await waitUntil(() => signals.length === 1);

      await conn.complete("agent-2", "bot@hostA");
      await sleep(50);
      expect(signals.length).toBe(1);
      expect(signals[0]?.aborted).toBe(true);

      // A third completion ends the second one while it waits, so that call is
      // not made when the first one settles.
      await conn.complete("agent-3", "bot@hostA");
      await sleep(50);
      expect(signals.length).toBe(1);

      release?.();
      await waitUntil(() => signals.length === 2);
      expect(signals[1]?.aborted).toBe(false);

      await conn.notRegistered(NotRegisteredReason.BROKER_DEGRADED, "down");
      await waitUntil(() => signals[1]?.aborted === true);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("logs a throwing callback and ignores it", async () => {
    const broker = await FakeBroker.start();
    const errors: string[] = [];
    const logger: Logger = {
      debug: () => undefined,
      warn: () => undefined,
      error: (message) => errors.push(message),
    };
    const client = new Client({ socketPath: broker.socketPath, logger });
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          onState: () => {
            throw new Error("state callback");
          },
          onRegistered: () => {
            throw new Error("registered callback");
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await waitUntil(() => errors.includes("onRegistered threw"));
      expect(errors).toContain("onState threw");
      expect(agent.state.phase).toBe("registered");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's send after close", () => {
  it("records not sent without hanging", async () => {
    const broker = await FakeBroker.start();
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      await agent.close();
      await expect(
        withTimeout(agent.send("a@host", "hello"), 1000),
      ).rejects.toBeInstanceOf(NotRegisteredError);
      expect(store.records.at(-1)?.result).toBe("not_sent");
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's connection queue", () => {
  it("ends a queued agent before it opens a stream", async () => {
    const broker = await FakeBroker.start();
    let releaseHello: (() => void) | undefined;
    const held = new Promise<void>((resolve) => {
      releaseHello = resolve;
    });
    broker.handlers.hello = async () => {
      await held;
      return { protocolVersion: 1 };
    };
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const first = await client.register({ name: "a", stableId: "id-a" }, accept);
      const second = await client.register({ name: "b", stableId: "id-b" }, accept);
      await waitUntil(() => broker.calls.some((entry) => entry.method === "Hello"));
      let secondClosed = false;
      const closing = second.close().then(() => {
        secondClosed = true;
      });
      await sleep(100);
      expect(secondClosed).toBe(true);

      releaseHello?.();
      const conn = await withTimeout(broker.nextAgent());
      await conn.complete("agent-1", "a@hostA");
      await first.waitRegistered();
      await closing;
      await sleep(50);

      const registrations = broker.calls
        .filter((entry) => entry.method === "RegisterAgent")
        .map(
          (entry) =>
            entry.request as unknown as {
              event?: { case?: string; value?: { name?: string } };
            },
        );
      expect(
        registrations.some(
          (frame) =>
            frame.event?.case === "registration" && frame.event.value?.name === "b",
        ),
      ).toBe(false);
      await first.close();
    } finally {
      releaseHello?.();
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's error paths", () => {
  it("rejects waitRegistered with the refusal, the closed state, the signal or the timeout", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      conn.refuse(
        ConnectCode.InvalidArgument,
        { code: ErrorCode.INVALID_ARGUMENT, message: "bad name" },
      );
      await waitUntil(() => agent.state.phase === "refused");
      await expect(agent.waitRegistered()).rejects.toBeInstanceOf(
        InvalidArgumentError,
      );
      await agent.close();
      await expect(agent.waitRegistered()).rejects.toBeInstanceOf(
        NotRegisteredError,
      );
    } finally {
      await client.close();
      await broker.close();
    }

    const second = await FakeBroker.start();
    const other = new Client({ socketPath: second.socketPath });
    try {
      const agent = await other.register({ name: "bot", stableId: "id" }, accept);
      await second.nextAgent();
      const controller = new AbortController();
      const reason = new Error("already aborted");
      controller.abort(reason);
      await expect(
        agent.waitRegistered({ signal: controller.signal }),
      ).rejects.toBe(reason);
      const timedOut = await agent
        .waitRegistered({ timeoutMs: 10 })
        .catch((error: unknown) => error);
      expect((timedOut as Error).name).toBe("TimeoutError");
      await agent.close();
    } finally {
      await other.close();
      await second.close();
    }
  });

  it("refuses a send or a listing whose timeout has already passed", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => ({});
    broker.handlers.listAgents = () => ({ agents: [] });
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      const send = await agent
        .send("a@host", "hello", { timeoutMs: 0 })
        .catch((error: unknown) => error);
      expect(send).toBeInstanceOf(PeersError);
      expect((send as PeersError).message).toBe(
        SEND_NOT_MADE_TEXT.replace(
          "{cause}",
          "the timeout ended before the request was written",
        ),
      );
      expect(broker.calls.some((entry) => entry.method === "Send")).toBe(false);
      expect(store.records.at(-1)?.result).toBe("not_sent");

      for (const call of [
        () => agent.sendTopic("t", "x", { timeoutMs: 0 }),
        () => agent.listAgents({}, { timeoutMs: 0 }),
        () => agent.listTopics({ timeoutMs: 0 }),
      ]) {
        const failure = await call().catch((error: unknown) => error);
        expect(failure).toBeInstanceOf(PeersError);
        expect((failure as PeersError).message).toBe(
          LISTING_NOT_MADE_TEXT.replace(
            "{cause}",
            "the timeout ended before the request was written",
          ),
        );
      }
      expect(broker.calls.some((entry) => entry.method === "ListAgents")).toBe(false);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("ignores a rename or a status after close", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      await agent.close();
      expect(() => {
        agent.rename("newname");
        agent.setStatus("busy");
      }).not.toThrow();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("rejects with a ConnectError that carries no error detail", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => {
      throw new ConnectError("not a Broker detail", ConnectCode.FailedPrecondition);
    };
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client, { store });
      const failure = await agent
        .send("a@host", "hello")
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(ConnectError);
      expect((failure as ConnectError).rawMessage).toBe("not a Broker detail");
      expect(store.records.at(-1)?.result).toBe("not_sent");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("logs a failing record and keeps the send's result", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.send = () => ({});
    const warns: string[] = [];
    const logger: Logger = {
      debug: () => undefined,
      warn: (message) => warns.push(message),
      error: () => undefined,
    };
    const store: Store = {
      loadTopics: async () => [],
      saveTopics: async () => undefined,
      appendRecord: async () => {
        throw new Error("store failed");
      },
    };
    const client = new Client({ socketPath: broker.socketPath, logger });
    try {
      const { agent } = await startAgent(broker, client, { store });
      await agent.send("a@host", "hello");
      await waitUntil(() => warns.includes("recording a message failed"));
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("joins conditionally and leaves the joined topics", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.joinTopic = (request) => ({ topics: [request.name] });
    broker.handlers.leaveTopic = () => ({ topics: [] });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      expect(await agent.joinIf({ name: "t1" }, () => true)).toBe(true);
      expect(await agent.joinIf({ name: "t2" }, () => false)).toBe(false);
      expect(await agent.leaveJoined(["t1"])).toEqual([]);
      expect(broker.calls.filter((entry) => entry.method === "JoinTopic")).toHaveLength(1);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("maps a listing refusal", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.listAgents = () => {
      throw brokerRefusal(ConnectCode.NotFound, ErrorCode.NOT_FOUND, "no agent");
    };
    broker.handlers.listTopics = () => {
      throw brokerRefusal(ConnectCode.NotFound, ErrorCode.NOT_FOUND, "no topic");
    };
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      await expect(agent.listAgents()).rejects.toBeInstanceOf(NotFoundError);
      await expect(agent.listTopics()).rejects.toBeInstanceOf(NotFoundError);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("reports one recipient's refusal in sendTopic", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.listAgents = () => ({
      agents: [{ uniqueAddress: "one [1]@fp" }, { uniqueAddress: "two [2]@fp" }],
    });
    broker.handlers.send = (request) => {
      if ((request as unknown as { toAddress: string }).toAddress === "two [2]@fp") {
        throw brokerRefusal(ConnectCode.PermissionDenied, ErrorCode.PERMISSION_DENIED, "no");
      }
      return {};
    };
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      const results = await agent.sendTopic("t", "hello");
      expect(results[0]?.err).toBeUndefined();
      expect(results[1]?.err?.message).toBe("permission_denied: no");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("retries a quota refusal in the connecting state", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      conn.refuse(
        ConnectCode.ResourceExhausted,
        { code: ErrorCode.QUOTA_EXCEEDED, message: "one agent only" },
      );
      await waitUntil(() => agent.state.err instanceof QuotaExceededError);
      expect(agent.state.phase).toBe("connecting");
      expect((agent.state.err as QuotaExceededError).message).toBe(
        "quota_exceeded: one agent only",
      );
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("maps a refusal that arrives after the Broker sent headers", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent, conn } = await startAgent(broker, client);
      conn.refuse(ConnectCode.InvalidArgument, {
        code: ErrorCode.INVALID_ARGUMENT,
        message: "bad name",
      });
      await waitUntil(() => agent.state.phase === "refused");
      const err = agent.state.err;
      expect(err).toBeInstanceOf(InvalidArgumentError);
      expect((err as InvalidArgumentError).message).toBe("invalid_argument: bad name");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }

    const second = await FakeBroker.start();
    const other = new Client({ socketPath: second.socketPath });
    try {
      const { agent, conn } = await startAgent(second, other);
      conn.refuse(ConnectCode.ResourceExhausted, {
        code: ErrorCode.QUOTA_EXCEEDED,
        message: "one agent only",
      });
      await waitUntil(() => agent.state.err instanceof QuotaExceededError);
      expect(agent.state.phase).toBe("connecting");
      expect((agent.state.err as QuotaExceededError).message).toBe(
        "quota_exceeded: one agent only",
      );
      await agent.close();
    } finally {
      await other.close();
      await second.close();
    }
  });

  it("reports a name and a status changed while connecting on the completion", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      agent.rename("newname");
      agent.setStatus("busy");
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      const frames = [];
      for (let index = 0; index < 2; index += 1) {
        const up = await nextUp(conn);
        frames.push(up);
      }
      expect(frames.map((up) => up.event.case)).toEqual([
        "nameReport",
        "statusReport",
      ]);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("ignores an agent_changed before registration", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      await conn.changed({
        agentId: "agent-1",
        agentAddress: "early@hostA",
        status: AgentStatus.BUSY,
      });
      await sleep(20);
      expect(agent.state.phase).toBe("connecting");
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(agent.state.address).toBe("bot@hostA");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("closes while refused", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      conn.refuse(
        ConnectCode.InvalidArgument,
        { code: ErrorCode.INVALID_ARGUMENT, message: "bad name" },
      );
      await waitUntil(() => agent.state.phase === "refused");
      await withTimeout(agent.close(), 3000);
      expect(agent.state.phase).toBe("closed");
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("treats two identical not_registered answers as one state", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      await conn.notRegistered(NotRegisteredReason.NAME_UNUSABLE, "pick another");
      await waitUntil(() => agent.state.phase === "waiting");
      await conn.notRegistered(NotRegisteredReason.NAME_UNUSABLE, "pick another");
      await sleep(20);
      expect(agent.state.phase).toBe("waiting");
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

const FILE_PEER = `alice [3f2a1c]@${"a".repeat(64)}`;

function offerInit(offerId: string, name: string) {
  return {
    offerId,
    kind: {
      case: "offer" as const,
      value: {
        path: `/home/alice/${name}`,
        realPath: `/home/alice/${name}`,
        name,
        pathType: "file",
        size: 3n,
        sha256: "ab".repeat(32),
        mode: 0o644,
        owner: { uid: 1000, name: "alice" },
        modified: "2026-12-14T01:02:03Z",
        delivery: "inline",
        note: "",
        mediaType: "text/plain",
        expiresInMs: 1_800_000n,
      },
    },
  };
}

function fileDelivery(id: number, offerId: string, name: string) {
  return {
    deliveryId: BigInt(id),
    messageId: `00000000-0000-4000-8000-00000000000${id}`,
    sender: "",
    text: "",
    timeLimitMs: 3000,
    file: offerInit(offerId, name),
    senderUniqueAddress: FILE_PEER,
    senderAllowed: true,
  };
}

function fileBrokerHandlers() {
  const policy = defaultFilePolicy();
  policy.minFreeMib = 0n;
  policy.noWriteDirs = [];
  return {
    getFilePolicy: filePolicyAnswer(policy),
    reportFileEvent: () => ({}),
    send: () => ({}),
  };
}

describe("the agent's file transfers", () => {
  it("hands a file delivery to the engine, not the text handler, and reports acceptance", async () => {
    const broker = await FakeBroker.start(fileBrokerHandlers());
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const events: FileEvent[] = [];
      let textCalls = 0;
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id-1",
          fileHandler: (event) => {
            events.push(event);
          },
        },
        () => {
          textCalls += 1;
          return "accepted";
        },
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.deliver(
        fileDelivery(1, "11111111-1111-4111-8111-111111111111", "one.txt"),
      );
      await waitUntil(() => events.length === 1);
      expect(textCalls).toBe(0);
      expect(events[0]?.kind).toBe("offered");
      expect(events[0]?.transfer.name).toBe("one.txt");
      expect(events[0]?.notice).toContain("the other agent offers a file");
      expect(agent.transfers().incoming).toHaveLength(1);
      expect(agent.transfers().incoming[0]?.state).toBe("offered");

      const report = await nextReport(conn);
      expect(report.outcome).toBe(DeliveryOutcome.ACCEPTED);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("calls fileHandler in order, one at a time, with the closing signal", async () => {
    const broker = await FakeBroker.start(fileBrokerHandlers());
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const order: string[] = [];
      let active = 0;
      let maxActive = 0;
      let captured: AbortSignal | undefined;
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id-1",
          fileHandler: async (event, signal) => {
            captured = signal;
            active += 1;
            maxActive = Math.max(maxActive, active);
            order.push(event.transfer.name);
            await sleep(20);
            active -= 1;
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.deliver(
        fileDelivery(1, "22222222-2222-4222-8222-222222222222", "one.txt"),
      );
      await conn.deliver(
        fileDelivery(2, "33333333-3333-4333-8333-333333333333", "two.txt"),
      );
      await waitUntil(() => order.length === 2);
      expect(order).toEqual(["one.txt", "two.txt"]);
      expect(maxActive).toBe(1);
      expect(captured?.aborted).toBe(false);
      await agent.close();
      expect(captured?.aborted).toBe(true);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("returns the class of each engine text", async () => {
    const broker = await FakeBroker.start(fileBrokerHandlers());
    const client = new Client({ socketPath: broker.socketPath });
    const work = await mkdtemp(join(tmpdir(), "peers-transfer-agent-"));
    try {
      const { agent } = await startAgent(broker, client);
      const unknown = await agent
        .acceptFile("00000000-0000-4000-8000-000000000000")
        .catch((error: unknown) => error);
      expect(unknown).toBeInstanceOf(PublicNotFoundError);
      expect((unknown as PublicNotFoundError).text).toBe(
        "no transfer 00000000-0000-4000-8000-000000000000",
      );
      const unknownDecline = await agent
        .declineFile("00000000-0000-4000-8000-000000000000")
        .catch((error: unknown) => error);
      expect(unknownDecline).toBeInstanceOf(PublicNotFoundError);

      const large = join(work, "large.bin");
      await writeFile(large, "a".repeat(750_001));
      const channel = await agent.sendFile("bob@hostB", large);
      expect(channel.delivery).toBe("channel");
      expect(channel.size).toBe(750_001);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("runs the engine's close path before ending the registration", async () => {
    const broker = await FakeBroker.start(fileBrokerHandlers());
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const events: FileEvent[] = [];
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id-1",
          fileHandler: (event) => {
            events.push(event);
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await conn.deliver(
        fileDelivery(1, "44444444-4444-4444-8444-444444444444", "pending.txt"),
      );
      await waitUntil(() => events.length === 1);
      await agent.close();
      const declines = broker.calls.filter(
        (call) =>
          call.method === "Send" &&
          (call.request as { file?: { kind: { case?: string; value?: { reason?: string } } } }).file
            ?.kind.case === "decline",
      );
      expect(declines.length).toBeGreaterThanOrEqual(1);
      const decline = declines[0]?.request as {
        file?: { kind: { value?: { reason?: string } } };
      };
      expect(decline.file?.kind.value?.reason).toBe("receiver_gone");
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the agent's file security reports", () => {
  function policyIn(work: string) {
    const policy = defaultFilePolicy();
    policy.minFreeMib = 0n;
    policy.noWriteDirs = [];
    policy.receiveDir = work;
    return policy;
  }

  function offerDelivery(
    id: number,
    offerId: string,
    sha256: string,
    delivery: "inline" | "channel",
    options: { size?: number; key?: Uint8Array } = {},
  ) {
    return {
      deliveryId: BigInt(id),
      messageId: `00000000-0000-4000-8000-${String(id).padStart(12, "0")}`,
      sender: "",
      text: "",
      timeLimitMs: 3000,
      file: {
        offerId,
        kind: {
          case: "offer" as const,
          value: {
            path: "/home/alice/mismatch.bin",
            realPath: "/home/alice/mismatch.bin",
            name: "mismatch.bin",
            pathType: "file",
            size: BigInt(options.size ?? 4),
            sha256,
            mode: 0o644,
            owner: { uid: 1000, name: "alice" },
            modified: "2026-12-14T01:02:03Z",
            delivery,
            key: options.key ?? new Uint8Array(0),
            note: "",
            mediaType: "application/octet-stream",
            expiresInMs: 1_800_000n,
          },
        },
      },
      senderUniqueAddress: FILE_PEER,
      senderAllowed: true,
    };
  }

  function contentDelivery(id: number, offerId: string, token: Uint8Array) {
    return {
      deliveryId: BigInt(id),
      messageId: `00000000-0000-4000-8000-${String(id).padStart(12, "0")}`,
      sender: "",
      text: "",
      timeLimitMs: 3000,
      file: {
        offerId,
        kind: {
          case: "content" as const,
          value: {
            token: new Uint8Array(token),
            raw: new Uint8Array(Buffer.from("wxyz")),
            name: "mismatch.bin",
            mediaType: "application/octet-stream",
          },
        },
      },
      senderUniqueAddress: FILE_PEER,
      senderAllowed: true,
    };
  }

  function reportGate() {
    const order: string[] = [];
    let arrived = false;
    let release!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    return {
      order,
      arrived: () => arrived,
      release: () => release(),
      handler: async () => {
        arrived = true;
        order.push("report");
        await held;
        order.push("answered");
        return {};
      },
    };
  }

  function acceptOf(broker: FakeBroker, offerId: string): { token: Uint8Array; key: Uint8Array } {
    const call = broker.calls.find((entry) => {
      if (entry.method !== "Send") {
        return false;
      }
      const file = (entry.request as {
        file?: { offerId?: string; kind?: { case?: string } };
      }).file;
      return file?.offerId === offerId && file.kind?.case === "accept";
    });
    const file = (call?.request as {
      file?: { kind?: { case?: string; value?: { token?: Uint8Array; key?: Uint8Array } } };
    }).file;
    const kind = file?.kind;
    const value = kind?.case === "accept" ? kind.value : undefined;
    if (value?.token === undefined) {
      throw new Error("no accept was sent");
    }
    return {
      token: new Uint8Array(value.token),
      key: new Uint8Array(value.key ?? new Uint8Array(0)),
    };
  }

  function resultOutcomes(broker: FakeBroker): string[] {
    const outcomes: string[] = [];
    for (const call of broker.calls) {
      if (call.method !== "Send") {
        continue;
      }
      const file = (call.request as {
        file?: { kind?: { case?: string; value?: { outcome?: string; reason?: string } } };
      }).file;
      if (file?.kind?.case !== "result") {
        continue;
      }
      outcomes.push(`${file.kind.value?.outcome ?? ""}:${file.kind.value?.reason ?? ""}`);
    }
    return outcomes;
  }

  async function waitBriefly(condition: () => boolean, milliseconds = 200): Promise<void> {
    const deadline = performance.now() + milliseconds;
    while (!condition() && performance.now() < deadline) {
      await sleep(5);
    }
  }

  it("reports an inline content mismatch before sending the failed result", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-report-inline-"));
    const gate = reportGate();
    const broker = await FakeBroker.start({
      getFilePolicy: filePolicyAnswer(policyIn(work)),
      reportFileEvent: gate.handler,
      send: (request) => {
        if (request.file?.kind.case === "result") {
          gate.order.push(`send:${request.file.kind.value.outcome}:${request.file.kind.value.reason}`);
        }
        return {};
      },
    });
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const events: FileEvent[] = [];
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id-1",
          fileHandler: (event) => {
            events.push(event);
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      const offerId = "55555555-5555-4555-8555-555555555555";
      const sha = createHash("sha256").update("abcd").digest("hex");
      await conn.deliver(offerDelivery(1, offerId, sha, "inline"));
      await waitUntil(() => events.some((event) => event.kind === "offered"));
      await agent.acceptFile(offerId);
      const { token } = acceptOf(broker, offerId);
      await conn.deliver(contentDelivery(2, offerId, token));
      await waitUntil(() => gate.arrived());
      await waitBriefly(() => resultOutcomes(broker).length > 0);
      const beforeRelease = resultOutcomes(broker).length;
      gate.release();
      await waitUntil(() => resultOutcomes(broker).length > 0);
      expect(beforeRelease).toBe(0);
      expect(gate.order).toEqual(["report", "answered", "send:failed:checksum_mismatch"]);
    } finally {
      gate.release();
      await client.close();
      await broker.close();
      await rm(work, { recursive: true, force: true });
    }
  });

  it("reports a channel content mismatch before sending the failed result", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-report-channel-"));
    const gate = reportGate();
    const broker = await FakeBroker.start({
      getFilePolicy: filePolicyAnswer(policyIn(work)),
      reportFileEvent: gate.handler,
      send: (request) => {
        if (request.file?.kind.case === "result") {
          gate.order.push(`send:${request.file.kind.value.outcome}:${request.file.kind.value.reason}`);
        }
        return {};
      },
      transfer: transferSplice(),
    });
    const client = new Client({ socketPath: broker.socketPath });
    const senderKey = ephemeralKeyPair();
    const senderAbort = new AbortController();
    try {
      const events: FileEvent[] = [];
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id-1",
          fileHandler: (event) => {
            events.push(event);
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-b", "bot@hostA");
      await agent.waitRegistered();
      const offerId = "66666666-6666-4666-8666-666666666666";
      const wrong = new Uint8Array(750_001).fill(0x77);
      const expected = Buffer.alloc(wrong.length, 0x61);
      const sha = createHash("sha256").update(expected).digest("hex");
      await conn.deliver(
        offerDelivery(1, offerId, sha, "channel", { size: wrong.length, key: senderKey.publicKey }),
      );
      await waitUntil(() => events.some((event) => event.kind === "offered"));
      await agent.acceptFile(offerId);
      const { token, key } = acceptOf(broker, offerId);
      expect(key).toHaveLength(32);
      const senderClient = createClient(
        Local,
        createGrpcTransport({
          baseUrl: "http://localhost",
          nodeOptions: { createConnection: () => net.connect(broker.socketPath) },
        }),
      );
      void runSender({
        offerId,
        peer: FILE_PEER,
        size: wrong.length,
        token,
        secret: agreeSecret(senderKey.privateKey, key),
        open: channelOpener(() => senderClient, () => "agent-a"),
        signal: senderAbort.signal,
        readBlock(offset, buffer) {
          if (offset >= wrong.length) {
            return 0;
          }
          const count = Math.min(buffer.length, wrong.length - offset);
          buffer.set(wrong.subarray(offset, offset + count));
          return count;
        },
        unchanged: () => true,
        now: () => Date.now(),
        resumeWindowMs: 300_000,
        stallTimeoutMs: 120_000,
        onTransferring() {},
        onProgress() {},
      }).catch(() => undefined);
      await waitUntil(() => gate.arrived());
      await waitBriefly(() => resultOutcomes(broker).length > 0);
      const beforeRelease = resultOutcomes(broker).length;
      gate.release();
      await waitUntil(() => resultOutcomes(broker).length > 0);
      expect(beforeRelease).toBe(0);
      expect(gate.order).toEqual(["report", "answered", "send:failed:checksum_mismatch"]);
    } finally {
      senderAbort.abort(new Error("test cleanup"));
      gate.release();
      await client.close();
      await broker.close();
      await rm(work, { recursive: true, force: true });
    }
  });

  it("sends the failed result when the security report is refused", async () => {
    const work = await mkdtemp(join(tmpdir(), "peers-report-refused-"));
    const warnings: string[] = [];
    const broker = await FakeBroker.start({
      getFilePolicy: filePolicyAnswer(policyIn(work)),
      reportFileEvent: () => {
        throw ErrorStatus(ErrorCode.INVALID_ARGUMENT, "report refused");
      },
      send: () => ({}),
    });
    const client = new Client({
      socketPath: broker.socketPath,
      logger: {
        debug() {},
        warn(message: string) {
          warnings.push(message);
        },
        error() {},
      },
    });
    try {
      const events: FileEvent[] = [];
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id-1",
          fileHandler: (event) => {
            events.push(event);
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      const offerId = "77777777-7777-4777-8777-777777777777";
      const sha = createHash("sha256").update("abcd").digest("hex");
      await conn.deliver(offerDelivery(1, offerId, sha, "inline"));
      await waitUntil(() => events.some((event) => event.kind === "offered"));
      await agent.acceptFile(offerId);
      const { token } = acceptOf(broker, offerId);
      await conn.deliver(contentDelivery(2, offerId, token));
      await waitUntil(
        () => resultOutcomes(broker).length > 0 && warnings.includes("file event report failed"),
      );
      expect(resultOutcomes(broker)).toEqual(["failed:checksum_mismatch"]);
      expect(warnings).toContain("file event report failed");
    } finally {
      await client.close();
      await broker.close();
      await rm(work, { recursive: true, force: true });
    }
  });
});
