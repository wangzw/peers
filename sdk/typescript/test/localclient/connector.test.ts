/**
 * Tests of the connector against the fake Local server: Hello, reconnection,
 * the version mismatch, a refused Hello, the Hello bound, the stream limit, the
 * lost signal and the classification of a failed, lost or released connection.
 */

import { rmSync } from "node:fs";
import { createServer, type Server } from "node:net";
import { join } from "node:path";

import { Code as ConnectCode, ConnectError } from "@connectrpc/connect";
import { describe, expect, it } from "vitest";

import {
  BrokerUnavailableError,
  InvalidArgumentError,
  VersionMismatchError,
} from "../../src/errors.js";
import {
  ErrorCode,
  ErrorDetailSchema,
  type HelloRequest,
} from "../../src/gen/pkg/peers/localpb/local_pb.js";
import { Client, type Agent, type Outcome } from "../../src/index.js";
import type { Connect } from "../../src/localclient/check.js";
import {
  Connector,
  HELLO_TIMEOUT_MS,
  MAX_STREAMS_PER_TRANSPORT,
  errnoText,
  type Connection,
} from "../../src/localclient/connector.js";
import {
  BROKER_REFUSED_CONNECTION,
  LOOP_LOST_TEXT,
  NO_BROKER,
  mismatchText,
  systemBrokerUnavailable,
  unavailable,
} from "../../src/localclient/texts.js";
import { connectChecked } from "../../src/native.js";
import { FakeBroker, type FakeAgentConn } from "../../src/testing.js";

import { shortDir } from "./support.js";

const EUID: number = process.geteuid!();

const accept = (): Outcome => "accepted";

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function aborted(signal: AbortSignal): Promise<void> {
  if (signal.aborted) {
    return;
  }
  await new Promise<void>((resolve) => {
    signal.addEventListener("abort", () => resolve(), { once: true });
  });
}

async function until(check: () => Promise<boolean>, timeoutMs = 5000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  for (;;) {
    if (await check()) {
      return;
    }
    if (performance.now() > deadline) {
      throw new Error("timed out waiting for the condition");
    }
    await delay(10);
  }
}

function helloCalls(broker: FakeBroker): number {
  return broker.calls.filter((call) => call.method === "Hello").length;
}

function countingConnect(counter: { checks: number }): Connect {
  return async (path, timeoutMs) => {
    counter.checks += 1;
    return connectChecked(path, timeoutMs);
  };
}

describe("the connector", () => {
  it("opens a connection whose Hello was answered", async () => {
    const broker = await FakeBroker.start();
    const connector = new Connector({ path: broker.socketPath, callerEuid: EUID });
    try {
      const connection = await connector.acquire();
      expect(connection.lost.aborted).toBe(false);
      expect(typeof connection.client.hello).toBe("function");
      const call = broker.calls.find((entry) => entry.method === "Hello");
      expect(call).toBeDefined();
      expect((call!.request as HelloRequest).protocolVersion).toBe(1);
      connection.release();
    } finally {
      connector.close();
      await broker.close();
    }
  });

  it("gives Hello an integer grpc-timeout for a fractional timeout", async () => {
    const broker = await FakeBroker.start();
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      helloTimeoutMs: 500.9,
    });
    try {
      const connection = await connector.acquire();
      const call = broker.calls.find((entry) => entry.method === "Hello");
      const timeout = call!.timeoutMs!;
      expect(Number.isInteger(timeout)).toBe(true);
      expect(timeout).toBeGreaterThan(0);
      expect(timeout).toBeLessThanOrEqual(500);
      connection.release();
    } finally {
      connector.close();
      await broker.close();
    }
  });
});

describe("the connector's reconnections", () => {
  it("runs the account check again on a new gate after a restart", async () => {
    const broker = await FakeBroker.start();
    const counter = { checks: 0 };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      connect: countingConnect(counter),
    });
    try {
      const first = await connector.acquire();
      expect(counter.checks).toBe(1);
      first.release();
      await broker.restart();
      await aborted(first.lost);
      const second = await connector.acquire();
      expect(counter.checks).toBe(2);
      second.release();
    } finally {
      connector.close();
      await broker.close();
    }
  });
});

describe("the version mismatch from Hello", () => {
  it("reports the mismatch and opens no new connection until the gate closes", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => ({ protocolVersion: 2 });
    const counter = { checks: 0 };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      connect: countingConnect(counter),
    });
    try {
      const first = await connector.acquire().catch((error: unknown) => error);
      expect(first).toBeInstanceOf(VersionMismatchError);
      const mismatch = first as VersionMismatchError;
      expect(mismatch.unavailable).toBeInstanceOf(BrokerUnavailableError);
      expect(mismatch.unavailable?.phase).toBe("version_mismatch");
      expect(mismatch.message).toBe(
        "the running Broker speaks local protocol version 2; this program speaks version 1. " +
          "To fix it, restart the Broker of this account with the same peers version as this " +
          "program, either with `peers-broker install` or by running `peers-broker run` in a " +
          "terminal; this program reconnects by itself",
      );

      const second = await connector.acquire().catch((error: unknown) => error);
      expect(second).toBeInstanceOf(VersionMismatchError);
      expect(helloCalls(broker)).toBe(1);
      expect(counter.checks).toBe(1);

      broker.handlers.hello = undefined;
      await broker.restart();
      let connection: Connection | undefined;
      await until(async () => {
        try {
          connection = await connector.acquire();
          return true;
        } catch (error) {
          if (error instanceof VersionMismatchError) {
            return false;
          }
          throw error;
        }
      });
      expect(helloCalls(broker)).toBe(2);
      expect(counter.checks).toBe(2);
      connection!.release();
    } finally {
      connector.close();
      await broker.close();
    }
  }, 15000);
});

describe("a Hello refused trailers-only", () => {
  it("reaches the caller as the Broker's error", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => {
      throw new ConnectError(
        "hello refused",
        ConnectCode.FailedPrecondition,
        undefined,
        [
          {
            desc: ErrorDetailSchema,
            value: { code: ErrorCode.INVALID_ARGUMENT, message: "refused by test" },
          },
        ],
      );
    };
    const connector = new Connector({ path: broker.socketPath, callerEuid: EUID });
    try {
      const failure = await connector.acquire().catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(InvalidArgumentError);
      expect((failure as InvalidArgumentError).text).toBe("refused by test");
    } finally {
      connector.close();
      await broker.close();
    }
  }, 10000);
});

describe("the Hello bound", () => {
  it("ends an unanswered Hello at three seconds", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => new Promise(() => undefined);
    const connector = new Connector({ path: broker.socketPath, callerEuid: EUID });
    try {
      expect(HELLO_TIMEOUT_MS).toBe(3000);
      const started = performance.now();
      const failure = await connector.acquire().catch((error: unknown) => error);
      const elapsed = performance.now() - started;
      expect(failure).toBeInstanceOf(Error);
      expect(elapsed).toBeGreaterThanOrEqual(2900);
      expect(elapsed).toBeLessThan(5000);
    } finally {
      connector.close();
      await broker.close();
    }
  }, 15000);
});

describe("the transport's stream capacity", () => {
  it("opens a second transport when the 64 streams of the first are taken", async () => {
    const broker = await FakeBroker.start();
    const counter = { checks: 0 };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      connect: countingConnect(counter),
    });
    const connections: Connection[] = [];
    try {
      expect(MAX_STREAMS_PER_TRANSPORT).toBe(64);
      for (let index = 0; index < MAX_STREAMS_PER_TRANSPORT; index += 1) {
        connections.push(await connector.acquire());
      }
      expect(counter.checks).toBe(1);
      expect(helloCalls(broker)).toBe(1);
      connections.push(await connector.acquire());
      expect(counter.checks).toBe(2);
      expect(helloCalls(broker)).toBe(2);
    } finally {
      for (const connection of connections) {
        connection.release();
      }
      connector.close();
      await broker.close();
    }
  }, 15000);
});

describe("a connection's lost signal", () => {
  it("aborts when its gate closes", async () => {
    const broker = await FakeBroker.start();
    const connector = new Connector({ path: broker.socketPath, callerEuid: EUID });
    try {
      const connection = await connector.acquire();
      expect(connection.lost.aborted).toBe(false);
      await broker.stop();
      await aborted(connection.lost);
      expect(connection.lost.aborted).toBe(true);
    } finally {
      connector.close();
      await broker.close();
    }
  });
});

function failureOf(promise: Promise<unknown>): Promise<BrokerUnavailableError> {
  return promise.then(
    () => {
      throw new Error("the connector returned a connection where it should have failed");
    },
    (error: unknown) => {
      expect(error).toBeInstanceOf(BrokerUnavailableError);
      return error as BrokerUnavailableError;
    },
  );
}

async function startClosingServer(): Promise<{ path: string; server: Server; directory: string }> {
  const directory = await shortDir();
  const path = join(directory, "broker.sock");
  const server = createServer((socket) => {
    socket.destroy();
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(path, resolve);
  });
  return { path, server, directory };
}

async function stopServer(server: Server): Promise<void> {
  await new Promise<void>((resolve) => server.close(() => resolve()));
}

describe("classifying a failed connection", () => {
  it("reports no Broker when the user socket is gone", async () => {
    const broker = await FakeBroker.start();
    const connector = new Connector({ path: broker.socketPath, callerEuid: EUID });
    try {
      await broker.stop();
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("no_broker");
      expect(failure.detail).toBe(NO_BROKER);
    } finally {
      connector.close();
      await broker.close();
    }
  });

  it("reports the system Broker's sentence when a system socket is gone", async () => {
    const broker = await FakeBroker.start();
    const connector = new Connector({
      path: broker.socketPath,
      kind: "system",
      callerEuid: EUID,
      caller: "this program",
    });
    try {
      await broker.stop();
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("no_broker");
      expect(failure.detail).toBe(systemBrokerUnavailable(EUID === 0));
    } finally {
      connector.close();
      await broker.close();
    }
  });

  it("reports a handshake the Broker closed as rejected", async () => {
    const { path, server, directory } = await startClosingServer();
    const connector = new Connector({ path, callerEuid: EUID, caller: "this program" });
    try {
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("rejected");
      expect(failure.detail).toBe(BROKER_REFUSED_CONNECTION);
    } finally {
      connector.close();
      await stopServer(server);
      rmSync(directory, { recursive: true, force: true });
    }
  }, 15000);

  it("reports a user handshake closed by root as rejected", async () => {
    const { path, server, directory } = await startClosingServer();
    const connect: Connect = async (target, timeoutMs) => {
      const credentials = await connectChecked(target, timeoutMs);
      return { ...credentials, uid: 0 };
    };
    const connector = new Connector({
      path,
      callerEuid: EUID,
      caller: "this program",
      connect,
    });
    try {
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("rejected");
      expect(failure.detail).toBe(BROKER_REFUSED_CONNECTION);
    } finally {
      connector.close();
      await stopServer(server);
      rmSync(directory, { recursive: true, force: true });
    }
  }, 15000);

  it("reports a reconnect answered by another account with the user mismatch text", async () => {
    const broker = await FakeBroker.start();
    const otherUid = EUID === 0 ? 1 : EUID + 1;
    let answeringUid = EUID;
    const connect: Connect = async (path, timeoutMs) => {
      const credentials = await connectChecked(path, timeoutMs);
      return { ...credentials, uid: answeringUid };
    };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      caller: "this program",
      connect,
    });
    try {
      const first = await connector.acquire();
      first.release();
      answeringUid = otherUid;
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("unavailable");
      expect(failure.detail).toBe(
        mismatchText("user", broker.socketPath, otherUid, EUID),
      );
    } finally {
      connector.close();
      await broker.close();
    }
  }, 15000);

  it("asks the administrator to check a system Broker whose Hello does not answer", async () => {
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => new Promise(() => undefined);
    const connect: Connect = async (path, timeoutMs) => {
      const credentials = await connectChecked(path, timeoutMs);
      return { ...credentials, uid: 0 };
    };
    const connector = new Connector({
      path: broker.socketPath,
      kind: "system",
      callerEuid: EUID,
      caller: "this program",
      helloTimeoutMs: 300,
      connect,
    });
    try {
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("unavailable");
      const prefix = "the system Broker is running but is not answering: ";
      const suffix =
        "; this program retries in the background, and if this persists, ask the " +
        "administrator to check it.";
      expect(failure.detail.startsWith(prefix)).toBe(true);
      expect(failure.detail.endsWith(suffix)).toBe(true);
      expect(failure.detail.length).toBeGreaterThan(prefix.length + suffix.length);
    } finally {
      connector.close();
      await broker.close();
    }
  }, 15000);

  it("asks the administrator to check a system Broker this account answers whose Hello does not answer", async (ctx) => {
    if (EUID === 0) {
      ctx.skip(
        "root is also the account the system socket must be served by, so dropping the " +
          "caller-account branch would not change the answer",
      );
      return;
    }
    const broker = await FakeBroker.start();
    broker.handlers.hello = () => new Promise(() => undefined);
    const connect: Connect = async (path, timeoutMs) => {
      const credentials = await connectChecked(path, timeoutMs);
      return { ...credentials, uid: EUID };
    };
    const connector = new Connector({
      path: broker.socketPath,
      kind: "system",
      callerEuid: EUID,
      caller: "this program",
      helloTimeoutMs: 300,
      connect,
    });
    try {
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("unavailable");
      expect(
        failure.detail.startsWith("the system Broker is running but is not answering: "),
      ).toBe(true);
    } finally {
      connector.close();
      await broker.close();
    }
  }, 15000);

  it("reports a system socket the probe cannot reach", async () => {
    const failureOfConnect: Connect = () =>
      new Promise((_resolve, reject) => {
        setTimeout(
          () => reject(Object.assign(new Error("permission denied"), { code: "EACCES" })),
          20,
        );
      });
    const connector = new Connector({
      path: "/run/peers/broker.sock",
      kind: "system",
      callerEuid: EUID,
      caller: "this program",
      connect: failureOfConnect,
    });
    try {
      const failure = await failureOf(connector.acquire());
      expect(failure.phase).toBe("unavailable");
      expect(failure.detail).toBe(
        "cannot reach the system Broker at /run/peers/broker.sock: permission denied; " +
          "this program retries in the background.",
      );
    } finally {
      connector.close();
    }
  }, 15000);
});

describe("errnoText", () => {
  it("reads only an errno-shaped code as the cause's text", () => {
    const errno = Object.assign(new Error("connect ECONNREFUSED /run/peers/broker.sock"), {
      code: "ECONNREFUSED",
    });
    expect(errnoText(new Error("[unavailable] the connection closed", { cause: errno }))).toBe(
      "connect ECONNREFUSED /run/peers/broker.sock",
    );
    const other = new Error("not an errno message", {
      cause: Object.assign(new Error("inner detail"), { code: "NOTERRNO" }),
    });
    expect(errnoText(other)).toBeUndefined();
  });
});

async function startAgent(
  broker: FakeBroker,
  client: Client,
): Promise<{ agent: Agent; conn: FakeAgentConn }> {
  const agent = await client.register({ name: "bot", stableId: "id" }, accept);
  const conn = await broker.nextAgent();
  await conn.complete("agent-1", "bot@hostA");
  await agent.waitRegistered();
  return { agent, conn };
}

function lostPhase(agent: Agent): string | undefined {
  const err = agent.state.err;
  return err instanceof BrokerUnavailableError ? err.phase : undefined;
}

function lostDetail(agent: Agent): string | undefined {
  const err = agent.state.err;
  return err instanceof BrokerUnavailableError ? err.detail : undefined;
}

describe("a lost stream", () => {
  it("reclassifies the connection as no Broker once the socket is gone", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      await broker.stop();
      await until(() => Promise.resolve(agent.state.err !== undefined));
      expect(lostPhase(agent)).toBe("no_broker");
      expect(lostDetail(agent)).toBe(NO_BROKER);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  }, 15000);

  it("keeps the user sentence for a lost stream while the Broker still answers", async () => {
    const broker = await FakeBroker.start();
    const details: string[] = [];
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          onState: (state) => {
            if (state.err instanceof BrokerUnavailableError) {
              details.push(state.err.detail);
            }
          },
        },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      conn.end();
      await until(() => Promise.resolve(details.includes(unavailable(LOOP_LOST_TEXT))));
      expect(details).toContain(unavailable(LOOP_LOST_TEXT));
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  }, 15000);

  it("keeps the user sentence when root answers the lost connection's socket", async () => {
    const broker = await FakeBroker.start();
    const connect: Connect = async (target, timeoutMs) => {
      const credentials = await connectChecked(target, timeoutMs);
      return { ...credentials, uid: 0 };
    };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      connect,
    });
    const client = new Client({ socketPath: broker.socketPath });
    (client as unknown as { connector?: Connector }).connector = connector;
    try {
      const { agent, conn } = await startAgent(broker, client);
      conn.end();
      await until(() => Promise.resolve(agent.state.err !== undefined));
      expect(lostPhase(agent)).toBe("unavailable");
      expect(lostDetail(agent)).toBe(unavailable(LOOP_LOST_TEXT));
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  }, 15000);
});

describe("closing while a lost stream is classified", () => {
  it("returns from close without waiting for a hanging probe", async () => {
    const broker = await FakeBroker.start();
    let calls = 0;
    let probeStarted!: () => void;
    const started = new Promise<void>((resolve) => {
      probeStarted = resolve;
    });
    const connect: Connect = async (target, timeoutMs) => {
      calls += 1;
      if (calls === 1) {
        return connectChecked(target, timeoutMs);
      }
      probeStarted();
      return new Promise((_resolve, reject) => {
        setTimeout(
          () => reject(Object.assign(new Error("late probe"), { code: "EAGAIN" })),
          900,
        );
      });
    };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      connect,
    });
    const client = new Client({ socketPath: broker.socketPath });
    (client as unknown as { connector?: Connector }).connector = connector;
    try {
      const { agent, conn } = await startAgent(broker, client);
      conn.end();
      await started;
      const closeStarted = performance.now();
      await agent.close();
      expect(performance.now() - closeStarted).toBeLessThan(100);
    } finally {
      await client.close();
      await broker.close();
    }
  }, 15000);
});

function sessionsOf(broker: FakeBroker): Set<unknown> {
  return (broker as unknown as { sessions: Set<unknown> }).sessions;
}

describe("releasing connections", () => {
  it("closes the connection when its last stream ends", async () => {
    const broker = await FakeBroker.start();
    const connector = new Connector({ path: broker.socketPath, callerEuid: EUID });
    try {
      const connection = await connector.acquire();
      const sessions = sessionsOf(broker);
      await until(() => Promise.resolve(sessions.size === 1));
      connection.release();
      await until(() => Promise.resolve(sessions.size === 0));
      expect(sessions.size).toBe(0);
    } finally {
      connector.close();
      await broker.close();
    }
  }, 15000);

  it("dials and says Hello again after a stream ends without an error", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent, conn } = await startAgent(broker, client);
      expect(helloCalls(broker)).toBe(1);
      conn.end();
      await until(() => Promise.resolve(helloCalls(broker) >= 2));
      expect(helloCalls(broker)).toBe(2);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  }, 15000);

  it("dials again for one lost agent that shares its connection", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const first = await client.register({ name: "bot-a", stableId: "id-a" }, accept);
      const connA = await broker.nextAgent();
      await connA.complete("agent-a", "bot-a@hostA");
      await first.waitRegistered();

      const second = await client.register({ name: "bot-b", stableId: "id-b" }, accept);
      const connB = await broker.nextAgent();
      await connB.complete("agent-b", "bot-b@hostA");
      await second.waitRegistered();

      expect(helloCalls(broker)).toBe(1);

      connA.end();
      await until(() => Promise.resolve(helloCalls(broker) >= 2));
      expect(helloCalls(broker)).toBe(2);

      expect(second.state.phase).toBe("registered");
      await connB.changed({ agentId: "agent-b", agentAddress: "bot-b@hostB" });
      await until(() => Promise.resolve(second.state.address === "bot-b@hostB"));

      await first.close();
      await second.close();
    } finally {
      await client.close();
      await broker.close();
    }
  }, 15000);
});

describe("a connector's saved client", () => {
  it("fails instead of dialing once its connection is dead", async () => {
    const broker = await FakeBroker.start();
    const counter = { checks: 0 };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      connect: countingConnect(counter),
    });
    const connection = await connector.acquire();
    try {
      expect(counter.checks).toBe(1);
      await broker.restart();
      await aborted(connection.lost);
      await expect(
        connection.client.hello({ protocolVersion: 1 }),
      ).rejects.toBeInstanceOf(Error);
      expect(counter.checks).toBe(1);
    } finally {
      connector.close();
      await broker.close();
    }
  }, 15000);

  it("fails after close without dialing again", async () => {
    const broker = await FakeBroker.start();
    const counter = { checks: 0 };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      connect: countingConnect(counter),
    });
    const connection = await connector.acquire();
    try {
      expect(counter.checks).toBe(1);
      connector.close();
      await aborted(connection.lost);
      await until(() => Promise.resolve(sessionsOf(broker).size === 0));
      await expect(
        connection.client.hello({ protocolVersion: 1 }),
      ).rejects.toBeInstanceOf(Error);
      await delay(20);
      expect(counter.checks).toBe(1);
    } finally {
      connector.close();
      await broker.close();
    }
  });
});
