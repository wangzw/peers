/**
 * Tests of the client: the local checks, the topic load at registration, the
 * phase it reaches and the process lifetime it keeps while a client is open.
 */

import { execFile, spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { promisify } from "node:util";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { beforeAll, describe, expect, it, vi } from "vitest";

import type { Agent } from "../src/agent.js";
import { Client } from "../src/index.js";
import {
  BrokerUnavailableError,
  CLIENT_CLOSED_TEXT,
  InvalidArgumentError,
  InvalidNameError,
  LOADING_TOPICS_TEXT,
  PeersError,
  REMEMBERED_SESSION_ID_TEXT,
  SESSION_MEMORY_TEXT,
  SESSION_TOPICS_TEXT,
  STABLE_ID_TEXT,
} from "../src/errors.js";
import type { SessionReport, SessionValue } from "../src/session.js";
import { Code, type Outcome, type Phase } from "../src/status.js";
import type { Record as StoredRecord, Store } from "../src/store.js";
import type { Topic } from "../src/topics.js";
import type { SelectOptions } from "../src/localclient/select.js";
import { FakeBroker, type FakeAgentConn } from "../src/testing.js";
import { FakeHost, SYSTEM } from "./localclient/support.js";

const selectMock = vi.hoisted(() => vi.fn());
vi.mock("../src/localclient/select.js", () => ({ select: selectMock }));

const run = promisify(execFile);
const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));
// The child runs a private emission of the package built into coverage/, so the
// test needs no dist/ build. The directory sits one level below the package
// root, so the addon loader still finds the package's build/ and prebuilds/.
const childEntry = pathToFileURL(join(packageRoot, "coverage", "index.js")).href;

const accept = (): Outcome => "accepted";

const SESSION_REPORT: SessionReport = {
  pid: 4242,
  startedAt: new Date(1_700_000_000_000),
  sessionId: "session-a",
};

function sessionMemory(overrides: Partial<SessionValue> = {}): SessionValue {
  return {
    sessionId: "session-a",
    name: "bot",
    topics: [{ name: "t1", public: true, description: "d1" }],
    updatedAt: new Date(1234),
    ...overrides,
  };
}

async function sleep(milliseconds: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function until(condition: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!condition()) {
    if (performance.now() > deadline) {
      throw new Error("the condition did not become true");
    }
    await sleep(5);
  }
}

function withTimeout<T>(promise: Promise<T>, milliseconds: number): Promise<T> {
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
  loadError: Error | undefined;
  loadCalls = 0;
  saveCalls = 0;
  appendCalls = 0;

  constructor(loaded: Topic[] = []) {
    this.loaded = loaded;
  }

  async loadTopics(): Promise<Topic[]> {
    this.loadCalls += 1;
    if (this.loadError !== undefined) {
      throw this.loadError;
    }
    return this.loaded;
  }

  async saveTopics(topics: Topic[]): Promise<void> {
    this.saveCalls += 1;
    this.saved.push(topics.map((topic) => ({ ...topic })));
  }

  async appendRecord(record: StoredRecord): Promise<void> {
    this.appendCalls += 1;
    this.records.push(record);
  }
}

async function startAgent(
  broker: FakeBroker,
  client: Client,
): Promise<{ agent: Agent; conn: FakeAgentConn }> {
  const agent = await client.register({ name: "bot", stableId: "id-1" }, accept);
  const conn = await broker.nextAgent();
  await conn.complete("agent-1", "bot@hostA");
  await agent.waitRegistered();
  return { agent, conn };
}

// The child runs a private emission of the package, so the test builds it once
// before it spawns. The child also proves the lifetime a client keeps: it holds
// no ref'ed handle of its own, so only the client can keep its process alive.
let built: Promise<void> | undefined;

function ensureBuilt(): Promise<void> {
  built ??= run(
    join(packageRoot, "node_modules", ".bin", "tsc"),
    ["-p", "tsconfig.json", "--outDir", "coverage", "--declaration", "false"],
    { cwd: packageRoot },
  ).then(() => undefined);
  return built;
}

const childProgram = `
const [distUrl, socketPath, mode] = process.argv.slice(1);
const { Client } = await import(distUrl);
const client = new Client({ socketPath });
const agent = await client.register({ name: "bot", stableId: "id-1" }, () => "accepted");
await agent.waitRegistered();
process.stdout.write("ready\\n");
if (mode === "exit") {
  process.stdin.destroy();
} else {
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", (chunk) => {
    if (chunk.includes("close")) {
      process.stdin.pause();
      process.stdin.unref();
      void client.close();
    }
  });
  process.stdin.unref();
}
`;

interface Child {
  readonly process: ChildProcessWithoutNullStreams;
  readonly stderr: string[];
}

function startChild(socketPath: string, mode: string): Child {
  const child = spawn(
    process.execPath,
    ["--input-type=module", "-e", childProgram, childEntry, socketPath, mode],
    { stdio: ["pipe", "pipe", "pipe"] },
  );
  const stderr: string[] = [];
  child.stderr.on("data", (chunk: Buffer) => stderr.push(chunk.toString("utf8")));
  return { process: child, stderr };
}

function readLine(child: ChildProcessWithoutNullStreams): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    let buffer = "";
    const onData = (chunk: Buffer): void => {
      buffer += chunk.toString("utf8");
      const index = buffer.indexOf("\n");
      if (index !== -1) {
        cleanup();
        resolve(buffer.slice(0, index));
      }
    };
    const onExit = (code: number | null): void => {
      cleanup();
      reject(new Error(`the child exited before a line (code ${String(code)})`));
    };
    const cleanup = (): void => {
      child.stdout.off("data", onData);
      child.off("exit", onExit);
    };
    child.stdout.on("data", onData);
    child.on("exit", onExit);
  });
}

function waitExit(child: ChildProcessWithoutNullStreams): Promise<number | null> {
  return new Promise<number | null>((resolve, reject) => {
    if (child.exitCode !== null) {
      resolve(child.exitCode);
      return;
    }
    const timer = setTimeout(() => reject(new Error("the child did not exit")), 10000);
    child.once("exit", (code) => {
      clearTimeout(timer);
      resolve(code);
    });
  });
}

describe("the client's local checks", () => {
  it("starts nothing for a name the rule refuses", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      await expect(
        client.register({ name: "Bad Name", stableId: "id" }, accept),
      ).rejects.toBeInstanceOf(InvalidNameError);
      expect(broker.calls).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("starts nothing for a stable identifier outside the rule", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const failure = await client
        .register({ name: "bot", stableId: "" }, accept)
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(InvalidArgumentError);
      expect((failure as InvalidArgumentError).message).toBe(`invalid_argument: ${STABLE_ID_TEXT}`);
      expect(broker.calls).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("refuses a registration after close", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      await client.close();
      const failure = await client
        .register({ name: "bot", stableId: "id" }, accept)
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PeersError);
      expect((failure as PeersError).message).toBe(CLIENT_CLOSED_TEXT);
      expect(broker.calls).toEqual([]);
    } finally {
      await broker.close();
    }
  });
});

describe("the session options at registration", () => {
  it("refuses a session-bound agent with topics before anything starts", async () => {
    const broker = await FakeBroker.start();
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const failure = await client
        .register(
          {
            name: "bot",
            stableId: "id",
            topics: [{ name: "t1" }],
            store,
            session: () => SESSION_REPORT,
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(InvalidArgumentError);
      expect((failure as InvalidArgumentError).code).toBe(Code.InvalidArgument);
      expect((failure as InvalidArgumentError).message).toBe(
        `invalid_argument: ${SESSION_TOPICS_TEXT}`,
      );
      expect(broker.calls).toEqual([]);
      expect(store.loadCalls).toBe(0);
      expect(store.saveCalls).toBe(0);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("refuses session memory without a session before anything starts", async () => {
    const broker = await FakeBroker.start();
    const store = new RecordingStore();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const failure = await client
        .register(
          {
            name: "bot",
            stableId: "id",
            store,
            sessionMemory: sessionMemory({ sessionId: "" }),
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(InvalidArgumentError);
      expect((failure as InvalidArgumentError).message).toBe(
        `invalid_argument: ${SESSION_MEMORY_TEXT}`,
      );
      expect(broker.calls).toEqual([]);
      expect(store.loadCalls).toBe(0);
      expect(store.saveCalls).toBe(0);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("refuses a session memory that fails its check before anything starts", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const invalid = ["", "a\u0000b", "a" + "\uD800" + "b", "é".repeat(128) + "a"];
    try {
      for (const sessionId of invalid) {
        const store = new RecordingStore();
        const failure = await client
          .register(
            {
              name: "bot",
              stableId: "id",
              store,
              session: () => SESSION_REPORT,
              sessionMemory: sessionMemory({ sessionId }),
            },
            accept,
          )
          .catch((error: unknown) => error);
        expect(failure).toBeInstanceOf(InvalidArgumentError);
        expect((failure as InvalidArgumentError).code).toBe(Code.InvalidArgument);
        expect((failure as InvalidArgumentError).text).toBe(
          REMEMBERED_SESSION_ID_TEXT,
        );
        expect((failure as InvalidArgumentError).message).toBe(
          `invalid_argument: ${REMEMBERED_SESSION_ID_TEXT}`,
        );
        expect(store.loadCalls).toBe(0);
        expect(store.saveCalls).toBe(0);
      }
      expect(broker.calls).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("checks the name and stable identifier before the session refusals", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const nameFailure = await client
        .register(
          {
            name: "",
            stableId: "id",
            topics: [{ name: "t1" }],
            session: () => SESSION_REPORT,
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect(nameFailure).toBeInstanceOf(InvalidNameError);

      const stableFailure = await client
        .register(
          {
            name: "bot",
            stableId: "",
            topics: [{ name: "t1" }],
            session: () => SESSION_REPORT,
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect(stableFailure).toBeInstanceOf(InvalidArgumentError);
      expect((stableFailure as InvalidArgumentError).text).toBe(STABLE_ID_TEXT);
      expect(broker.calls).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("checks the session options in the contract's order", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const topicsFailure = await client
        .register(
          {
            name: "bot",
            stableId: "id",
            topics: [{ name: "t1" }],
            session: () => SESSION_REPORT,
            sessionMemory: sessionMemory({ sessionId: "" }),
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect((topicsFailure as InvalidArgumentError).text).toBe(SESSION_TOPICS_TEXT);

      const memoryFailure = await client
        .register(
          {
            name: "bot",
            stableId: "id",
            sessionMemory: sessionMemory({ sessionId: "" }),
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect((memoryFailure as InvalidArgumentError).text).toBe(SESSION_MEMORY_TEXT);

      await client.close();
      const memoryBeforeClosed = await client
        .register(
          {
            name: "bot",
            stableId: "id",
            session: () => SESSION_REPORT,
            sessionMemory: sessionMemory({ sessionId: "" }),
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect((memoryBeforeClosed as InvalidArgumentError).text).toBe(
        REMEMBERED_SESSION_ID_TEXT,
      );

      const closedFailure = await client
        .register(
          {
            name: "bot",
            stableId: "id",
            session: () => SESSION_REPORT,
            sessionMemory: sessionMemory(),
          },
          accept,
        )
        .catch((error: unknown) => error);
      expect(closedFailure).toBeInstanceOf(PeersError);
      expect((closedFailure as PeersError).message).toBe(CLIENT_CLOSED_TEXT);
      expect(broker.calls).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("skips loadTopics and saveTopics for a session-bound agent with a failing store", async () => {
    const broker = await FakeBroker.start();
    let loadCalls = 0;
    let saveCalls = 0;
    const store: Store = {
      loadTopics: async () => {
        loadCalls += 1;
        throw new Error("load failed");
      },
      saveTopics: async () => {
        saveCalls += 1;
        throw new Error("save failed");
      },
      appendRecord: async () => undefined,
    };
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", store, session: () => SESSION_REPORT },
        accept,
      );
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(loadCalls).toBe(0);
      expect(saveCalls).toBe(0);
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("copies the session memory it was given", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    let release: ((report: SessionReport) => void) | undefined;
    const session = (): Promise<SessionReport> =>
      new Promise<SessionReport>((resolve) => {
        release = resolve;
      });
    try {
      const memory = sessionMemory();
      const agent = await client.register(
        { name: "bot", stableId: "id", session, sessionMemory: memory },
        accept,
      );
      await until(() => release !== undefined);
      memory.sessionId = "changed";
      memory.name = "changed";
      memory.updatedAt.setTime(9999);
      memory.topics[0]!.name = "changed";
      memory.topics.push({ name: "t2" });
      release?.(SESSION_REPORT);
      const conn = await broker.nextAgent();
      const frame = conn.first.event;
      expect(frame.case).toBe("registration");
      if (frame.case === "registration") {
        expect(frame.value.session?.memory?.sessionId).toBe("session-a");
        expect(frame.value.session?.memory?.name).toBe("bot");
        expect(frame.value.session?.memory?.updatedAtMs).toBe(1234n);
        expect(
          frame.value.session?.memory?.topics.map((topic) => ({
            name: topic.name,
            isPublic: topic.isPublic,
            description: topic.description,
          })),
        ).toEqual([{ name: "t1", isPublic: true, description: "d1" }]);
      }
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the topics loaded at registration", () => {
  it("reports a failed load as the registration's failure", async () => {
    const broker = await FakeBroker.start();
    const store = new RecordingStore();
    store.loadError = new Error("disk");
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const failure = await client
        .register({ name: "bot", stableId: "id", store }, accept)
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PeersError);
      expect((failure as PeersError).message).toBe(
        LOADING_TOPICS_TEXT.replace("{cause}", "disk"),
      );
      expect(broker.calls).toEqual([]);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  it("merges the loaded topics with the requested ones and saves once", async () => {
    const broker = await FakeBroker.start();
    const store = new RecordingStore([{ name: "loaded", public: true, description: "d" }]);
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id",
          store,
          topics: [{ name: "loaded" }, { name: "new" }],
        },
        accept,
      );
      expect(store.saved).toEqual([
        [
          { name: "loaded", public: true, description: "d" },
          { name: "new", public: false, description: "" },
        ],
      ]);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
    } finally {
      await client.close();
      await broker.close();
    }
  });
});

describe("the Broker selection", () => {
  it("selects the account's Broker when no socket path is given", async () => {
    const broker = await FakeBroker.start();
    selectMock.mockReset();
    selectMock.mockResolvedValue({ path: broker.socketPath, kind: "user" });
    const client = new Client({ program: "prog" });
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(selectMock).toHaveBeenCalledTimes(1);
      const selectionOptions = selectMock.mock.calls[0]![0] as SelectOptions;
      expect(selectionOptions.euid).toBe(process.geteuid!());
      expect(selectionOptions.signal).toBeInstanceOf(AbortSignal);
      expect(selectionOptions.signal?.aborted).toBe(false);
      await agent.close();
      await client.close();
    } finally {
      await broker.close();
    }
  });

  it("aborts a running selection on close and stops probing", async () => {
    const actual = await vi.importActual<typeof import("../src/localclient/select.js")>(
      "../src/localclient/select.js",
    );
    const host = new FakeHost();
    host.probes.set(
      `system:${SYSTEM}`,
      Array.from({ length: 7 }, () => ({ outcome: "refused" as const })),
    );
    const setSpy = vi.spyOn(globalThis, "setTimeout");
    const clearSpy = vi.spyOn(globalThis, "clearTimeout");
    selectMock.mockReset();
    let systemProbes = 0;
    let selection: Promise<unknown> | undefined;
    selectMock.mockImplementation((options: SelectOptions) => {
      const seams: SelectOptions = {
        ...host.options(),
        signal: options.signal,
        // The default sleep is the seam under test: it must clear its timer.
        sleep: undefined,
        probe: (path, kind) => {
          if (kind === "system") {
            systemProbes += 1;
          }
          return host.probe(path, kind);
        },
      };
      selection = actual.select(seams);
      return selection;
    });
    const client = new Client();
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      // Wait until the second system probe has been refused and the retry sits
      // in a real 500 ms wait, so the pending timer is the one close must clear.
      await until(
        () =>
          systemProbes >= 2 &&
          setSpy.mock.calls.some((call) => Number(call[1]) === 500),
      );
      const before = systemProbes;
      const started = selection!;
      await client.close();
      const rejection = await withTimeout(
        started.then(
          () => undefined,
          (error: unknown) => error,
        ),
        50,
      );
      expect(rejection).toBeInstanceOf(PeersError);
      expect((rejection as PeersError).message).toBe(CLIENT_CLOSED_TEXT);
      expect(agent.state.phase).toBe("closed");

      const waitHandles = setSpy.mock.calls.flatMap((call, index) => {
        if (!actual.SYSTEM_RETRY_WAITS_MS.includes(Number(call[1]))) {
          return [];
        }
        const result = setSpy.mock.results[index];
        return result?.type === "return" ? [result.value] : [];
      });
      expect(waitHandles.length).toBeGreaterThan(0);
      expect(
        waitHandles.some((handle) =>
          clearSpy.mock.calls.some((cleared) => cleared[0] === handle),
        ),
      ).toBe(true);

      // Longer than the wait close interrupted: a selection that survived close
      // would probe again by now.
      await sleep(600);
      expect(systemProbes).toBe(before);
    } finally {
      selectMock.mockReset();
      setSpy.mockRestore();
      clearSpy.mockRestore();
    }
  }, 15000);

  it("keeps the shared selection for a second agent when the first closes", async () => {
    const actual = await vi.importActual<typeof import("../src/localclient/select.js")>(
      "../src/localclient/select.js",
    );
    const host = new FakeHost();
    host.probes.set(
      `system:${SYSTEM}`,
      Array.from({ length: 7 }, () => ({ outcome: "refused" as const })),
    );
    selectMock.mockReset();
    let systemProbes = 0;
    selectMock.mockImplementation((options: SelectOptions) => {
      const seams: SelectOptions = {
        ...host.options(),
        signal: options.signal,
        // The default sleep is real, so the selection stays pending through its
        // retry waits while the test observes it.
        sleep: undefined,
        probe: (path, kind) => {
          if (kind === "system") {
            systemProbes += 1;
          }
          return host.probe(path, kind);
        },
      };
      return actual.select(seams);
    });
    const states: { phase: Phase; err: unknown }[] = [];
    const client = new Client();
    try {
      const first = await client.register({ name: "a", stableId: "id-a" }, accept);
      const second = await client.register(
        {
          name: "b",
          stableId: "id-b",
          onState: (state) => states.push({ phase: state.phase, err: state.err }),
        },
        accept,
      );
      await until(() => systemProbes >= 1);
      // One selection serves both agents.
      expect(selectMock).toHaveBeenCalledTimes(1);

      const before = systemProbes;
      await first.close();
      // The other agent's wait is unaffected, and the selection probes on.
      await until(
        () => states.some((state) => state.err !== undefined) || systemProbes > before,
        4000,
      );
      expect(states.filter((state) => state.err !== undefined)).toEqual([]);
      expect(systemProbes).toBeGreaterThan(before);

      await client.close();
      await until(() => second.state.phase === "closed");
      expect(states.filter((state) => state.err !== undefined)).toEqual([]);
    } finally {
      await client.close().catch(() => undefined);
      selectMock.mockReset();
    }
  }, 20000);

  it("reports a failed selection through the agent's state", async () => {
    selectMock.mockReset();
    selectMock.mockRejectedValue(new BrokerUnavailableError("no_broker", "none"));
    const client = new Client();
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      await until(() => agent.state.err instanceof BrokerUnavailableError);
      expect(agent.state.phase).toBe("connecting");
      await agent.close();
      await client.close();
    } finally {
      selectMock.mockReset();
    }
  });

  it("closes a selection that resolves after the client closed", async () => {
    const broker = await FakeBroker.start();
    selectMock.mockReset();
    let resolveSelect: ((target: { path: string; kind: string }) => void) | undefined;
    const pending = new Promise<{ path: string; kind: string }>((resolve) => {
      resolveSelect = resolve;
    });
    selectMock.mockReturnValue(pending);
    const client = new Client();
    try {
      const agent = await client.register({ name: "bot", stableId: "id" }, accept);
      await until(() => selectMock.mock.calls.length === 1);
      await client.close();
      expect(agent.state.phase).toBe("closed");
      resolveSelect?.({ path: broker.socketPath, kind: "user" });
      await sleep(20);
      expect(agent.state.phase).toBe("closed");
    } finally {
      selectMock.mockReset();
      await broker.close();
    }
  });
});

describe("the client's logger", () => {
  it("discards everything by default", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      expect(() => {
        client.logger.debug("x");
        client.logger.warn("y");
        client.logger.error("z");
      }).not.toThrow();
      await client.close();
    } finally {
      await broker.close();
    }
  });

  it("logs a save failure at registration", async () => {
    const broker = await FakeBroker.start();
    const saved: Topic[][] = [];
    const store: Store = {
      loadTopics: async () => [],
      saveTopics: async (topics) => {
        saved.push(topics);
        throw new Error("disk");
      },
      appendRecord: async () => undefined,
    };
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        { name: "bot", stableId: "id", store, topics: [{ name: "new" }] },
        accept,
      );
      expect(saved).toHaveLength(1);
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      await agent.close();
      await client.close();
      await client.close();
    } finally {
      await broker.close();
    }
  });

  it("refuses a registration whose topic load closes the client", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    const store: Store = {
      loadTopics: async () => {
        await client.close();
        return [];
      },
      saveTopics: async () => undefined,
      appendRecord: async () => undefined,
    };
    try {
      const failure = await client
        .register({ name: "bot", stableId: "id", store }, accept)
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PeersError);
      expect((failure as PeersError).message).toBe(CLIENT_CLOSED_TEXT);
    } finally {
      await broker.close();
    }
  });
});

describe("the client's agents", () => {
  it("takes an agent to registered and back to closed", async () => {
    const broker = await FakeBroker.start();
    const states: Phase[] = [];
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register(
        {
          name: "bot",
          stableId: "id-1",
          onState: (state) => states.push(state.phase),
        },
        accept,
      );
      expect(agent.state.phase).toBe("connecting");
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      await agent.waitRegistered();
      expect(states).toEqual(["connecting", "registered"]);
      expect(agent.state.agentId).toBe("agent-1");
      expect(agent.state.address).toBe("bot@hostA");
      expect(agent.local()).toBeDefined();

      await agent.close();
      expect(agent.state.phase).toBe("closed");
      expect(agent.local()).toBeUndefined();
      expect(await withTimeout(conn.recv(), 5000)).toBeNull();
      await agent.close();
      await client.close();
      // Close is idempotent and keeps a closed state.
      expect(agent.state.phase).toBe("closed");
    } finally {
      await broker.close();
    }
  });

  it("closes its agents when the client closes", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent, conn } = await startAgent(broker, client);
      await client.close();
      expect(agent.state.phase).toBe("closed");
      expect(await withTimeout(conn.recv(), 5000)).toBeNull();
    } finally {
      await broker.close();
    }
  });

  it("closes its agents through Symbol.asyncDispose", async () => {
    const broker = await FakeBroker.start();
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const { agent } = await startAgent(broker, client);
      await client[Symbol.asyncDispose]();
      expect(agent.state.phase).toBe("closed");
      await expect(
        client.register({ name: "again", stableId: "id" }, accept),
      ).rejects.toBeInstanceOf(PeersError);
    } finally {
      await broker.close();
    }
  });
});

describe("the process lifetime of a client", () => {
  beforeAll(async () => {
    await ensureBuilt();
  }, 120000);

  it("keeps a child process alive while it is open and lets it exit after close", async () => {
    const broker = await FakeBroker.start();
    const child = startChild(broker.socketPath, "close");
    try {
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      expect(await withTimeout(readLine(child.process), 10000)).toBe("ready");

      await sleep(300);
      expect(child.process.exitCode, child.stderr.join("")).toBeNull();

      child.process.stdin.write("close\n");
      expect(await waitExit(child.process)).toBe(0);
      expect(await withTimeout(conn.recv(), 5000)).toBeNull();
    } finally {
      child.process.kill("SIGKILL");
      await broker.close();
    }
  }, 60000);

  it("ends the stream the fake sees when a child exits with an agent open", async () => {
    const broker = await FakeBroker.start();
    const child = startChild(broker.socketPath, "exit");
    try {
      const conn = await broker.nextAgent();
      await conn.complete("agent-1", "bot@hostA");
      expect(await withTimeout(readLine(child.process), 10000)).toBe("ready");

      await sleep(300);
      expect(child.process.exitCode).toBeNull();

      child.process.kill("SIGKILL");
      await waitExit(child.process);
      expect(await withTimeout(conn.recv(), 5000)).toBeNull();
    } finally {
      child.process.kill("SIGKILL");
      await broker.close();
    }
  }, 60000);
});
