/**
 * Tests of the topic memory, its join and leave operations and the restoring
 * round, against a double of the Broker topic calls.
 */

import { create } from "@bufbuild/protobuf";
import { Code as ConnectCode, ConnectError } from "@connectrpc/connect";
import { describe, expect, it } from "vitest";

import { BrokerError, InvalidArgumentError } from "../src/errors.js";
import {
  ErrorCode,
  ErrorDetailSchema,
  JoinTopicResponseSchema,
  LeaveTopicResponseSchema,
  type JoinTopicRequest,
  type JoinTopicResponse,
  type LeaveTopicRequest,
  type LeaveTopicResponse,
} from "../src/gen/pkg/peers/localpb/local_pb.js";
import { Code } from "../src/status.js";
import { StoreQueue, type Record, type Store } from "../src/store.js";
import {
  RESTORE_BACKOFF_INITIAL_MS,
  RESTORE_BACKOFF_MAX_MS,
  RESTORE_TIMEOUT_MS,
  TopicMemory,
  type CallOptions,
  type Topic,
  type TopicCalls,
} from "../src/topics.js";

interface JoinCall {
  request: JoinTopicRequest;
  options: CallOptions | undefined;
}

interface LeaveCall {
  request: LeaveTopicRequest;
  options: CallOptions | undefined;
}

class FakeTopicCalls implements TopicCalls {
  readonly joins: JoinCall[] = [];
  readonly leaves: LeaveCall[] = [];
  joinImpl: (request: JoinTopicRequest, options?: CallOptions) => Promise<JoinTopicResponse> =
    async (request) => create(JoinTopicResponseSchema, { topics: [request.name] });
  leaveImpl: (request: LeaveTopicRequest, options?: CallOptions) => Promise<LeaveTopicResponse> =
    async () => create(LeaveTopicResponseSchema, { topics: [] });

  joinTopic(request: JoinTopicRequest, options?: CallOptions): Promise<JoinTopicResponse> {
    this.joins.push({ request, options });
    return this.joinImpl(request, options);
  }

  leaveTopic(request: LeaveTopicRequest, options?: CallOptions): Promise<LeaveTopicResponse> {
    this.leaves.push({ request, options });
    return this.leaveImpl(request, options);
  }
}

class RecordingStore implements Store {
  readonly saved: Topic[][] = [];
  readonly records: Record[] = [];
  saveImpl: (topics: Topic[]) => Promise<void> = async () => undefined;

  async loadTopics(): Promise<Topic[]> {
    return [];
  }

  async saveTopics(topics: Topic[]): Promise<void> {
    const copy = topics.map((topic) => ({ ...topic }));
    await this.saveImpl(copy);
    this.saved.push(copy);
  }

  async appendRecord(record: Record): Promise<void> {
    this.records.push(record);
  }
}

function refusal(code: ErrorCode, text = "refused"): ConnectError {
  return new ConnectError(text, ConnectCode.FailedPrecondition, {}, [
    { desc: ErrorDetailSchema, value: create(ErrorDetailSchema, { code, message: text }) },
  ]);
}

function withoutDetail(): ConnectError {
  return new ConnectError("deadline exceeded", ConnectCode.DeadlineExceeded);
}

function names(topics: Topic[]): string {
  return topics.map((topic) => topic.name).join(",");
}

function flush(): Promise<void> {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, milliseconds));
}

async function rejection(run: Promise<unknown>): Promise<unknown> {
  return run.then(
    () => undefined,
    (err: unknown) => err,
  );
}

describe("the topic operations", () => {
  it("joins a topic, remembers it and reports the membership after saving it", async () => {
    const calls = new FakeTopicCalls();
    const store = new RecordingStore();
    const events: string[] = [];
    store.saveImpl = async (topics) => {
      events.push(`save:${names(topics)}`);
    };
    const memory = new TopicMemory({
      initial: [],
      calls,
      store,
      onMembership: (topics) => events.push(`membership:${names(topics)}`),
    });

    await expect(
      memory.join({ name: "t1", public: true, description: "about" }),
    ).resolves.toEqual(["t1"]);
    expect(calls.joins).toHaveLength(1);
    expect(calls.joins[0]!.request.isPublic).toBe(true);
    expect(calls.joins[0]!.request.description).toBe("about");
    expect(memory.topics()).toEqual([{ name: "t1", public: true, description: "about" }]);
    expect(events).toEqual(["save:t1", "membership:t1"]);
  });

  it("skips the join when joinIf's condition returns false", async () => {
    const calls = new FakeTopicCalls();
    const memberships: Topic[][] = [];
    const memory = new TopicMemory({
      initial: [],
      calls,
      onMembership: (topics) => memberships.push(topics),
    });

    await expect(memory.joinIf({ name: "t1" }, () => false)).resolves.toBe(false);
    expect(calls.joins).toHaveLength(0);
    expect(memory.topics()).toEqual([]);
    expect(memberships).toEqual([]);

    await expect(memory.joinIf({ name: "t1" }, () => true)).resolves.toBe(true);
    expect(calls.joins.map((call) => call.request.name)).toEqual(["t1"]);
  });

  it("leaves a topic and reports the membership the Broker returns", async () => {
    const calls = new FakeTopicCalls();
    calls.leaveImpl = async () => create(LeaveTopicResponseSchema, { topics: ["t2"] });
    const memberships: Topic[][] = [];
    const memory = new TopicMemory({
      initial: [{ name: "t1" }, { name: "t2" }],
      calls,
      onMembership: (topics) => memberships.push(topics),
    });

    await expect(memory.leave("t1")).resolves.toEqual(["t2"]);
    expect(calls.leaves.map((call) => call.request.name)).toEqual(["t1"]);
    expect(memory.topics().map((topic) => topic.name)).toEqual(["t2"]);
    expect(memberships.map(names)).toEqual(["t2"]);
  });

  it("leaves only the names the memory holds and returns the sorted names when nothing is left", async () => {
    const calls = new FakeTopicCalls();
    calls.leaveImpl = async () => create(LeaveTopicResponseSchema, { topics: ["remaining"] });
    const memory = new TopicMemory({
      initial: [{ name: "a" }, { name: "b" }, { name: "c" }],
      calls,
    });

    await expect(memory.leaveJoined(["a", "absent"])).resolves.toEqual(["remaining"]);
    expect(calls.leaves.map((call) => call.request.name)).toEqual(["a"]);
    expect(memory.topics().map((topic) => topic.name)).toEqual(["b", "c"]);

    await expect(memory.leaveJoined(["absent"])).resolves.toEqual(["b", "c"]);
    expect(calls.leaves).toHaveLength(1);
  });

  it("refuses an empty topic name locally with the contract's text", async () => {
    const calls = new FakeTopicCalls();
    const memory = new TopicMemory({ initial: [], calls });

    for (const run of [
      memory.join({ name: "" }),
      memory.joinIf({ name: "" }, () => true),
      memory.leave(""),
    ]) {
      const err = await rejection(run);
      expect(err).toBeInstanceOf(InvalidArgumentError);
      expect((err as InvalidArgumentError).code).toBe(Code.InvalidArgument);
      expect((err as Error).message).toBe(
        "invalid_argument: this agent has no default topic; pass a topic name",
      );
    }
    expect(calls.joins).toHaveLength(0);
    expect(calls.leaves).toHaveLength(0);
  });

  it("holds the topic queue while onMembership runs", async () => {
    const calls = new FakeTopicCalls();
    let queued: Promise<string[]> | undefined;
    let joinsDuringCallback = -1;
    const memory: TopicMemory = new TopicMemory({
      initial: [],
      calls,
      onMembership: () => {
        if (queued === undefined) {
          queued = memory.join({ name: "t2" });
          joinsDuringCallback = calls.joins.length;
        }
      },
    });

    await memory.join({ name: "t1" });
    expect(joinsDuringCallback).toBe(1);

    await queued;
    expect(calls.joins.map((call) => call.request.name)).toEqual(["t1", "t2"]);
  });
});

describe("replacing the remembered topics", () => {
  it("replaces their list without saving or notifying", async () => {
    const calls = new FakeTopicCalls();
    const store = new RecordingStore();
    const memberships: Topic[][] = [];
    const dropped: string[] = [];
    calls.leaveImpl = async () => create(LeaveTopicResponseSchema, { topics: ["t2"] });
    const memory = new TopicMemory({
      initial: [{ name: "old" }],
      calls,
      store,
      onMembership: (topics) => memberships.push(topics),
      onDropped: (topic) => dropped.push(topic),
    });

    const source: Topic[] = [
      { name: "t1", public: true, description: "about" },
      { name: "t2", public: false, description: "stripped" },
    ];
    memory.replace(source);
    source[0]!.name = "changed";
    source.push({ name: "t3" });
    expect(memory.topics()).toEqual([
      { name: "t1", public: true, description: "about" },
      { name: "t2", public: false, description: "stripped" },
    ]);
    expect(store.saved).toEqual([]);
    expect(memberships).toEqual([]);
    expect(dropped).toEqual([]);

    await expect(memory.leaveJoined(["t1"])).resolves.toEqual(["t2"]);
    expect(calls.leaves.map((call) => call.request.name)).toEqual(["t1"]);
    expect(memory.topics().map((topic) => topic.name)).toEqual(["t2"]);
    expect(store.saved).toEqual([
      [{ name: "t2", public: false, description: "stripped" }],
    ]);
    expect(memberships).toEqual([
      [{ name: "t2", public: false, description: "stripped" }],
    ]);
    expect(dropped).toEqual([]);
  });
});

describe("the call's one deadline", () => {
  it("makes no call when the timeout has already passed", async () => {
    const calls = new FakeTopicCalls();
    const memory = new TopicMemory({ initial: [], calls });

    const err = await rejection(memory.join({ name: "t1" }, { timeoutMs: 0 }));

    expect((err as Error).name).toBe("TimeoutError");
    expect(calls.joins).toHaveLength(0);
  });

  it("ends the queue wait when the call's timeout passes", async () => {
    const calls = new FakeTopicCalls();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    calls.joinImpl = async (request) => {
      if (request.name === "held") {
        await gate;
      }
      return create(JoinTopicResponseSchema, { topics: [request.name] });
    };
    const memory = new TopicMemory({ initial: [], calls });

    const held = memory.join({ name: "held" });
    await flush();
    const leave = memory.leave("t", { timeoutMs: 30 });
    const outcome = await Promise.race([
      rejection(leave),
      sleep(500).then(() => "waited" as const),
    ]);
    release();
    await held;
    expect(outcome).toBeInstanceOf(DOMException);
    expect((outcome as Error).name).toBe("TimeoutError");
  });

  it("keeps a timed-out waiter from letting the next call overlap the holder", async () => {
    const calls = new FakeTopicCalls();
    const events: string[] = [];
    let releaseHeld!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseHeld = resolve;
    });
    calls.joinImpl = async (request) => {
      events.push(`${request.name}:in`);
      if (request.name === "held") {
        await gate;
      }
      events.push(`${request.name}:out`);
      return create(JoinTopicResponseSchema, { topics: [request.name] });
    };
    const memory = new TopicMemory({ initial: [], calls });

    const held = memory.join({ name: "held" });
    await flush();
    const timedOut = memory.join({ name: "gone" }, { timeoutMs: 30 });
    const next = memory.join({ name: "next" });
    const outcome = await rejection(timedOut);
    expect((outcome as Error).name).toBe("TimeoutError");
    await sleep(50);
    expect(events).toEqual(["held:in"]);
    releaseHeld();
    await held;
    await next;
    expect(events).toEqual(["held:in", "held:out", "next:in", "next:out"]);
  });

  it("gives each RPC of one call the remaining time of its deadline", async () => {
    const calls = new FakeTopicCalls();
    const seen: (number | undefined)[] = [];
    calls.leaveImpl = async (_request, options) => {
      seen.push(options?.timeoutMs);
      await sleep(40);
      return create(LeaveTopicResponseSchema, { topics: [] });
    };
    const memory = new TopicMemory({ initial: [{ name: "a" }, { name: "b" }], calls });

    await memory.leaveJoined(["a", "b"], { timeoutMs: 500 });

    expect(seen).toHaveLength(2);
    expect(seen[1] as number).toBeLessThan(seen[0] as number);
  });

  it("does not end an accepted join while its save outlasts the deadline", async () => {
    const calls = new FakeTopicCalls();
    const store = new RecordingStore();
    store.saveImpl = async () => {
      await sleep(80);
    };
    const memberships: Topic[][] = [];
    const memory = new TopicMemory({
      initial: [],
      calls,
      store,
      onMembership: (topics) => memberships.push(topics),
    });

    await expect(memory.join({ name: "t1" }, { timeoutMs: 20 })).resolves.toEqual(["t1"]);
    expect(memberships.map(names)).toEqual(["t1"]);
  });
});

describe("the restoring round", () => {
  it("rejoins the remembered topics one call at a time with their declaration and description", async () => {
    const calls = new FakeTopicCalls();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    calls.joinImpl = async (request) => {
      if (request.name === "a") {
        await gate;
      }
      return create(JoinTopicResponseSchema, { topics: [request.name] });
    };
    const memory = new TopicMemory({
      initial: [
        { name: "a", public: true, description: "about a" },
        { name: "b" },
      ],
      calls,
    });

    const restoring = memory.restore(new AbortController().signal);
    await flush();
    expect(calls.joins.map((call) => call.request.name)).toEqual(["a"]);
    expect(calls.joins[0]!.request.isPublic).toBe(true);
    expect(calls.joins[0]!.request.description).toBe("about a");
    expect(calls.joins[0]!.options?.timeoutMs).toBe(RESTORE_TIMEOUT_MS);

    release();
    await restoring;
    expect(calls.joins.map((call) => call.request.name)).toEqual(["a", "b"]);
    expect(calls.joins[1]!.request.isPublic).toBe(false);
  });

  it("stops the round and keeps the topics when a join fails without an error detail", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async () => {
      throw withoutDetail();
    };
    const memory = new TopicMemory({ initial: [{ name: "a" }, { name: "b" }], calls });

    await memory.restore(new AbortController().signal);
    expect(calls.joins.map((call) => call.request.name)).toEqual(["a"]);
    expect(memory.topics().map((topic) => topic.name)).toEqual(["a", "b"]);
  });

  it("ends the round at the ten-second join bound and keeps the topic", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async () => {
      throw withoutDetail();
    };
    const memory = new TopicMemory({ initial: [{ name: "t" }], calls });

    await memory.restore(new AbortController().signal);
    expect(calls.joins).toHaveLength(1);
    expect(calls.joins[0]!.options?.timeoutMs).toBe(10_000);
    expect(memory.topics().map((topic) => topic.name)).toEqual(["t"]);
  });

  it("stops the round and keeps the topic when the registration is gone", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async () => {
      throw refusal(ErrorCode.NOT_REGISTERED, "gone");
    };
    const memory = new TopicMemory({ initial: [{ name: "t" }], calls });

    await memory.restore(new AbortController().signal);
    expect(calls.joins).toHaveLength(1);
    expect(memory.topics().map((topic) => topic.name)).toEqual(["t"]);
  });

  it("joins a refused public topic again without its declaration", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async (request) => {
      if (request.isPublic) {
        throw refusal(ErrorCode.NOT_FOUND, "no longer public");
      }
      return create(JoinTopicResponseSchema, { topics: [request.name] });
    };
    const store = new RecordingStore();
    const events: string[] = [];
    store.saveImpl = async (topics) => {
      events.push(`save:${names(topics)}`);
    };
    const memory = new TopicMemory({
      initial: [{ name: "pub", public: true, description: "description" }],
      calls,
      store,
      onMembership: (topics) => events.push(`membership:${names(topics)}`),
    });

    await memory.restore(new AbortController().signal);
    expect(
      calls.joins.map((call) => [call.request.isPublic, call.request.description]),
    ).toEqual([
      [true, "description"],
      [false, "description"],
    ]);
    expect(memory.topics()).toEqual([
      { name: "pub", public: false, description: "description" },
    ]);
    expect(events).toEqual(["save:pub", "membership:pub"]);
  });

  it("drops a definitive refusal, reporting it before saving and notifying the membership", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async () => {
      throw refusal(ErrorCode.INVALID_ARGUMENT, "bad topic");
    };
    const store = new RecordingStore();
    const events: string[] = [];
    store.saveImpl = async (topics) => {
      events.push(`save:${names(topics)}`);
    };
    const dropped: Array<[string, BrokerError]> = [];
    const memory = new TopicMemory({
      initial: [{ name: "bad" }],
      calls,
      store,
      onDropped: (topic, err) => {
        events.push("dropped");
        dropped.push([topic, err]);
      },
      onMembership: (topics) => events.push(`membership:${names(topics)}`),
    });

    await memory.restore(new AbortController().signal);
    expect(dropped).toHaveLength(1);
    expect(dropped[0]![0]).toBe("bad");
    expect(dropped[0]![1]).toBeInstanceOf(InvalidArgumentError);
    expect(dropped[0]![1].text).toBe("bad topic");
    expect(dropped[0]![1].message).toBe("invalid_argument: bad topic");
    expect(memory.topics()).toEqual([]);
    expect(events).toEqual(["dropped", "save:", "membership:"]);
  });

  it("defers a quota refusal and retries it with jittered waits inside the bounds", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async () => {
      throw refusal(ErrorCode.QUOTA_EXCEEDED, "busy");
    };
    const delays: number[] = [];
    const controller = new AbortController();
    const memory = new TopicMemory({
      initial: [{ name: "q" }],
      calls,
      random: () => 0.999,
      wait: async (milliseconds) => {
        delays.push(milliseconds);
        if (delays.length === 8) {
          controller.abort(new Error("rounds collected"));
        }
      },
    });

    await memory.restore(controller.signal);
    expect(delays).toHaveLength(8);
    expect(delays[0]).toBeCloseTo(RESTORE_BACKOFF_INITIAL_MS * 1.499);
    expect(delays[1]).toBeCloseTo(RESTORE_BACKOFF_INITIAL_MS * 2 * 1.499);
    expect(delays[7]).toBe(RESTORE_BACKOFF_MAX_MS);
    for (const delay of delays) {
      expect(delay).toBeGreaterThanOrEqual(RESTORE_BACKOFF_INITIAL_MS);
      expect(delay).toBeLessThanOrEqual(RESTORE_BACKOFF_MAX_MS);
    }
    expect(memory.topics().map((topic) => topic.name)).toEqual(["q"]);
  });

  it("clamps a jittered wait up to the initial bound", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async () => {
      throw refusal(ErrorCode.QUOTA_EXCEEDED, "busy");
    };
    const delays: number[] = [];
    const controller = new AbortController();
    const memory = new TopicMemory({
      initial: [{ name: "q" }],
      calls,
      random: () => 0,
      wait: async (milliseconds) => {
        delays.push(milliseconds);
        if (delays.length === 2) {
          controller.abort(new Error("rounds collected"));
        }
      },
    });

    await memory.restore(controller.signal);
    expect(delays).toEqual([RESTORE_BACKOFF_INITIAL_MS, RESTORE_BACKOFF_INITIAL_MS]);
  });

  it("logs one warning after a topic is still refused by quota three times", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async () => {
      throw refusal(ErrorCode.QUOTA_EXCEEDED, "busy");
    };
    const warnings: string[] = [];
    const controller = new AbortController();
    const memory = new TopicMemory({
      initial: [{ name: "q" }],
      calls,
      logger: {
        debug: () => undefined,
        warn: (message) => warnings.push(message),
        error: () => undefined,
      },
      wait: async () => {
        if (warnings.length > 0 && calls.joins.length >= 8) {
          controller.abort(new Error("rounds collected"));
        }
      },
    });

    await memory.restore(controller.signal);
    const quotaWarnings = warnings.filter((message) => message.includes("quota"));
    expect(quotaWarnings).toHaveLength(1);
  });

  it("restores only the topics the completion found", async () => {
    const calls = new FakeTopicCalls();
    const memory = new TopicMemory({ initial: [{ name: "a" }], calls });

    const restoring = memory.restore(new AbortController().signal);
    const joined = memory.join({ name: "b" });
    await Promise.all([restoring, joined]);

    expect(calls.joins.map((call) => call.request.name)).toEqual(["a", "b"]);
  });

  it("stops the round when its completion ends and starts the next at once", async () => {
    const calls = new FakeTopicCalls();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    calls.joinImpl = async (request) => {
      if (request.name === "a" && calls.joins.length === 1) {
        await gate;
      }
      return create(JoinTopicResponseSchema, { topics: [request.name] });
    };
    const memory = new TopicMemory({ initial: [{ name: "a" }, { name: "b" }], calls });

    const first = new AbortController();
    const restoring = memory.restore(first.signal);
    await flush();
    first.abort(new Error("registration ended"));
    release();
    await restoring;
    expect(calls.joins.map((call) => call.request.name)).toEqual(["a"]);

    await memory.restore(new AbortController().signal);
    expect(calls.joins.map((call) => call.request.name)).toEqual(["a", "a", "b"]);
  });

  it("holds the topic queue while onDropped runs and the drop's save is pending", async () => {
    const calls = new FakeTopicCalls();
    calls.joinImpl = async (request) => {
      if (request.name === "bad") {
        throw refusal(ErrorCode.INVALID_ARGUMENT, "bad");
      }
      return create(JoinTopicResponseSchema, { topics: [request.name] });
    };
    let releaseSave!: () => void;
    const saveGate = new Promise<void>((resolve) => {
      releaseSave = resolve;
    });
    let saveStarted!: () => void;
    const started = new Promise<void>((resolve) => {
      saveStarted = resolve;
    });
    const store: Store = {
      loadTopics: async () => [],
      saveTopics: async () => {
        saveStarted();
        await saveGate;
      },
      appendRecord: async () => undefined,
    };
    let queued: Promise<string[]> | undefined;
    const memory: TopicMemory = new TopicMemory({
      initial: [{ name: "bad" }],
      calls,
      store,
      storeQueue: new StoreQueue(),
      onDropped: () => {
        queued ??= memory.join({ name: "new" });
      },
    });

    const restoring = memory.restore(new AbortController().signal);
    await started;
    await flush();
    expect(calls.joins.map((call) => call.request.name)).toEqual(["bad"]);

    releaseSave();
    await restoring;
    await queued;
    expect(calls.joins.map((call) => call.request.name)).toEqual(["bad", "new"]);
  });
});
