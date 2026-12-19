import { create } from "@bufbuild/protobuf";
import { DurationSchema, type Duration } from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";

import { InvalidArgumentError } from "../src/errors.js";
import { SessionValueSchema } from "../src/gen/pkg/peers/localpb/local_pb.js";
import {
  checkSessionMemory,
  checkSessionReport,
  copySessionValue,
  sameSessionReportIds,
  sessionProcessOf,
  sessionReportMessage,
  sessionScanIntervalMs,
  sessionValueFromMessage,
  sessionValueMessage,
  type SessionReport,
  type SessionValue,
} from "../src/session.js";
import { Code } from "../src/status.js";

const SESSION_ID_TEXT =
  "the session id must be 1 to 256 bytes of UTF-8 without control or format characters";
const EARLIER_SESSION_ID_TEXT =
  "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters";
const REMEMBERED_SESSION_ID_TEXT =
  "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters";
const SESSION_PROCESS_TEXT =
  "the session report must give a positive process id and start time";
const SESSION_SAME_PROCESS_TEXT =
  "every registration of this agent must report the same process";

const STARTED_AT = 1_700_000_000_000;
const HIGH_SURROGATE = "\uD800";
const LOW_SURROGATE = "\uDC00";
const ZWJ = "\u200D";
const BOM = "\uFEFF";

function report(overrides: Partial<SessionReport> = {}): SessionReport {
  return {
    pid: 4242,
    startedAt: new Date(STARTED_AT),
    sessionId: "session-a",
    ...overrides,
  };
}

function memory(overrides: Partial<SessionValue> = {}): SessionValue {
  return {
    sessionId: "session-a",
    name: "bot",
    topics: [],
    updatedAt: new Date(STARTED_AT),
    ...overrides,
  };
}

function duration(seconds: bigint, nanos: number): Duration {
  return create(DurationSchema, { seconds, nanos });
}

function refusalOf(run: () => void): InvalidArgumentError {
  try {
    run();
  } catch (error) {
    expect(error).toBeInstanceOf(InvalidArgumentError);
    return error as InvalidArgumentError;
  }
  throw new Error("the check accepted the input");
}

function expectRefusal(run: () => void, text: string): void {
  const error = refusalOf(run);
  expect(error.code).toBe(Code.InvalidArgument);
  expect(error.text).toBe(text);
  expect(error.message).toBe(`invalid_argument: ${text}`);
}

describe("the session report checks", () => {
  it("accepts a valid report and its boundary values", () => {
    checkSessionReport(report());
    checkSessionReport(report({ pid: 1 }));
    checkSessionReport(report({ pid: 4294967295 }));
    checkSessionReport(report({ startedAt: new Date(1) }));
    checkSessionReport(report({ continuedFrom: "" }));
    checkSessionReport(report({ continuedFrom: "earlier-session" }));
    checkSessionReport(report({ sessionId: "session-a", continuedFrom: "session-a" }));
    checkSessionReport(report({ sessionId: "é".repeat(128) }));
    checkSessionReport(report({ sessionId: "\u{1F600}".repeat(64) }));
    checkSessionReport(report({ continuedFrom: "é".repeat(128) }));
    checkSessionReport(report(), { memory: memory() });
    checkSessionReport(report(), { process: { pid: 4242, startedAtMs: STARTED_AT } });
  });

  it("refuses an invalid session id with the session id text", () => {
    const values = [
      "",
      "é".repeat(128) + "a",
      "\u{1F600}".repeat(64) + "a",
      "a\u0000b",
      "a\u001fb",
      "a\u007fb",
      "a\u009fb",
      "a" + ZWJ + "b",
      "a" + BOM + "b",
      "a\u200Eb",
      "a" + HIGH_SURROGATE + "b",
      "a" + LOW_SURROGATE + "b",
      HIGH_SURROGATE,
      LOW_SURROGATE,
    ];
    for (const sessionId of values) {
      expectRefusal(() => checkSessionReport(report({ sessionId })), SESSION_ID_TEXT);
    }
  });

  it("refuses an invalid earlier session id with the earlier session id text", () => {
    const values = [
      "é".repeat(128) + "a",
      "a\u0000b",
      "a" + ZWJ + "b",
      "a" + HIGH_SURROGATE + "b",
      HIGH_SURROGATE,
    ];
    for (const continuedFrom of values) {
      expectRefusal(
        () => checkSessionReport(report({ continuedFrom })),
        EARLIER_SESSION_ID_TEXT,
      );
    }
  });

  it("judges a session id on the string itself, not on its wire encoding", () => {
    expectRefusal(
      () => checkSessionReport(report({ sessionId: "a" + HIGH_SURROGATE + "b" })),
      SESSION_ID_TEXT,
    );
    expectRefusal(
      () => checkSessionReport(report({ continuedFrom: "a" + LOW_SURROGATE + "b" })),
      EARLIER_SESSION_ID_TEXT,
    );
    checkSessionReport(report({ sessionId: "a\u{1F600}b" }));
  });

  it("refuses an out of range or non-integer process id", () => {
    const pids = [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 4294967296];
    for (const pid of pids) {
      expectRefusal(() => checkSessionReport(report({ pid })), SESSION_PROCESS_TEXT);
    }
  });

  it("refuses a start time not positive in Unix milliseconds or not finite", () => {
    const startedAts: Date[] = [
      new Date(0),
      new Date(0.5),
      new Date(-1),
      new Date(Number.NaN),
      { getTime: () => 0.5 } as Date,
    ];
    for (const startedAt of startedAts) {
      expectRefusal(
        () => checkSessionReport(report({ startedAt })),
        SESSION_PROCESS_TEXT,
      );
    }
  });

  it("checks the memory's session id with the remembered session id text", () => {
    checkSessionMemory(memory());
    checkSessionMemory(memory({ sessionId: "é".repeat(128) }));
    const values = [
      "",
      "é".repeat(128) + "a",
      "a\u0001b",
      "a" + ZWJ + "b",
      "a" + HIGH_SURROGATE + "b",
      HIGH_SURROGATE,
    ];
    for (const sessionId of values) {
      expectRefusal(
        () => checkSessionMemory(memory({ sessionId })),
        REMEMBERED_SESSION_ID_TEXT,
      );
      expectRefusal(
        () => checkSessionReport(report(), { memory: memory({ sessionId }) }),
        REMEMBERED_SESSION_ID_TEXT,
      );
    }
  });

  it("accepts a memory whose session id differs from the report's", () => {
    checkSessionReport(report({ sessionId: "new-session" }), {
      memory: memory({ sessionId: "old-session" }),
    });
  });

  it("reports the first failed check in the contract's order", () => {
    expectRefusal(
      () =>
        checkSessionReport(
          report({
            sessionId: "",
            continuedFrom: "bad\u0001",
            pid: 0,
            startedAt: new Date(0),
          }),
          {
            memory: memory({ sessionId: "" }),
            process: { pid: 1, startedAtMs: 1 },
          },
        ),
      SESSION_ID_TEXT,
    );
    expectRefusal(
      () =>
        checkSessionReport(
          report({
            continuedFrom: "bad\u0001",
            pid: 0,
            startedAt: new Date(0),
          }),
          {
            memory: memory({ sessionId: "" }),
            process: { pid: 1, startedAtMs: 1 },
          },
        ),
      EARLIER_SESSION_ID_TEXT,
    );
    expectRefusal(
      () =>
        checkSessionReport(
          report({ pid: 0, startedAt: new Date(0) }),
          { memory: memory({ sessionId: "" }) },
        ),
      SESSION_PROCESS_TEXT,
    );
    expectRefusal(
      () =>
        checkSessionReport(report({ startedAt: new Date(0) }), {
          memory: memory({ sessionId: "" }),
          process: { pid: 1, startedAtMs: 1 },
        }),
      SESSION_PROCESS_TEXT,
    );
    expectRefusal(
      () =>
        checkSessionReport(report(), {
          memory: memory({ sessionId: "" }),
          process: { pid: 1, startedAtMs: 1 },
        }),
      REMEMBERED_SESSION_ID_TEXT,
    );
  });

  it("checks a report against the agent's process", () => {
    const process = sessionProcessOf(report());
    checkSessionReport(report({ startedAt: new Date(STARTED_AT) }), { process });
    expectRefusal(
      () => checkSessionReport(report({ pid: 4243 }), { process }),
      SESSION_SAME_PROCESS_TEXT,
    );
    expectRefusal(
      () => checkSessionReport(report({ startedAt: new Date(STARTED_AT + 1) }), { process }),
      SESSION_SAME_PROCESS_TEXT,
    );
    expectRefusal(
      () => checkSessionReport(report({ sessionId: "" }), { process }),
      SESSION_ID_TEXT,
    );
    expectRefusal(
      () => checkSessionReport(report({ pid: 0 }), { process }),
      SESSION_PROCESS_TEXT,
    );
  });

  it("returns the process a report names", () => {
    expect(sessionProcessOf(report({ pid: 7, startedAt: new Date(1_700_000_000_123) }))).toEqual({
      pid: 7,
      startedAtMs: 1_700_000_000_123,
    });
  });
});

describe("the session conversions", () => {
  it("builds a wire report with no default topics and normalized continued_from", () => {
    const wire = sessionReportMessage(report());
    expect(wire.pid).toBe(4242);
    expect(wire.startedAtMs).toBe(BigInt(STARTED_AT));
    expect(wire.sessionId).toBe("session-a");
    expect(wire.continuedFrom).toBe("");
    expect(wire.defaultTopics).toEqual([]);
    expect(wire.memory).toBeUndefined();

    expect(sessionReportMessage(report({ continuedFrom: "" })).continuedFrom).toBe("");
    expect(
      sessionReportMessage(report({ continuedFrom: "session-a" })).continuedFrom,
    ).toBe("");
    expect(
      sessionReportMessage(report({ continuedFrom: "earlier-session" })).continuedFrom,
    ).toBe("earlier-session");
  });

  it("carries the memory as a wire session value", () => {
    const value = memory({
      sessionId: "session-b",
      name: "robot",
      topics: [
        { name: "t1", public: true, description: "public one" },
        { name: "t2" },
        { name: "t3", public: false, description: "kept verbatim" },
      ],
      updatedAt: new Date(1234),
    });
    const wire = sessionReportMessage(report(), value);
    expect(wire.memory?.sessionId).toBe("session-b");
    expect(wire.memory?.name).toBe("robot");
    expect(wire.memory?.updatedAtMs).toBe(1234n);
    expect(
      wire.memory?.topics.map((topic) => ({
        name: topic.name,
        isPublic: topic.isPublic,
        description: topic.description,
      })),
    ).toEqual([
      { name: "t1", isPublic: true, description: "public one" },
      { name: "t2", isPublic: false, description: "" },
      { name: "t3", isPublic: false, description: "kept verbatim" },
    ]);

    const sent = sessionValueMessage(memory({ updatedAt: new Date(Number.NaN) }));
    expect(sent.updatedAtMs).toBe(0n);
    expect(sessionValueMessage(memory({ updatedAt: new Date(0) })).updatedAtMs).toBe(0n);
  });

  it("converts a wire session value to the public type", () => {
    const zero = sessionValueFromMessage(
      create(SessionValueSchema, {
        sessionId: "session-a",
        name: "bot",
        topics: [
          { name: "t1", isPublic: true, description: "d1" },
          { name: "t2", isPublic: false, description: "" },
        ],
        updatedAtMs: 0n,
      }),
    );
    expect(zero).toEqual({
      sessionId: "session-a",
      name: "bot",
      topics: [
        { name: "t1", public: true, description: "d1" },
        { name: "t2", public: false, description: "" },
      ],
      updatedAt: new Date(0),
    });
    expect(zero.updatedAt.getTime()).toBe(0);

    const dated = sessionValueFromMessage(
      create(SessionValueSchema, {
        sessionId: "session-a",
        updatedAtMs: BigInt(STARTED_AT),
      }),
    );
    expect(dated.updatedAt.getTime()).toBe(STARTED_AT);
    expect(dated.topics).toEqual([]);
  });

  it("copies a session value deeply", () => {
    const source = memory({
      topics: [{ name: "t1", public: true, description: "d1" }],
    });
    const copy = copySessionValue(source);
    expect(copy).toEqual(source);
    expect(copy).not.toBe(source);
    expect(copy.topics).not.toBe(source.topics);
    expect(copy.topics[0]).not.toBe(source.topics[0]);
    expect(copy.updatedAt).not.toBe(source.updatedAt);

    copy.topics[0]!.name = "changed";
    copy.topics.push({ name: "t2" });
    copy.updatedAt.setTime(0);
    expect(source.topics).toEqual([{ name: "t1", public: true, description: "d1" }]);
    expect(source.updatedAt.getTime()).toBe(STARTED_AT);

    source.topics[0]!.description = "source";
    expect(copy.topics[0]!.description).toBe("d1");
  });

  it("compares normalized session and earlier session ids", () => {
    const base = report({ sessionId: "s1" });
    expect(sameSessionReportIds(base, report({ sessionId: "s1" }))).toBe(true);
    expect(
      sameSessionReportIds(base, report({ sessionId: "s1", continuedFrom: "" })),
    ).toBe(true);
    expect(
      sameSessionReportIds(report({ sessionId: "s1", continuedFrom: "s1" }), base),
    ).toBe(true);
    expect(
      sameSessionReportIds(
        report({ sessionId: "s1", continuedFrom: "s1" }),
        report({ sessionId: "s1", continuedFrom: "" }),
      ),
    ).toBe(true);
    expect(
      sameSessionReportIds(base, report({ sessionId: "s1", continuedFrom: "prev" })),
    ).toBe(false);
    expect(
      sameSessionReportIds(
        report({ sessionId: "s1", continuedFrom: "prev" }),
        report({ sessionId: "s1", continuedFrom: "prev2" }),
      ),
    ).toBe(false);
    expect(sameSessionReportIds(base, report({ sessionId: "s2" }))).toBe(false);
    expect(
      sameSessionReportIds(
        report({ sessionId: "s1", continuedFrom: "s1" }),
        report({ sessionId: "s2", continuedFrom: "s2" }),
      ),
    ).toBe(false);
  });

  it("converts the session scan interval to milliseconds", () => {
    expect(sessionScanIntervalMs(undefined)).toBe(0);
    expect(sessionScanIntervalMs(duration(0n, 0))).toBe(0);
    expect(sessionScanIntervalMs(duration(-5n, 0))).toBe(0);
    expect(sessionScanIntervalMs(duration(0n, -1))).toBe(0);
    expect(sessionScanIntervalMs(duration(0n, -500_000_000))).toBe(0);
    expect(sessionScanIntervalMs(duration(-1n, -500_000_000))).toBe(0);
    expect(sessionScanIntervalMs(duration(0n, 500_000))).toBe(0.5);
    expect(sessionScanIntervalMs(duration(1n, 500_500_000))).toBe(1500.5);
    expect(sessionScanIntervalMs(duration(30n, 0))).toBe(30_000);
    expect(sessionScanIntervalMs(duration(0n, 1))).toBe(1 / 1_000_000);
  });

  it("treats a duration that Go's IsValid rejects as absent", () => {
    const invalid = [
      duration(1n, -1),
      duration(1n, -500_000_000),
      duration(-1n, 1),
      duration(0n, 1_000_000_000),
      duration(0n, -1_000_000_000),
      duration(315576000001n, 0),
      duration(-315576000001n, 0),
    ];
    for (const value of invalid) {
      expect(sessionScanIntervalMs(value)).toBe(0);
    }
  });
});
