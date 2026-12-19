/**
 * Session-bound agents' report and value types, their local checks and the
 * conversions between the public types and their wire messages.
 */

import { create } from "@bufbuild/protobuf";
import type { Duration } from "@bufbuild/protobuf/wkt";

import {
  EARLIER_SESSION_ID_TEXT,
  InvalidArgumentError,
  REMEMBERED_SESSION_ID_TEXT,
  SESSION_ID_TEXT,
  SESSION_PROCESS_TEXT,
  SESSION_SAME_PROCESS_TEXT,
} from "./errors.js";
import {
  SessionReportSchema,
  SessionValueSchema,
  type SessionReport as SessionReportMessage,
  type SessionValue as SessionValueMessage,
} from "./gen/pkg/peers/localpb/local_pb.js";
import { hasSessionIdForm } from "./names.js";
import { Code } from "./status.js";
import type { Topic } from "./topics.js";

/** A session-bound agent's statement about the process it runs for and its session. */
export interface SessionReport {
  /** The process the agent runs for. */
  pid: number;
  /** That process's start time. */
  startedAt: Date;
  /** The session that process runs now. */
  sessionId: string;
  /** The id of an earlier session this session continues; absent when none. */
  continuedFrom?: string;
}

/** The Broker's statement of a session key's name and topics. */
export interface SessionValue {
  /** The session id of the session key the value belongs to. */
  sessionId: string;
  /** The agent's name. */
  name: string;
  /** The agent's topics. */
  topics: Topic[];
  /** When the topics last changed. */
  updatedAt: Date;
}

/** The process an agent runs for, as its first session report gives it. */
export interface SessionProcess {
  /** The process id. */
  readonly pid: number;
  /** The process's start time, Unix milliseconds. */
  readonly startedAtMs: number;
}

/** The optional memory and process a report is checked with. */
export interface SessionReportCheck {
  /** The memory the SDK adds to the report; check 5 runs when given. */
  memory?: SessionValue;
  /** The agent's process; the process check runs when given. */
  process?: SessionProcess;
}

/** Returns the process a checked session report names. */
export function sessionProcessOf(report: SessionReport): SessionProcess {
  return { pid: report.pid, startedAtMs: Math.trunc(report.startedAt.getTime()) };
}

/**
 * Throws `InvalidArgumentError` when `report` fails the local checks, the
 * memory and process supplied included; returns otherwise. The first failed
 * check names the error, and the process check follows checks 1 to 5.
 */
export function checkSessionReport(
  report: SessionReport,
  check: SessionReportCheck = {},
): void {
  if (!hasSessionIdForm(report.sessionId)) {
    throw invalidArgument(SESSION_ID_TEXT);
  }
  if (
    report.continuedFrom !== undefined &&
    report.continuedFrom !== "" &&
    !hasSessionIdForm(report.continuedFrom)
  ) {
    throw invalidArgument(EARLIER_SESSION_ID_TEXT);
  }
  if (!validProcessId(report.pid)) {
    throw invalidArgument(SESSION_PROCESS_TEXT);
  }
  const startedAtMs = reportStartedAtMs(report.startedAt);
  if (startedAtMs === undefined) {
    throw invalidArgument(SESSION_PROCESS_TEXT);
  }
  if (check.memory !== undefined) {
    checkSessionMemory(check.memory);
  }
  if (
    check.process !== undefined &&
    (report.pid !== check.process.pid || startedAtMs !== check.process.startedAtMs)
  ) {
    throw invalidArgument(SESSION_SAME_PROCESS_TEXT);
  }
}

/**
 * Throws `InvalidArgumentError` when `memory`'s session id fails check 5;
 * returns otherwise.
 */
export function checkSessionMemory(memory: SessionValue): void {
  if (!hasSessionIdForm(memory.sessionId)) {
    throw invalidArgument(REMEMBERED_SESSION_ID_TEXT);
  }
}

/**
 * Returns the wire report of `report`, carrying `memory` when given, with no
 * default topics and an earlier session id equal to the session id sent empty.
 */
export function sessionReportMessage(
  report: SessionReport,
  memory?: SessionValue,
): SessionReportMessage {
  const startedAtMs = reportStartedAtMs(report.startedAt) ?? 0;
  return create(SessionReportSchema, {
    pid: report.pid,
    startedAtMs: BigInt(startedAtMs),
    sessionId: report.sessionId,
    continuedFrom: normalizedContinuedFrom(report),
    defaultTopics: [],
    ...(memory === undefined ? {} : { memory: sessionValueMessage(memory) }),
  });
}

/** Returns the wire value of `value`, with an invalid date sent as 0. */
export function sessionValueMessage(value: SessionValue): SessionValueMessage {
  return create(SessionValueSchema, {
    sessionId: value.sessionId,
    name: value.name,
    topics: value.topics.map((topic) => ({
      name: topic.name,
      isPublic: topic.public === true,
      description: topic.description ?? "",
    })),
    updatedAtMs: timeMilliseconds(value.updatedAt),
  });
}

/** Returns the public session value of a wire value. */
export function sessionValueFromMessage(message: SessionValueMessage): SessionValue {
  return {
    sessionId: message.sessionId,
    name: message.name,
    topics: message.topics.map((topic) => ({
      name: topic.name,
      public: topic.isPublic,
      description: topic.description,
    })),
    updatedAt: new Date(Number(message.updatedAtMs)),
  };
}

/** Returns a deep copy of `value`, its topic list and its date included. */
export function copySessionValue(value: SessionValue): SessionValue {
  return {
    sessionId: value.sessionId,
    name: value.name,
    topics: value.topics.map((topic) => ({ ...topic })),
    updatedAt: new Date(value.updatedAt.getTime()),
  };
}

/**
 * Reports whether `left` and `right` carry the same session id and earlier
 * session id after the normalization a report gets.
 */
export function sameSessionReportIds(left: SessionReport, right: SessionReport): boolean {
  return (
    left.sessionId === right.sessionId &&
    normalizedContinuedFrom(left) === normalizedContinuedFrom(right)
  );
}

/**
 * Returns the completion's session scan interval in milliseconds; an absent,
 * invalid or not positive interval gives 0. A duration is invalid as Go's
 * `durationpb.Duration.IsValid` defines it: seconds and nanos of opposite
 * signs, |nanos| at least 1e9, or |seconds| above 315576000000.
 */
export function sessionScanIntervalMs(interval: Duration | undefined): number {
  if (interval === undefined || !validDuration(interval)) {
    return 0;
  }
  const milliseconds = Number(interval.seconds) * 1000 + interval.nanos / 1e6;
  return Number.isFinite(milliseconds) && milliseconds > 0 ? milliseconds : 0;
}

const MAX_DURATION_SECONDS = 315576000000n;
const MAX_DURATION_NANOS = 999999999;

function validDuration(interval: Duration): boolean {
  if (
    interval.seconds < -MAX_DURATION_SECONDS ||
    interval.seconds > MAX_DURATION_SECONDS
  ) {
    return false;
  }
  if (interval.nanos < -MAX_DURATION_NANOS || interval.nanos > MAX_DURATION_NANOS) {
    return false;
  }
  if (interval.seconds > 0n && interval.nanos < 0) {
    return false;
  }
  if (interval.seconds < 0n && interval.nanos > 0) {
    return false;
  }
  return true;
}

function invalidArgument(text: string): InvalidArgumentError {
  return new InvalidArgumentError({ code: Code.InvalidArgument, text });
}

function validProcessId(pid: number): boolean {
  return Number.isInteger(pid) && pid > 0 && pid <= 4294967295;
}

function reportStartedAtMs(startedAt: Date): number | undefined {
  if (typeof startedAt?.getTime !== "function") {
    return undefined;
  }
  const milliseconds = startedAt.getTime();
  if (!Number.isFinite(milliseconds) || milliseconds < 1) {
    return undefined;
  }
  return Math.trunc(milliseconds);
}

function timeMilliseconds(value: Date): bigint {
  if (typeof value?.getTime !== "function") {
    return 0n;
  }
  const milliseconds = value.getTime();
  return Number.isFinite(milliseconds) ? BigInt(Math.trunc(milliseconds)) : 0n;
}

function normalizedContinuedFrom(report: SessionReport): string {
  const continuedFrom = report.continuedFrom ?? "";
  return continuedFrom === report.sessionId ? "" : continuedFrom;
}
