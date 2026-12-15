/**
 * The sending and receiving sides of one file-transfer connection over
 * `Transfer` streams, the TypeScript form of design-sdk-transfer.md
 * "Delivering the Content", "Records", "Resuming" and "Lifetimes".
 */

import { randomBytes, timingSafeEqual } from "node:crypto";
import { closeSync } from "node:fs";

import { create, fromBinary, toBinary, type MessageInitShape } from "@bufbuild/protobuf";
import { Code as ConnectCode, ConnectError } from "@connectrpc/connect";

import {
  DirectTransferGrantSchema,
  DirectTransferHelloSchema,
  ErrorCode,
  ErrorDetailSchema,
  TransferDownSchema,
  TransferOpenSchema,
  TransferUpSchema,
  type SealedBody,
  type TransferDown,
  type TransferHandoff,
} from "../gen/pkg/peers/localpb/local_pb.js";
import type { LocalClient } from "../localclient/connector.js";
import {
  nativeDirectFunctions,
  type DirectConnection,
  type DirectFrame,
  type DirectFunctions,
} from "../native.js";
import {
  BLOCK_SIZE,
  MAX_DATA_RECORD,
  MAX_DETAIL_BYTES,
  MAX_RESUMES,
  MalformedBodyError,
  MalformedRecordError,
  READY_TIMEOUT_MS,
  RecordTooLargeError,
  ackLimit,
  ackOffsetReason,
  byteCapExceeded,
  clearAbortReason,
  dataRecordReason,
  marshalRecord,
  readyOffsetReason,
  sealedAbortReason,
  unmarshalRecord,
} from "./records.js";
import { SealSession, agreeSecret } from "./seal.js";
import { MAX_TIMEOUT_MS, delay } from "./timers.js";

/** The wait before a file-transfer stream reopens, in milliseconds. */
export const STREAM_RETRY_BASE_MS = 1000;

/** The longest wait before a file-transfer stream reopens, in milliseconds. */
export const STREAM_RETRY_CAP_MS = 30_000;

/** The most records the opener queues before the sender waits. */
export const STREAM_QUEUE_CAPACITY = 16;

/** The longest wait for one direct-handoff step, in milliseconds. */
export const HANDOFF_TIMEOUT_MS = 10_000;
/** The bounded wait for the Broker's answer after a failed handoff; it exceeds the Broker's 10-second handoff wait. */
const HANDOFF_OPEN_TIMEOUT_MS = HANDOFF_TIMEOUT_MS + 2_000;

/** The longest wait for one direct-socket record send, in milliseconds. */
export const DIRECT_SEND_TIMEOUT_MS = 30_000;

/** The poll slice while reading direct-socket records, in milliseconds. */
export const DIRECT_POLL_TIMEOUT_MS = 100;

const HANDOFF_MAX_FRAME_BYTES = 4096;
const ACK_BYTES = 4 * 1024 * 1024;
const ACK_INTERVAL_MS = 10_000;

/** Which side of a transfer an adapter is. */
export type ChannelRole = "sender" | "receiver";

/** The outcome of one channel transfer's stream work. */
export type ChannelOutcome =
  | { readonly state: "completed"; readonly localPath: string }
  | { readonly state: "failed"; readonly reason: string }
  | { readonly state: "aborted"; readonly reason: string }
  | { readonly state: "cancelled" }
  | { readonly state: "expired" };

/** One open Transfer stream. */
export interface ChannelStream {
  /**
   * Writes one record. It returns a promise when the write must wait for the
   * stream to drain, so the sender awaits it between blocks.
   */
  sendRecord(record: Uint8Array): void | Promise<void>;
  /** Returns the next downstream message. */
  next(): Promise<TransferDown>;
  /** Returns an already-delivered downstream message, or undefined. */
  poll(): TransferDown | undefined;
  /**
   * Ends the request side and the RPC. A stream that needs to flush returns a
   * promise that resolves once the RPC has ended.
   */
  close(): void | Promise<void>;
  /** True when records travel over the Broker's direct socket instead. */
  readonly direct?: boolean;
}

/** Opens one Transfer stream and waits for its TransferOpened. */
export type OpenChannel = (
  offerId: string,
  peer: string,
  signal: AbortSignal,
  role?: ChannelRole,
) => Promise<ChannelStream>;

/** Options for {@link channelOpener}. */
export interface ChannelOpenerOptions {
  /** Ask the Broker for a direct socketpair by setting direct_transport. */
  readonly directTransport?: boolean;
  /** The direct socket functions; defaults to the native addon's. */
  readonly io?: DirectFunctions;
  /**
   * The longest wait for the Broker's next message after a failed handoff, in
   * milliseconds; defaults to and is capped at HANDOFF_OPEN_TIMEOUT_MS.
   */
  readonly handoffTimeoutMs?: number;
  /**
   * The longest time for the whole handoff exchange, in milliseconds; defaults
   * to and is capped at HANDOFF_TIMEOUT_MS.
   */
  readonly handoffStepTimeoutMs?: number;
}

/** The kind of ending a Transfer stream had. */
type EndKind = "dropped" | "cancelled" | "expired" | "refused" | "invalid";

function classifyEnd(error: unknown): EndKind {
  if (error === undefined || error === null) {
    return "dropped";
  }
  if (error instanceof ConnectError) {
    const [detail] = error.findDetails(ErrorDetailSchema);
    switch (detail?.code) {
      case ErrorCode.REFUSED:
        return "refused";
      case ErrorCode.INVALID_ARGUMENT:
        return "invalid";
      case ErrorCode.BUSY:
      case ErrorCode.PEER_UNREACHABLE:
      case ErrorCode.CONNECTION_LOST:
        return "dropped";
      default:
        break;
    }
    switch (error.code) {
      case ConnectCode.Canceled:
        return "cancelled";
      case ConnectCode.DeadlineExceeded:
        return "expired";
      case ConnectCode.FailedPrecondition:
        return "refused";
      case ConnectCode.InvalidArgument:
        return "invalid";
      default:
        return "dropped";
    }
  }
  return "dropped";
}

/** Ends a transfer from a stream ending that is not retryable. */
function endOf(kind: EndKind): ChannelOutcome | undefined {
  switch (kind) {
    case "cancelled":
      return { state: "cancelled" };
    case "expired":
      return { state: "expired" };
    case "refused":
      return { state: "failed", reason: "connection_lost" };
    case "invalid":
      return { state: "failed", reason: "protocol_error" };
    default:
      return undefined;
  }
}

/** Builds the error whose {@link classifyEnd} gives `kind`. */
function connectErrorForKind(kind: EndKind): ConnectError {
  switch (kind) {
    case "cancelled":
      return new ConnectError("the transfer was cancelled", ConnectCode.Canceled);
    case "expired":
      return new ConnectError("the transfer expired", ConnectCode.DeadlineExceeded);
    case "refused":
      return new ConnectError("the transfer was refused", ConnectCode.FailedPrecondition);
    case "invalid":
      return new ConnectError("the transfer was invalid", ConnectCode.InvalidArgument);
    default:
      return new ConnectError("the transfer connection dropped", ConnectCode.Unavailable);
  }
}

function streamEndedError(): ConnectError {
  return new ConnectError("the Transfer stream ended", ConnectCode.Unavailable);
}

const TIMED_OUT = Symbol("timed-out");

interface Tick {
  readonly expired: Promise<typeof TIMED_OUT>;
  stop(): void;
}

/**
 * A one-shot timer that waits in steps of at most MAX_TIMEOUT_MS, so a duration
 * above setTimeout's bound neither fires at once nor warns.
 */
function tick(ms: number): Tick {
  let cancelled = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let remaining = Math.max(0, ms);
  const expired = new Promise<typeof TIMED_OUT>((resolve) => {
    const step = (): void => {
      if (cancelled) {
        return;
      }
      if (remaining <= MAX_TIMEOUT_MS) {
        timer = setTimeout(() => resolve(TIMED_OUT), remaining);
        return;
      }
      remaining -= MAX_TIMEOUT_MS;
      timer = setTimeout(step, MAX_TIMEOUT_MS);
    };
    step();
  });
  return {
    expired,
    stop(): void {
      cancelled = true;
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    },
  };
}

async function backoffWait(attempt: number, signal: AbortSignal): Promise<boolean> {
  const ms = Math.min(STREAM_RETRY_BASE_MS * 2 ** Math.max(0, attempt - 1), STREAM_RETRY_CAP_MS);
  try {
    await delay(ms, signal);
    return true;
  } catch {
    return false;
  }
}

function sealedRecord(ciphertext: Uint8Array): Uint8Array {
  return marshalRecord({ record: { case: "sealed", value: ciphertext } });
}

/** Writes a record whose failure does not change the caller's outcome. */
function sendQuietly(stream: ChannelStream, record: Uint8Array): Promise<void> {
  try {
    const result = stream.sendRecord(record);
    if (result !== undefined) {
      return result.catch(() => undefined);
    }
  } catch {
    // The stream is gone; there is nothing to tell.
  }
  return Promise.resolve();
}

function totalBoundMs(size: number, resumeWindowMs: number): number {
  return Math.floor(size / BLOCK_SIZE) * 1000 + resumeWindowMs;
}

/** The sending side of one channel transfer. */
export interface SenderOptions {
  readonly offerId: string;
  readonly peer: string;
  readonly size: number;
  readonly token: Uint8Array;
  readonly secret: Uint8Array;
  readonly open: OpenChannel;
  readonly signal: AbortSignal;
  readBlock(offset: number, buffer: Uint8Array): number;
  unchanged(): boolean;
  now(): number;
  readonly resumeWindowMs: number;
  readonly stallTimeoutMs: number;
  onTransferring(): void;
  onProgress(acknowledged: number): void;
}

interface SenderState {
  acknowledged: number;
  sent: number;
  dataSent: number;
  lastProgress: number;
  starts: number;
  resumes: number;
  startAt: number;
}

/** Runs the sender's channel work until the transfer ends. */
export async function runSender(options: SenderOptions): Promise<ChannelOutcome> {
  const start = options.now();
  const total = start + totalBoundMs(options.size, options.resumeWindowMs);
  const state: SenderState = {
    acknowledged: 0,
    sent: 0,
    dataSent: 0,
    lastProgress: start,
    starts: 0,
    resumes: 0,
    startAt: start,
  };
  let backoff = 0;
  let attempts = 0;
  for (;;) {
    if (options.signal.aborted) {
      return { state: "cancelled" };
    }
    const now = options.now();
    if (now > total) {
      return { state: "failed", reason: "connection_lost" };
    }
    if (attempts > 0) {
      if (now - state.lastProgress > options.resumeWindowMs) {
        return { state: "failed", reason: "connection_lost" };
      }
      if (!(await backoffWait(backoff, options.signal))) {
        return { state: "cancelled" };
      }
    }
    backoff += 1;
    attempts += 1;
    const outcome = await sendOnce(options, state);
    if (outcome !== "again") {
      return outcome;
    }
  }
}

async function sendOnce(
  options: SenderOptions,
  state: SenderState,
): Promise<ChannelOutcome | "again"> {
  let stream: ChannelStream;
  try {
    stream = await options.open(options.offerId, options.peer, options.signal, "sender");
  } catch (error) {
    return endOf(classifyEnd(error)) ?? "again";
  }
  try {
    if (!options.unchanged()) {
      return { state: "failed", reason: "source_changed" };
    }
    // Refuse the next Start before writing it once the resume cap is reached,
    // as the Go engine does.
    const nextResumes = state.resumes + (state.starts > 0 ? 1 : 0);
    if (nextResumes > MAX_RESUMES) {
      return { state: "failed", reason: "connection_lost" };
    }
    const startNonce = randomBytes(16);
    await stream.sendRecord(
      marshalRecord({
        record: {
          case: "start",
          value: { offerId: options.offerId, token: options.token, nonce: startNonce },
        },
      }),
    );
    // A Start went out: this connection counts as one start, and every start
    // after the first as a resume.
    state.starts += 1;
    if (state.starts > 1) {
      state.resumes += 1;
    }
    state.startAt = options.now();

    const readyTick = tick(READY_TIMEOUT_MS);
    let down: TransferDown | typeof TIMED_OUT;
    try {
      down = await Promise.race([safeNext(stream), readyTick.expired]);
    } finally {
      readyTick.stop();
    }
    if (down === TIMED_OUT) {
      return "again";
    }
    const ready = readRecord(down);
    if (ready === undefined) {
      return { state: "failed", reason: "protocol_error" };
    }
    if (ready.record.case === "abort") {
      const abort = ready.record.value;
      if (!clearAbortReason(abort.reason) || Buffer.byteLength(abort.detail) > MAX_DETAIL_BYTES) {
        return { state: "failed", reason: "protocol_error" };
      }
      return { state: "aborted", reason: abort.reason };
    }
    if (ready.record.case !== "ready") {
      return { state: "failed", reason: "protocol_error" };
    }
    const readyRecord = ready.record.value;
    let session: SealSession;
    let resume: number;
    try {
      session = new SealSession(options.secret, options.offerId, startNonce, readyRecord.nonce, true);
      const body = session.openSealed(readyRecord.resume);
      if (body.body.case !== "resume") {
        return { state: "failed", reason: "protocol_error" };
      }
      resume = Number(body.body.value.offset);
    } catch {
      return { state: "failed", reason: "protocol_error" };
    }
    const reason = readyOffsetReason(resume, state.acknowledged, state.sent, options.size);
    if (reason !== undefined) {
      return { state: "failed", reason };
    }
    if (resume > state.acknowledged) {
      state.acknowledged = resume;
      state.lastProgress = options.now();
      options.onProgress(resume);
    }
    options.onTransferring();
    return await sendAndAwaitDone(options, state, stream, session, resume);
  } catch (error) {
    return endOf(classifyEnd(error)) ?? "again";
  } finally {
    stream.close();
  }
}

async function sendAndAwaitDone(
  options: SenderOptions,
  state: SenderState,
  stream: ChannelStream,
  session: SealSession,
  from: number,
): Promise<ChannelOutcome | "again"> {
  let off = from;
  const connection = { bytes: 0, acks: 0, startAt: state.startAt };
  while (off < options.size) {
    // Drain anything the receiver already sent before the next block, so an
    // Abort or Ack that arrived mid-transfer is handled now.
    const early = drainSender(stream, session, state, options, connection);
    if (early !== undefined) {
      return early;
    }
    const buffer = new Uint8Array(BLOCK_SIZE);
    let count: number;
    try {
      count = options.readBlock(off, buffer);
    } catch {
      return { state: "failed", reason: "source_changed" };
    }
    if (count <= 0) {
      return { state: "failed", reason: "source_changed" };
    }
    if (byteCapExceeded(state.dataSent + count, options.size)) {
      return { state: "failed", reason: "connection_lost" };
    }
    const data = count === buffer.length ? buffer : buffer.subarray(0, count);
    await stream.sendRecord(
      sealedRecord(session.sealBody({ body: { case: "data", value: { offset: BigInt(off), data } } })),
    );
    const after = drainSender(stream, session, state, options, connection);
    if (after !== undefined) {
      return after;
    }
    state.dataSent += count;
    connection.bytes += count;
    off += count;
    if (off > state.sent) {
      state.sent = off;
    }
    // Sending Data is not verified progress; only Ready, Ack and Done raise the
    // acknowledged offset. The drain above resets the clock when one arrives.
  }
  if (!options.unchanged()) {
    return { state: "failed", reason: "source_changed" };
  }
  await stream.sendRecord(sealedRecord(session.sealBody({ body: { case: "end", value: {} } })));

  for (;;) {
    const stall = tick(options.stallTimeoutMs);
    let down: TransferDown | typeof TIMED_OUT;
    try {
      down = await Promise.race([safeNext(stream), stall.expired]);
    } finally {
      stall.stop();
    }
    if (down === TIMED_OUT) {
      return { state: "failed", reason: "connection_lost" };
    }
    const outcome = handleSenderBody(down, session, state, options, connection, true);
    if (outcome !== undefined) {
      return outcome;
    }
  }
}

/**
 * Handles one body the receiver sent. It returns the outcome when the transfer
 * ends, or undefined to continue.
 */
function handleSenderBody(
  down: TransferDown,
  session: SealSession,
  state: SenderState,
  options: SenderOptions,
  connection: { bytes: number; acks: number; startAt: number },
  endSeen: boolean,
): ChannelOutcome | "again" | undefined {
  const record = readRecord(down);
  if (record === undefined || record.record.case !== "sealed") {
    return { state: "failed", reason: "protocol_error" };
  }
  let body: SealedBody;
  try {
    body = session.openSealed(record.record.value);
  } catch {
    return { state: "failed", reason: "protocol_error" };
  }
  switch (body.body.case) {
    case "ack": {
      const offset = Number(body.body.value.offset);
      const reason = ackOffsetReason(offset, state.acknowledged, state.sent);
      if (reason !== undefined) {
        return { state: "failed", reason };
      }
      connection.acks += 1;
      if (connection.acks > ackLimit(connection.bytes, options.now() - connection.startAt)) {
        return { state: "failed", reason: "protocol_error" };
      }
      state.acknowledged = offset;
      state.lastProgress = options.now();
      options.onProgress(offset);
      return undefined;
    }
    case "done":
      if (!endSeen) {
        return { state: "failed", reason: "protocol_error" };
      }
      return { state: "completed", localPath: "" };
    case "abort":
      if (!sealedAbortReason(body.body.value.reason)) {
        return { state: "failed", reason: "protocol_error" };
      }
      return { state: "aborted", reason: body.body.value.reason };
    default:
      return { state: "failed", reason: "protocol_error" };
  }
}

/** Drains already-delivered bodies while the sender writes blocks. */
function drainSender(
  stream: ChannelStream,
  session: SealSession,
  state: SenderState,
  options: SenderOptions,
  connection: { bytes: number; acks: number; startAt: number },
): ChannelOutcome | "again" | undefined {
  for (;;) {
    const down = stream.poll();
    if (down === undefined) {
      return undefined;
    }
    const outcome = handleSenderBody(down, session, state, options, connection, false);
    if (outcome !== undefined) {
      return outcome;
    }
  }
}

/** The receiving side of one channel transfer. */
export interface ReceiverOptions {
  readonly offerId: string;
  readonly peer: string;
  readonly size: number;
  readonly sha256: string;
  readonly token: Uint8Array;
  readonly privateKey: Uint8Array;
  readonly senderPublic: Uint8Array;
  readonly open: OpenChannel;
  readonly signal: AbortSignal;
  now(): number;
  readonly resumeWindowMs: number;
  readonly stallTimeoutMs: number;
  /** Reports whether the part file exists yet; default true. */
  partAvailable?(): boolean;
  verified(): number;
  writeAt(offset: number, data: Uint8Array): void;
  finish(): string;
  report(kind: "token_rejected" | "content_mismatch"): void;
  /**
   * Claims the sealed path before Ready is sent; returning false aborts the
   * attempt because the direct path already won.
   */
  claimSealed?(): boolean;
  /**
   * Reports the verified offset to the Broker while a direct socket carries
   * the records; absent skips reporting.
   */
  reportProgress?(offset: number): Promise<void>;
  onTransferring(): void;
  onProgress(verified: number): void;
  onCompleted(localPath: string): void;
}

/** Runs the receiver's channel work until the transfer ends. */
export async function runReceiver(options: ReceiverOptions): Promise<ChannelOutcome> {
  const start = options.now();
  const total = start + totalBoundMs(options.size, options.resumeWindowMs);
  let lastProgress = start;
  let backoff = 0;
  let attempts = 0;
  for (;;) {
    if (options.signal.aborted) {
      return { state: "cancelled" };
    }
    const now = options.now();
    if (now > total) {
      return { state: "failed", reason: "connection_lost" };
    }
    if (attempts > 0) {
      if (now - lastProgress > options.resumeWindowMs) {
        return { state: "failed", reason: "connection_lost" };
      }
      if (!(await backoffWait(backoff, options.signal))) {
        return { state: "cancelled" };
      }
    }
    backoff += 1;
    attempts += 1;
    const outcome = await receiveOnce(options, (verified) => {
      lastProgress = options.now();
      options.onProgress(verified);
    });
    if (outcome !== "again") {
      return outcome;
    }
  }
}

interface Connection {
  readonly stream: ChannelStream;
  readonly session: SealSession;
  readonly startAt: number;
  readonly bytes: number;
  lastAck: number;
  acks: number;
  readySent: boolean;
  lastReported: number;
  lastReportedAt: number;
}

async function receiveOnce(
  options: ReceiverOptions,
  progress: (verified: number) => void,
): Promise<ChannelOutcome | "again"> {
  let stream: ChannelStream;
  try {
    stream = await options.open(options.offerId, options.peer, options.signal, "receiver");
  } catch (error) {
    return endOf(classifyEnd(error)) ?? "again";
  }
  let ackStop: (() => void) | undefined;
  let completed = false;
  try {
    let connection: Connection | undefined;
    for (;;) {
      const stall = tick(options.stallTimeoutMs);
      let down: TransferDown | typeof TIMED_OUT;
      try {
        down = await Promise.race([safeNext(stream), stall.expired]);
      } finally {
        stall.stop();
      }
      if (down === TIMED_OUT) {
        return { state: "failed", reason: "connection_lost" };
      }
      const record = readRecord(down);
      if (record === undefined) {
        return receiveFail(options, stream, connection, "protocol_error", false);
      }
      if (record.record.case === "abort") {
        if (connection !== undefined) {
          return receiveFail(options, stream, connection, "protocol_error", false);
        }
        const abort = record.record.value;
        if (!clearAbortReason(abort.reason) || Buffer.byteLength(abort.detail) > MAX_DETAIL_BYTES) {
          return { state: "failed", reason: "protocol_error" };
        }
        return { state: "aborted", reason: abort.reason };
      }
      if (record.record.case === "start") {
        if (connection !== undefined) {
          return receiveFail(options, stream, connection, "protocol_error", false);
        }
        if (options.claimSealed !== undefined && !options.claimSealed()) {
          return { state: "cancelled" };
        }
        const started = await startSession(options, stream, record.record.value);
        if (started.outcome !== undefined || started.connection === undefined) {
          return started.outcome ?? { state: "failed", reason: "protocol_error" };
        }
        connection = started.connection;
        ackStop = ackLoop(options, connection);
        options.onTransferring();
        continue;
      }
      if (record.record.case === "sealed") {
        if (connection === undefined) {
          return receiveFail(options, stream, undefined, "protocol_error", false);
        }
        let body: SealedBody;
        try {
          body = connection.session.openSealed(record.record.value);
        } catch (error) {
          if (error instanceof MalformedBodyError) {
            return receiveFail(options, stream, connection, "protocol_error", false);
          }
          return receiveFail(options, stream, connection, "checksum_mismatch", true);
        }
        const outcome = await applyBody(options, stream, connection, body, progress);
        if (outcome !== undefined) {
          completed = outcome !== "again" && outcome.state === "completed";
          return outcome;
        }
        continue;
      }
      return receiveFail(options, stream, connection, "protocol_error", false);
    }
  } catch (error) {
    return endOf(classifyEnd(error)) ?? "again";
  } finally {
    ackStop?.();
    const closing = stream.close();
    if (completed && closing !== undefined) {
      await closing;
    }
  }
}

function safeNext(stream: ChannelStream): Promise<TransferDown> {
  const next = stream.next();
  next.catch(() => undefined);
  return next;
}

/** Sends an Ack every 10 seconds while the verified offset rises. */
function ackLoop(options: ReceiverOptions, connection: Connection): () => void {
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const step = (): void => {
    timer = setTimeout(() => {
      if (stopped) {
        return;
      }
      const verified = options.verified();
      if (verified > connection.lastAck) {
        sendAck(connection, verified);
      }
      step();
    }, ACK_INTERVAL_MS);
  };
  step();
  return () => {
    stopped = true;
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  };
}

interface StartResult {
  connection?: Connection;
  outcome?: ChannelOutcome | "again";
}

async function startSession(
  options: ReceiverOptions,
  stream: ChannelStream,
  start: { offerId: string; token: Uint8Array; nonce: Uint8Array },
): Promise<StartResult> {
  if (start.offerId !== options.offerId) {
    return { outcome: receiveFail(options, stream, undefined, "protocol_error", false) };
  }
  if (options.token.length !== 32 || !safeEqual(options.token, start.token)) {
    return { outcome: receiveFail(options, stream, undefined, "token_rejected", true) };
  }
  if (start.nonce.length !== 16 || options.senderPublic.length !== 32) {
    return { outcome: receiveFail(options, stream, undefined, "protocol_error", false) };
  }
  if (options.partAvailable !== undefined && !options.partAvailable()) {
    // No part file yet: answer in the clear before the keys exist.
    return { outcome: receiveFail(options, stream, undefined, "protocol_error", false) };
  }
  let secret: Uint8Array;
  try {
    secret = agreeSecret(options.privateKey, options.senderPublic);
  } catch {
    return { outcome: receiveFail(options, stream, undefined, "protocol_error", false) };
  }
  const readyNonce = randomBytes(16);
  const verified = options.verified();
  let session: SealSession;
  let resumeBody: Uint8Array;
  try {
    session = new SealSession(secret, options.offerId, start.nonce, readyNonce, false);
    resumeBody = session.sealBody({
      body: { case: "resume", value: { offset: BigInt(verified) } },
    });
  } catch {
    return { outcome: receiveFail(options, stream, undefined, "protocol_error", false) };
  }
  const readySent = sendQuietly(
    stream,
    marshalRecord({
      record: { case: "ready", value: { nonce: readyNonce, resume: resumeBody } },
    }),
  );
  let lastReportedAt = options.now();
  if (stream.direct === true && options.reportProgress !== undefined) {
    await readySent;
    try {
      await options.reportProgress(verified);
    } catch (error) {
      return { outcome: reportFailure(error) };
    }
    lastReportedAt = options.now();
  }
  return {
    connection: {
      stream,
      session,
      startAt: options.now(),
      bytes: verified,
      lastAck: verified,
      acks: 0,
      readySent: true,
      lastReported: verified,
      lastReportedAt,
    },
  };
}

function reportFailure(error: unknown): ChannelOutcome {
  if (error instanceof ConnectError) {
    if (error.code === ConnectCode.Canceled) {
      return { state: "cancelled" };
    }
    if (error.code === ConnectCode.DeadlineExceeded) {
      return { state: "expired" };
    }
  }
  return { state: "failed", reason: "connection_lost" };
}

async function applyBody(
  options: ReceiverOptions,
  stream: ChannelStream,
  connection: Connection,
  body: SealedBody,
  progress: (verified: number) => void,
): Promise<ChannelOutcome | "again" | undefined> {
  switch (body.body.case) {
    case "data": {
      const data = body.body.value;
      const length = data.data.length;
      const offset = Number(data.offset);
      if (offset !== options.verified()) {
        return receiveFail(options, stream, connection, "checksum_mismatch", true);
      }
      const reason = dataRecordReason(offset, length, options.size);
      if (reason !== undefined) {
        return receiveFail(
          options,
          stream,
          connection,
          reason,
          reason === "size_mismatch" || reason === "checksum_mismatch",
        );
      }
      try {
        options.writeAt(offset, data.data);
      } catch (error) {
        return receiveFail(options, stream, connection, mapWriteError(error), false);
      }
      const end = offset + length;
      progress(end);
      if (stream.direct === true && options.reportProgress !== undefined) {
        const interval = Math.min(1000, options.resumeWindowMs / 2);
        const now = options.now();
        if (end > connection.lastReported && now - connection.lastReportedAt >= interval) {
          try {
            await options.reportProgress(end);
          } catch (error) {
            return reportFailure(error);
          }
          connection.lastReported = end;
          connection.lastReportedAt = options.now();
        }
      }
      if (end - connection.lastAck >= ACK_BYTES) {
        sendAck(connection, end);
      }
      return undefined;
    }
    case "end":
      return receiveEnd(options, stream, connection);
    case "abort":
      if (!sealedAbortReason(body.body.value.reason)) {
        return receiveFail(options, stream, connection, "protocol_error", false);
      }
      return { state: "aborted", reason: body.body.value.reason };
    default:
      return receiveFail(options, stream, connection, "protocol_error", false);
  }
}

async function receiveEnd(
  options: ReceiverOptions,
  stream: ChannelStream,
  connection: Connection,
): Promise<ChannelOutcome | "again"> {
  if (options.verified() !== options.size) {
    return receiveFail(options, stream, connection, "size_mismatch", true);
  }
  if (stream.direct === true && options.reportProgress !== undefined) {
    try {
      await options.reportProgress(options.size);
    } catch (error) {
      return reportFailure(error);
    }
  }
  if (options.verified() > connection.lastAck) {
    sendAck(connection, options.verified());
  }
  let localPath: string;
  try {
    localPath = options.finish();
  } catch (error) {
    const reason = mapFinishError(error);
    return receiveFail(
      options,
      stream,
      connection,
      reason,
      reason === "checksum_mismatch" || reason === "size_mismatch",
    );
  }
  sendQuietly(
    connection.stream,
    sealedRecord(connection.session.sealBody({ body: { case: "done", value: {} } })),
  );
  options.onCompleted(localPath);
  return { state: "completed", localPath };
}

function sendAck(connection: Connection, offset: number): void {
  if (offset <= connection.lastAck) {
    return;
  }
  connection.lastAck = offset;
  connection.acks += 1;
  sendQuietly(
    connection.stream,
    sealedRecord(
      connection.session.sealBody({ body: { case: "ack", value: { offset: BigInt(offset) } } }),
    ),
  );
}

function mapWriteError(error: unknown): string {
  const name = (error as { name?: string }).name;
  if (name === "SizeMismatchError") {
    return "size_mismatch";
  }
  if (name === "NoSpaceError") {
    return "no_space";
  }
  return "write_failed";
}

function mapFinishError(error: unknown): string {
  const name = (error as { name?: string }).name;
  if (name === "ChecksumMismatchError") {
    return "checksum_mismatch";
  }
  if (name === "SizeMismatchError") {
    return "size_mismatch";
  }
  if (name === "NoSpaceError") {
    return "no_space";
  }
  return "write_failed";
}

function receiveFail(
  options: ReceiverOptions,
  stream: ChannelStream | undefined,
  connection: Connection | undefined,
  reason: string,
  security: boolean,
): ChannelOutcome | "again" {
  if (security) {
    options.report(reason === "token_rejected" ? "token_rejected" : "content_mismatch");
  }
  const target = connection?.stream ?? stream;
  if (target !== undefined) {
    if (connection !== undefined && connection.readySent) {
      sendQuietly(
        target,
        sealedRecord(
          connection.session.sealBody({ body: { case: "abort", value: { reason } } }),
        ),
      );
    } else {
      const clear = clearAbortReason(reason) ? reason : "protocol_error";
      sendQuietly(
        target,
        marshalRecord({ record: { case: "abort", value: { reason: clear, detail: "" } } }),
      );
    }
  }
  return { state: "failed", reason };
}

function readRecord(down: TransferDown) {
  if (down.msg.case !== "record") {
    return undefined;
  }
  try {
    return unmarshalRecord(down.msg.value);
  } catch {
    return undefined;
  }
}

function safeEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.length !== right.length) {
    return false;
  }
  return timingSafeEqual(Buffer.from(left), Buffer.from(right));
}

/** Queues the frames of one Transfer request stream, bounded. */
class RequestQueue {
  private readonly items: MessageInitShape<typeof TransferUpSchema>[] = [];
  private readonly waiters: ((result: IteratorResult<MessageInitShape<typeof TransferUpSchema>>) => void)[] = [];
  private readonly space: { resolve(): void; reject(error: unknown): void }[] = [];
  private ended = false;
  readonly frames: AsyncIterable<MessageInitShape<typeof TransferUpSchema>>;

  constructor(private readonly capacity: number) {
    this.frames = {
      [Symbol.asyncIterator]: () => ({
        next: (): Promise<IteratorResult<MessageInitShape<typeof TransferUpSchema>>> => {
          const item = this.items.shift();
          if (item !== undefined) {
            this.release();
            return Promise.resolve({ value: item, done: false });
          }
          if (this.ended) {
            return Promise.resolve({ value: undefined, done: true });
          }
          return new Promise((resolve) => this.waiters.push(resolve));
        },
        return: (): Promise<IteratorResult<MessageInitShape<typeof TransferUpSchema>>> => {
          this.cancel();
          return Promise.resolve({ value: undefined, done: true });
        },
        throw: (error: unknown): Promise<IteratorResult<MessageInitShape<typeof TransferUpSchema>>> => {
          this.cancel();
          return Promise.reject(error);
        },
      }),
    };
  }

  private release(): void {
    const waiter = this.space.shift();
    if (waiter !== undefined) {
      waiter.resolve();
    }
  }

  send(frame: MessageInitShape<typeof TransferUpSchema>): void | Promise<void> {
    if (this.ended) {
      return Promise.reject(
        new ConnectError("the Transfer stream ended", ConnectCode.Unavailable),
      );
    }
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter({ value: frame, done: false });
    } else {
      this.items.push(frame);
    }
    if (this.items.length >= this.capacity) {
      return new Promise((resolve, reject) => this.space.push({ resolve, reject }));
    }
    return;
  }

  end(): void {
    if (this.ended) {
      return;
    }
    this.ended = true;
    for (const waiter of this.waiters.splice(0)) {
      waiter({ value: undefined, done: true });
    }
    for (const pending of this.space.splice(0)) {
      pending.resolve();
    }
  }

  private cancel(): void {
    if (this.ended) {
      return;
    }
    this.ended = true;
    for (const waiter of this.waiters.splice(0)) {
      waiter({ value: undefined, done: true });
    }
    const error = new ConnectError("the Transfer stream ended", ConnectCode.Unavailable);
    for (const pending of this.space.splice(0)) {
      pending.reject(error);
    }
  }
}

const MONITOR_STOPPED = Symbol("monitor-stopped");

/** Delivers the TransferDown messages one Transfer stream yields. */
class DownPump {
  private readonly records: TransferDown[] = [];
  private readonly waiters: {
    resolve(value: TransferDown): void;
    reject(error: unknown): void;
  }[] = [];
  failure: unknown;
  ended = false;
  readonly done: Promise<void>;

  constructor(iterator: AsyncIterator<TransferDown>) {
    this.done = this.run(iterator);
  }

  private async run(iterator: AsyncIterator<TransferDown>): Promise<void> {
    for (;;) {
      let step: IteratorResult<TransferDown>;
      try {
        step = await iterator.next();
      } catch (error) {
        this.failure = error;
        break;
      }
      if (step.done) {
        this.ended = true;
        break;
      }
      this.deliver(step.value);
    }
    for (const waiter of this.waiters.splice(0)) {
      if (this.failure !== undefined) {
        waiter.reject(this.failure);
      } else {
        waiter.reject(streamEndedError());
      }
    }
  }

  private deliver(message: TransferDown): void {
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter.resolve(message);
    } else {
      this.records.push(message);
    }
  }

  next(): Promise<TransferDown> {
    const queued = this.records.shift();
    if (queued !== undefined) {
      return Promise.resolve(queued);
    }
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }
    if (this.ended) {
      return Promise.reject(streamEndedError());
    }
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }

  poll(): TransferDown | undefined {
    const queued = this.records.shift();
    if (queued !== undefined) {
      return queued;
    }
    if (this.failure !== undefined) {
      throw this.failure;
    }
    if (this.ended) {
      throw streamEndedError();
    }
    return undefined;
  }
}

/** One Transfer stream's sealed record path. */
class SealedChannelStream implements ChannelStream {
  readonly direct = false;

  constructor(
    private readonly queue: RequestQueue,
    private readonly pump: DownPump,
  ) {}

  private sendFailure(error: unknown): Promise<never> {
    return this.pump.done.then(() => {
      throw this.pump.failure ?? error;
    });
  }

  sendRecord(record: Uint8Array): void | Promise<void> {
    if (this.pump.failure !== undefined) {
      return Promise.reject(this.pump.failure);
    }
    if (this.pump.ended) {
      return this.sendFailure(streamEndedError());
    }
    const sent = this.queue.send(create(TransferUpSchema, { msg: { case: "record", value: record } }));
    if (sent === undefined) {
      return undefined;
    }
    return sent.catch((error: unknown) => this.sendFailure(error));
  }

  next(): Promise<TransferDown> {
    return this.pump.next();
  }

  poll(): TransferDown | undefined {
    return this.pump.poll();
  }

  close(): Promise<void> {
    this.queue.end();
    return this.pump.done;
  }
}

/** One direct socketpair's record transport with the Transfer stream as control channel. */
class DirectChannelStream implements ChannelStream {
  readonly direct = true;
  private readonly records: TransferDown[] = [];
  private readonly waiters: {
    resolve(value: TransferDown): void;
    reject(error: unknown): void;
  }[] = [];
  private failure: unknown;
  private controlKind: EndKind | undefined;
  private sendTail: Promise<void> = Promise.resolve();
  private readonly abortListener: () => void;
  private pumpStopped = false;
  private socketClosed = false;
  private monitorStopped = false;
  private readonly monitorStop: Promise<typeof MONITOR_STOPPED>;
  private resolveMonitorStop: (value: typeof MONITOR_STOPPED) => void = () => undefined;
  private closePromise: Promise<void> | undefined;

  constructor(
    private readonly io: DirectFunctions,
    private readonly fd: number,
    private readonly pump: DownPump,
    private readonly queue: RequestQueue,
    private readonly signal: AbortSignal,
    private readonly pollTimeoutMs: number,
  ) {
    this.monitorStop = new Promise<typeof MONITOR_STOPPED>((resolve) => {
      this.resolveMonitorStop = resolve;
    });
    this.abortListener = () => {
      this.failNow(
        new ConnectError("the transfer was cancelled", ConnectCode.Canceled),
        true,
      );
    };
    if (signal.aborted) {
      this.failNow(
        new ConnectError("the transfer was cancelled", ConnectCode.Canceled),
        true,
      );
    } else {
      signal.addEventListener("abort", this.abortListener, { once: true });
    }
    void this.readRecords().catch(() => undefined);
    void this.monitorControl().catch(() => undefined);
  }

  private closeSocket(): void {
    if (this.socketClosed) {
      return;
    }
    this.socketClosed = true;
    try {
      this.io.close(this.fd);
    } catch {
      // The descriptor is already closed.
    }
  }

  private stopMonitor(): void {
    if (this.monitorStopped) {
      return;
    }
    this.monitorStopped = true;
    this.resolveMonitorStop(MONITOR_STOPPED);
  }

  private rejectWaiters(): void {
    const error = this.failure ?? connectErrorForKind("dropped");
    for (const waiter of this.waiters.splice(0)) {
      waiter.reject(error);
    }
  }

  private deliver(message: TransferDown): void {
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter.resolve(message);
    } else {
      this.records.push(message);
    }
  }

  private failNow(error: unknown, discardQueued: boolean): void {
    if (this.failure !== undefined) {
      return;
    }
    this.failure = error;
    this.pumpStopped = true;
    if (discardQueued) {
      this.records.length = 0;
    }
    this.rejectWaiters();
    this.closeSocket();
    this.stopMonitor();
  }

  private failProtocol(message: string): void {
    this.failNow(new ConnectError(message, ConnectCode.InvalidArgument), true);
  }

  private failFromSocket(error: unknown): void {
    if (this.failure !== undefined) {
      this.closeSocket();
      this.stopMonitor();
      return;
    }
    this.pumpStopped = true;
    const kind = this.controlKind ?? classifyEnd(this.pump.failure);
    this.failure =
      kind === "dropped" && error instanceof ConnectError
        ? error
        : connectErrorForKind(kind);
    this.rejectWaiters();
    this.closeSocket();
    this.stopMonitor();
  }

  private async readRecords(): Promise<void> {
    while (!this.pumpStopped) {
      let frame;
      try {
        frame = await this.io.recvFrame(this.fd, this.pollTimeoutMs, MAX_DATA_RECORD);
      } catch (error) {
        if (this.pumpStopped || this.failure !== undefined) {
          return;
        }
        if ((error as { code?: string }).code === "EMSGSIZE") {
          this.failProtocol("a direct transfer frame is out of bounds");
          return;
        }
        this.failFromSocket(error);
        return;
      }
      if (this.pumpStopped || this.failure !== undefined) {
        if (frame !== null && frame.fd >= 0) {
          try {
            closeSync(frame.fd);
          } catch {
            // The descriptor is already closed.
          }
        }
        return;
      }
      if (frame === null) {
        continue;
      }
      if (frame.fd >= 0) {
        try {
          closeSync(frame.fd);
        } catch {
          // The descriptor is already closed.
        }
        this.failProtocol("the direct transfer received an unexpected descriptor");
        return;
      }
      if (frame.data.length === 0 || frame.data.length > MAX_DATA_RECORD) {
        this.failProtocol("a direct transfer record is out of bounds");
        return;
      }
      this.deliver(
        create(TransferDownSchema, {
          msg: { case: "record", value: new Uint8Array(frame.data) },
        }),
      );
    }
  }

  private async monitorControl(): Promise<void> {
    for (;;) {
      if (this.monitorStopped || this.pumpStopped || this.failure !== undefined) {
        return;
      }
      const next = this.pump.next();
      const outcome = await Promise.race([
        next.then(
          (message) => ({ type: "message" as const, message }),
          () => ({ type: "error" as const }),
        ),
        this.monitorStop.then(() => ({ type: "stopped" as const })),
      ]);
      if (outcome.type === "stopped") {
        return;
      }
      if (this.monitorStopped || this.pumpStopped || this.failure !== undefined) {
        return;
      }
      if (outcome.type === "error") {
        const kind = classifyEnd(this.pump.failure);
        this.controlKind = kind;
        if (kind === "cancelled" || kind === "expired") {
          this.failNow(connectErrorForKind(kind), true);
        }
        return;
      }
      this.controlKind = "dropped";
      this.failNow(
        new ConnectError(
          "the direct transfer control stream delivered a message",
          ConnectCode.Unavailable,
        ),
        true,
      );
      return;
    }
  }

  sendRecord(record: Uint8Array): void | Promise<void> {
    if (record.length === 0) {
      return Promise.reject(new MalformedRecordError(new Error("an empty direct record")));
    }
    if (record.length > MAX_DATA_RECORD) {
      return Promise.reject(new RecordTooLargeError());
    }
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }
    if (this.closePromise !== undefined) {
      return Promise.reject(new ConnectError("the direct transfer closed", ConnectCode.Unavailable));
    }
    const frame = Buffer.alloc(4 + record.length);
    frame.writeUInt32BE(record.length, 0);
    frame.set(record, 4);
    const run = this.sendTail.then(async () => {
      if (this.socketClosed) {
        throw this.failure ?? new ConnectError("the direct transfer closed", ConnectCode.Unavailable);
      }
      try {
        await this.io.sendFrame(this.fd, frame, -1, DIRECT_SEND_TIMEOUT_MS);
      } catch (error) {
        this.failFromSocket(error);
        throw this.failure ?? error;
      }
    });
    this.sendTail = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  next(): Promise<TransferDown> {
    const queued = this.records.shift();
    if (queued !== undefined) {
      return Promise.resolve(queued);
    }
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }
    if (this.closePromise !== undefined) {
      return Promise.reject(new ConnectError("the direct transfer closed", ConnectCode.Unavailable));
    }
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }

  poll(): TransferDown | undefined {
    const queued = this.records.shift();
    if (queued !== undefined) {
      return queued;
    }
    if (this.failure !== undefined) {
      throw this.failure;
    }
    if (this.closePromise !== undefined) {
      throw new ConnectError("the direct transfer closed", ConnectCode.Unavailable);
    }
    return undefined;
  }

  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closePromise = this.finishClose();
    return this.closePromise;
  }

  private async finishClose(): Promise<void> {
    this.pumpStopped = true;
    this.stopMonitor();
    this.signal.removeEventListener("abort", this.abortListener);
    await this.sendTail;
    this.closeSocket();
    const error = this.failure ?? new ConnectError("the direct transfer closed", ConnectCode.Unavailable);
    for (const waiter of this.waiters.splice(0)) {
      waiter.reject(error);
    }
    this.queue.end();
  }
}

function handoffFrame(body: Uint8Array): Buffer {
  if (body.length === 0 || body.length > HANDOFF_MAX_FRAME_BYTES) {
    throw new Error("a direct handoff frame is out of bounds");
  }
  const frame = Buffer.alloc(4 + body.length);
  frame.writeUInt32BE(body.length, 0);
  frame.set(body, 4);
  return frame;
}

type HandoffResult =
  | { readonly kind: "direct"; readonly stream: DirectChannelStream }
  | { readonly kind: "fallback" }
  | { readonly kind: "retry" };

type DirectHandoffFunctions = DirectFunctions & { registerFd(fd: number): void };

function supportsDirectHandoff(io: DirectFunctions | undefined): io is DirectHandoffFunctions {
  return (
    io !== undefined &&
    typeof io.listen === "function" &&
    typeof io.close === "function" &&
    typeof io.accept === "function" &&
    typeof io.connect === "function" &&
    typeof io.sendFrame === "function" &&
    typeof io.recvFrame === "function" &&
    typeof io.registerFd === "function"
  );
}

function ownEffectiveUid(): number | undefined {
  const geteuid = process.geteuid;
  if (typeof geteuid !== "function") {
    return undefined;
  }
  const uid = geteuid();
  return Number.isInteger(uid) && uid >= 0 ? uid : undefined;
}

class HandoffStepTimeoutError extends Error {}

function raceHandoffStep<T>(
  promise: Promise<T>,
  signal: AbortSignal,
  timeoutMs: number,
): Promise<T> {
  if (signal.aborted) {
    promise.catch(() => undefined);
    return Promise.reject(connectErrorForKind("cancelled"));
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      promise.catch(() => undefined);
      finish(() => reject(new HandoffStepTimeoutError()));
    }, Math.max(1, timeoutMs));
    function finish(act: () => void): void {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      act();
    }
    function onAbort(): void {
      promise.catch(() => undefined);
      finish(() => reject(connectErrorForKind("cancelled")));
    }
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => finish(() => resolve(value)),
      (error) => finish(() => reject(error)),
    );
  });
}

function handoffErrorSawFD(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    (error as { fdSeen?: unknown }).fdSeen === true
  );
}

async function tryDirectHandoff(
  io: DirectHandoffFunctions,
  handoff: TransferHandoff,
  offerId: string,
  agentId: string,
  role: ChannelRole | undefined,
  pump: DownPump,
  queue: RequestQueue,
  signal: AbortSignal,
  timeoutMs: number,
): Promise<HandoffResult> {
  if (handoff.endpoint === "" || handoff.token.length !== 32) {
    return { kind: "fallback" };
  }
  if (handoff.offerId !== offerId || handoff.agentId !== agentId) {
    return { kind: "fallback" };
  }
  if (handoff.role !== "sender" && handoff.role !== "receiver") {
    return { kind: "fallback" };
  }
  const resolvedRole: ChannelRole = role ?? handoff.role;
  if (resolvedRole !== handoff.role) {
    return { kind: "fallback" };
  }
  const euid = ownEffectiveUid();
  if (euid === undefined) {
    return { kind: "fallback" };
  }
  if (signal.aborted) {
    throw connectErrorForKind("cancelled");
  }
  let handoffFd: number | undefined;
  let socketFd = -1;
  let registered = false;
  const deadline = Date.now() + timeoutMs;
  const step = <T>(promise: Promise<T>): Promise<T> => {
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      promise.catch(() => undefined);
      return Promise.reject(new HandoffStepTimeoutError());
    }
    return raceHandoffStep(promise, signal, remaining);
  };
  try {
    let connection: DirectConnection;
    const connecting = io.connect(handoff.endpoint, timeoutMs);
    try {
      connection = await step(connecting);
    } catch (error) {
      connecting.then(
        (late) => {
          try {
            io.close(late.fd);
          } catch {
            // The descriptor is already closed.
          }
        },
        () => undefined,
      );
      throw error;
    }
    handoffFd = connection.fd;
    if (signal.aborted) {
      throw connectErrorForKind("cancelled");
    }
    if (
      !Number.isInteger(connection.uid) ||
      connection.uid < 0 ||
      (connection.uid !== euid && connection.uid !== 0)
    ) {
      return { kind: "fallback" };
    }
    const hello = create(DirectTransferHelloSchema, {
      token: new Uint8Array(handoff.token),
      offerId,
      agentId,
      role: resolvedRole,
    });
    const body = toBinary(DirectTransferHelloSchema, hello);
    await step(io.sendFrame(handoffFd, handoffFrame(body), -1, timeoutMs));
    if (signal.aborted) {
      throw connectErrorForKind("cancelled");
    }
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      return { kind: "fallback" };
    }
    let receiving: Promise<DirectFrame | null> | undefined;
    let reply: DirectFrame | null;
    try {
      receiving = io.recvFrame(handoffFd, remaining, HANDOFF_MAX_FRAME_BYTES, remaining);
      reply = await step(receiving);
    } catch (error) {
      receiving?.then(
        (late) => {
          if (late !== null && late.fd >= 0) {
            try {
              closeSync(late.fd);
            } catch {
              // The descriptor is already closed.
            }
          }
        },
        () => undefined,
      );
      if (signal.aborted) {
        throw connectErrorForKind("cancelled");
      }
      if (error instanceof HandoffStepTimeoutError) {
        return io.recvFdSeen?.(handoffFd) === true
          ? { kind: "retry" }
          : { kind: "fallback" };
      }
      throw error;
    }
    if (reply === null) {
      if (signal.aborted) {
        throw connectErrorForKind("cancelled");
      }
      return { kind: "fallback" };
    }
    const sawGrantedFD = reply.fd >= 0;
    if (sawGrantedFD) {
      socketFd = reply.fd;
    }
    if (signal.aborted) {
      throw connectErrorForKind("cancelled");
    }
    if (
      !sawGrantedFD ||
      reply.data.length === 0 ||
      reply.data.length > HANDOFF_MAX_FRAME_BYTES
    ) {
      return sawGrantedFD ? { kind: "retry" } : { kind: "fallback" };
    }
    let grant;
    try {
      grant = fromBinary(DirectTransferGrantSchema, reply.data);
    } catch {
      return sawGrantedFD ? { kind: "retry" } : { kind: "fallback" };
    }
    if (!grant.ready) {
      return sawGrantedFD ? { kind: "retry" } : { kind: "fallback" };
    }
    if (signal.aborted) {
      throw connectErrorForKind("cancelled");
    }
    try {
      io.registerFd(socketFd);
      registered = true;
      const stream = new DirectChannelStream(
        io,
        socketFd,
        pump,
        queue,
        signal,
        DIRECT_POLL_TIMEOUT_MS,
      );
      socketFd = -1;
      return { kind: "direct", stream };
    } catch {
      if (signal.aborted) {
        throw connectErrorForKind("cancelled");
      }
      return { kind: "retry" };
    }
  } catch (error) {
    if (signal.aborted) {
      throw connectErrorForKind("cancelled");
    }
    if (error instanceof ConnectError && error.code === ConnectCode.Canceled) {
      throw error;
    }
    if (handoffErrorSawFD(error)) {
      return { kind: "retry" };
    }
    return { kind: "fallback" };
  } finally {
    if (handoffFd !== undefined) {
      try {
        io.close(handoffFd);
      } catch {
        // The handoff connection is already closed.
      }
    }
    if (socketFd >= 0) {
      if (registered) {
        try {
          io.close(socketFd);
        } catch {
          // The descriptor is already closed.
        }
      } else {
        try {
          closeSync(socketFd);
        } catch {
          // The descriptor is already closed.
        }
      }
    }
  }
}

async function waitForOpenAfterHandoff(
  pump: DownPump,
  signal: AbortSignal,
  timeoutMs: number,
): Promise<TransferDown> {
  const timer = tick(timeoutMs);
  const next = pump.next();
  next.catch(() => undefined);
  let onAbort: (() => void) | undefined;
  const aborted = new Promise<never>((_, reject) => {
    if (signal.aborted) {
      reject(connectErrorForKind("cancelled"));
      return;
    }
    onAbort = () => reject(connectErrorForKind("cancelled"));
    signal.addEventListener("abort", onAbort, { once: true });
  });
  aborted.catch(() => undefined);
  try {
    const result = await Promise.race([next, timer.expired, aborted]);
    if (result === TIMED_OUT) {
      throw new ConnectError(
        "the Transfer stream did not open after the direct handoff failed",
        ConnectCode.Unavailable,
      );
    }
    return result;
  } finally {
    timer.stop();
    if (onAbort !== undefined) {
      signal.removeEventListener("abort", onAbort);
    }
  }
}

/**
 * Returns an opener that sends a TransferOpen on the local interface and waits
 * for the Broker's TransferOpened, for use as a channel's {@link OpenChannel}.
 * It reads the stream on a background pump, so a sender can drain bodies that
 * already arrived between blocks. When the Broker hands off a direct socketpair
 * the records travel over it and the Transfer stream stays as the control
 * channel.
 */
export function channelOpener(
  local: () => LocalClient | undefined,
  agentId: () => string,
  options: ChannelOpenerOptions = {},
): OpenChannel {
  const io = options.io ?? nativeDirectFunctions;
  const directTransport = options.directTransport === true && supportsDirectHandoff(io);
  const handoffTimeoutMs = Math.max(
    1,
    Math.min(options.handoffTimeoutMs ?? HANDOFF_OPEN_TIMEOUT_MS, HANDOFF_OPEN_TIMEOUT_MS),
  );
  const handoffStepTimeoutMs = Math.max(
    1,
    Math.min(options.handoffStepTimeoutMs ?? HANDOFF_TIMEOUT_MS, HANDOFF_TIMEOUT_MS),
  );
  return async (offerId, peer, signal, role) => {
    const client = local();
    if (client === undefined) {
      throw new ConnectError("the agent is not registered", ConnectCode.Unavailable);
    }
    const agent = agentId();
    const queue = new RequestQueue(STREAM_QUEUE_CAPACITY);
    const down = client.transfer(queue.frames, { signal })[Symbol.asyncIterator]();
    const pump = new DownPump(down);
    const send = queue.send(
      create(TransferUpSchema, {
        msg: {
          case: "open",
          value: create(TransferOpenSchema, {
            agentId: agent,
            offerId,
            peerAddress: peer,
            directTransport,
          }),
        },
      }),
    );
    await send;
    let first: TransferDown;
    try {
      first = await pump.next();
    } catch (error) {
      queue.end();
      throw error;
    }
    if (first.msg.case === "handoff") {
      if (directTransport && supportsDirectHandoff(io)) {
        let result: HandoffResult;
        try {
          result = await tryDirectHandoff(
            io,
            first.msg.value,
            offerId,
            agent,
            role,
            pump,
            queue,
            signal,
            handoffStepTimeoutMs,
          );
        } catch (error) {
          queue.end();
          throw error;
        }
        if (result.kind === "direct") {
          return result.stream;
        }
        if (result.kind === "retry") {
          queue.end();
          throw new ConnectError(
            "the direct handoff failed after receiving the grant",
            ConnectCode.Unavailable,
          );
        }
      }
      try {
        first = await waitForOpenAfterHandoff(pump, signal, handoffTimeoutMs);
      } catch (error) {
        queue.end();
        throw error;
      }
    }
    if (first.msg.case !== "opened") {
      queue.end();
      if (pump.ended) {
        throw streamEndedError();
      }
      throw new ConnectError("the Transfer stream was not opened", ConnectCode.InvalidArgument);
    }
    return new SealedChannelStream(queue, pump);
  };
}
