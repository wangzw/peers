/**
 * The sending and receiving sides of one file-transfer connection over
 * `Transfer` streams, the TypeScript form of design-sdk-transfer.md
 * "Delivering the Content", "Records", "Resuming" and "Lifetimes".
 */

import { randomBytes, timingSafeEqual } from "node:crypto";

import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code as ConnectCode, ConnectError } from "@connectrpc/connect";

import {
  ErrorCode,
  ErrorDetailSchema,
  TransferOpenSchema,
  TransferUpSchema,
  type SealedBody,
  type TransferDown,
} from "../gen/pkg/peers/localpb/local_pb.js";
import type { LocalClient } from "../localclient/connector.js";
import {
  BLOCK_SIZE,
  MAX_DETAIL_BYTES,
  MAX_RESUMES,
  MalformedBodyError,
  READY_TIMEOUT_MS,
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

const ACK_BYTES = 4 * 1024 * 1024;
const ACK_INTERVAL_MS = 10_000;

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
}

/** Opens one Transfer stream and waits for its TransferOpened. */
export type OpenChannel = (
  offerId: string,
  peer: string,
  signal: AbortSignal,
) => Promise<ChannelStream>;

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
function sendQuietly(stream: ChannelStream, record: Uint8Array): void {
  try {
    const result = stream.sendRecord(record);
    if (result !== undefined) {
      void result.catch(() => undefined);
    }
  } catch {
    // The stream is gone; there is nothing to tell.
  }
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
    stream = await options.open(options.offerId, options.peer, options.signal);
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
}

async function receiveOnce(
  options: ReceiverOptions,
  progress: (verified: number) => void,
): Promise<ChannelOutcome | "again"> {
  let stream: ChannelStream;
  try {
    stream = await options.open(options.offerId, options.peer, options.signal);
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
        const started = startSession(options, stream, record.record.value);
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
        const outcome = applyBody(options, stream, connection, body, progress);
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

function startSession(
  options: ReceiverOptions,
  stream: ChannelStream,
  start: { offerId: string; token: Uint8Array; nonce: Uint8Array },
): StartResult {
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
  sendQuietly(
    stream,
    marshalRecord({
      record: { case: "ready", value: { nonce: readyNonce, resume: resumeBody } },
    }),
  );
  return {
    connection: {
      stream,
      session,
      startAt: options.now(),
      bytes: verified,
      lastAck: verified,
      acks: 0,
      readySent: true,
    },
  };
}

function applyBody(
  options: ReceiverOptions,
  stream: ChannelStream,
  connection: Connection,
  body: SealedBody,
  progress: (verified: number) => void,
): ChannelOutcome | "again" | undefined {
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

function receiveEnd(
  options: ReceiverOptions,
  stream: ChannelStream,
  connection: Connection,
): ChannelOutcome | "again" {
  if (options.verified() !== options.size) {
    return receiveFail(options, stream, connection, "size_mismatch", true);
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

/**
 * Returns an opener that sends a TransferOpen on the local interface and waits
 * for the Broker's TransferOpened, for use as a channel's {@link OpenChannel}.
 * It reads the stream on a background pump, so a sender can drain bodies that
 * already arrived between blocks.
 */
export function channelOpener(
  local: () => LocalClient | undefined,
  agentId: () => string,
): OpenChannel {
  return async (offerId, peer, signal) => {
    const client = local();
    if (client === undefined) {
      throw new ConnectError("the agent is not registered", ConnectCode.Unavailable);
    }
    const queue = new RequestQueue(STREAM_QUEUE_CAPACITY);
    const down = client.transfer(queue.frames, { signal })[Symbol.asyncIterator]();
    const records: TransferDown[] = [];
    const recordWaiters: { resolve(value: TransferDown): void; reject(error: unknown): void }[] = [];
    let ended = false;
    let failure: unknown;
    let settleEnded: () => void = () => undefined;
    const pumpEnded = new Promise<void>((resolve) => {
      settleEnded = resolve;
    });
    const deliver = (message: TransferDown): void => {
      const waiter = recordWaiters.shift();
      if (waiter !== undefined) {
        waiter.resolve(message);
      } else {
        records.push(message);
      }
    };
    void (async () => {
      for (;;) {
        let step: IteratorResult<TransferDown>;
        try {
          step = await down.next();
        } catch (error) {
          failure = error;
          break;
        }
        if (step.done) {
          ended = true;
          break;
        }
        deliver(step.value);
      }
      for (const waiter of recordWaiters.splice(0)) {
        if (failure !== undefined) {
          waiter.reject(failure);
        } else {
          waiter.reject(new ConnectError("the Transfer stream ended", ConnectCode.Unavailable));
        }
      }
      settleEnded();
    })();
    const send = queue.send(
      create(TransferUpSchema, {
        msg: {
          case: "open",
          value: create(TransferOpenSchema, { agentId: agentId(), offerId, peerAddress: peer }),
        },
      }),
    );
    await send;
    let first: TransferDown;
    try {
      first = await new Promise<TransferDown>((resolve, reject) => {
        const queued = records.shift();
        if (queued !== undefined) {
          resolve(queued);
          return;
        }
        if (failure !== undefined) {
          reject(failure);
          return;
        }
        if (ended) {
          reject(new ConnectError("the Transfer stream ended", ConnectCode.Unavailable));
          return;
        }
        recordWaiters.push({ resolve, reject });
      });
    } catch (error) {
      queue.end();
      throw error;
    }
    if (first.msg.case !== "opened") {
      queue.end();
      if (ended) {
        throw new ConnectError("the Transfer stream ended", ConnectCode.Unavailable);
      }
      throw new ConnectError("the Transfer stream was not opened", ConnectCode.InvalidArgument);
    }
    const sendFailure = (error: unknown): Promise<never> =>
      pumpEnded.then(() => {
        throw failure ?? error;
      });
    return {
      sendRecord(record: Uint8Array): void | Promise<void> {
        if (failure !== undefined) {
          return Promise.reject(failure);
        }
        if (ended) {
          return sendFailure(new ConnectError("the Transfer stream ended", ConnectCode.Unavailable));
        }
        const sent = queue.send(create(TransferUpSchema, { msg: { case: "record", value: record } }));
        if (sent === undefined) {
          return undefined;
        }
        return sent.catch((error: unknown) => sendFailure(error));
      },
      next(): Promise<TransferDown> {
        const queued = records.shift();
        if (queued !== undefined) {
          return Promise.resolve(queued);
        }
        if (failure !== undefined) {
          return Promise.reject(failure);
        }
        if (ended) {
          return Promise.reject(new ConnectError("the Transfer stream ended", ConnectCode.Unavailable));
        }
        return new Promise((resolve, reject) => recordWaiters.push({ resolve, reject }));
      },
      poll(): TransferDown | undefined {
        const queued = records.shift();
        if (queued !== undefined) {
          return queued;
        }
        if (failure !== undefined) {
          throw failure;
        }
        if (ended) {
          throw new ConnectError("the Transfer stream ended", ConnectCode.Unavailable);
        }
        return undefined;
      },
      close(): Promise<void> {
        queue.end();
        return pumpEnded;
      },
    };
  };
}
