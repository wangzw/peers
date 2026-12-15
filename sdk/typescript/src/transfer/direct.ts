/**
 * Direct file copy between two adapters of one Broker running as the same OS
 * uid: private Unix socket setup, framed protobuf messages, SCM_RIGHTS source
 * handoff, receiver verification and block copy, and the sender's handshake
 * and outcome handling.
 */

import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { ConnectError } from "@connectrpc/connect";
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import {
  chmodSync,
  closeSync,
  fstatSync,
  mkdtempSync,
  readSync,
  rmdirSync,
  unlinkSync,
  type BigIntStats,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

import {
  DirectCopyMessageSchema,
  type DirectCopyMessage,
  type DirectCopyOutcome,
  type DirectCopySource,
  type FileOffer as ProtoFileOffer,
} from "../gen/pkg/peers/localpb/local_pb.js";
import { Code as ConnectCode } from "@connectrpc/connect";
import { nativeDirectFunctions, type DirectFunctions } from "../native.js";
import { BLOCK_SIZE } from "./policy.js";
import type { Source } from "./source.js";

/** The longest direct-copy socket path that binds on both Linux and macOS. */
export const DIRECT_MAX_SOCKET_PATH = 103;

/** The most bytes one direct-copy frame may hold. */
export const DIRECT_MAX_FRAME_BYTES = 256 << 20;

/** The handshake timeout for one direct-copy connection, in milliseconds. */
const HANDSHAKE_TIMEOUT_MS = 30_000;

/** The poll timeout for idle direct-copy receive loops, in milliseconds. */
const POLL_TIMEOUT_MS = 100;

/** The timeout for connecting to a direct-copy socket, in milliseconds. */
const CONNECT_TIMEOUT_MS = 10_000;

/** The timeout for sending one frame over a direct-copy socket, in milliseconds. */
const SEND_TIMEOUT_MS = 30_000;

/** One direct-copy transfer's socket state. */
export interface DirectState {
  readonly io: DirectFunctions;
  readonly token: Uint8Array;
  readonly socketPath: string;
  readonly socketDir: string;
  listenerFd?: number;
  connFd?: number;
  claimed?: "direct" | "sealed";
  full?: boolean;
  closed: boolean;
  ending?: "cancelled" | "expired";
  sendChain?: Promise<void>;
  readonly abort: AbortController;
}

/** Creates the receiver's private listening socket state, or undefined. */
export function createDirectState(): DirectState | undefined {
  const io = nativeDirectFunctions;
  if (io === undefined) {
    return undefined;
  }
  const bases = [tmpdir()];
  if (!bases.includes("/tmp")) {
    bases.push("/tmp");
  }
  for (const base of bases) {
    if (base === "") {
      continue;
    }
    let dir: string;
    try {
      dir = resolve(mkdtempSync(join(base, "peers-dc-")));
      chmodSync(dir, 0o700);
    } catch {
      continue;
    }
    const socketPath = join(dir, "s");
    if (Buffer.byteLength(socketPath) > DIRECT_MAX_SOCKET_PATH) {
      try {
        rmdirSync(dir);
      } catch {
        // The directory is already gone.
      }
      continue;
    }
    let listenerFd: number;
    try {
      listenerFd = io.listen(socketPath);
    } catch {
      try {
        rmdirSync(dir);
      } catch {
        // The directory is already gone.
      }
      continue;
    }
    return {
      io,
      token: randomBytes(32),
      socketPath,
      socketDir: dir,
      listenerFd,
      closed: false,
      abort: new AbortController(),
    };
  }
  return undefined;
}

/** Creates the sender's direct-copy state from an accept's block. */
export function createSenderDirectState(
  socketPath: string,
  token: Uint8Array,
): DirectState | undefined {
  const io = nativeDirectFunctions;
  if (io === undefined) {
    return undefined;
  }
  return {
    io,
    token: new Uint8Array(token),
    socketPath,
    socketDir: "",
    closed: false,
    abort: new AbortController(),
  };
}

/** Closes the listening socket and removes its path and directory. */
export function closeDirectListener(direct: DirectState): void {
  if (direct.listenerFd !== undefined) {
    try {
      direct.io.close(direct.listenerFd);
    } catch {
      // The descriptor is already closed.
    }
    direct.listenerFd = undefined;
  }
  if (direct.socketPath !== "") {
    try {
      unlinkSync(direct.socketPath);
    } catch {
      // The path is already removed.
    }
  }
  if (direct.socketDir !== "") {
    try {
      rmdirSync(direct.socketDir);
    } catch {
      // The directory is not empty or already removed.
    }
  }
}

/** Closes the active direct connection descriptor. */
export function closeDirectConnection(direct: DirectState): void {
  if (direct.connFd !== undefined) {
    try {
      direct.io.close(direct.connFd);
    } catch {
      // The descriptor is already closed.
    }
    direct.connFd = undefined;
  }
}

/** Closes every direct-copy socket and removes the listener path. */
export function cleanupDirect(direct: DirectState): void {
  direct.closed = true;
  direct.abort.abort();
  closeDirectListener(direct);
  closeDirectConnection(direct);
}

function encodeFrame(message: DirectCopyMessage): Buffer {
  const body = toBinary(DirectCopyMessageSchema, message);
  if (body.length === 0 || body.length > DIRECT_MAX_FRAME_BYTES) {
    throw new Error("direct copy: message is out of bounds");
  }
  const frame = Buffer.alloc(4 + body.length);
  frame.writeUInt32BE(body.length, 0);
  frame.set(body, 4);
  return frame;
}

function outcomeFrame(outcome: string, reason: string, bytes = 0): Buffer {
  return encodeFrame(
    create(DirectCopyMessageSchema, {
      msg: {
        case: "outcome",
        value: { outcome, reason, bytes: BigInt(bytes) },
      },
    }),
  );
}

function progressFrame(offset: number): Buffer {
  return encodeFrame(
    create(DirectCopyMessageSchema, {
      msg: { case: "progress", value: { verifiedOffset: BigInt(offset) } },
    }),
  );
}

/** Queues one frame so progress and an outcome cannot interleave on the socket. */
function queueSend(
  direct: DirectState,
  fd: number,
  data: Uint8Array,
  passFd = -1,
  timeoutMs = SEND_TIMEOUT_MS,
): Promise<void> {
  const run = (direct.sendChain ?? Promise.resolve())
    .catch(() => undefined)
    .then(() => direct.io.sendFrame(fd, data, passFd, timeoutMs));
  direct.sendChain = run.catch(() => undefined);
  return run;
}

/** Sends one DirectCopyOutcome to the connected peer, best effort. */
export function sendDirectOutcome(
  direct: DirectState,
  outcome: string,
  reason: string,
  bytes = 0,
): Promise<void> {
  if (direct.connFd === undefined) {
    return Promise.resolve();
  }
  return queueSend(direct, direct.connFd, outcomeFrame(outcome, reason, bytes));
}

function errnoCode(error: unknown): string | undefined {
  return (error as { code?: string }).code;
}

function isCanceled(error: unknown): boolean {
  const code = errnoCode(error);
  return code === "ECANCELED" || code === "EBADF" || code === "ECONNRESET" || code === "EPIPE";
}

function sameBytes(left: Uint8Array, right: Uint8Array): boolean {
  if (left.length !== right.length) {
    return false;
  }
  return timingSafeEqual(Buffer.from(left), Buffer.from(right));
}

function statMode(st: BigIntStats): number {
  return Number(st.mode & 0o7777n);
}

function expectedTimes(sec: bigint, nsec: number): bigint {
  return sec * 1_000_000_000n + BigInt(nsec);
}

function sameIdentity(st: BigIntStats, expected: DirectCopySource["stat"]): boolean {
  if (expected === undefined) {
    return false;
  }
  return (
    st.dev === expected.dev &&
    st.ino === expected.ino &&
    st.size === expected.size &&
    statMode(st) === expected.mode &&
    Number(st.uid) === expected.uid &&
    Number(st.gid) === expected.gid &&
    st.mtimeNs === expectedTimes(expected.mtimeSec, expected.mtimeNsec) &&
    st.ctimeNs === expectedTimes(expected.ctimeSec, expected.ctimeNsec)
  );
}

function verifySource(
  io: DirectFunctions,
  sourceFd: number,
  offer: ProtoFileOffer,
  offerId: string,
  sha256: string,
  token: Uint8Array,
  message: DirectCopySource,
): boolean {
  if (message.offerId !== offerId) {
    return false;
  }
  if (message.token.length !== 32 || token.length !== 32 || !sameBytes(message.token, token)) {
    return false;
  }
  if (
    message.size !== offer.size ||
    message.sha256 !== offer.sha256 ||
    offer.sha256 !== sha256 ||
    message.stat === undefined ||
    offer.owner === undefined
  ) {
    return false;
  }
  const expectedBlocks = Math.ceil(Number(offer.size) / BLOCK_SIZE);
  if (message.blockSha256.length !== expectedBlocks) {
    return false;
  }
  for (const digest of message.blockSha256) {
    if (digest.length !== 32) {
      return false;
    }
  }
  let st: BigIntStats;
  try {
    st = fstatSync(sourceFd, { bigint: true });
  } catch {
    return false;
  }
  if (
    !st.isFile() ||
    st.size !== offer.size ||
    statMode(st) !== offer.mode ||
    Number(st.uid) !== offer.owner.uid ||
    message.stat.size !== offer.size ||
    message.stat.mode !== offer.mode ||
    message.stat.uid !== offer.owner.uid ||
    !sameIdentity(st, message.stat)
  ) {
    return false;
  }
  try {
    return io.isReadOnly(sourceFd);
  } catch {
    return false;
  }
}

/** The receiver's direct-copy options. */
export interface DirectRecvOptions {
  readonly offerId: string;
  readonly offer: ProtoFileOffer;
  readonly size: number;
  readonly sha256: string;
  readonly direct: DirectState;
  readonly signal: AbortSignal;
  now(): number;
  verified(): number;
  writeAt(offset: number, data: Uint8Array): void;
  finish(): string;
  report(kind: "token_rejected" | "content_mismatch"): void;
  reportProgress(offset: number): Promise<void>;
  claimDirect(): boolean;
  onTransferring(): void;
  onProgress(verified: number): void;
  beforeBlockRead?: (offset: number) => void;
}

/** The receiver's direct-copy outcome. */
export type DirectRecvOutcome =
  | { readonly state: "completed"; readonly localPath: string }
  | {
      readonly state: "failed";
      readonly reason: string;
      readonly security: boolean;
      readonly silent?: boolean;
    }
  | { readonly state: "cancelled" }
  | { readonly state: "expired" }
  | { readonly state: "stopped" };

function mapWriteFailure(error: unknown): string {
  const name = (error as { name?: string }).name;
  if (name === "SizeMismatchError") {
    return "size_mismatch";
  }
  if (name === "NoSpaceError") {
    return "no_space";
  }
  return "write_failed";
}

function mapFinishFailure(error: unknown): string {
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

function securityOf(reason: string): boolean {
  return reason === "size_mismatch" || reason === "checksum_mismatch";
}

/** Runs the receiver's direct-copy listener and copy until it ends. */
export async function runDirectReceiver(options: DirectRecvOptions): Promise<DirectRecvOutcome> {
  const direct = options.direct;
  const io = direct.io;
  let sourceFd = -1;
  let connectionFd = -1;
  const closeConnection = (): void => {
    if (connectionFd >= 0) {
      try {
        io.close(connectionFd);
      } catch {
        // The connection is already closed.
      }
      if (direct.connFd === connectionFd) {
        direct.connFd = undefined;
      }
      connectionFd = -1;
    }
  };
  const closeSource = (): void => {
    if (sourceFd >= 0) {
      try {
        closeSync(sourceFd);
      } catch {
        // The descriptor is already closed.
      }
      sourceFd = -1;
    }
  };
  const stopOutcome = (): DirectRecvOutcome => {
    closeSource();
    if (direct.ending === undefined && direct.connFd === connectionFd && connectionFd >= 0) {
      closeConnection();
    }
    return { state: "stopped" };
  };
  const fail = async (
    reason: string,
    security: boolean,
    silent = false,
    tellOutcome = true,
  ): Promise<DirectRecvOutcome> => {
    if (security) {
      options.report("content_mismatch");
    }
    if (tellOutcome && connectionFd >= 0) {
      try {
        await queueSend(
          direct,
          connectionFd,
          outcomeFrame("failed", reason),
          -1,
          SEND_TIMEOUT_MS,
        );
      } catch {
        // The sender is gone; the Broker result still reports the outcome.
      }
    }
    closeSource();
    closeConnection();
    return { state: "failed", reason, security, ...(silent ? { silent: true } : {}) };
  };
  const endFromReport = async (error: unknown): Promise<DirectRecvOutcome> => {
    if (direct.ending !== undefined || options.signal.aborted || direct.closed) {
      return stopOutcome();
    }
    if (error instanceof ConnectError && error.code === ConnectCode.Canceled) {
      await queueSend(
        direct,
        connectionFd,
        outcomeFrame("cancelled", "cancelled"),
        -1,
        SEND_TIMEOUT_MS,
      ).catch(() => undefined);
      closeSource();
      closeConnection();
      return { state: "cancelled" };
    }
    if (error instanceof ConnectError && error.code === ConnectCode.DeadlineExceeded) {
      await queueSend(
        direct,
        connectionFd,
        outcomeFrame("expired", "expired"),
        -1,
        SEND_TIMEOUT_MS,
      ).catch(() => undefined);
      closeSource();
      closeConnection();
      return { state: "expired" };
    }
    await queueSend(
      direct,
      connectionFd,
      outcomeFrame("failed", "connection_lost"),
      -1,
      SEND_TIMEOUT_MS,
    ).catch(() => undefined);
    closeSource();
    closeConnection();
    return { state: "failed", reason: "connection_lost", security: false, silent: true };
  };

  for (;;) {
    if (options.signal.aborted || direct.closed) {
      return stopOutcome();
    }
    if (direct.listenerFd === undefined) {
      return { state: "stopped" };
    }
    let accepted;
    try {
      accepted = await io.accept(direct.listenerFd, POLL_TIMEOUT_MS);
    } catch (error) {
      if (options.signal.aborted || direct.closed || isCanceled(error)) {
        return { state: "stopped" };
      }
      continue;
    }
    if (accepted === null) {
      continue;
    }
    connectionFd = accepted.fd;
    direct.connFd = accepted.fd;
    if (accepted.uid !== process.geteuid!()) {
      closeConnection();
      continue;
    }
    let frame;
    try {
      frame = await io.recvFrame(accepted.fd, HANDSHAKE_TIMEOUT_MS, DIRECT_MAX_FRAME_BYTES);
    } catch {
      closeConnection();
      if (options.signal.aborted || direct.closed) {
        return { state: "stopped" };
      }
      continue;
    }
    if (frame === null) {
      closeConnection();
      continue;
    }
    if (frame.fd < 0) {
      closeConnection();
      continue;
    }
    let message: DirectCopyMessage;
    try {
      message = fromBinary(DirectCopyMessageSchema, frame.data);
    } catch {
      closeSync(frame.fd);
      closeConnection();
      continue;
    }
    if (message.msg.case !== "source") {
      closeSync(frame.fd);
      closeConnection();
      continue;
    }
    const source = message.msg.value;
    if (!verifySource(io, frame.fd, options.offer, options.offerId, options.sha256, direct.token, source)) {
      closeSync(frame.fd);
      closeConnection();
      continue;
    }
    sourceFd = frame.fd;
    try {
      await queueSend(direct, accepted.fd, progressFrame(0), -1, SEND_TIMEOUT_MS);
    } catch {
      closeSource();
      closeConnection();
      if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
        return { state: "stopped" };
      }
      continue;
    }
    if (direct.ending !== undefined) {
      closeSource();
      return { state: "stopped" };
    }
    if (options.signal.aborted || direct.closed) {
      closeSource();
      closeConnection();
      return { state: "stopped" };
    }
    if (!options.claimDirect()) {
      closeSource();
      closeConnection();
      return { state: "stopped" };
    }
    options.onTransferring();

    const block = Buffer.alloc(BLOCK_SIZE);
    let verified = 0;
    let index = 0;
    const blocks = source.blockSha256;
    const expected = source.stat;
    while (verified < options.size) {
      if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
        return stopOutcome();
      }
      options.beforeBlockRead?.(verified);
      let st: BigIntStats;
      try {
        st = fstatSync(sourceFd, { bigint: true });
      } catch {
        return fail("source_changed", false);
      }
      if (!sameIdentity(st, expected)) {
        return fail("source_changed", false);
      }
      const want = Math.min(BLOCK_SIZE, options.size - verified);
      let read: number;
      try {
        read = readSync(sourceFd, block, 0, want, verified);
      } catch {
        return fail("source_changed", false);
      }
      if (read !== want) {
        return fail("source_changed", false);
      }
      const digest = createHash("sha256").update(block.subarray(0, want)).digest();
      const expectedDigest = blocks[index];
      if (expectedDigest === undefined || !sameBytes(digest, expectedDigest)) {
        return fail("source_changed", false);
      }
      try {
        options.writeAt(verified, block.subarray(0, want));
      } catch (error) {
        return fail(mapWriteFailure(error), securityOf(mapWriteFailure(error)));
      }
      verified += want;
      index += 1;
      options.onProgress(verified);
      try {
        await options.reportProgress(verified);
      } catch (error) {
        return endFromReport(error);
      }
      if (direct.ending !== undefined || options.signal.aborted || direct.closed) {
        return stopOutcome();
      }
      try {
        await queueSend(direct, accepted.fd, progressFrame(verified), -1, SEND_TIMEOUT_MS);
      } catch {
        if (direct.ending !== undefined || options.signal.aborted || direct.closed) {
          return stopOutcome();
        }
        try {
          await options.reportProgress(verified);
        } catch (error) {
          return endFromReport(error);
        }
        if (direct.ending !== undefined || options.signal.aborted || direct.closed) {
          return stopOutcome();
        }
        return fail("connection_lost", false);
      }
    }
    let finalStat: BigIntStats;
    try {
      finalStat = fstatSync(sourceFd, { bigint: true });
    } catch {
      return fail("source_changed", false);
    }
    if (!sameIdentity(finalStat, expected)) {
      return fail("source_changed", false);
    }
    let localPath: string;
    try {
      localPath = options.finish();
    } catch (error) {
      const reason = mapFinishFailure(error);
      return fail(reason, securityOf(reason));
    }
    try {
      await queueSend(
        direct,
        accepted.fd,
        outcomeFrame("completed", "", options.size),
        -1,
        SEND_TIMEOUT_MS,
      );
    } catch {
      // The Broker's completed result still reaches the sender.
    }
    closeSource();
    closeConnection();
    return { state: "completed", localPath };
  }
}

/** The sender's direct-copy options. */
export interface DirectSendOptions {
  readonly offerId: string;
  readonly size: number;
  readonly direct: DirectState;
  readonly source: Source;
  readonly signal: AbortSignal;
  onTransferring(): void;
  onProgress(acknowledged: number): void;
}

/** The sender's direct-copy outcome. */
export type DirectSendOutcome =
  | { readonly state: "fallback" }
  | { readonly state: "completed"; readonly bytes: number }
  | { readonly state: "failed"; readonly reason: string }
  | { readonly state: "cancelled" }
  | { readonly state: "expired" };

/** Runs the sender's direct-copy handshake and outcome loop. */
export async function runDirectSender(options: DirectSendOptions): Promise<DirectSendOutcome> {
  const direct = options.direct;
  const io = direct.io;
  const canceledOutcome = (): DirectSendOutcome => ({
    state: direct.ending === "expired" ? "expired" : "cancelled",
  });
  if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
    return canceledOutcome();
  }
  let connection;
  try {
    connection = await io.connect(direct.socketPath, CONNECT_TIMEOUT_MS);
  } catch {
    if (direct.ending !== undefined) {
      return canceledOutcome();
    }
    if (options.signal.aborted || direct.closed) {
      return { state: "cancelled" };
    }
    return { state: "fallback" };
  }
  if (direct.closed) {
    try {
      io.close(connection.fd);
    } catch {
      // The descriptor is already closed.
    }
    return canceledOutcome();
  }
  direct.connFd = connection.fd;
  const closeConnection = (): void => {
    if (direct.connFd === connection.fd) {
      direct.connFd = undefined;
    }
    try {
      io.close(connection.fd);
    } catch {
      // The descriptor is already closed.
    }
  };
  const localStop = (): DirectSendOutcome => {
    if (direct.ending !== undefined) {
      return canceledOutcome();
    }
    if (!direct.closed) {
      closeConnection();
    }
    return { state: "cancelled" };
  };
  if (options.signal.aborted || direct.ending !== undefined) {
    return localStop();
  }
  if (connection.uid !== process.geteuid!()) {
    closeConnection();
    return { state: "fallback" };
  }
  let built;
  try {
    built = options.source.directSource(options.offerId, direct.token);
  } catch {
    if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
      return localStop();
    }
    closeConnection();
    return { state: "fallback" };
  }
  try {
    let frame: Buffer;
    try {
      frame = encodeFrame(
        create(DirectCopyMessageSchema, {
          msg: { case: "source", value: built.message },
        }),
      );
    } catch {
      if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
        return localStop();
      }
      closeConnection();
      return { state: "fallback" };
    }
    try {
      await queueSend(direct, connection.fd, frame, built.fd, SEND_TIMEOUT_MS);
    } catch {
      if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
        return localStop();
      }
      closeConnection();
      return { state: "fallback" };
    }
  } finally {
    options.source.releaseDirect?.();
  }

  let acked = false;
  for (;;) {
    if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
      return localStop();
    }
    let received;
    try {
      received = await io.recvFrame(connection.fd, POLL_TIMEOUT_MS, DIRECT_MAX_FRAME_BYTES);
    } catch {
      if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
        return localStop();
      }
      closeConnection();
      if (!acked) {
        return { state: "fallback" };
      }
      return { state: "failed", reason: "connection_lost" };
    }
    if (received === null) {
      continue;
    }
    if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
      if (received.fd >= 0) {
        closeSync(received.fd);
      }
      return localStop();
    }
    if (received.fd >= 0) {
      closeSync(received.fd);
    }
    let message: DirectCopyMessage;
    try {
      message = fromBinary(DirectCopyMessageSchema, received.data);
    } catch {
      if (options.signal.aborted || direct.closed || direct.ending !== undefined) {
        return localStop();
      }
      closeConnection();
      if (!acked) {
        return { state: "fallback" };
      }
      return { state: "failed", reason: "protocol_error" };
    }
    if (message.msg.case === "progress") {
      if (!acked) {
        acked = true;
        options.onTransferring();
      }
      const offset = Number(message.msg.value.verifiedOffset);
      if (!Number.isSafeInteger(offset) || offset < 0 || offset > options.size) {
        closeConnection();
        return { state: "failed", reason: "protocol_error" };
      }
      options.onProgress(offset);
      continue;
    }
    if (message.msg.case === "outcome") {
      if (!acked) {
        closeConnection();
        return { state: "fallback" };
      }
      const outcome: DirectCopyOutcome = message.msg.value;
      closeConnection();
      switch (outcome.outcome) {
        case "completed":
          return { state: "completed", bytes: Number(outcome.bytes) || options.size };
        case "failed":
          return { state: "failed", reason: outcome.reason };
        case "cancelled":
          return { state: "cancelled" };
        case "expired":
          return { state: "expired" };
        default:
          return { state: "failed", reason: "protocol_error" };
      }
    }
    closeConnection();
    if (!acked) {
      return { state: "fallback" };
    }
    return { state: "failed", reason: "protocol_error" };
  }
}
