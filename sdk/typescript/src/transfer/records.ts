/**
 * The records of one file-transfer connection and the rules each side enforces
 * on the records the other sends, the TypeScript form of design-sdk-transfer.md
 * "Records".
 */

import {
  create,
  fromBinary,
  toBinary,
  type MessageInitShape,
} from "@bufbuild/protobuf";

import {
  SealedBodySchema,
  TransferRecordSchema,
  type SealedBody,
  type TransferRecord,
} from "../gen/pkg/peers/localpb/local_pb.js";

/** A Data body's payload and a block hash's span, in bytes. */
export const BLOCK_SIZE = 65_536;

/** The largest serialized record a Transfer stream carries: a block plus framing. */
export const MAX_DATA_RECORD = BLOCK_SIZE + 512;

/** The most resumes one transfer accepts. */
export const MAX_RESUMES = 16;

/** How long a sender waits for the receiver's Ready record, in milliseconds. */
export const READY_TIMEOUT_MS = 30_000;

/** The longest abort detail, in bytes. */
export const MAX_DETAIL_BYTES = 256;

/** Refuses a record or body above the size bound. */
export class RecordTooLargeError extends Error {
  constructor() {
    super(`a record is larger than ${MAX_DATA_RECORD} bytes`);
    this.name = "RecordTooLargeError";
  }
}

/** Refuses a record that does not parse. */
export class MalformedRecordError extends Error {
  constructor(cause: unknown) {
    super("a malformed record", { cause });
    this.name = "MalformedRecordError";
  }
}

/** Refuses a sealed body that does not parse. */
export class MalformedBodyError extends Error {
  constructor(cause?: unknown) {
    super("a malformed sealed body", { cause });
    this.name = "MalformedBodyError";
  }
}

/** Serializes one record, refusing one above the size bound. */
export function marshalRecord(
  init: MessageInitShape<typeof TransferRecordSchema>,
): Uint8Array {
  const raw = toBinary(TransferRecordSchema, create(TransferRecordSchema, init));
  if (raw.length > MAX_DATA_RECORD) {
    throw new RecordTooLargeError();
  }
  return raw;
}

/** Parses one record, refusing one above the size bound or malformed. */
export function unmarshalRecord(raw: Uint8Array): TransferRecord {
  if (raw.length > MAX_DATA_RECORD) {
    throw new RecordTooLargeError();
  }
  try {
    return fromBinary(TransferRecordSchema, raw);
  } catch (error) {
    throw new MalformedRecordError(error);
  }
}

/** Serializes one sealed body, refusing an empty one. */
export function marshalBody(
  init: MessageInitShape<typeof SealedBodySchema>,
): Uint8Array {
  const body = create(SealedBodySchema, init);
  if (body.body.case === undefined) {
    throw new MalformedBodyError();
  }
  return toBinary(SealedBodySchema, body);
}

/** Parses one sealed body, refusing one that does not carry exactly one body. */
export function unmarshalBody(raw: Uint8Array): SealedBody {
  let body: SealedBody;
  try {
    body = fromBinary(SealedBodySchema, raw);
  } catch (error) {
    throw new MalformedBodyError(error);
  }
  if (body.body.case === undefined) {
    throw new MalformedBodyError();
  }
  return body;
}

/**
 * Applies the Data rules to a body the receiver authenticated and ordered. It
 * returns the reason a breach ends the transfer with, or undefined.
 */
export function dataRecordReason(
  offset: number,
  length: number,
  size: number,
): string | undefined {
  if (length === 0 || length > BLOCK_SIZE) {
    return "protocol_error";
  }
  if (length !== BLOCK_SIZE && offset + length !== size) {
    return "protocol_error";
  }
  if (offset > size || length > size - offset) {
    return "size_mismatch";
  }
  return undefined;
}

/**
 * Checks a Ready offset against the acknowledged offset and the highest sent
 * offset, clamped to the size. It returns the reason a breach ends the transfer
 * with, or undefined.
 */
export function readyOffsetReason(
  offset: number,
  acknowledged: number,
  sent: number,
  size: number,
): string | undefined {
  if (offset % BLOCK_SIZE !== 0 && offset !== size) {
    return "protocol_error";
  }
  const high = Math.min(sent, size);
  if (offset < acknowledged || offset > high) {
    return "protocol_error";
  }
  return undefined;
}

/**
 * Checks that an Ack offset moves forward and lies within what was sent. It
 * returns the reason a breach ends the transfer with, or undefined.
 */
export function ackOffsetReason(
  offset: number,
  acknowledged: number,
  sent: number,
): string | undefined {
  if (offset <= acknowledged || offset > sent) {
    return "protocol_error";
  }
  return undefined;
}

/** The most Ack bodies one connection carries, its two quotients rounded down. */
export function ackLimit(bytesSent: number, sinceStartMs: number): number {
  return Math.floor(bytesSent / (4 * 1024 * 1024)) + Math.floor(sinceStartMs / 10_000) + 2;
}

/** Reports whether a transfer sent more than its data allowance. */
export function byteCapExceeded(sent: number, size: number): boolean {
  return sent > 2 * size + 64 * 1024 * 1024;
}

/** Reports whether reason may travel in a clear Abort. */
export function clearAbortReason(reason: string): boolean {
  return reason === "token_rejected" || reason === "protocol_error";
}

const SEALED_ABORT_REASONS: ReadonlySet<string> = new Set([
  "token_rejected",
  "size_mismatch",
  "checksum_mismatch",
  "source_changed",
  "write_failed",
  "no_space",
  "connection_lost",
  "expired",
  "cancelled",
  "protocol_error",
]);

/** Reports whether reason may end a transfer from a sealed Abort. */
export function sealedAbortReason(reason: string): boolean {
  return SEALED_ABORT_REASONS.has(reason);
}
