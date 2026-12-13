/**
 * The part of a Broker's file policy an adapter enforces, the fixed sizes the
 * file-transfer engine uses, and the engine's typed error. The counterpart of
 * the Go engine's policy, limits and error.
 */

import { isAbsolute } from "node:path";

import type { Duration } from "@bufbuild/protobuf/wkt";

import type { AuditEventKind, FilePolicy } from "../gen/pkg/peers/localpb/local_pb.js";
import { quoteUntrusted } from "./notice.js";

/** The longest file, in bytes, that travels inline in the A2A message. */
export const INLINE_MAX = 750_000;

/** A Data record's payload and a block hash's span, in bytes. */
export const BLOCK_SIZE = 65_536;

/** The longest path, in bytes, an offer carries. */
export const MAX_PATH_BYTES = 4096;

/** The longest note, in bytes, an offer or decline carries. */
export const MAX_NOTE_BYTES = 4096;

/** The longest file name, in bytes, an offer carries. */
export const MAX_NAME_BYTES = 255;

/** The longest owner name, in bytes, an offer carries. */
export const MAX_OWNER_BYTES = 256;

/** The longest media type, in bytes, an offer carries. */
export const MAX_MEDIA_TYPE = 127;

/** The longest abort detail, in bytes. */
export const MAX_DETAIL_BYTES = 256;

/** The largest encoded data part, in bytes. */
export const MAX_DATA_PART_BYTES = 128 << 10;

/** The allocation segment size, in bytes, of a part file. */
export const SEGMENT_BYTES = 64 << 20;

/** The most resumes one transfer accepts. */
export const MAX_RESUMES = 16;

/** How long a sender waits for the receiver's Ready record, in milliseconds. */
export const READY_TIMEOUT = 30_000;

/** The engine error's Broker-style code. */
export type TransferErrorCode = "invalid_argument" | "not_found" | "quota_exceeded";

/**
 * An engine error carrying a Broker-style code and one of the fixed texts of
 * the transfer design's "Texts the Engine Produces".
 */
export class TransferError extends Error {
  /** The Broker-style code the engine reports. */
  readonly code: TransferErrorCode;
  /** The engine's own message, the same as `message`. */
  readonly text: string;

  constructor(code: TransferErrorCode, text: string) {
    super(text);
    this.name = "TransferError";
    this.code = code;
    this.text = text;
  }
}

/** The part of a Broker's file policy an adapter enforces. */
export interface Policy {
  /** The receiving directory as configured; empty means `.peers-received` under the working directory. */
  receiveDir: string;
  /** The receiving area's total size limit, in MiB. */
  receiveQuotaMiB: number;
  /** The free space kept on the receiving volume, in MiB. */
  minFreeMiB: number;
  /** The directories a file must not be written under, unexpanded. */
  noWriteDirs: string[];
  /** The paths a file must not be sent from, unexpanded. */
  neverSend: string[];
  /** How long an offer stays valid, in milliseconds. */
  offerLifetime: number;
  /** How long a partial transfer stays resumable, in milliseconds. */
  resumeWindow: number;
  /** How long a transfer may make no progress, in milliseconds. */
  stallTimeout: number;
}

/** Reports a file security event of the kind and detail to the Broker. */
export type ReportFileEvent = (kind: AuditEventKind, detail: string) => void;

/**
 * Checks and converts a `GetFilePolicy` answer; any missing or invalid value
 * is an error naming the member, never a default.
 */
export function parsePolicy(p: FilePolicy | undefined): Policy {
  if (p === undefined) {
    throw invalid("file policy: the Broker returned no policy");
  }
  const quota = safeInteger(p.receiveQuotaMib, "files.receive_quota_mib");
  if (quota < 1 || quota > 1_048_576) {
    throw invalid(
      `files.receive_quota_mib: must be between 1 and 1048576, got ${quota}`,
    );
  }
  const minFree = safeInteger(p.minFreeMib, "files.min_free_mib");
  const offerLifetime = positiveDuration("files.offer_lifetime", p.offerLifetime);
  const resumeWindow = positiveDuration("files.resume_window", p.resumeWindow);
  const stallTimeout = positiveDuration("files.stall_timeout", p.stallTimeout);
  for (const entry of p.noWriteDirs) {
    if (!validNoWriteDir(entry)) {
      throw invalid(
        `files.no_write_dirs entry ${quoteUntrusted(entry)}: must be an absolute path, ~/…, or one path component without /`,
      );
    }
  }
  for (const entry of p.neverSend) {
    if (!validNeverSend(entry)) {
      throw invalid(
        `files.never_send entry ${quoteUntrusted(entry)}: must be an absolute path or ~/…`,
      );
    }
  }
  return {
    receiveDir: p.receiveDir,
    receiveQuotaMiB: quota,
    minFreeMiB: minFree,
    noWriteDirs: [...p.noWriteDirs],
    neverSend: [...p.neverSend],
    offerLifetime,
    resumeWindow,
    stallTimeout,
  };
}

/** invalid builds the engine error a refused policy gets. */
function invalid(text: string): TransferError {
  return new TransferError("invalid_argument", text);
}

/** safeInteger converts a uint64 member and refuses one above Number.MAX_SAFE_INTEGER. */
function safeInteger(value: bigint, member: string): number {
  if (value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw invalid(`${member}: must be at most ${Number.MAX_SAFE_INTEGER}, got ${value}`);
  }
  return Number(value);
}

/**
 * positiveDuration converts a wire duration to milliseconds, refusing a missing
 * or non-positive one and naming the member and the rule.
 */
function positiveDuration(member: string, d: Duration | undefined): number {
  if (d === undefined) {
    throw invalid(`${member}: must be present and positive`);
  }
  const total = d.seconds * 1_000_000_000n + BigInt(d.nanos);
  if (total <= 0n) {
    throw invalid(`${member}: must be positive, got ${durationText(total)}`);
  }
  return Number(d.seconds) * 1000 + d.nanos / 1_000_000;
}

/** durationText writes total nanoseconds in Go's time.Duration String form. */
function durationText(total: bigint): string {
  if (total === 0n) {
    return "0s";
  }
  const negative = total < 0n;
  const value = negative ? -total : total;
  let text: string;
  if (value < 1_000n) {
    text = `${value}ns`;
  } else if (value < 1_000_000n) {
    text = withFraction(value, 1_000n, "µs");
  } else if (value < 1_000_000_000n) {
    text = withFraction(value, 1_000_000n, "ms");
  } else {
    const seconds = value / 1_000_000_000n;
    const nanos = value % 1_000_000_000n;
    const hours = seconds / 3600n;
    const minutes = (seconds % 3600n) / 60n;
    const rest = seconds % 60n;
    let formatted = "";
    if (hours > 0n) {
      formatted += `${hours}h`;
    }
    if (hours > 0n || minutes > 0n) {
      formatted += `${minutes}m`;
    }
    formatted += `${rest}`;
    if (nanos > 0n) {
      formatted += fraction(nanos, 1_000_000_000n);
    }
    text = `${formatted}s`;
  }
  return negative ? `-${text}` : text;
}

/** withFraction writes whole units and a trimmed fraction. */
function withFraction(value: bigint, unit: bigint, suffix: string): string {
  const whole = value / unit;
  const rest = value % unit;
  return rest === 0n ? `${whole}${suffix}` : `${whole}${fraction(rest, unit)}${suffix}`;
}

/** fraction writes a trimmed decimal fraction of a unit's nanoseconds. */
function fraction(rest: bigint, unit: bigint): string {
  const digits = unit.toString().length - 1;
  return "." + rest.toString().padStart(digits, "0").replace(/0+$/, "");
}

/** validNoWriteDir reports whether entry is absolute, begins with "~/", or is one path component without "/". */
function validNoWriteDir(entry: string): boolean {
  if (entry === "") {
    return false;
  }
  if (isAbsolute(entry) || entry.startsWith("~/")) {
    return true;
  }
  return !entry.includes("/");
}

/** validNeverSend reports whether entry is absolute or begins with "~/". */
function validNeverSend(entry: string): boolean {
  if (entry === "") {
    return false;
  }
  return isAbsolute(entry) || entry.startsWith("~/");
}
