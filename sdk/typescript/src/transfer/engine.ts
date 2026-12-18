/**
 * The file-transfer engine behind one agent's file API.
 *
 * The engine offers files, runs the receiver's offer check and policy filter,
 * accepts, declines and cancels transfers, delivers content inline, verifies
 * it and reports every state change to the SDK. It is the TypeScript form of
 * design-sdk-transfer.md; every file-system call goes through the transfer
 * modules beside it,
 * and the transfer table changes only on the one event loop.
 */

import { create } from "@bufbuild/protobuf";
import { Code as ConnectCode, ConnectError } from "@connectrpc/connect";
import { createHash, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { isAbsolute } from "node:path";

import type {
  FileEventKind,
  FileOffer,
  Transfer,
  TransferList,
  TransferState,
} from "../agent.js";
import {
  BusyError,
  DeliveryUnknownError,
  InvalidArgumentError,
  NotFoundError,
  PeerUnreachableError,
  PeersError,
  QuotaExceededError,
  brokerErrorFrom,
  notRegistered,
} from "../errors.js";
import {
  AuditEventKind,
  FileAcceptSchema,
  FileContentSchema,
  LocalDirectCopySchema,
  FileDeclineSchema,
  FileMessageSchema,
  FileResultSchema,
  type FileMessage,
  type FileOffer as ProtoFileOffer,
} from "../gen/pkg/peers/localpb/local_pb.js";
import type { IncomingDelivery } from "../delivery.js";
import type { LocalClient } from "../localclient/connector.js";
import { nativeFileFunctions, type FileFunctions } from "../native.js";
import { Code } from "../status.js";
import type { CallOptions, Logger } from "../topics.js";
import { fileNotice, quoteUntrusted, type NoticeLocal, type NoticeSource } from "./notice.js";
import { checkOffer, validOfferId } from "./offerCheck.js";
import { SizeMismatchError, ChecksumMismatchError } from "./part.js";
import type { Part } from "./part.js";
import { MAX_NOTE_BYTES, TransferError, parsePolicy, type Policy } from "./policy.js";
import { NoSpaceError, QuotaError } from "./quota.js";
import { DirError, openReceiveDir, type ReceiveDir, type Reservation } from "./recvDir.js";
import { Source, openSource } from "./source.js";
import { systemCause } from "./systemError.js";
import {
  channelOpener,
  runReceiver,
  runSender,
  type ChannelOutcome,
  type OpenChannel,
} from "./channel.js";
import { agreeSecret, ephemeralKeyPair, type EphemeralKey } from "./seal.js";
import {
  cleanupDirect,
  closeDirectConnection,
  closeDirectListener,
  createDirectState,
  createSenderDirectState,
  runDirectReceiver,
  runDirectSender,
  sendDirectOutcome,
  type DirectRecvOutcome,
  type DirectSendOutcome,
  type DirectState,
} from "./direct.js";
import { BLOCK_SIZE } from "./records.js";
import { MAX_TIMEOUT_MS, delay } from "./timers.js";

/** The wait before a file message's first resend, in milliseconds. */
export const RESEND_BASE_MS = 1000;

/** The longest wait before a file-message resend, in milliseconds. */
export const RESEND_CAP_MS = 30_000;

/** How long a finished transfer stays in the list, in milliseconds. */
export const FINISHED_RETENTION_MS = 3_600_000;

/** The most finished transfers the list keeps. */
export const FINISHED_MAX = 100;

/** The bound on the messages an agent sends when it closes, in milliseconds. */
export const CLOSE_TIMEOUT_MS = 2000;

/** The bound on `sendFile`'s policy and path checks, in milliseconds. */
export const SEND_CHECK_BOUND_MS = 30_000;

/** The text of a send on an installation without the addon's file functions. */
export const NO_FILE_FUNCTIONS_TEXT =
  "file transfer needs the package's native file functions, which this installation lacks; reinstall @wangzw85/peers";

const TERMINAL: ReadonlySet<TransferState> = new Set([
  "completed",
  "failed",
  "declined",
  "cancelled",
  "expired",
]);

const ACTIVE: ReadonlySet<TransferState> = new Set(["offered", "accepted", "transferring"]);

const SECURITY_REASONS: ReadonlySet<string> = new Set([
  "token_rejected",
  "size_mismatch",
  "checksum_mismatch",
]);

const DECLINE_REASONS: ReadonlySet<string> = new Set([
  "declined",
  "sender_not_allowed",
  "quota",
  "no_space",
  "expired",
  "receiver_gone",
  "policy_unavailable",
  "write_refused",
  "invalid_argument",
  "not_supported",
]);

const FAILURE_REASONS: ReadonlySet<string> = new Set([
  "token_rejected",
  "size_mismatch",
  "checksum_mismatch",
  "source_changed",
  "write_failed",
  "no_space",
  "connection_lost",
  "protocol_error",
]);

/** What the engine needs from the agent it belongs to. */
export interface EngineHost {
  /** The generated local client on the agent's current registration. */
  local(): LocalClient | undefined;
  /** The current registration's agent id, empty while unregistered. */
  agentId(): string;
  /** The client's logger. */
  readonly logger: Logger;
  /** The process's working directory. */
  readonly workDir: string;
  /** Aborts when the agent closes. */
  readonly signal: AbortSignal;
  /** Reports one file event to the program. */
  fileEvent(kind: FileEventKind, transfer: Transfer, notice: string): void;
  /**
   * Reports a file security event to the Broker; empty fields are omitted.
   * Resolves once the report has answered or failed.
   */
  securityEvent(kind: AuditEventKind, detail: string, offerId: string): Promise<void>;
}

/** The engine's options. */
export interface EngineOptions {
  /**
   * The addon's file functions. Absent defaults to the loaded addon; `null`
   * models an installation whose addon has none.
   */
  files?: FileFunctions | null;
  /** Whether the program handles file events; default false. */
  hasFileHandler?: boolean;
  /** The program's words for answering an offer. */
  tools?: string;
  /** Returns the bytes available on a volume; a test replaces it. */
  availableBytes?: (fd: number) => number;
  /** Creates the part file of an accept; a test replaces it. */
  createPart?: (directory: ReceiveDir, reservation: Reservation) => Part;
  /** The clock the engine reads; defaults to the wall clock. */
  now?: () => number;
}

/** One scheduled callback that can be cancelled. */
interface Scheduled {
  cancel(): void;
}

/** One transfer's public fields and the engine's private state. */
interface Record {
  offerId: string;
  peer: string;
  incoming: boolean;
  delivery: "inline" | "channel";
  token: Uint8Array;
  name: string;
  sha256: string;
  size: number;
  bytes: number;
  state: TransferState;
  reason: string;
  localPath: string;
  securityWarning: boolean;
  declineNote: string;
  expiresText: string;
  receiveDir: string;
  contentSent: boolean;
  offerSent: boolean;
  deciding?: boolean;
  messageId: string;
  source?: Source;
  offer?: ProtoFileOffer;
  directory?: ReceiveDir;
  part?: Part;
  completed?: { outcome: string; reason: string; security: boolean };
  finishedAt?: number;
  seq: number;
  senderKey?: EphemeralKey;
  receiverKey?: EphemeralKey;
  direct?: DirectState;
  acceptKey?: Uint8Array;
  channelAbort?: AbortController;
  securityReport?: Promise<void>;
  resumeTimer?: Scheduled;
  totalTimer?: Scheduled;
}

/** The answer a file delivery sends after its report; absent when none. */
export type FileAnswer = () => void;

/** The engine of one agent. */
export class Engine {
  private readonly host: EngineHost;
  private readonly files: FileFunctions | undefined;
  private readonly hasFileHandler: boolean;
  private readonly tools: string;
  private readonly availableBytes: ((fd: number) => number) | undefined;
  private readonly createPart:
    | ((directory: ReceiveDir, reservation: Reservation) => Part)
    | undefined;
  private readonly clock: () => number;
  private readonly records = new Map<string, Record>();
  private readonly tasks = new Set<Promise<void>>();
  private readonly channelRuns = new Set<Promise<void>>();
  private readonly stop = new AbortController();
  private readonly waitSignal: AbortSignal;
  private readonly opener: OpenChannel;
  private policy: Policy | undefined;
  private seq = 0;
  private closing = false;
  private closed = false;
  private closePromise: Promise<void> | undefined;

  constructor(host: EngineHost, options: EngineOptions = {}) {
    this.host = host;
    this.files = options.files === null ? undefined : (options.files ?? nativeFileFunctions);
    this.hasFileHandler = options.hasFileHandler ?? false;
    this.tools = options.tools ?? "acceptFile and declineFile";
    this.availableBytes = options.availableBytes;
    this.createPart = options.createPart;
    this.clock = options.now ?? (() => Date.now());
    this.waitSignal = AbortSignal.any([host.signal, this.stop.signal]);
    this.opener = channelOpener(
      () => this.host.local(),
      () => this.host.agentId(),
      { directTransport: true },
    );
  }

  // -- public API ---------------------------------------------------------

  /**
   * Checks the policy and the path, starts hashing and sends the offer in the
   * background, and returns the transfer in `hashing`.
   */
  async sendFile(
    to: string,
    path: string,
    options: CallOptions & { note?: string } = {},
  ): Promise<FileOffer> {
    if (this.closedOrClosing()) {
      throw notRegistered();
    }
    if (this.files === undefined) {
      throw invalidArgument(NO_FILE_FUNCTIONS_TEXT);
    }
    this.local();
    const policy = await this.getPolicy({
      signal: options.signal,
      timeoutMs: options.timeoutMs ?? SEND_CHECK_BOUND_MS,
    });
    if (this.closedOrClosing()) {
      throw notRegistered();
    }
    let source: Source;
    try {
      source = openSource(policy, {
        path,
        workDir: this.host.workDir,
        note: options.note ?? "",
        report: (kind, detail) => {
          void this.host.securityEvent(kind, detail, "");
        },
        log: this.host.logger,
      });
    } catch (error) {
      throw mapEngineError(error);
    }
    const offerId = randomUUID();
    const record: Record = {
      offerId,
      peer: to,
      incoming: false,
      delivery: source.delivery,
      token: new Uint8Array(0),
      name: "",
      sha256: "",
      size: source.sizeBytes,
      bytes: 0,
      state: "hashing",
      reason: "",
      localPath: "",
      securityWarning: false,
      declineNote: "",
      expiresText: "",
      receiveDir: "",
      contentSent: false,
      offerSent: false,
      messageId: "",
      source,
      seq: 0,
    };
    record.seq = ++this.seq;
    this.records.set(offerId, record);
    this.spawn(() => this.hashAndSend(record, policy));
    return {
      offerId,
      delivery: source.delivery,
      size: source.sizeBytes,
      state: "hashing",
    };
  }

  /** Accepts an offered transfer and returns the receiving directory. */
  async acceptFile(offerId: string, options: CallOptions = {}): Promise<string> {
    if (this.closedOrClosing()) {
      throw notRegistered();
    }
    const record = this.incoming(offerId);
    if (record.state !== "offered" || record.deciding === true) {
      throw invalidArgument(
        `transfer ${offerId} is ${record.state}, not waiting for a decision`,
      );
    }
    // The decision occupies the record before the first await, so a second
    // accept or a decline cannot also go ahead.
    record.deciding = true;
    try {
      const policy = await this.getPolicy(options);
      if (this.closedOrClosing()) {
        throw notRegistered();
      }
      if (record.state !== "offered") {
        throw invalidArgument(
          `transfer ${offerId} is ${record.state}, not waiting for a decision`,
        );
      }
      let directory: ReceiveDir;
      try {
        directory = openReceiveDir(
          policy,
          this.host.workDir,
          true,
          (kind, detail) => {
            void this.host.securityEvent(kind, detail, "");
          },
          this.receiveDirOptions(),
        );
      } catch (error) {
        if (error instanceof DirError) {
          throw invalidArgument(error.message);
        }
        throw invalidArgument(
          `the receiving directory ${quoteUntrusted(this.receivingDirPath(policy))} cannot be used: ${causeText(error)}`,
        );
      }
      let part: Part;
      try {
        const reservation = directory.reserve(record.size, policy);
        part =
          this.createPart === undefined
            ? directory.createPart(reservation)
            : this.createPart(directory, reservation);
      } catch (error) {
        directory.close();
        if (error instanceof QuotaError || error instanceof NoSpaceError) {
          throw quotaExceeded(error.message);
        }
        throw invalidArgument(
          `the receiving directory ${quoteUntrusted(directory.path)} cannot be used: ${causeText(error)}`,
        );
      }
      record.directory = directory;
      record.receiveDir = directory.path;
      record.part = part;
      record.token = randomBytes(32);
      if (record.delivery === "channel") {
        record.receiverKey = ephemeralKeyPair();
        const direct = createDirectState();
        if (direct !== undefined) {
          record.direct = direct;
        }
      }
      record.state = "accepted";
      this.startTimer(policy.resumeWindow, () => {
        if (record.state === "accepted") {
          void this.expire(record, true);
        }
      });
      const message = create(FileMessageSchema, {
        offerId,
        kind: {
          case: "accept",
          value: create(FileAcceptSchema, {
            token: record.token,
            ...(record.receiverKey === undefined ? {} : { key: record.receiverKey.publicKey }),
            ...(record.direct === undefined
              ? {}
              : {
                  localDirectCopy: create(LocalDirectCopySchema, {
                    socketPath: record.direct.socketPath,
                    token: new Uint8Array(record.direct.token),
                  }),
                }),
          }),
        },
      });
      const messageId = randomUUID();
      record.messageId = messageId;
      await this.sendNowOrResend(
        record,
        message,
        messageId,
        "accept",
        this.now() + policy.offerLifetime,
        options,
      );
      if (record.delivery === "channel" && record.receiverKey !== undefined) {
        this.startChannelRecv(record);
        if (record.direct !== undefined) {
          this.startDirectRecv(record);
        }
      }
      return directory.path;
    } finally {
      record.deciding = false;
    }
  }

  /** Declines an offered transfer with `declined` and an optional note. */
  async declineFile(
    offerId: string,
    options: CallOptions & { note?: string } = {},
  ): Promise<void> {
    if (this.closedOrClosing()) {
      throw notRegistered();
    }
    const record = this.incoming(offerId);
    if (record.state !== "offered" || record.deciding === true) {
      throw invalidArgument(
        `transfer ${offerId} is ${record.state}, not waiting for a decision`,
      );
    }
    record.deciding = true;
    try {
      const note = options.note ?? "";
      if (byteLength(note) > MAX_NOTE_BYTES) {
        throw invalidArgument("the note is longer than 4096 bytes");
      }
      record.state = "declined";
      record.reason = "declined";
      record.declineNote = note;
      record.finishedAt = this.now();
      this.pruneFinished();
      const message = create(FileMessageSchema, {
        offerId,
        kind: { case: "decline", value: create(FileDeclineSchema, { reason: "declined", note }) },
      });
      await this.sendNowOrResend(
        record,
        message,
        randomUUID(),
        "decision",
        this.now() + this.lifetime(),
        options,
      );
    } finally {
      record.deciding = false;
    }
  }

  /** Cancels an active transfer, telling the other side once. */
  async cancelTransfer(offerId: string, options: CallOptions = {}): Promise<void> {
    if (this.closedOrClosing()) {
      throw notRegistered();
    }
    const record = this.records.get(offerId);
    if (record === undefined) {
      throw notFound(offerId);
    }
    if (TERMINAL.has(record.state)) {
      return;
    }
    if (record.state === "hashing") {
      this.endLocal(record, "cancelled", "cancelled");
      this.emit("cancelled", record);
      return;
    }
    if (!ACTIVE.has(record.state)) {
      return;
    }
    if (record.direct !== undefined) {
      await this.cancelDirectTransfer(record, options);
      return;
    }
    this.endLocal(record, "cancelled", "cancelled");
    this.emit("cancelled", record);
    const message = create(FileMessageSchema, {
      offerId,
      kind: {
        case: "result",
        value: create(FileResultSchema, { outcome: "cancelled", reason: "cancelled" }),
      },
    });
    await this.sendNowOrResend(
      record,
      message,
      randomUUID(),
      "result",
      this.now() + this.resume(),
      options,
    );
  }

  /** Ends a direct-copy transfer after telling the peer before closing its socket. */
  private async cancelDirectTransfer(record: Record, options: CallOptions): Promise<void> {
    const direct = record.direct;
    if (direct === undefined) {
      return;
    }
    direct.ending = "cancelled";
    record.channelAbort?.abort();
    record.channelAbort = undefined;
    this.stopChannelLife(record);
    record.state = "cancelled";
    record.reason = "cancelled";
    this.abortParts(record);
    this.emit("cancelled", record);
    direct.abort.abort();
    try {
      if (record.incoming && direct.claimed === "direct" && direct.connFd !== undefined) {
        await sendDirectOutcome(direct, "cancelled", "cancelled").catch(() => undefined);
      }
      const message = create(FileMessageSchema, {
        offerId: record.offerId,
        kind: {
          case: "result",
          value: create(FileResultSchema, { outcome: "cancelled", reason: "cancelled" }),
        },
      });
      await this.sendNowOrResend(
        record,
        message,
        randomUUID(),
        "result",
        this.now() + this.resume(),
        options,
      );
    } finally {
      this.finishRecord(record);
    }
  }

  /** The agent's active and finished transfers, newest finished first. */
  transfers(): TransferList {
    this.pruneFinished();
    const records = [...this.records.values()].sort((left, right) => right.seq - left.seq);
    return {
      incoming: records.filter((record) => record.incoming).map(publicTransfer),
      outgoing: records.filter((record) => !record.incoming).map(publicTransfer),
    };
  }

  /** Waits until every background task the engine started has ended. */
  async waitSettled(): Promise<void> {
    while (this.tasks.size > 0) {
      await Promise.allSettled([...this.tasks]);
    }
  }

  /** Tells the other side within the bound, then stops the background work. */
  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closePromise = this.finishClose();
    return this.closePromise;
  }

  private async finishClose(): Promise<void> {
    this.closing = true;
    // Stop the channels first, so a publication in progress can finish before
    // any result is sent and a channel that was still running ends first.
    const active = [...this.records.values()].filter((record) => ACTIVE.has(record.state));
    for (const record of this.records.values()) {
      record.channelAbort?.abort();
      if (record.direct !== undefined) {
        cleanupDirect(record.direct);
      }
      this.stopChannelLife(record);
    }
    if (this.channelRuns.size > 0) {
      await withTimeout(Promise.allSettled([...this.channelRuns]), CLOSE_TIMEOUT_MS);
    }
    const sends: Promise<void>[] = [];
    for (const record of [...this.records.values()]) {
      if (record.incoming && record.state === "offered") {
        sends.push(
          this.bestEffort(
            record.peer,
            create(FileMessageSchema, {
              offerId: record.offerId,
              kind: { case: "decline", value: create(FileDeclineSchema, { reason: "receiver_gone" }) },
            }),
          ),
        );
        continue;
      }
      // Tell cancelled only for a transfer that was active when the close began
      // and did not already end completed, failed or expired.
      const cancel = active.includes(record) && (record.state === "cancelled" || ACTIVE.has(record.state));
      if (!cancel) {
        continue;
      }
      sends.push(
        this.bestEffort(
          record.peer,
          create(FileMessageSchema, {
            offerId: record.offerId,
            kind: {
              case: "result",
              value: create(FileResultSchema, { outcome: "cancelled", reason: "cancelled" }),
            },
          }),
        ),
      );
    }
    if (sends.length > 0) {
      await withTimeout(Promise.allSettled(sends), CLOSE_TIMEOUT_MS);
    }
    for (const record of this.records.values()) {
      this.finishRecord(record);
    }
    this.closed = true;
    this.stop.abort();
    await this.waitSettled();
  }

  // -- delivery handling --------------------------------------------------

  /**
   * Acts on one file delivery and returns the answer to send once the
   * delivery has been reported.
   */
  async deliverFile(
    delivery: IncomingDelivery,
    signal: AbortSignal,
  ): Promise<FileAnswer | undefined> {
    if (signal.aborted) {
      return undefined;
    }
    const message = delivery.file;
    if (message === undefined || message.kind.case === undefined) {
      return undefined;
    }
    if (this.closedOrClosing()) {
      if (message.kind.case === "offer") {
        return this.declineAnswer(
          delivery.senderUniqueAddress ?? "",
          message.offerId,
          "receiver_gone",
          true,
        );
      }
      return undefined;
    }
    switch (message.kind.case) {
      case "offer":
        return this.handleOffer(delivery, message, message.kind.value, signal);
      case "accept":
        return this.handleAccept(delivery, message);
      case "decline":
        return this.handleDecline(message);
      case "content":
        return this.handleContent(message);
      case "result":
        return this.handleResult(message);
      default:
        return undefined;
    }
  }

  private async handleOffer(
    delivery: IncomingDelivery,
    message: FileMessage,
    offer: ProtoFileOffer,
    signal: AbortSignal,
  ): Promise<FileAnswer | undefined> {
    const sender = delivery.senderUniqueAddress ?? "";
    const failed = checkOffer(message, fingerprint(sender));
    if (failed !== undefined) {
      if (!validOfferId(message.offerId)) {
        return undefined;
      }
      return this.declineAnswer(sender, message.offerId, "invalid_argument");
    }
    if (this.records.has(message.offerId)) {
      return this.declineAnswer(sender, message.offerId, "invalid_argument");
    }
    let policy: Policy;
    try {
      policy = await this.getPolicy({ signal });
      if (this.closedOrClosing()) {
        return this.declineAnswer(sender, message.offerId, "receiver_gone", true);
      }
    } catch {
      if (this.closedOrClosing()) {
        return this.declineAnswer(sender, message.offerId, "receiver_gone", true);
      }
      this.recordDeclined(delivery, message.offerId, offer, "policy_unavailable");
      return this.declineAnswer(sender, message.offerId, "policy_unavailable");
    }
    if (delivery.senderAllowed !== true) {
      return this.declineAnswer(sender, message.offerId, "sender_not_allowed");
    }
    if (this.files === undefined) {
      return this.declineAnswer(sender, message.offerId, "not_supported");
    }
    let directory: ReceiveDir;
    try {
      directory = openReceiveDir(
        policy,
        this.host.workDir,
        false,
        (kind, detail) => {
          void this.host.securityEvent(kind, detail, "");
        },
        this.receiveDirOptions(),
      );
    } catch {
      this.recordDeclined(delivery, message.offerId, offer, "write_refused");
      return this.declineAnswer(sender, message.offerId, "write_refused");
    }
    const receiveDir = directory.path;
    try {
      const reservation = directory.reserve(Number(offer.size), policy);
      reservation.release();
    } catch (error) {
      directory.close();
      let reason: string;
      if (error instanceof QuotaError) {
        reason = "quota";
      } else if (error instanceof NoSpaceError) {
        reason = error.limit.includes("receive_quota_mib") ? "quota" : "no_space";
      } else {
        reason = "write_refused";
      }
      this.recordDeclined(delivery, message.offerId, offer, reason);
      return this.declineAnswer(sender, message.offerId, reason);
    }
    directory.close();
    if (!this.hasFileHandler) {
      return this.declineAnswer(sender, message.offerId, "not_supported");
    }
    let lifetime = policy.offerLifetime;
    if (offer.expiresInMs > 0n) {
      lifetime = Math.min(lifetime, Number(offer.expiresInMs));
    }
    const record: Record = {
      offerId: message.offerId,
      peer: sender,
      incoming: true,
      token: new Uint8Array(0),
      name: offer.name,
      sha256: offer.sha256,
      size: Number(offer.size),
      bytes: 0,
      state: "offered",
      delivery: offer.delivery === "channel" ? "channel" : "inline",
      reason: "",
      localPath: "",
      securityWarning: false,
      declineNote: "",
      expiresText: expiryText(lifetime, this.now()),
      receiveDir,
      contentSent: false,
      offerSent: false,
      messageId: "",
      offer,
      seq: 0,
    };
    record.seq = ++this.seq;
    this.records.set(record.offerId, record);
    this.emit("offered", record);
    this.startTimer(lifetime, () => {
      if (record.state === "offered") {
        void this.expire(record, true);
      }
    });
    return undefined;
  }

  private handleAccept(delivery: IncomingDelivery, message: FileMessage): FileAnswer | undefined {
    if (message.kind.case !== "accept") {
      return undefined;
    }
    const record = this.records.get(message.offerId);
    if (record === undefined || record.incoming || record.state !== "offered") {
      return undefined;
    }
    this.reportOfferSent(record);
    const accept = message.kind.value;
    record.token = new Uint8Array(accept.token);
    // The accept delivery names the receiving agent by its unique address
    // with its Broker's full fingerprint, the form the Broker holds for the
    // offer, so later messages and the Transfer stream use it.
    const peer = delivery.senderUniqueAddress ?? "";
    if (peer !== "") {
      record.peer = peer;
    }
    record.state = "accepted";
    if (record.delivery === "channel") {
      if (accept.localDirectCopy !== undefined) {
        const direct = createSenderDirectState(
          accept.localDirectCopy.socketPath,
          new Uint8Array(accept.localDirectCopy.token),
        );
        if (direct !== undefined) {
          record.direct = direct;
          record.acceptKey = new Uint8Array(accept.key);
          this.emit("accepted", record);
          this.startDirectSend(record);
          return undefined;
        }
      }
      const senderKey = record.senderKey;
      let secret: Uint8Array;
      try {
        if (senderKey === undefined) {
          throw new Error("the sender has no key pair");
        }
        secret = agreeSecret(senderKey.privateKey, accept.key);
      } catch {
        this.failOutgoing(record, "protocol_error");
        void this.tellResult(record, "failed", "protocol_error", false);
        return undefined;
      }
      this.emit("accepted", record);
      this.startChannelSend(record, secret);
      return undefined;
    }
    this.emit("accepted", record);
    // An accepted transfer without verified progress ends failed within the
    // resume window counted from the accept.
    this.startTimer(this.resume(), () => {
      if (record.state === "accepted" || record.state === "transferring") {
        this.failOutgoing(record, "connection_lost");
        void this.tellResult(record, "failed", "connection_lost", false);
      }
    });
    return () => {
      void this.sendContent(record).catch((error: unknown) => {
        this.host.logger.warn("sending file content failed", { error });
      });
    };
  }

  private async sendContent(record: Record): Promise<void> {
    const source = record.source;
    const offer = record.offer;
    if (source === undefined || offer === undefined) {
      return;
    }
    try {
      source.unchanged();
    } catch {
      // A file that cannot be checked or read changed after its offer.
      this.failOutgoing(record, "source_changed");
      await this.tellResult(record, "failed", "source_changed", false);
      return;
    }
    const message = create(FileMessageSchema, {
      offerId: record.offerId,
      kind: {
        case: "content",
        value: create(FileContentSchema, {
          token: record.token,
          raw: source.inline(),
          name: offer.name,
          mediaType: offer.mediaType,
        }),
      },
    });
    record.messageId = randomUUID();
    await this.sendNowOrResend(
      record,
      message,
      record.messageId,
      "content",
      this.now() + this.resume(),
    );
    if (record.state === "accepted") {
      record.state = "transferring";
      record.bytes = record.size;
      record.contentSent = true;
    }
  }

  private handleDecline(message: FileMessage): FileAnswer | undefined {
    if (message.kind.case !== "decline") {
      return undefined;
    }
    const record = this.records.get(message.offerId);
    if (record === undefined || record.incoming || record.state !== "offered") {
      return undefined;
    }
    if (!checkReply(message)) {
      return undefined;
    }
    this.reportOfferSent(record);
    const decline = message.kind.value;
    this.finishRecord(record);
    record.state = "declined";
    record.reason = decline.reason;
    record.declineNote = decline.note;
    this.emit("declined", record);
    return undefined;
  }

  private async handleContent(message: FileMessage): Promise<FileAnswer | undefined> {
    if (message.kind.case !== "content") {
      return undefined;
    }
    const record = this.records.get(message.offerId);
    if (record === undefined || !record.incoming) {
      return undefined;
    }
    const content = message.kind.value;
    const token = new Uint8Array(content.token);
    if (TERMINAL.has(record.state)) {
      if (record.state === "completed" && record.completed !== undefined) {
        const same =
          tokenEqual(record.token, token) &&
          content.raw.length === record.size &&
          sha256(content.raw) === record.sha256;
        if (same) {
          return this.resultAnswer(
            record,
            record.completed.outcome,
            record.completed.reason,
            record.completed.security,
          );
        }
        // The reported result is answered to a used token, but content that
        // differs from the completed file is a repeated rejection.
        return this.resultAnswer(record, "failed", "token_rejected", true);
      }
      return undefined;
    }
    if (record.part === undefined || !tokenEqual(record.token, token)) {
      await this.failIncoming(record, "token_rejected", AuditEventKind.FILE_TOKEN_REJECTED);
      return this.resultAnswer(record, "failed", "token_rejected", true);
    }
    if (content.raw.length !== record.size) {
      await this.failIncoming(record, "size_mismatch", AuditEventKind.FILE_CONTENT_MISMATCH);
      return this.resultAnswer(record, "failed", "size_mismatch", true);
    }
    let path: string;
    try {
      record.part.writeAt(0, content.raw);
      path = record.part.finish(record.sha256);
    } catch (error) {
      if (error instanceof SizeMismatchError) {
        await this.failIncoming(record, "size_mismatch", AuditEventKind.FILE_CONTENT_MISMATCH);
        return this.resultAnswer(record, "failed", "size_mismatch", true);
      }
      if (error instanceof ChecksumMismatchError) {
        await this.failIncoming(record, "checksum_mismatch", AuditEventKind.FILE_CONTENT_MISMATCH);
        return this.resultAnswer(record, "failed", "checksum_mismatch", true);
      }
      const reason = error instanceof NoSpaceError ? "no_space" : "write_failed";
      await this.failIncoming(record, reason, undefined, false);
      return this.resultAnswer(record, "failed", reason, false);
    }
    record.part = undefined;
    record.directory?.close();
    record.directory = undefined;
    record.state = "completed";
    record.bytes = record.size;
    record.localPath = path;
    record.completed = { outcome: "completed", reason: "", security: false };
    this.emit("received", record);
    return this.resultAnswer(record, "completed", "", false);
  }

  private handleResult(message: FileMessage): FileAnswer | undefined {
    if (message.kind.case !== "result") {
      return undefined;
    }
    const record = this.records.get(message.offerId);
    if (record === undefined) {
      return undefined;
    }
    if (!checkReply(message)) {
      return undefined;
    }
    const result = message.kind.value;
    if (record.state === "offered") {
      // An offered transfer may only be cancelled by a result; every other
      // outcome waits for the accept.
      if (result.outcome !== "cancelled") {
        return undefined;
      }
    } else if (record.state !== "accepted" && record.state !== "transferring") {
      return undefined;
    }
    if (record.incoming && result.outcome === "completed") {
      // The receiver publishes its own completed file and ignores this result.
      return undefined;
    }
    switch (result.outcome) {
      case "completed":
        this.finishRecord(record);
        record.state = "completed";
        record.bytes = Number(result.bytes) || record.size;
        this.emit("completed", record);
        break;
      case "failed":
        this.finishRecord(record);
        record.state = "failed";
        record.reason = result.reason;
        record.securityWarning = SECURITY_REASONS.has(result.reason);
        this.emit("failed", record);
        break;
      case "cancelled":
        this.endLocal(record, "cancelled", "cancelled");
        this.emit("cancelled", record);
        break;
      case "expired":
        this.endLocal(record, "expired", "expired");
        this.emit("expired", record);
        break;
      default:
        break;
    }
    return undefined;
  }

  // -- transitions --------------------------------------------------------

  private reportOfferSent(record: Record): void {
    if (record.offerSent) {
      return;
    }
    record.offerSent = true;
    this.emit("offer_sent", record);
  }

  private async hashAndSend(record: Record, policy: Policy): Promise<void> {
    const source = record.source;
    if (source === undefined) {
      return;
    }
    try {
      await source.hash(this.waitSignal);
    } catch (error) {
      if (this.closedOrClosing() || this.waitSignal.aborted) {
        return;
      }
      // A file that cannot be read changed after its offer.
      this.failOutgoing(record, "source_changed");
      this.host.logger.warn("file could not be hashed", { error });
      return;
    }
    if (record.state !== "hashing" || this.closedOrClosing()) {
      return;
    }
    const offer = source.offer();
    if (offer.delivery === "channel") {
      // The offer carries the sender's ephemeral public key; the shared secret
      // waits for the accept's receiver key.
      const pair = ephemeralKeyPair();
      record.senderKey = pair;
      offer.key = pair.publicKey;
    }
    offer.expiresInMs = BigInt(Math.max(0, Math.floor(policy.offerLifetime)));
    record.offer = offer;
    record.delivery = offer.delivery === "channel" ? "channel" : "inline";
    record.name = offer.name;
    record.sha256 = offer.sha256;
    record.size = Number(offer.size);
    record.bytes = 0;
    record.expiresText = expiryText(policy.offerLifetime, this.now());
    record.messageId = randomUUID();
    const message = create(FileMessageSchema, {
      offerId: record.offerId,
      kind: { case: "offer", value: offer },
    });
    // The offer is recorded as offered before it is sent, so an accept that
    // arrives before the send returns finds it.
    record.state = "offered";
    const deadline = this.now() + policy.offerLifetime;
    this.startTimer(policy.offerLifetime, () => {
      if (record.state === "offered") {
        void this.expire(record, true);
      }
    });
    const error = await this.attempt(record, message, record.messageId);
    if (record.state !== "offered") {
      return;
    }
    if (error !== undefined && !retryable(error)) {
      await this.definite(record, error, "offer");
      return;
    }
    if (this.closedOrClosing()) {
      return;
    }
    this.reportOfferSent(record);
    if (error !== undefined) {
      this.spawn(() =>
        this.deliver(record, message, record.messageId, "offer", deadline, true).then(
          () => undefined,
        ),
      );
    }
  }

  private async attempt(
    record: Record,
    message: FileMessage,
    messageId: string,
    options?: CallOptions,
  ): Promise<unknown> {
    try {
      await this.sendFileMessage(record.peer, message, messageId, options);
      return undefined;
    } catch (error) {
      return brokerErrorFrom(error);
    }
  }

  private async deliver(
    record: Record,
    message: FileMessage,
    messageId: string,
    kind: string,
    deadline: number,
    firstSleep = false,
  ): Promise<boolean> {
    let wait = RESEND_BASE_MS;
    for (;;) {
      if (this.closedOrClosing()) {
        return false;
      }
      if (kind === "offer" && record.state !== "hashing" && record.state !== "offered") {
        return true;
      }
      if (
        (kind === "accept" || kind === "content") &&
        record.state !== "accepted" &&
        record.state !== "transferring"
      ) {
        return false;
      }
      if (firstSleep) {
        firstSleep = false;
        if (this.now() + wait > deadline) {
          await this.giveUp(record, kind);
          return false;
        }
        try {
          await delay(wait, this.waitSignal);
        } catch {
          return false;
        }
        wait = Math.min(wait * 2, RESEND_CAP_MS);
      }
      const error = await this.attempt(record, message, messageId);
      if (error === undefined) {
        return true;
      }
      if (kind === "offer" && record.state !== "hashing" && record.state !== "offered") {
        return true;
      }
      if (
        (kind === "accept" || kind === "content") &&
        record.state !== "accepted" &&
        record.state !== "transferring"
      ) {
        return false;
      }
      if (!retryable(error)) {
        await this.definite(record, error, kind);
        return false;
      }
      if (this.now() + wait > deadline) {
        await this.giveUp(record, kind);
        return false;
      }
      try {
        await delay(wait, this.waitSignal);
      } catch {
        return false;
      }
      wait = Math.min(wait * 2, RESEND_CAP_MS);
    }
  }

  private async sendNowOrResend(
    record: Record,
    message: FileMessage,
    messageId: string,
    kind: string,
    deadline: number,
    options?: CallOptions,
  ): Promise<void> {
    if (options?.signal?.aborted) {
      throw options.signal.reason;
    }
    if (options?.timeoutMs !== undefined && options.timeoutMs <= 0) {
      throw timeoutError("the timeout ended before the request was written");
    }
    const error = await this.attempt(record, message, messageId, options);
    if (error === undefined) {
      return;
    }
    const interrupted =
      options?.signal?.aborted === true ||
      (options?.timeoutMs !== undefined &&
        error instanceof ConnectError &&
        (error.code === ConnectCode.DeadlineExceeded || error.code === ConnectCode.Canceled));
    if (interrupted) {
      // The request may have been written; keep trying in the background under
      // the transfer's own lifetime.
      this.spawn(() =>
        this.deliver(record, message, messageId, kind, deadline, true).then(() => undefined),
      );
      throw options?.signal?.aborted === true
        ? options.signal.reason
        : error;
    }
    if (retryable(error)) {
      this.spawn(() => this.deliver(record, message, messageId, kind, deadline, true).then(() => undefined));
      return;
    }
    await this.definite(record, error, kind);
  }

  private async resendBestEffort(
    to: string,
    message: FileMessage,
    messageId: string,
    deadline: number,
  ): Promise<void> {
    let wait = RESEND_BASE_MS;
    for (;;) {
      if (this.closedOrClosing() || this.now() + wait > deadline) {
        return;
      }
      try {
        await delay(wait, this.waitSignal);
      } catch {
        return;
      }
      try {
        await this.sendFileMessage(to, message, messageId);
        return;
      } catch (error) {
        if (!retryable(brokerErrorFrom(error))) {
          this.host.logger.warn("file answer could not be sent", { error });
          return;
        }
      }
      wait = Math.min(wait * 2, RESEND_CAP_MS);
    }
  }

  private async definite(record: Record, error: unknown, kind: string): Promise<void> {
    if (TERMINAL.has(record.state)) {
      return;
    }
    if (kind === "offer" && record.state !== "offered" && record.state !== "hashing") {
      return;
    }
    const mapped = brokerErrorFrom(error);
    if (kind === "offer" && mapped instanceof BusyError) {
      this.finishRecord(record);
      record.state = "declined";
      record.reason = "busy";
      this.emit("declined", record);
      return;
    }
    if (kind === "offer" || kind === "accept" || kind === "decision") {
      await this.expire(record, false);
      return;
    }
    const changed = !TERMINAL.has(record.state);
    this.failOutgoing(record, "connection_lost");
    if (changed && kind === "content") {
      await this.tellResult(record, "failed", "connection_lost", false);
    }
  }

  private async giveUp(record: Record, kind: string): Promise<void> {
    if (TERMINAL.has(record.state)) {
      return;
    }
    if (kind === "offer" && record.state !== "offered" && record.state !== "hashing") {
      return;
    }
    if (kind === "offer" || kind === "accept" || kind === "decision") {
      await this.expire(record, false);
      return;
    }
    const changed = !TERMINAL.has(record.state);
    this.failOutgoing(record, "connection_lost");
    if (changed && kind === "content") {
      await this.tellResult(record, "failed", "connection_lost", false);
    }
  }

  private async expire(record: Record, tell: boolean): Promise<void> {
    const wasOffered = record.state === "offered";
    if (TERMINAL.has(record.state)) {
      return;
    }
    const direct = record.direct;
    if (direct !== undefined && !wasOffered) {
      direct.ending = "expired";
      record.channelAbort?.abort();
      record.channelAbort = undefined;
      this.stopChannelLife(record);
      record.state = "expired";
      record.reason = "expired";
      this.abortParts(record);
      this.emit("expired", record);
      direct.abort.abort();
      try {
        if (record.incoming && direct.claimed === "direct" && direct.connFd !== undefined) {
          await sendDirectOutcome(direct, "expired", "expired").catch(() => undefined);
        }
        if (tell) {
          const message = create(FileMessageSchema, {
            offerId: record.offerId,
            kind: {
              case: "result",
              value: create(FileResultSchema, { outcome: "expired", reason: "expired" }),
            },
          });
          try {
            await this.sendFileMessage(record.peer, message, randomUUID());
          } catch (error) {
            this.host.logger.warn("expiry could not be sent", { error });
          }
        }
      } finally {
        this.finishRecord(record);
      }
      return;
    }
    this.finishRecord(record);
    record.state = "expired";
    record.reason = "expired";
    this.emit("expired", record);
    if (!tell) {
      return;
    }
    if (record.incoming && wasOffered) {
      // The receiver declines an unanswered offer that expired.
      const message = create(FileMessageSchema, {
        offerId: record.offerId,
        kind: { case: "decline", value: create(FileDeclineSchema, { reason: "expired" }) },
      });
      try {
        await this.sendFileMessage(record.peer, message, randomUUID());
      } catch (error) {
        this.host.logger.warn("expiry could not be sent", { error });
      }
      return;
    }
    if (!wasOffered) {
      // An accepted transfer's expiry is told with a result; a sender's own
      // pending offer expiry tells nothing.
      const message = create(FileMessageSchema, {
        offerId: record.offerId,
        kind: {
          case: "result",
          value: create(FileResultSchema, { outcome: "expired", reason: "expired" }),
        },
      });
      try {
        await this.sendFileMessage(record.peer, message, randomUUID());
      } catch (error) {
        this.host.logger.warn("expiry could not be sent", { error });
      }
    }
  }

  private failOutgoing(record: Record, reason: string): void {
    if (TERMINAL.has(record.state)) {
      return;
    }
    this.finishRecord(record);
    record.state = "failed";
    record.reason = reason;
    record.securityWarning = SECURITY_REASONS.has(reason);
    this.emit("failed", record);
  }

  private async failIncoming(
    record: Record,
    reason: string,
    audit: AuditEventKind | undefined,
    security?: boolean,
  ): Promise<void> {
    if (TERMINAL.has(record.state)) {
      return;
    }
    this.finishRecord(record);
    record.state = "failed";
    record.reason = reason;
    record.securityWarning = security ?? SECURITY_REASONS.has(reason);
    if (audit !== undefined) {
      await this.host.securityEvent(audit, "", record.offerId);
    }
    this.emit("failed", record);
  }

  private endLocal(record: Record, state: TransferState, reason: string): void {
    this.finishRecord(record);
    record.state = state;
    record.reason = reason;
  }

  // -- direct copy --------------------------------------------------------

  private startDirectRecv(record: Record): void {
    const direct = record.direct;
    const part = record.part;
    if (direct === undefined || part === undefined || record.offer === undefined) {
      return;
    }
    this.startChannelLife(record);
    const signal = AbortSignal.any([direct.abort.signal, this.waitSignal]);
    const run = this.spawn(async () => {
      const outcome = await runDirectReceiver({
        offerId: record.offerId,
        offer: record.offer!,
        size: record.size,
        sha256: record.sha256,
        direct,
        signal,
        now: () => this.now(),
        verified: () => part.verified,
        writeAt: (offset, data) => {
          part.writeAt(offset, data);
        },
        finish: () => part.finish(record.sha256),
        report: (kind) => {
          record.securityReport = this.host.securityEvent(
            kind === "token_rejected"
              ? AuditEventKind.FILE_TOKEN_REJECTED
              : AuditEventKind.FILE_CONTENT_MISMATCH,
            "",
            record.offerId,
          );
        },
        reportProgress: async (offset) => {
          const local = this.host.local();
          if (local === undefined) {
            throw new ConnectError("the agent is not registered", ConnectCode.Unavailable);
          }
          await local.reportFileProgress(
            {
              agentId: this.host.agentId(),
              offerId: record.offerId,
              verifiedOffset: BigInt(offset),
            },
            { signal },
          );
        },
        claimDirect: () => this.claimDirectPath(record),
        onTransferring: () => {
          if (record.state === "accepted") {
            record.state = "transferring";
          }
        },
        onProgress: (verifiedBytes) => {
          this.markChannelProgress(record);
          if (!TERMINAL.has(record.state)) {
            record.bytes = verifiedBytes;
          }
        },
      });
      await this.finishDirectRecv(record, outcome);
    });
    this.channelRuns.add(run);
    void run.finally(() => this.channelRuns.delete(run));
  }

  private startDirectSend(record: Record): void {
    const direct = record.direct;
    const source = record.source;
    if (direct === undefined || source === undefined) {
      return;
    }
    this.startChannelLife(record);
    const signal = AbortSignal.any([direct.abort.signal, this.waitSignal]);
    const run = this.spawn(async () => {
      let outcome: DirectSendOutcome;
      if (direct.token.length !== 32 || direct.socketPath === "") {
        outcome = { state: "fallback" };
      } else {
        outcome = await runDirectSender({
          offerId: record.offerId,
          size: record.size,
          direct,
          source,
          signal,
          onTransferring: () => {
            if (record.state === "accepted") {
              record.state = "transferring";
            }
          },
          onProgress: (acknowledged) => {
            if (acknowledged >= record.size) {
              direct.full = true;
              record.resumeTimer?.cancel();
              record.resumeTimer = undefined;
            } else {
              this.markChannelProgress(record);
            }
            if (!TERMINAL.has(record.state)) {
              record.bytes = Math.min(acknowledged, record.size);
            }
          },
        });
      }
      await this.finishDirectSend(record, outcome);
    });
    this.channelRuns.add(run);
    void run.finally(() => this.channelRuns.delete(run));
  }

  private async finishDirectRecv(record: Record, outcome: DirectRecvOutcome): Promise<void> {
    if (TERMINAL.has(record.state) || record.direct?.claimed === "sealed") {
      return;
    }
    switch (outcome.state) {
      case "completed":
        this.completeDirectRecv(record, outcome.localPath);
        this.finishRecord(record);
        return;
      case "failed": {
        const report = record.securityReport;
        record.securityReport = undefined;
        await this.failIncoming(record, outcome.reason, undefined, outcome.security);
        await report;
        if (outcome.silent !== true) {
          void this.tellResult(record, "failed", outcome.reason, outcome.security);
        }
        return;
      }
      case "cancelled":
        this.endLocal(record, "cancelled", "cancelled");
        this.emit("cancelled", record);
        return;
      case "expired":
        this.endLocal(record, "expired", "expired");
        this.emit("expired", record);
        return;
      case "stopped":
        if (!TERMINAL.has(record.state)) {
          this.endLocal(record, "cancelled", "cancelled");
          this.emit("cancelled", record);
        }
        return;
    }
  }

  private completeDirectRecv(record: Record, localPath: string): void {
    if (TERMINAL.has(record.state)) {
      return;
    }
    record.part = undefined;
    record.directory?.close();
    record.directory = undefined;
    this.stopChannelLife(record);
    record.senderKey = undefined;
    record.receiverKey = undefined;
    record.state = "completed";
    record.bytes = record.size;
    record.localPath = localPath;
    record.completed = { outcome: "completed", reason: "", security: false };
    this.emit("received", record);
    void this.tellResult(record, "completed", "", false);
  }

  private async finishDirectSend(record: Record, outcome: DirectSendOutcome): Promise<void> {
    if (outcome.state === "fallback") {
      if (record.direct !== undefined) {
        cleanupDirect(record.direct);
        record.direct = undefined;
      }
      if (this.closedOrClosing()) {
        if (!TERMINAL.has(record.state)) {
          this.endLocal(record, "cancelled", "cancelled");
          this.emit("cancelled", record);
        }
        return;
      }
      if (TERMINAL.has(record.state)) {
        return;
      }
      const senderKey = record.senderKey;
      const acceptKey = record.acceptKey;
      record.acceptKey = undefined;
      let secret: Uint8Array;
      try {
        if (senderKey === undefined || acceptKey === undefined) {
          throw new Error("the sender has no key pair");
        }
        secret = agreeSecret(senderKey.privateKey, acceptKey);
      } catch {
        this.failOutgoing(record, "protocol_error");
        void this.tellResult(record, "failed", "protocol_error", false);
        return;
      }
      this.startChannelSend(record, secret);
      return;
    }
    if (TERMINAL.has(record.state)) {
      return;
    }
    switch (outcome.state) {
      case "completed":
        this.finishRecord(record);
        record.state = "completed";
        record.bytes = outcome.bytes;
        this.emit("completed", record);
        return;
      case "failed":
        this.failOutgoing(record, outcome.reason);
        return;
      case "cancelled":
        this.endLocal(record, "cancelled", "cancelled");
        this.emit("cancelled", record);
        return;
      case "expired":
        this.endLocal(record, "expired", "expired");
        this.emit("expired", record);
        return;
    }
  }

  private claimDirectPath(record: Record): boolean {
    const direct = record.direct;
    if (direct === undefined) {
      return true;
    }
    if (direct.claimed !== undefined && direct.claimed !== "direct") {
      return false;
    }
    direct.claimed = "direct";
    closeDirectListener(direct);
    record.channelAbort?.abort();
    if (record.state === "accepted") {
      record.state = "transferring";
    }
    return true;
  }

  private claimSealedPath(record: Record): boolean {
    const direct = record.direct;
    if (direct !== undefined) {
      if (direct.claimed === "direct") {
        return false;
      }
      if (direct.claimed === undefined) {
        direct.claimed = "sealed";
        direct.abort.abort();
        closeDirectListener(direct);
        closeDirectConnection(direct);
      }
    }
    if (record.state === "accepted") {
      record.state = "transferring";
    }
    return true;
  }

  // -- channel transfers --------------------------------------------------

  private startChannelSend(record: Record, secret: Uint8Array): void {
    const source = record.source;
    if (source === undefined) {
      this.failOutgoing(record, "protocol_error");
      void this.tellResult(record, "failed", "protocol_error", false);
      return;
    }
    this.startChannelLife(record);
    const controller = new AbortController();
    record.channelAbort = controller;
    const signal = AbortSignal.any([controller.signal, this.waitSignal]);
    const run = this.spawn(async () => {
      const outcome = await runSender({
        offerId: record.offerId,
        peer: record.peer,
        size: record.size,
        token: record.token,
        secret,
        open: this.opener,
        signal,
        readBlock: (offset, buffer) => source.readBlock(offset, buffer),
        unchanged: () => {
          try {
            source.unchanged();
            return true;
          } catch {
            return false;
          }
        },
        now: () => this.now(),
        resumeWindowMs: this.resume(),
        stallTimeoutMs: this.stall(),
        onTransferring: () => {
          if (record.state === "accepted") {
            record.state = "transferring";
          }
        },
        onProgress: (acknowledged) => {
          this.markChannelProgress(record);
          if (!TERMINAL.has(record.state)) {
            record.bytes = Math.min(acknowledged, record.size);
          }
        },
      });
      this.finishChannelSend(record, outcome);
    });
    this.channelRuns.add(run);
    void run.finally(() => this.channelRuns.delete(run));
  }

  private finishChannelSend(record: Record, outcome: ChannelOutcome): void {
    if (TERMINAL.has(record.state)) {
      return;
    }
    switch (outcome.state) {
      case "completed":
        this.finishRecord(record);
        record.state = "completed";
        record.bytes = record.size;
        this.emit("completed", record);
        break;
      case "aborted":
        // The receiver ended it with an Abort; a result of its own reason would
        // not come from this side, so none is sent.
        record.securityWarning = SECURITY_REASONS.has(outcome.reason);
        this.failOutgoing(record, outcome.reason);
        break;
      case "failed":
        this.failOutgoing(record, outcome.reason);
        void this.tellResult(record, "failed", outcome.reason, false);
        break;
      case "cancelled":
        this.endLocal(record, "cancelled", "cancelled");
        this.emit("cancelled", record);
        break;
      case "expired":
        this.endLocal(record, "expired", "expired");
        this.emit("expired", record);
        break;
    }
  }

  private startChannelRecv(record: Record): void {
    const part = record.part;
    const senderPublic = record.offer?.key;
    if (
      part === undefined ||
      record.receiverKey === undefined ||
      senderPublic === undefined ||
      senderPublic.length !== 32
    ) {
      void this.failIncoming(record, "protocol_error", undefined, false);
      return;
    }
    this.startChannelLife(record);
    const controller = new AbortController();
    record.channelAbort = controller;
    const signal = AbortSignal.any([controller.signal, this.waitSignal]);
    const run = this.spawn(async () => {
      const outcome = await runReceiver({
        offerId: record.offerId,
        peer: record.peer,
        size: record.size,
        sha256: record.sha256,
        token: record.token,
        privateKey: record.receiverKey!.privateKey,
        senderPublic,
        open: this.opener,
        signal,
        now: () => this.now(),
        resumeWindowMs: this.resume(),
        stallTimeoutMs: this.stall(),
        partAvailable: () => record.part !== undefined,
        verified: () => part.verified,
        writeAt: (offset, data) => {
          part.writeAt(offset, data);
        },
        finish: () => part.finish(record.sha256),
        report: (kind) => {
          record.securityReport = this.host.securityEvent(
            kind === "token_rejected"
              ? AuditEventKind.FILE_TOKEN_REJECTED
              : AuditEventKind.FILE_CONTENT_MISMATCH,
            "",
            record.offerId,
          );
        },
        claimSealed: () => this.claimSealedPath(record),
        reportProgress: async (offset) => {
          const local = this.host.local();
          if (local === undefined) {
            throw new ConnectError("the agent is not registered", ConnectCode.Unavailable);
          }
          await local.reportFileProgress(
            {
              agentId: this.host.agentId(),
              offerId: record.offerId,
              verifiedOffset: BigInt(offset),
            },
            { signal },
          );
        },
        onTransferring: () => {
          if (record.state === "accepted") {
            record.state = "transferring";
          }
        },
        onProgress: (verifiedBytes) => {
          this.markChannelProgress(record);
          if (!TERMINAL.has(record.state)) {
            record.bytes = verifiedBytes;
          }
        },
        onCompleted: (localPath) => {
          this.completeChannelRecv(record, localPath);
        },
      });
      await this.finishChannelRecv(record, outcome);
    });
    this.channelRuns.add(run);
    void run.finally(() => this.channelRuns.delete(run));
  }

  /**
   * Schedules an accepted channel transfer's total lifetime and its resume
   * window, the latter restarted by each verified progress.
   */
  private startChannelLife(record: Record): void {
    this.stopChannelLife(record);
    this.armResumeTimer(record);
    const totalMs = Math.floor(record.size / BLOCK_SIZE) * 1000 + this.resume();
    record.totalTimer = this.schedule(totalMs, () => {
      if (TERMINAL.has(record.state) || this.closedOrClosing()) {
        return;
      }
      record.channelAbort?.abort();
      record.direct?.abort.abort();
      this.channelLost(record);
    });
  }

  /** Re-arms the resume window from the current time. */
  private markChannelProgress(record: Record): void {
    if (TERMINAL.has(record.state)) {
      return;
    }
    this.armResumeTimer(record);
  }

  private armResumeTimer(record: Record): void {
    record.resumeTimer?.cancel();
    record.resumeTimer = this.schedule(this.resume(), () => {
      if (TERMINAL.has(record.state) || this.closedOrClosing()) {
        return;
      }
      if (record.state === "accepted") {
        // A token nobody presented, or a channel sender with no Ready.
        void this.expire(record, true);
        return;
      }
      record.channelAbort?.abort();
      record.direct?.abort.abort();
      this.channelLost(record);
    });
  }

  private channelLost(record: Record): void {
    if (record.incoming) {
      void this.failIncoming(record, "connection_lost", undefined, false);
    } else {
      this.failOutgoing(record, "connection_lost");
    }
    void this.tellResult(record, "failed", "connection_lost", false);
  }

  private stopChannelLife(record: Record): void {
    record.resumeTimer?.cancel();
    record.resumeTimer = undefined;
    record.totalTimer?.cancel();
    record.totalTimer = undefined;
  }

  /** Runs action after ms, stepping so any positive duration works. */
  private schedule(ms: number, action: () => void): Scheduled {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let remaining = Math.max(0, ms);
    const step = (): void => {
      if (cancelled) {
        return;
      }
      if (remaining <= MAX_TIMEOUT_MS) {
        timer = setTimeout(() => {
          if (!cancelled) {
            action();
          }
        }, remaining);
        return;
      }
      remaining -= MAX_TIMEOUT_MS;
      timer = setTimeout(step, MAX_TIMEOUT_MS);
    };
    step();
    return {
      cancel(): void {
        cancelled = true;
        if (timer !== undefined) {
          clearTimeout(timer);
        }
      },
    };
  }

  /** Ends the incoming transfer completed once its file is published. */
  private completeChannelRecv(record: Record, localPath: string): void {
    if (TERMINAL.has(record.state)) {
      return;
    }
    record.part = undefined;
    record.directory?.close();
    record.directory = undefined;
    this.stopChannelLife(record);
    record.senderKey = undefined;
    record.receiverKey = undefined;
    record.state = "completed";
    record.bytes = record.size;
    record.localPath = localPath;
    record.completed = { outcome: "completed", reason: "", security: false };
    this.emit("received", record);
    void this.tellResult(record, "completed", "", false);
  }

  private async finishChannelRecv(record: Record, outcome: ChannelOutcome): Promise<void> {
    if (record.direct?.claimed === "direct") {
      return;
    }
    if (outcome.state === "completed") {
      this.completeChannelRecv(record, outcome.localPath);
      this.finishRecord(record);
      return;
    }
    if (TERMINAL.has(record.state)) {
      return;
    }
    switch (outcome.state) {
      case "aborted":
        // The sender ended it with an Abort; the receiver sends no result.
        void this.failIncoming(record, outcome.reason, undefined, SECURITY_REASONS.has(outcome.reason));
        break;
      case "failed": {
        const reason = outcome.reason;
        const security = SECURITY_REASONS.has(reason);
        const report = record.securityReport;
        record.securityReport = undefined;
        await this.failIncoming(record, reason, undefined, security);
        await report;
        void this.tellResult(record, "failed", reason, security);
        break;
      }
      case "cancelled":
        this.endLocal(record, "cancelled", "cancelled");
        this.emit("cancelled", record);
        break;
      case "expired":
        this.endLocal(record, "expired", "expired");
        this.emit("expired", record);
        break;
    }
  }

  private stall(): number {
    return this.policy?.stallTimeout ?? 120_000;
  }

  /** Closes the source descriptor, the part file and the receiving directory. */
  private finishRecord(record: Record): void {
    record.channelAbort?.abort();
    record.channelAbort = undefined;
    if (record.direct !== undefined) {
      cleanupDirect(record.direct);
      record.direct = undefined;
    }
    record.acceptKey = undefined;
    this.stopChannelLife(record);
    record.senderKey = undefined;
    record.receiverKey = undefined;
    this.abortParts(record);
    if (record.source !== undefined) {
      record.source.close();
      record.source = undefined;
    }
  }

  private abortParts(record: Record): void {
    if (record.part !== undefined) {
      try {
        record.part.abort();
      } catch {
        // The part file is already gone.
      }
      record.part = undefined;
    }
    if (record.directory !== undefined) {
      record.directory.close();
      record.directory = undefined;
    }
  }

  private recordDeclined(
    delivery: IncomingDelivery,
    offerId: string,
    offer: ProtoFileOffer,
    reason: string,
  ): void {
    if (offerId === "" || this.records.has(offerId)) {
      return;
    }
    const record: Record = {
      offerId,
      peer: delivery.senderUniqueAddress ?? "",
      incoming: true,
      token: new Uint8Array(0),
      name: offer.name,
      sha256: offer.sha256,
      size: Number(offer.size),
      bytes: 0,
      state: "declined",
      delivery: offer.delivery === "channel" ? "channel" : "inline",
      reason,
      localPath: "",
      securityWarning: false,
      declineNote: "",
      expiresText: "",
      receiveDir: "",
      contentSent: false,
      offerSent: false,
      messageId: "",
      offer,
      seq: 0,
    };
    record.seq = ++this.seq;
    this.records.set(record.offerId, record);
    this.emit("declined", record);
  }

  private declineAnswer(
    to: string,
    offerId: string,
    reason: string,
    final = false,
  ): FileAnswer {
    const message = create(FileMessageSchema, {
      offerId,
      kind: { case: "decline", value: create(FileDeclineSchema, { reason }) },
    });
    const messageId = randomUUID();
    const deadline = this.now() + this.lifetime();
    return () => {
      void (async () => {
        try {
          await this.sendFileMessage(to, message, messageId, undefined, final);
        } catch (error) {
          const mapped = brokerErrorFrom(error);
          if (retryable(mapped)) {
            this.spawn(() => this.resendBestEffort(to, message, messageId, deadline));
          } else {
            this.host.logger.warn("decline could not be sent", { error });
          }
        }
      })();
    };
  }

  private resultAnswer(
    record: Record,
    outcome: string,
    reason: string,
    security: boolean,
  ): FileAnswer {
    const message = create(FileMessageSchema, {
      offerId: record.offerId,
      kind: {
        case: "result",
        value: create(FileResultSchema, {
          outcome,
          reason,
          bytes: BigInt(record.bytes),
          securityWarning: security,
        }),
      },
    });
    const messageId = randomUUID();
    return () => {
      void this.sendNowOrResend(
        record,
        message,
        messageId,
        "result",
        this.now() + this.resume(),
      ).catch((error: unknown) => {
        this.host.logger.warn("sending a file result failed", { error });
      });
    };
  }

  /** Sends one failed result to the other side, logging a failure at warn. */
  private async tellResult(
    record: Record,
    outcome: string,
    reason: string,
    security: boolean,
  ): Promise<void> {
    const message = create(FileMessageSchema, {
      offerId: record.offerId,
      kind: {
        case: "result",
        value: create(FileResultSchema, {
          outcome,
          reason,
          bytes: BigInt(record.bytes),
          securityWarning: security,
        }),
      },
    });
    await this.sendNowOrResend(
      record,
      message,
      randomUUID(),
      "result",
      this.now() + this.resume(),
    );
  }

  private async bestEffort(to: string, message: FileMessage): Promise<void> {
    try {
      await this.sendFileMessage(to, message, randomUUID());
    } catch (error) {
      if (this.closedOrClosing()) {
        return;
      }
      this.host.logger.warn("closing message could not be sent", { error });
    }
  }

  // -- helpers ------------------------------------------------------------

  private incoming(offerId: string): Record {
    const record = this.records.get(offerId);
    if (record === undefined || !record.incoming) {
      throw notFound(offerId);
    }
    return record;
  }

  private local(): LocalClient {
    const local = this.host.local();
    if (local === undefined) {
      throw notRegistered();
    }
    return local;
  }

  private async getPolicy(options: CallOptions): Promise<Policy> {
    if (options.signal?.aborted) {
      throw options.signal.reason;
    }
    if (options.timeoutMs !== undefined && options.timeoutMs <= 0) {
      throw timeoutError("the timeout ended before the request was written");
    }
    const local = this.local();
    let answer;
    try {
      answer = await local.getFilePolicy(
        { agentId: this.host.agentId() },
        { signal: options.signal, timeoutMs: options.timeoutMs },
      );
    } catch (error) {
      if (options.signal?.aborted) {
        throw options.signal.reason;
      }
      if (
        options.timeoutMs !== undefined &&
        error instanceof ConnectError &&
        (error.code === ConnectCode.DeadlineExceeded || error.code === ConnectCode.Canceled)
      ) {
        throw error;
      }
      throw invalidArgument(`file policy unavailable: ${causeText(error)}`);
    }
    let policy: Policy;
    try {
      policy = parsePolicy(answer);
    } catch (error) {
      throw invalidArgument(`file policy unavailable: ${causeText(error)}`);
    }
    this.policy = policy;
    return policy;
  }

  private async sendFileMessage(
    to: string,
    message: FileMessage,
    messageId: string,
    options?: CallOptions,
    final = false,
  ): Promise<void> {
    const local = this.host.local();
    if (local === undefined) {
      throw new ConnectError("the agent is not registered", ConnectCode.Unavailable);
    }
    await local.send(
      {
        agentId: this.host.agentId(),
        toAddress: to,
        message: "",
        file: message,
        messageId,
      },
      {
        signal: final
          ? this.host.signal
          : options?.signal === undefined
            ? this.waitSignal
            : AbortSignal.any([options.signal, this.waitSignal]),
        ...(options?.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
      },
    );
  }

  private emit(kind: FileEventKind, record: Record): void {
    if (this.closedOrClosing()) {
      return;
    }
    const becameFinished = TERMINAL.has(record.state) && record.finishedAt === undefined;
    if (becameFinished) {
      record.finishedAt = this.now();
    }
    const transfer = publicTransfer(record);
    const notice = fileNotice(kind, transfer, noticeSource(record), this.noticeLocal(record));
    this.host.fileEvent(kind, transfer, notice);
    if (becameFinished) {
      this.pruneFinished();
    }
  }

  private noticeLocal(record: Record): NoticeLocal {
    return {
      receiveDir: record.receiveDir,
      path: record.localPath,
      mode: record.localPath === "" ? 0 : 0o600,
      checked: record.localPath !== "",
      tools: this.tools,
    };
  }

  private startTimer(ms: number, action: () => void): void {
    this.spawn(async () => {
      try {
        await delay(ms, this.waitSignal);
      } catch {
        return;
      }
      if (this.closedOrClosing()) {
        return;
      }
      action();
    });
  }

  private spawn(task: () => Promise<void>): Promise<void> {
    const running = task().catch((error: unknown) => {
      if (!this.closedOrClosing()) {
        this.host.logger.warn("a file transfer task failed", { error });
      }
    });
    this.tasks.add(running);
    void running.finally(() => this.tasks.delete(running));
    return running;
  }

  private pruneFinished(): void {
    const now = this.now();
    const finished = [...this.records.values()]
      .filter((record) => TERMINAL.has(record.state))
      .sort((left, right) => right.seq - left.seq);
    for (const [index, record] of finished.entries()) {
      const tooOld =
        record.finishedAt !== undefined && now - record.finishedAt > FINISHED_RETENTION_MS;
      if (index >= FINISHED_MAX || tooOld) {
        this.records.delete(record.offerId);
      }
    }
  }

  private receiveDirOptions(): { availableBytes?: (fd: number) => number } {
    return this.availableBytes === undefined ? {} : { availableBytes: this.availableBytes };
  }

  private closedOrClosing(): boolean {
    return this.closing || this.closed;
  }

  /** The receiving directory's joined path, for the engine's error texts. */
  private receivingDirPath(policy: Policy): string {
    const configured = policy.receiveDir === "" ? ".peers-received" : policy.receiveDir;
    if (isAbsolute(configured)) {
      return configured;
    }
    const workDir = this.host.workDir;
    return workDir === "" || workDir.endsWith("/") ? workDir + configured : `${workDir}/${configured}`;
  }

  private lifetime(): number {
    return this.policy?.offerLifetime ?? 30 * 60_000;
  }

  private resume(): number {
    return this.policy?.resumeWindow ?? 5 * 60_000;
  }

  private now(): number {
    return this.clock();
  }
}

/** publicTransfer returns the record's program-facing fields. */
function publicTransfer(record: Record): Transfer {
  return {
    offerId: record.offerId,
    peer: record.peer,
    name: record.name,
    sha256: record.sha256,
    incoming: record.incoming,
    delivery: record.delivery,
    size: record.size,
    bytes: record.bytes,
    state: record.state,
    reason: record.reason,
    localPath: record.localPath,
    securityWarning: record.securityWarning,
    ended: record.finishedAt === undefined ? undefined : new Date(record.finishedAt),
  };
}

/** noticeSource returns the record's other-side members for a notice. */
function noticeSource(record: Record): NoticeSource {
  const offer = record.offer;
  if (offer === undefined) {
    return {
      senderAddress: record.peer,
      declineNote: record.declineNote,
      expires: record.expiresText,
    };
  }
  return {
    senderAddress: record.peer,
    givenPath: offer.path,
    realPath: offer.realPath,
    name: offer.name,
    pathType: offer.pathType,
    size: Number(offer.size),
    sha256: offer.sha256,
    mode: offer.mode,
    ownerUid: offer.owner?.uid ?? 0,
    ownerName: offer.owner?.name ?? "",
    modified: offer.modified,
    mediaType: offer.mediaType,
    note: offer.note,
    declineNote: record.declineNote,
    expires: record.expiresText,
    reason: "",
  };
}

/** checkReply reports whether a decline or result obeys the reply rules. */
function checkReply(message: FileMessage): boolean {
  if (!validOfferId(message.offerId)) {
    return false;
  }
  if (message.kind.case === "decline") {
    if (!DECLINE_REASONS.has(message.kind.value.reason)) {
      return false;
    }
    return byteLength(message.kind.value.note) <= MAX_NOTE_BYTES;
  }
  if (message.kind.case !== "result") {
    return false;
  }
  const result = message.kind.value;
  switch (result.outcome) {
    case "completed":
      if (result.reason !== "") {
        return false;
      }
      break;
    case "expired":
      if (result.reason !== "expired") {
        return false;
      }
      break;
    case "cancelled":
      if (result.reason !== "cancelled") {
        return false;
      }
      break;
    case "failed":
      if (!FAILURE_REASONS.has(result.reason)) {
        return false;
      }
      break;
    default:
      return false;
  }
  if (result.securityWarning && !SECURITY_REASONS.has(result.reason)) {
    return false;
  }
  return true;
}

/** retryable reports whether a failed file-message send is sent again. */
function retryable(error: unknown): boolean {
  const mapped = brokerErrorFrom(error);
  if (
    mapped instanceof PeerUnreachableError ||
    mapped instanceof DeliveryUnknownError ||
    mapped instanceof QuotaExceededError
  ) {
    return true;
  }
  if (mapped instanceof PeersError) {
    return false;
  }
  return (
    error instanceof ConnectError &&
    (error.code === ConnectCode.Unavailable ||
      error.code === ConnectCode.Unknown ||
      error.code === ConnectCode.DeadlineExceeded ||
      error.code === ConnectCode.Canceled)
  );
}

/** sha256 returns the lowercase hexadecimal SHA-256 of the bytes. */
function sha256(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

/** tokenEqual compares two tokens in constant time. */
function tokenEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.length !== right.length) {
    return false;
  }
  return timingSafeEqual(Buffer.from(left), Buffer.from(right));
}

/** fingerprint returns the Broker fingerprint of a unique address. */
function fingerprint(uniqueAddress: string): string {
  const at = uniqueAddress.lastIndexOf("@");
  return at < 0 ? "" : uniqueAddress.slice(at + 1);
}

/** expiryText writes now plus a duration as an RFC 3339 UTC second. */
function expiryText(ms: number, now: number): string {
  const moment = new Date(Math.floor((now + ms) / 1000) * 1000);
  return moment.toISOString().replace(/\.\d{3}Z$/, "Z");
}

/** mapEngineError converts the file-system layer's engine error to the SDK's class. */
function mapEngineError(error: unknown): unknown {
  if (error instanceof TransferError) {
    return invalidArgument(error.text);
  }
  return error;
}

/** invalidArgument builds the SDK's `invalid_argument` refusal of a text. */
function invalidArgument(text: string): InvalidArgumentError {
  return new InvalidArgumentError({ code: Code.InvalidArgument, text });
}

/** notFound builds the SDK's `not_found` refusal of an offer id. */
function notFound(offerId: string): NotFoundError {
  return new NotFoundError({ code: Code.NotFound, text: `no transfer ${offerId}` });
}

/** quotaExceeded builds the SDK's `quota_exceeded` refusal of a text. */
function quotaExceeded(text: string): QuotaExceededError {
  return new QuotaExceededError({ code: Code.QuotaExceeded, text });
}

/** timeoutError builds an error named `TimeoutError`. */
function timeoutError(message: string): DOMException {
  return new DOMException(message, "TimeoutError");
}

/** withTimeout settles a promise or rejects at the bound. */
function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T | undefined> {
  return new Promise<T | undefined>((resolve) => {
    const timer = setTimeout(() => resolve(undefined), ms);
    void promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      () => {
        clearTimeout(timer);
        resolve(undefined);
      },
    );
  });
}

/** causeText returns the C library's text for an errno, or another written cause. */
function causeText(error: unknown): string {
  return systemCause(error) ?? (error instanceof Error ? error.message : String(error));
}

/** byteLength counts the UTF-8 bytes of a value. */
function byteLength(value: string): number {
  return Buffer.byteLength(value, "utf8");
}
