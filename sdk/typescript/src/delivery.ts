/**
 * Dispatching one registration's deliveries to the program's handler.
 *
 * The dispatcher takes the queued deliveries in order, gives each a deadline of
 * its arrival time plus its time limit, and reports exactly one outcome per
 * delivery. A handler that settles in time has its outcome reported, after the
 * accepted record is appended; one that throws is uncertain; one that does not
 * settle at its deadline is uncertain and its later settlement is ignored.
 */

import { performance } from "node:perf_hooks";

import type {
  DeliveryOutcome,
  FileMessage,
} from "./gen/pkg/peers/localpb/local_pb.js";
import {
  REPORT_CLOSING_TEXT,
  REPORT_PANICKED_TEXT,
  REPORT_TIME_LIMIT_TEXT,
  REPORT_WAITED_TEXT,
} from "./errors.js";
import { outcomeToProto, type Outcome } from "./status.js";
import type { Logger } from "./topics.js";

/** One message a Broker hands to a handler over a registration stream. */
export interface Message {
  /** The message's canonical UUID. */
  id: string;
  /** The sender's address, name@alias#<fingerprint prefix>. */
  from: string;
  /** The body as sent. */
  text: string;
  /** The `performance.now()` reading at which the handler's time limit ends. */
  deadline: number;
}

/** A handler's answer about one message. */
export type Handler = (
  message: Message,
  signal: AbortSignal,
) => Outcome | Promise<Outcome>;

/** The fields of one delivery the dispatcher reads. */
export interface IncomingDelivery {
  deliveryId: bigint;
  messageId: string;
  sender: string;
  text: string;
  timeLimitMs: number;
  /** A file message; `text` is then empty and the engine, not the handler, reads it. */
  file?: FileMessage | undefined;
  /** The sender's unique address, set on a file message. */
  senderUniqueAddress?: string;
  /** On an offer, whether the receiver's `files.accept_from` admits the sender. */
  senderAllowed?: boolean;
}

/** The function a file delivery hands to after its report has been sent. */
export type FileAnswer = () => void;

/**
 * Hands a file delivery to the engine. It returns a function the dispatcher
 * calls after the delivery has been reported `ACCEPTED`, so that any file
 * message in answer follows the report.
 */
export type FileSink = (
  delivery: IncomingDelivery,
  signal: AbortSignal,
) => Promise<FileAnswer | void> | FileAnswer | void;

/** One report the dispatcher sends for a delivery. */
export interface DeliveryReport {
  deliveryId: bigint;
  outcome: DeliveryOutcome;
  detail: string;
}

/** Receives the dispatcher's report for one delivery. */
export type ReportSink = (report: DeliveryReport) => void;

/**
 * Appends the record of a message the handler accepted. Its failure changes no
 * outcome, so the dispatcher ignores a rejection.
 */
export type AcceptedRecorder = (message: Message) => Promise<void>;

interface QueuedDelivery {
  readonly delivery: IncomingDelivery;
  readonly deadline: number;
}

/**
 * Hands one registration's deliveries to its handler one at a time, in arrival
 * order. One dispatcher belongs to one registration stream.
 */
export class Dispatcher {
  private readonly handler: Handler;
  private readonly accepted: AcceptedRecorder;
  private readonly report: ReportSink;
  private readonly logger: Logger;
  private readonly files: FileSink | undefined;
  private readonly queue: QueuedDelivery[] = [];
  private readonly done: Promise<void>;

  private wake: (() => void) | undefined;
  private closing = false;
  private returnWorker: (() => void) | undefined;

  constructor(
    handler: Handler,
    accepted: AcceptedRecorder,
    report: ReportSink,
    logger: Logger,
    files?: FileSink,
  ) {
    this.handler = handler;
    this.accepted = accepted;
    this.report = report;
    this.logger = logger;
    this.files = files;
    this.done = new Promise<void>((resolve) => {
      this.returnWorker = resolve;
    });
    void this.run();
  }

  /**
   * Queues one delivery, or reports it not accepted with the closing detail
   * once the dispatcher has begun closing.
   */
  dispatch(delivery: IncomingDelivery): void {
    const deadline = performance.now() + delivery.timeLimitMs;
    if (this.closing) {
      this.settle(delivery.deliveryId, "not_accepted", REPORT_CLOSING_TEXT);
      return;
    }
    this.queue.push({ delivery, deadline });
    this.signal();
  }

  /**
   * Makes every later delivery report the closing detail without reaching the
   * handler, and makes the worker settle the queued deliveries the same way. It
   * does not interrupt a handler already running.
   */
  markClosing(): void {
    this.closing = true;
    this.signal();
  }

  /**
   * Marks the dispatcher closing and resolves once the worker has settled every
   * delivery, the one in progress included at most at its deadline.
   */
  async close(): Promise<void> {
    this.markClosing();
    await this.done;
  }

  private signal(): void {
    const wake = this.wake;
    this.wake = undefined;
    wake?.();
  }

  private async run(): Promise<void> {
    for (;;) {
      if (this.queue.length === 0) {
        if (this.closing) {
          this.returnWorker?.();
          return;
        }
        await new Promise<void>((resolve) => {
          this.wake = resolve;
        });
        continue;
      }
      const queued = this.queue.shift() as QueuedDelivery;
      if (this.closing) {
        this.settle(queued.delivery.deliveryId, "not_accepted", REPORT_CLOSING_TEXT);
        continue;
      }
      if (performance.now() >= queued.deadline) {
        this.settle(queued.delivery.deliveryId, "not_accepted", REPORT_WAITED_TEXT);
        continue;
      }
      await this.handOff(queued);
    }
  }

  private async handOff(queued: QueuedDelivery): Promise<void> {
    const delivery = queued.delivery;
    const message: Message = {
      id: delivery.messageId,
      from: delivery.sender,
      text: delivery.text,
      deadline: queued.deadline,
    };
    const controller = new AbortController();
    const remaining = Math.max(0, queued.deadline - performance.now());
    let timer: NodeJS.Timeout | undefined;
    const limit = new Promise<"deadline">((resolve) => {
      timer = setTimeout(() => {
        controller.abort();
        resolve("deadline");
      }, remaining);
    });

    const isFile = delivery.file !== undefined && this.files !== undefined;
    const outcome = Promise.resolve()
      .then(() =>
        isFile
          ? this.files!(delivery, controller.signal)
          : this.handler(message, controller.signal),
      )
      .then(
        (value) => ({ kind: "outcome" as const, value }),
        (error: unknown) => ({ kind: "panic" as const, error }),
      );

    let result:
      | "deadline"
      | { kind: "outcome"; value: unknown }
      | { kind: "panic"; error: unknown };
    try {
      result = await Promise.race([limit, outcome]);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }

    if (result === "deadline") {
      void outcome.then(
        () => undefined,
        () => undefined,
      );
      this.settle(delivery.deliveryId, "uncertain", REPORT_TIME_LIMIT_TEXT);
      return;
    }
    if (result.kind === "panic") {
      this.logger.error("delivery handler panicked", { error: result.error });
      this.settle(delivery.deliveryId, "uncertain", REPORT_PANICKED_TEXT);
      return;
    }
    if (isFile) {
      this.settle(delivery.deliveryId, "accepted", "");
      if (typeof result.value === "function") {
        (result.value as FileAnswer)();
      }
      return;
    }
    const settled = normalizeOutcome(result.value as Outcome);
    if (settled === "accepted") {
      try {
        await this.accepted(message);
      } catch (error) {
        this.logger.error("recording an accepted message failed", { error });
      }
    }
    this.settle(delivery.deliveryId, settled, "");
  }

  private settle(
    deliveryId: bigint,
    outcome: Outcome,
    detail: string,
  ): void {
    try {
      this.report({
        deliveryId,
        outcome: outcomeToProto(outcome),
        detail,
      });
    } catch (error) {
      this.logger.error("sending a delivery report failed", { error });
    }
  }
}

function normalizeOutcome(value: Outcome): Outcome {
  if (value === "accepted" || value === "not_accepted" || value === "uncertain") {
    return value;
  }
  return "uncertain";
}
