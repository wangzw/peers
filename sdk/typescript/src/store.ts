/**
 * The store a program supplies, and the queue that serializes one agent's
 * store calls.
 */

import type { Direction } from "./status.js";
import type { Topic } from "./topics.js";

/** One message an agent sent or accepted, as the store receives it. */
export interface Record {
  /** Whether the message was delivered to the agent or sent by it. */
  dir: Direction;
  /** When the message arrived or was sent. */
  at: Date;
  /** The message id for an incoming record, and empty for an outgoing one. */
  id: string;
  /** The sender's address for an incoming record, and the address sent to for an outgoing one. */
  peer: string;
  /** The message body. */
  text: string;
  /** Outgoing only: `"sent"`, `"unknown"` or `"not_sent"`; empty for an incoming record. */
  result: "sent" | "unknown" | "not_sent" | "";
  /** Outgoing only: the error the send returned, absent on success. */
  err?: unknown;
}

/**
 * Persists one agent's topics and its message records. The SDK implements all
 * three methods as required; a program supplies the storage behind them.
 */
export interface Store {
  /** Returns the topics to restore at the agent's first registration. */
  loadTopics(): Promise<Topic[]>;
  /** Replaces the saved topics with the full membership. */
  saveTopics(topics: Topic[]): Promise<void>;
  /** Appends one sent or accepted message. */
  appendRecord(record: Record): Promise<void>;
}

/**
 * Runs one agent's store calls one at a time, in the order they were queued.
 * A call runs to its end even when the operation that queued it is abandoned,
 * and a failing call reaches its caller without stopping the calls after it.
 */
export class StoreQueue {
  private tail: Promise<void> = Promise.resolve();

  /** Queues `call` behind the calls already queued and resolves with its result. */
  run<T>(call: () => Promise<T>): Promise<T> {
    const result = this.tail.then(() => call());
    this.tail = result.then(
      () => undefined,
      () => undefined,
    );
    return result;
  }
}
