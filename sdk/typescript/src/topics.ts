/**
 * One agent's topic memory: the membership it keeps between registrations, the
 * join and leave operations, and the restoring round after a registration.
 */

import { create } from "@bufbuild/protobuf";
import { ConnectError } from "@connectrpc/connect";
import { performance } from "node:perf_hooks";

import {
  BrokerError,
  InvalidArgumentError,
  NO_DEFAULT_TOPIC_TEXT,
  brokerErrorFrom,
} from "./errors.js";
import {
  ErrorCode,
  ErrorDetailSchema,
  JoinTopicRequestSchema,
  LeaveTopicRequestSchema,
  type JoinTopicRequest,
  type JoinTopicResponse,
  type LeaveTopicRequest,
  type LeaveTopicResponse,
} from "./gen/pkg/peers/localpb/local_pb.js";
import { Code } from "./status.js";
import { StoreQueue, type Store } from "./store.js";

/** One topic an agent joined, with the public declaration and description it gave. */
export interface Topic {
  name: string;
  public?: boolean;
  description?: string;
}

/** The deadline and cancellation one call carries. */
export interface CallOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
}

/** The logger the topic memory reports its warnings through. */
export interface Logger {
  debug(msg: string, attrs?: object): void;
  warn(msg: string, attrs?: object): void;
  error(msg: string, attrs?: object): void;
}

/**
 * The topic calls the agent makes on its current registration. An
 * implementation fills the current registration's agent id into each request,
 * calls the generated client, and rejects with the `not_registered` error while
 * there is no registration.
 */
export interface TopicCalls {
  joinTopic(request: JoinTopicRequest, options?: CallOptions): Promise<JoinTopicResponse>;
  leaveTopic(request: LeaveTopicRequest, options?: CallOptions): Promise<LeaveTopicResponse>;
}

/** The bound on each `JoinTopic` call of one restoring round, in milliseconds. */
export const RESTORE_TIMEOUT_MS = 10_000;

/** The wait before the first retry of a deferred restoring round, in milliseconds. */
export const RESTORE_BACKOFF_INITIAL_MS = 250;

/** The longest wait between restoring rounds, in milliseconds. */
export const RESTORE_BACKOFF_MAX_MS = 30_000;

/** How many quota refusals one topic takes before the round logs a warning. */
export const RESTORE_WARN_AFTER = 3;

/** The inputs one agent's topic memory is built from. */
export interface TopicMemoryOptions {
  /** The topics the agent starts with, in insertion order. */
  initial: Topic[];
  /** The topic calls on the agent's current registration. */
  calls: TopicCalls;
  /** The store that saves the membership; absent when the agent persists nothing. */
  store?: Store;
  /** The agent's store queue; a private queue is used when absent. */
  storeQueue?: StoreQueue;
  /** Called with the whole membership after every membership change. */
  onMembership?: (topics: Topic[]) => void;
  /** Called with a topic and the Broker's refusal when restoration drops it. */
  onDropped?: (topic: string, err: BrokerError) => void;
  /** Receives the round's warnings; absent discards them. */
  logger?: Logger;
  /** Returns a number in [0, 1); defaults to `Math.random`. */
  random?: () => number;
  /** Waits for the given time, giving up when the signal aborts; defaults to a timer. */
  wait?: (milliseconds: number, signal: AbortSignal) => Promise<void>;
}

type RestoreOutcome = "finished" | "quota" | "stop";

type JoinAttempt = { ok: true } | { ok: false; err: unknown };

interface MembershipResult {
  joined: boolean;
  topics: string[];
}

/**
 * The topic membership one agent remembers between registrations. Topic calls,
 * the restoring round included, and the topic-memory replacement and callbacks
 * of a session value run one at a time on a per-agent queue, so a program's
 * leave cannot race a restoring round into rejoining the topic and a call in
 * flight cannot overwrite a newer session value.
 */
export class TopicMemory {
  private readonly calls: TopicCalls;
  private readonly store: Store | undefined;
  private readonly storeQueue: StoreQueue;
  private readonly onMembership: ((topics: Topic[]) => void) | undefined;
  private readonly onDropped: ((topic: string, err: BrokerError) => void) | undefined;
  private readonly logger: Logger | undefined;
  private readonly random: () => number;
  private readonly waitFor: (milliseconds: number, signal: AbortSignal) => Promise<void>;
  private members: Topic[];
  private tail: Promise<void> = Promise.resolve();

  constructor(options: TopicMemoryOptions) {
    this.calls = options.calls;
    this.store = options.store;
    this.storeQueue = options.storeQueue ?? new StoreQueue();
    this.onMembership = options.onMembership;
    this.onDropped = options.onDropped;
    this.logger = options.logger;
    this.random = options.random ?? Math.random;
    this.waitFor = options.wait ?? sleep;
    this.members = options.initial.map(normalize);
  }

  /** Returns a copy of the remembered topics in insertion order. */
  topics(): Topic[] {
    return this.members.slice();
  }

  /**
   * Replaces the remembered topics with `topics`, without saving them or
   * calling the membership callback.
   */
  replace(topics: Topic[]): void {
    this.members = topics.map(normalize);
  }

  /**
   * Replaces the remembered topics with `topics` and calls `apply` before the
   * topic queue is released, waiting for any topic call in flight; a stop
   * before the turn drops both.
   */
  applySessionValue(topics: Topic[], apply: () => void, signal: AbortSignal): void {
    void this.serialized(undefined, undefined, async () => {
      if (signal.aborted) {
        return;
      }
      this.replace(topics);
      apply();
    }).catch(() => undefined);
  }

  /**
   * Joins one topic and remembers it once the Broker accepts the join. An
   * empty name is refused locally, and a Broker refusal is thrown as the error
   * of its code.
   */
  async join(topic: Topic, options: CallOptions = {}): Promise<string[]> {
    const deadline = deadlineOf(options);
    return (await this.joinUnder(topic, undefined, options, deadline)).topics;
  }

  /**
   * Joins one topic like {@link join}, but first consults `cond` while the
   * topic queue is held. When `cond` returns false no call is made and the
   * membership is unchanged. `cond` must not block or call back into the SDK.
   */
  async joinIf(topic: Topic, cond: () => boolean, options: CallOptions = {}): Promise<boolean> {
    const deadline = deadlineOf(options);
    return (await this.joinUnder(topic, cond, options, deadline)).joined;
  }

  /**
   * Leaves one topic and forgets it once the Broker accepts the leave. An empty
   * name is refused locally, and a Broker refusal is thrown as the error of its
   * code.
   */
  async leave(name: string, options: CallOptions = {}): Promise<string[]> {
    if (name === "") {
      throw noTopicName();
    }
    const deadline = deadlineOf(options);
    return this.serialized(options.signal, deadline, async () => {
      const response = await this.leaveAt(name, options, deadline);
      if (this.forget(name)) {
        await this.membershipChanged();
      }
      return response.topics.slice();
    });
  }

  /**
   * Leaves each of `names` the memory holds, one call at a time, and returns
   * the Broker's topic list after the last leave. A name the memory does not
   * hold is skipped, and when nothing is left it makes no call and returns the
   * remembered names, sorted. A refusal keeps the leaves made before it.
   */
  async leaveJoined(names: string[], options: CallOptions = {}): Promise<string[]> {
    const deadline = deadlineOf(options);
    return this.serialized(options.signal, deadline, async () => {
      let topics: string[] = [];
      let left = false;
      for (const name of names) {
        if (this.get(name) === undefined) {
          continue;
        }
        const response = await this.leaveAt(name, options, deadline);
        this.forget(name);
        await this.membershipChanged();
        topics = response.topics.slice();
        left = true;
      }
      if (!left) {
        return this.members.map((topic) => topic.name).sort();
      }
      return topics;
    });
  }

  /**
   * Rejoins every topic the completion finds, one call at a time, and returns
   * when every topic is settled or the completion aborts. A quota refusal is
   * deferred with a jittered backoff, a definite refusal drops the topic, and a
   * refusal without an error detail or a `not_registered` stops the round.
   */
  async restore(completion: AbortSignal): Promise<void> {
    let pending = this.members.map((topic) => topic.name);
    let backoff = RESTORE_BACKOFF_INITIAL_MS;
    const refusals = new Map<string, number>();
    const warned = new Set<string>();

    while (pending.length > 0) {
      if (completion.aborted) {
        return;
      }
      const deferred: string[] = [];
      for (const name of pending) {
        if (completion.aborted) {
          return;
        }
        let outcome: RestoreOutcome;
        try {
          outcome = await this.restoreOnce(name, completion);
        } catch {
          return;
        }
        if (outcome === "stop") {
          return;
        }
        if (outcome === "quota") {
          deferred.push(name);
          const count = (refusals.get(name) ?? 0) + 1;
          refusals.set(name, count);
          if (count === RESTORE_WARN_AFTER && !warned.has(name)) {
            warned.add(name);
            this.logger?.warn(
              "a topic is still refused by quota; retrying it with backoff while the connection stays up",
              { topic: name },
            );
          }
        }
      }
      if (deferred.length === 0) {
        return;
      }
      pending = deferred;
      try {
        await this.waitFor(jitter(backoff, this.random), completion);
      } catch {
        return;
      }
      backoff = Math.min(backoff * 2, RESTORE_BACKOFF_MAX_MS);
    }
  }

  private async joinUnder(
    topic: Topic,
    cond: (() => boolean) | undefined,
    options: CallOptions,
    deadline: number | undefined,
  ): Promise<MembershipResult> {
    if (topic.name === "") {
      throw noTopicName();
    }
    return this.serialized(options.signal, deadline, async () => {
      if (cond !== undefined && !cond()) {
        return { joined: false, topics: [] };
      }
      const request = create(JoinTopicRequestSchema, {
        name: topic.name,
        isPublic: topic.public === true,
        description: topic.description ?? "",
      });
      let response: JoinTopicResponse;
      try {
        response = await this.calls.joinTopic(request, withRemaining(options, deadline));
      } catch (err) {
        throw brokerErrorFrom(err);
      }
      this.remember(topic);
      await this.membershipChanged();
      return { joined: true, topics: response.topics.slice() };
    });
  }

  private async leaveAt(
    name: string,
    options: CallOptions,
    deadline: number | undefined,
  ): Promise<LeaveTopicResponse> {
    const request = create(LeaveTopicRequestSchema, { name });
    try {
      return await this.calls.leaveTopic(request, withRemaining(options, deadline));
    } catch (err) {
      throw brokerErrorFrom(err);
    }
  }

  private async restoreOnce(name: string, completion: AbortSignal): Promise<RestoreOutcome> {
    return this.serialized(completion, undefined, async () => {
      const topic = this.get(name);
      if (topic === undefined) {
        return "finished";
      }
      return this.attempt(topic, completion);
    });
  }

  private async attempt(topic: Topic, completion: AbortSignal): Promise<RestoreOutcome> {
    let result = await this.joinOnce(topic, completion);
    if (result.ok) {
      return "finished";
    }
    let code = refusalCode(result.err);
    if (code === undefined) {
      return "stop";
    }
    if (code === ErrorCode.QUOTA_EXCEEDED) {
      return "quota";
    }
    if (code === ErrorCode.NOT_REGISTERED) {
      return "stop";
    }
    if (topic.public !== true) {
      await this.drop(topic, result.err);
      return "finished";
    }
    const retried: Topic = { ...topic, public: false };
    result = await this.joinOnce(retried, completion);
    if (result.ok) {
      this.remember(retried);
      await this.membershipChanged();
      return "finished";
    }
    code = refusalCode(result.err);
    if (code === undefined) {
      return "stop";
    }
    if (code === ErrorCode.QUOTA_EXCEEDED) {
      this.remember(retried);
      await this.membershipChanged();
      return "quota";
    }
    if (code === ErrorCode.NOT_REGISTERED) {
      return "stop";
    }
    await this.drop(retried, result.err);
    return "finished";
  }

  private async joinOnce(topic: Topic, completion: AbortSignal): Promise<JoinAttempt> {
    const request = create(JoinTopicRequestSchema, {
      name: topic.name,
      isPublic: topic.public === true,
      description: topic.description ?? "",
    });
    try {
      await this.calls.joinTopic(request, {
        signal: completion,
        timeoutMs: RESTORE_TIMEOUT_MS,
      });
      return { ok: true };
    } catch (err) {
      return { ok: false, err };
    }
  }

  private async drop(topic: Topic, err: unknown): Promise<void> {
    const refusal = brokerErrorFrom(err) as BrokerError;
    this.onDropped?.(topic.name, refusal);
    this.forget(topic.name);
    await this.membershipChanged();
    this.logger?.warn("dropping a topic that could not be restored", { topic: topic.name });
  }

  private async membershipChanged(): Promise<void> {
    const store = this.store;
    if (store !== undefined) {
      const saved = this.topics();
      try {
        await this.storeQueue.run(() => store.saveTopics(saved));
      } catch (err) {
        this.logger?.warn("saving the agent's topics failed", { error: err });
      }
    }
    this.onMembership?.(this.topics());
  }

  private get(name: string): Topic | undefined {
    return this.members.find((topic) => topic.name === name);
  }

  private remember(topic: Topic): void {
    const normalized = normalize(topic);
    const index = this.members.findIndex((existing) => existing.name === normalized.name);
    if (index === -1) {
      this.members.push(normalized);
    } else {
      this.members[index] = normalized;
    }
  }

  private forget(name: string): boolean {
    const index = this.members.findIndex((topic) => topic.name === name);
    if (index === -1) {
      return false;
    }
    this.members.splice(index, 1);
    return true;
  }

  private async serialized<T>(
    signal: AbortSignal | undefined,
    deadline: number | undefined,
    call: () => Promise<T>,
  ): Promise<T> {
    const previous = this.tail;
    let release!: () => void;
    this.tail = new Promise<void>((resolve) => {
      release = resolve;
    });
    try {
      await awaitQueue(previous, signal, deadline);
    } catch (err) {
      // A call that gives up while waiting still leaves the queue to the call
      // it waited for, so the next one cannot run beside that call.
      void previous.then(release);
      throw err;
    }
    try {
      return await call();
    } finally {
      release();
    }
  }
}

function normalize(topic: Topic): Topic {
  return {
    name: topic.name,
    public: topic.public === true,
    description: topic.description ?? "",
  };
}

function noTopicName(): InvalidArgumentError {
  return new InvalidArgumentError({ code: Code.InvalidArgument, text: NO_DEFAULT_TOPIC_TEXT });
}

function refusalCode(err: unknown): number | undefined {
  if (err instanceof ConnectError) {
    const [detail] = err.findDetails(ErrorDetailSchema);
    return detail?.code;
  }
  if (err instanceof BrokerError) {
    return err.code;
  }
  return undefined;
}

function jitter(backoff: number, random: () => number): number {
  const scaled = backoff * (0.5 + random());
  return Math.min(RESTORE_BACKOFF_MAX_MS, Math.max(RESTORE_BACKOFF_INITIAL_MS, scaled));
}

function awaitQueue(
  previous: Promise<void>,
  signal: AbortSignal | undefined,
  deadline: number | undefined,
): Promise<void> {
  if (signal === undefined && deadline === undefined) {
    return previous;
  }
  if (signal?.aborted === true) {
    return Promise.reject(signal.reason);
  }
  const remaining = deadline === undefined ? undefined : deadline - performance.now();
  if (remaining !== undefined && remaining <= 0) {
    return Promise.reject(callTimeout());
  }
  return new Promise<void>((resolve, reject) => {
    let timer: NodeJS.Timeout | undefined;
    const cleanup = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      signal?.removeEventListener("abort", onAbort);
    };
    const onAbort = (): void => {
      cleanup();
      reject(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    if (remaining !== undefined) {
      timer = setTimeout(() => {
        cleanup();
        reject(callTimeout());
      }, remaining);
    }
    previous.then(
      () => {
        cleanup();
        resolve();
      },
      (err: unknown) => {
        cleanup();
        reject(err);
      },
    );
  });
}

/** The absolute time at which `options`' timeout ends, or undefined for none. */
function deadlineOf(options: CallOptions): number | undefined {
  return options.timeoutMs === undefined
    ? undefined
    : performance.now() + options.timeoutMs;
}

/**
 * Returns `options` with the call's remaining time as its RPC timeout, refusing
 * before the request when the deadline has already passed.
 */
function withRemaining(options: CallOptions, deadline: number | undefined): CallOptions {
  if (deadline === undefined) {
    return options;
  }
  const remaining = deadline - performance.now();
  if (remaining <= 0) {
    throw callTimeout();
  }
  return { ...options, timeoutMs: remaining };
}

/** The error of a call whose own deadline ended. */
function callTimeout(): DOMException {
  return new DOMException("the call's timeout ended", "TimeoutError");
}

function sleep(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, milliseconds);
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
