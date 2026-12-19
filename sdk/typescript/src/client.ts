/**
 * The client that holds one program's registrations with one Broker. It selects
 * the account's Broker once, dials only it afterwards, and creates the agents.
 */

import { Agent, type AgentOptions, type AgentPeer } from "./agent.js";
import type { Handler } from "./delivery.js";
import {
  CLIENT_CLOSED_TEXT,
  InvalidArgumentError,
  LOADING_TOPICS_TEXT,
  PeersError,
  SESSION_MEMORY_TEXT,
  SESSION_TOPICS_TEXT,
} from "./errors.js";
import type { Connection } from "./localclient/connector.js";
import { Connector } from "./localclient/connector.js";
import { select } from "./localclient/select.js";
import { checkName, checkStableId } from "./names.js";
import { checkSessionMemory, copySessionValue } from "./session.js";
import { Code } from "./status.js";
import type { Logger, Topic } from "./topics.js";

/** The client's options. */
export interface ClientOptions {
  /** Names the program in error texts; `"this program"` when absent. */
  program?: string;
  /** Dials only this socket, as a user Broker target; the selection is skipped. */
  socketPath?: string;
  /** Receives the SDK's warnings; everything is discarded when absent. */
  logger?: Logger;
}

const silentLogger: Logger = {
  debug: () => undefined,
  warn: () => undefined,
  error: () => undefined,
};

/**
 * Holds every registration one program keeps with one Broker. An open client
 * keeps Node's event loop alive through its connections; {@link close} ends
 * them, after which the process may exit.
 */
export class Client implements AgentPeer {
  /** The client's logger, which the agents report through. */
  readonly logger: Logger;

  private readonly program: string;
  private readonly socketPath: string | undefined;
  private readonly agents = new Set<Agent>();
  private readonly closeSelection = new AbortController();
  private connector: Connector | undefined;
  private selection: Promise<Connector> | undefined;
  private closed = false;
  private closePromise: Promise<void> | undefined;

  constructor(options: ClientOptions = {}) {
    this.program = options.program !== undefined && options.program !== "" ? options.program : "this program";
    this.socketPath = options.socketPath;
    this.logger = options.logger ?? silentLogger;
  }

  /**
   * Starts one agent and returns it without waiting for the Broker. It rejects,
   * and starts nothing, for a name the envelope rule refuses, a stable
   * identifier string outside its rule, a session-bound agent with topics or a
   * session memory that fails its check, session memory without a session, a
   * closed client, or a plain agent's failed `loadTopics`.
   */
  async register(options: AgentOptions, handler: Handler): Promise<Agent> {
    checkName(options.name);
    checkStableId(options.stableId);
    const sessionBound = options.session !== undefined;
    if (sessionBound && (options.topics?.length ?? 0) > 0) {
      throw new InvalidArgumentError({
        code: Code.InvalidArgument,
        text: SESSION_TOPICS_TEXT,
      });
    }
    if (!sessionBound && options.sessionMemory !== undefined) {
      throw new InvalidArgumentError({
        code: Code.InvalidArgument,
        text: SESSION_MEMORY_TEXT,
      });
    }
    if (options.sessionMemory !== undefined) {
      checkSessionMemory(options.sessionMemory);
    }
    if (this.closed) {
      throw new PeersError(CLIENT_CLOSED_TEXT);
    }
    if (sessionBound) {
      const memory =
        options.sessionMemory === undefined
          ? undefined
          : copySessionValue(options.sessionMemory);
      const agent = new Agent(
        this,
        {
          ...options,
          topics: [],
          ...(memory === undefined ? {} : { sessionMemory: memory }),
        },
        handler,
        [],
      );
      this.agents.add(agent);
      agent.start();
      return agent;
    }

    let topics = (options.topics ?? []).map((topic) => ({ ...topic }));
    if (options.store !== undefined) {
      let loaded: Topic[];
      try {
        loaded = await options.store.loadTopics();
      } catch (error) {
        throw new PeersError(LOADING_TOPICS_TEXT.replace("{cause}", () => causeText(error)), {
          cause: error,
        });
      }
      const merged = mergeTopics(loaded, topics);
      topics = merged.topics;
      if (merged.added) {
        try {
          await options.store.saveTopics(topics.map((topic) => ({ ...topic })));
        } catch (error) {
          this.logger.warn("saving the agent's topics failed", { error });
        }
      }
    }
    if (this.closed) {
      throw new PeersError(CLIENT_CLOSED_TEXT);
    }

    const agent = new Agent(this, { ...options, topics }, handler, topics);
    this.agents.add(agent);
    agent.start();
    return agent;
  }

  /** Closes every agent and makes a later register fail. It is idempotent. */
  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closePromise = this.finishClose();
    return this.closePromise;
  }

  /** Closes the client, as {@link close}. */
  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  /** @internal */
  async acquire(signal: AbortSignal): Promise<Connection> {
    const connector = await this.connectorFor(signal);
    return connector.acquire(signal);
  }

  /** @internal */
  forgetAgent(agent: Agent): void {
    this.agents.delete(agent);
  }

  private async finishClose(): Promise<void> {
    this.closed = true;
    // The selection may be retrying a refused system socket for up to ten
    // seconds; close ends it rather than leaving its timers and probes to
    // outlive the client.
    this.closeSelection.abort(new PeersError(CLIENT_CLOSED_TEXT));
    for (const agent of [...this.agents]) {
      try {
        await agent.close();
      } catch (error) {
        this.logger.error("closing an agent failed", { error });
      }
    }
    this.connector?.close();
  }

  private connectorFor(signal: AbortSignal): Promise<Connector> {
    const existing = this.connector;
    if (existing !== undefined) {
      return Promise.resolve(existing);
    }
    if (this.socketPath !== undefined) {
      const connector = new Connector({
        path: this.socketPath,
        kind: "user",
        caller: this.program,
      });
      this.connector = connector;
      return Promise.resolve(connector);
    }
    let selection = this.selection;
    if (selection === undefined) {
      // The selection is shared by every agent, so only the client's own end may
      // stop it. Each agent leaves the wait through its own signal below.
      const started = select({
        euid: process.geteuid!(),
        signal: this.closeSelection.signal,
      }).then((target) => {
        const connector = new Connector({
          path: target.path,
          kind: target.kind,
          caller: this.program,
        });
        if (this.closed) {
          connector.close();
          throw new PeersError(CLIENT_CLOSED_TEXT);
        }
        this.connector = connector;
        return connector;
      });
      this.selection = started;
      // A failed selection is retried by the next registration attempt, as a
      // Broker may start after the agent began connecting.
      void started.catch(() => {
        if (this.selection === started) {
          this.selection = undefined;
        }
      });
      selection = started;
    }
    return raceAbort(selection, signal);
  }
}

function mergeTopics(
  loaded: Topic[],
  requested: Topic[],
): { topics: Topic[]; added: boolean } {
  const topics = loaded.map(normalize);
  let added = false;
  for (const topic of requested) {
    if (!topics.some((existing) => existing.name === topic.name)) {
      topics.push(normalize(topic));
      added = true;
    }
  }
  return { topics, added };
}

function normalize(topic: Topic): Topic {
  return {
    name: topic.name,
    public: topic.public === true,
    description: topic.description ?? "",
  };
}

function raceAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => {
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

function causeText(value: unknown): string {
  return value instanceof Error ? value.message : String(value);
}
