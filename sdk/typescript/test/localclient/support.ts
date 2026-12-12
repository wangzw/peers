/**
 * In-process listeners and host seams shared by the localclient tests.
 */

import { type Stats } from "node:fs";
import { createServer, type Server, type Socket } from "node:net";

import { socketDir } from "../../src/testing.js";
import {
  realPaths,
  type Lstat,
  type Paths,
  type RunGetconf,
} from "../../src/localclient/runtimeDir.js";
import type { Kind, ProbeInfo } from "../../src/localclient/check.js";
import type { SelectOptions } from "../../src/localclient/select.js";

/** The uid the selection tests pretend to run as. */
export const EUID: number = 1001;

/** The preferred user socket a selection probes on Linux. */
export const PREFERRED = `/tmp/peers-${EUID}/broker.sock`;

/** The fallback user socket a selection probes on Linux. */
export const FALLBACK = `/run/user/${EUID}/peers/broker.sock`;

/** The system socket a selection probes on Linux. */
export const SYSTEM = "/run/peers/broker.sock";

const DIR_MODE = 0o040700;
const LINK_MODE = 0o120777;

/** Returns fabricated file metadata with the fields the path rules read. */
export function fakeStat({ mode = DIR_MODE, uid = EUID }: { mode?: number; uid?: number } = {}): Stats {
  return {
    mode,
    uid,
    isSymbolicLink: () => (mode & 0o170000) === LINK_MODE,
    isDirectory: () => (mode & 0o170000) === 0o040000,
  } as unknown as Stats;
}

/** Returns an lstat seam that answers from `files` and raises ENOENT otherwise. */
export function lstatFrom(files: Record<string, Stats>): Lstat {
  return (path) => {
    const info = files[path];
    if (info === undefined) {
      throw Object.assign(new Error(`ENOENT: ${path}`), { code: "ENOENT" });
    }
    return info;
  };
}

/** A Unix listener that records how many bytes each connection wrote. */
export class RawListener {
  readonly path: string;
  readonly bytes: number[] = [];

  private server: Server | undefined;
  private waiters: (() => void)[] = [];

  constructor(path: string) {
    this.path = path;
  }

  async start(): Promise<void> {
    const server = createServer((socket) => this.handle(socket));
    this.server = server;
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(this.path, () => resolve());
    });
  }

  private handle(socket: Socket): void {
    let total = 0;
    socket.on("data", (chunk: Buffer) => {
      total += chunk.length;
    });
    socket.on("error", () => undefined);
    socket.on("close", () => {
      this.bytes.push(total);
      for (const wake of this.waiters.splice(0)) {
        wake();
      }
    });
  }

  /** Resolves once `count` connections have ended, or throws after `timeoutMs`. */
  async waitForConnections(count: number, timeoutMs = 5000): Promise<void> {
    if (this.bytes.length >= count) {
      return;
    }
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`timed out waiting for ${count} connections`)),
        timeoutMs,
      );
      const check = (): void => {
        if (this.bytes.length >= count) {
          clearTimeout(timer);
          resolve();
        } else {
          this.waiters.push(check);
        }
      };
      this.waiters.push(check);
    });
  }

  async stop(): Promise<void> {
    const server = this.server;
    this.server = undefined;
    if (server === undefined) {
      return;
    }
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

/** A private directory short enough for a Unix socket path. */
export function shortDir(): Promise<string> {
  return socketDir();
}

/** The fixed paths of `platform`, with `getconf` as the macOS fallback seam. */
export function pathsFor(platform: NodeJS.Platform, getconf: RunGetconf): Paths {
  return realPaths(platform, getconf);
}

/** The selection seams a test drives. */
export class FakeHost {
  euidValue = EUID;
  platform: NodeJS.Platform = "linux";
  files: Record<string, Stats> = {};
  probes = new Map<string, ProbeInfo[]>();
  defaultProbe: ProbeInfo = { outcome: "missing" };
  getconfResult = "/private/tmp/user";
  getconfError: Error | undefined;
  lockHeldDirs = new Set<string>();

  readonly getconfTimeouts: number[] = [];
  readonly sleeps: number[] = [];
  readonly probesMade: { path: string; kind: Kind }[] = [];
  readonly locksAsked: { dir: string; euid: number }[] = [];

  /** The options that drive `select` through this host. */
  options(): SelectOptions {
    return {
      euid: this.euidValue,
      paths: pathsFor(this.platform, (timeoutMs) => this.getconf(timeoutMs)),
      lstat: (path) => this.lstat(path),
      probe: (path, kind) => this.probe(path, kind),
      sleep: (ms) => this.sleep(ms),
      lockHeld: (dir, euid) => this.lockHeld(dir, euid),
    };
  }

  lstat(path: string): Stats {
    const info = this.files[path];
    if (info === undefined) {
      throw Object.assign(new Error(`ENOENT: ${path}`), { code: "ENOENT" });
    }
    return info;
  }

  async getconf(timeoutMs: number): Promise<string> {
    this.getconfTimeouts.push(timeoutMs);
    if (this.getconfError !== undefined) {
      throw this.getconfError;
    }
    return this.getconfResult;
  }

  async probe(path: string, kind: Kind): Promise<ProbeInfo> {
    this.probesMade.push({ path, kind });
    const queue = this.probes.get(`${kind}:${path}`);
    if (queue !== undefined && queue.length > 0) {
      return queue.shift()!;
    }
    return this.defaultProbe;
  }

  async sleep(ms: number): Promise<void> {
    this.sleeps.push(ms);
  }

  lockHeld(dir: string, euid: number): boolean {
    this.locksAsked.push({ dir, euid });
    return this.lockHeldDirs.has(dir);
  }
}
