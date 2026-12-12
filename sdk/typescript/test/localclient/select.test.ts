/**
 * Tests of the Broker selection order, its error mapping and its time bounds.
 */

import { closeSync, rmSync } from "node:fs";
import { createConnection } from "node:net";
import { join } from "node:path";
import { once } from "node:events";
import { afterEach, describe, expect, it } from "vitest";

import { BrokerUnavailableError } from "../../src/errors.js";
import {
  PROBE_TIMEOUT_MS,
  type ProbeInfo,
} from "../../src/localclient/check.js";
import { connectChecked } from "../../src/native.js";
import {
  select,
  SYSTEM_RETRY_DEADLINE_MS,
  SYSTEM_RETRY_WAITS_MS,
  type SelectOptions,
} from "../../src/localclient/select.js";
import type { Paths } from "../../src/localclient/runtimeDir.js";
import { NO_BROKER } from "../../src/localclient/texts.js";

import {
  EUID,
  FALLBACK,
  FakeHost,
  fakeStat,
  lstatFrom,
  PREFERRED,
  RawListener,
  shortDir,
  SYSTEM,
} from "./support.js";

const directories: string[] = [];

afterEach(() => {
  for (const directory of directories.splice(0)) {
    rmSync(directory, { recursive: true, force: true });
  }
});

function info(outcome: ProbeInfo["outcome"], peerUid?: number): ProbeInfo {
  return peerUid === undefined ? { outcome } : { outcome, peerUid };
}

function user(path: string): string {
  return `user:${path}`;
}

function system(): string {
  return `system:${SYSTEM}`;
}

async function refusal(promise: Promise<unknown>): Promise<BrokerUnavailableError> {
  try {
    await promise;
  } catch (err) {
    expect(err).toBeInstanceOf(BrokerUnavailableError);
    return err as BrokerUnavailableError;
  }
  throw new Error("select returned a target where it should have refused");
}

describe("time bounds", () => {
  it("keeps the documented waits and deadline", () => {
    expect(SYSTEM_RETRY_WAITS_MS).toEqual([250, 500, 1000, 2000, 4000]);
    expect(SYSTEM_RETRY_DEADLINE_MS).toBe(10000);
    expect(PROBE_TIMEOUT_MS).toBe(1000);
  });
});

describe("user Broker selection", () => {
  it("selects the one usable user socket and probes both candidates", async () => {
    const host = new FakeHost();
    host.probes.set(user(PREFERRED), [info("ok", EUID)]);
    expect(await select(host.options())).toEqual({ path: PREFERRED, kind: "user" });
    expect(host.probesMade).toEqual([
      { path: PREFERRED, kind: "user" },
      { path: FALLBACK, kind: "user" },
    ]);
  });

  it("selects the socket whose account lock is held when both answer", async () => {
    const host = new FakeHost();
    host.probes.set(user(PREFERRED), [info("ok", EUID)]);
    host.probes.set(user(FALLBACK), [info("ok", EUID)]);
    host.lockHeldDirs.add("/run/user/1001/peers");
    expect(await select(host.options())).toEqual({ path: FALLBACK, kind: "user" });
  });

  it("selects the location rule's socket when neither lock is held", async () => {
    const host = new FakeHost();
    host.probes.set(user(PREFERRED), [info("ok", EUID)]);
    host.probes.set(user(FALLBACK), [info("ok", EUID)]);
    expect(await select(host.options())).toEqual({ path: PREFERRED, kind: "user" });
  });

  it("keeps the usable socket when the other is answered by another account", async () => {
    const host = new FakeHost();
    host.probes.set(user(PREFERRED), [info("ok", EUID)]);
    host.probes.set(user(FALLBACK), [info("wrong_peer", 1002)]);
    expect(await select(host.options())).toEqual({ path: PREFERRED, kind: "user" });
  });

  it("reports a mismatch when no socket is usable and one answers another account", async () => {
    const host = new FakeHost();
    host.probes.set(user(FALLBACK), [info("wrong_peer", 1002)]);
    const err = await refusal(select(host.options()));
    expect(err.phase).toBe("unavailable");
    expect(err.message).toBe(
      `the user Broker socket ${FALLBACK} is served by uid 1002, not this account (${EUID})`,
    );
  });

  it("falls back to the fallback directory when another account occupies the preferred one", async () => {
    const host = new FakeHost();
    host.files = {
      "/tmp/peers-1001": fakeStat({ uid: 1002 }),
      "/run/user/1001": fakeStat({ uid: EUID }),
    };
    host.probes.set(user(FALLBACK), [info("ok", EUID)]);
    expect(await select(host.options())).toEqual({ path: FALLBACK, kind: "user" });
  });
});

describe("system Broker selection", () => {
  it("selects the system socket when no user Broker answers", async () => {
    const host = new FakeHost();
    host.probes.set(system(), [info("ok", 0)]);
    expect(await select(host.options())).toEqual({ path: SYSTEM, kind: "system" });
  });

  it("reports a system socket answered by another account with the no-Broker sentence", async () => {
    const host = new FakeHost();
    host.probes.set(system(), [info("wrong_peer", EUID)]);
    const err = await refusal(select(host.options()));
    expect(err.phase).toBe("unavailable");
    expect(err.message).toBe(
      `the system Broker socket ${SYSTEM} is served by uid ${EUID}, not root; ${NO_BROKER}`,
    );
  });

  it("reports a system socket this account may not use as no Broker without retrying", async () => {
    const host = new FakeHost();
    host.probes.set(system(), [info("denied")]);
    const err = await refusal(select(host.options()));
    expect(err.phase).toBe("no_broker");
    expect(err.message).toBe(NO_BROKER);
    expect(host.sleeps).toEqual([]);
  });

  it("reports a missing system socket as no Broker", async () => {
    const host = new FakeHost();
    const err = await refusal(select(host.options()));
    expect(err.phase).toBe("no_broker");
    expect(err.message).toBe(NO_BROKER);
    expect(host.sleeps).toEqual([]);
  });

  it("retries a refused system socket with the documented waits", async () => {
    const host = new FakeHost();
    host.probes.set(system(), [info("refused"), info("refused"), info("ok", 0)]);
    expect(await select(host.options())).toEqual({ path: SYSTEM, kind: "system" });
    expect(host.sleeps).toEqual([250, 500]);
  });

  it("gives up after ten seconds of refused connections", async () => {
    const host = new FakeHost();
    host.probes.set(system(), Array.from({ length: 7 }, () => info("refused")));
    const err = await refusal(select(host.options()));
    expect(err.phase).toBe("no_broker");
    expect(host.sleeps).toEqual([250, 500, 1000, 2000, 4000, 2250]);
    expect(host.sleeps.reduce((sum, wait) => sum + wait, 0)).toBe(SYSTEM_RETRY_DEADLINE_MS);
  });

  it("selects the system socket that answers after the last wait", async () => {
    const host = new FakeHost();
    host.probes.set(
      system(),
      Array.from({ length: 6 }, () => info("refused")).concat(info("ok", 0)),
    );
    expect(await select(host.options())).toEqual({ path: SYSTEM, kind: "system" });
    expect(host.sleeps).toEqual([250, 500, 1000, 2000, 4000, 2250]);
  });

  it("ends the retries at once on a wrong account", async () => {
    const host = new FakeHost();
    host.probes.set(system(), [info("refused"), info("wrong_peer", EUID)]);
    const err = await refusal(select(host.options()));
    expect(err.message).toContain("not root");
    expect(host.sleeps).toEqual([250]);
  });
});

describe("root", () => {
  it("selects the system socket as its user socket", async () => {
    const host = new FakeHost();
    host.euidValue = 0;
    host.probes.set(user(SYSTEM), [info("ok", 0)]);
    expect(await select(host.options())).toEqual({ path: SYSTEM, kind: "user" });
    expect(host.probesMade).toEqual([{ path: SYSTEM, kind: "user" }]);
  });

  it("has no Broker when the socket does not answer", async () => {
    const host = new FakeHost();
    host.euidValue = 0;
    const err = await refusal(select(host.options()));
    expect(err.phase).toBe("no_broker");
    expect(host.probesMade).toEqual([{ path: SYSTEM, kind: "user" }]);
  });
});

describe("unexpected failures", () => {
  it("maps a probe failure to the unavailable sentence", async () => {
    const host = new FakeHost();
    const options: SelectOptions = {
      ...host.options(),
      probe: async () => {
        throw new Error("boom");
      },
    };
    const err = await refusal(select(options));
    expect(err.phase).toBe("unavailable");
    expect(err.message).toBe("the Broker is unavailable: boom; retrying in the background.");
  });
});

describe("a socket answered by another account", () => {
  it("refuses through a real probe with the contract's text, closing without writing", async () => {
    const directory = await shortDir();
    directories.push(directory);
    const listener = new RawListener(join(directory, "broker.sock"));
    await listener.start();
    const paths: Paths = {
      preferredRuntimeDir: () => directory,
      systemRuntimeDir: () => join(directory, "system"),
      fallbackBase: async () => join(directory, "fallback"),
    };
    try {
      // macOS reports the real uid in the peer credentials, so the served
      // account is learned from a probe rather than assumed to be the
      // effective uid.
      const served = await connectChecked(listener.path, PROBE_TIMEOUT_MS);
      closeSync(served.fd);
      const thisAccount = served.uid === 0 ? 1 : served.uid + 1;

      const err = await refusal(
        select({ euid: thisAccount, paths, lstat: lstatFrom({}) }),
      );
      expect(err.phase).toBe("unavailable");
      expect(err.message).toBe(
        `the user Broker socket ${listener.path} is served by uid ${served.uid}, ` +
          `not this account (${thisAccount})`,
      );
      await listener.waitForConnections(2);
      expect(listener.bytes[0]).toBe(0);
      expect(listener.bytes[1]).toBe(0);

      const control = createConnection(listener.path);
      await once(control, "connect");
      const payload = Buffer.from("CONTROL-0123456789012345678901234567");
      control.write(payload);
      control.end();
      await listener.waitForConnections(3);
      expect(listener.bytes[2]).toBe(payload.length);
    } finally {
      await listener.stop();
    }
  });
});

function sleepMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function withTimeout<T>(promise: Promise<T>, milliseconds: number): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`timed out after ${milliseconds} ms`)),
      milliseconds,
    );
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

describe("an aborted selection", () => {
  it("rejects an already aborted signal before probing", async () => {
    const host = new FakeHost();
    const controller = new AbortController();
    const reason = new Error("the client is closed");
    controller.abort(reason);
    const error = await select({ ...host.options(), signal: controller.signal }).catch(
      (err: unknown) => err,
    );
    expect(error).toBe(reason);
    expect(host.probesMade).toEqual([]);
  });

  it("stops probing and rejects within 50 ms when its signal aborts during a retry wait", async () => {
    const host = new FakeHost();
    host.probes.set(system(), Array.from({ length: 7 }, () => info("refused")));
    const controller = new AbortController();
    const reason = new Error("the client is closed");
    let probes = 0;
    const options: SelectOptions = {
      ...host.options(),
      signal: controller.signal,
      probe: (path, kind) => {
        probes += 1;
        return host.probe(path, kind);
      },
      sleep: (ms) => sleepMs(ms),
    };
    const settled = select(options).then(
      (target) => ({ kind: "target" as const, target }),
      (error: unknown) => ({ kind: "error" as const, error }),
    );
    while (probes < 3) {
      await sleepMs(5);
    }
    const before = probes;
    controller.abort(reason);
    const outcome = await withTimeout(settled, 50);
    expect(outcome).toEqual({ kind: "error", error: reason });
    await sleepMs(150);
    expect(probes).toBe(before);
  }, 15000);
});
