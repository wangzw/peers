/**
 * Tests of the queue that serializes one agent's store calls.
 */

import { describe, expect, it } from "vitest";

import { StoreQueue } from "../src/store.js";

function flush(): Promise<void> {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

describe("StoreQueue", () => {
  it("runs the queued store calls one at a time, in queue order", async () => {
    const events: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const queue = new StoreQueue();

    const first = queue.run(async () => {
      events.push("first in");
      await gate;
      events.push("first out");
      return "first";
    });
    const second = queue.run(async () => {
      events.push("second in");
      return "second";
    });

    await flush();
    expect(events).toEqual(["first in"]);

    release();
    await expect(first).resolves.toBe("first");
    await expect(second).resolves.toBe("second");
    expect(events).toEqual(["first in", "first out", "second in"]);
  });

  it("lets a rejection reach its caller and keeps running the calls after it", async () => {
    const queue = new StoreQueue();

    await expect(
      queue.run(async () => {
        throw new Error("disk");
      }),
    ).rejects.toThrow("disk");
    await expect(queue.run(async () => "later")).resolves.toBe("later");
  });

  it("runs a store call to its end after the caller's signal aborts", async () => {
    const controller = new AbortController();
    let finished = false;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const queue = new StoreQueue();

    const call = queue.run(async () => {
      await gate;
      finished = true;
      return "done";
    });

    await flush();
    controller.abort(new Error("the caller went away"));
    expect(finished).toBe(false);

    release();
    await expect(call).resolves.toBe("done");
    expect(finished).toBe(true);
  });
});
