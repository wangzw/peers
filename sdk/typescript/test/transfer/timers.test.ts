import { afterEach, describe, expect, it, vi } from "vitest";

import { delay, MAX_TIMEOUT_MS } from "../../src/transfer/timers.js";

const DAY = 24 * 60 * 60 * 1000;

afterEach(() => {
  vi.useRealTimers();
});

describe("delay", () => {
  it("waits a duration longer than setTimeout accepts, in steps", async () => {
    vi.useFakeTimers();
    let fired = false;
    const pending = delay(30 * DAY).then(() => {
      fired = true;
    });
    await vi.advanceTimersByTimeAsync(MAX_TIMEOUT_MS);
    expect(fired).toBe(false);
    await vi.advanceTimersByTimeAsync(30 * DAY - MAX_TIMEOUT_MS - 1);
    expect(fired).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(fired).toBe(true);
    await pending;
  });

  it("fires promptly for a short delay and a non-positive one", async () => {
    vi.useFakeTimers();
    let fired = 0;
    const short = delay(10).then(() => {
      fired += 1;
    });
    const none = delay(0).then(() => {
      fired += 1;
    });
    await vi.advanceTimersByTimeAsync(10);
    await Promise.all([short, none]);
    expect(fired).toBe(2);
  });

  it("rejects with an already aborted signal's reason", async () => {
    const controller = new AbortController();
    const reason = new Error("stopped");
    controller.abort(reason);
    await expect(delay(1000, controller.signal)).rejects.toBe(reason);
  });

  it("rejects when the signal aborts while waiting", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const pending = delay(30 * DAY, controller.signal);
    const reason = new Error("stopped");
    controller.abort(reason);
    await expect(pending).rejects.toBe(reason);
  });
});
