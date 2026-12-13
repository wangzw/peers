/**
 * The engine's timers. Node's setTimeout accepts at most 2^31-1 ms, so a
 * lifetime, window or stall timeout longer than that is waited in steps.
 */

/** The longest delay setTimeout accepts, in milliseconds. */
export const MAX_TIMEOUT_MS = 2 ** 31 - 1;

/**
 * Resolves after `ms` milliseconds, waiting in steps of at most
 * `MAX_TIMEOUT_MS`, so any positive duration works. It rejects with the
 * signal's reason when the signal aborts.
 */
export function delay(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted === true) {
    return Promise.reject(signal.reason ?? new Error("aborted"));
  }
  return new Promise((resolve, reject) => {
    let remaining = ms;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const onAbort = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
      reject(signal?.reason ?? new Error("aborted"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    const finish = (): void => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    };
    const step = (): void => {
      if (remaining <= MAX_TIMEOUT_MS) {
        timer = setTimeout(finish, Math.max(0, remaining));
        return;
      }
      remaining -= MAX_TIMEOUT_MS;
      timer = setTimeout(step, MAX_TIMEOUT_MS);
    };
    step();
  });
}
