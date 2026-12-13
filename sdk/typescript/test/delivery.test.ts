/**
 * Tests of the delivery dispatcher: the order deliveries reach the handler in,
 * each outcome it reports, and the close behaviour.
 */

import { performance } from "node:perf_hooks";

import { describe, expect, it } from "vitest";

import {
  Dispatcher,
  type DeliveryReport,
  type IncomingDelivery,
  type Message,
} from "../src/delivery.js";
import { create } from "@bufbuild/protobuf";
import {
  DeliveryOutcome,
  FileMessageSchema,
} from "../src/gen/pkg/peers/localpb/local_pb.js";
import type { Outcome } from "../src/status.js";
import type { Logger } from "../src/topics.js";

const logger: Logger = {
  debug: () => undefined,
  warn: () => undefined,
  error: () => undefined,
};

function delivery(id: number, text = "hi", limitMs = 4000): IncomingDelivery {
  return {
    deliveryId: BigInt(id),
    messageId: `m-${id}`,
    sender: "sender@host",
    text,
    timeLimitMs: limitMs,
  };
}

async function waitUntil(condition: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!condition()) {
    if (performance.now() > deadline) {
      throw new Error("the condition did not become true");
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

const ACCEPTED = DeliveryOutcome.ACCEPTED;
const NOT_ACCEPTED = DeliveryOutcome.NOT_ACCEPTED;
const UNCERTAIN = DeliveryOutcome.UNCERTAIN;

function collect(): { reports: DeliveryReport[]; sink: (report: DeliveryReport) => void } {
  const reports: DeliveryReport[] = [];
  return { reports, sink: (report) => reports.push(report) };
}

describe("the dispatcher", () => {
  it("hands deliveries to the handler one at a time, in arrival order", async () => {
    const order: string[] = [];
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      async (message: Message): Promise<Outcome> => {
        order.push(message.text);
        await new Promise((resolve) => setTimeout(resolve, 1));
        return "accepted";
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1, "a"));
    dispatcher.dispatch(delivery(2, "b"));
    await waitUntil(() => reports.length === 2);
    await dispatcher.close();
    expect(order).toEqual(["a", "b"]);
    expect(reports.map((report) => report.deliveryId)).toEqual([1n, 2n]);
    expect(reports.map((report) => report.outcome)).toEqual([ACCEPTED, ACCEPTED]);
  });

  it("appends the accepted record before it reports acceptance", async () => {
    const order: string[] = [];
    const { sink } = collect();
    const dispatcher = new Dispatcher(
      () => "accepted",
      async () => {
        order.push("record");
      },
      (report) => {
        order.push("report");
        sink(report);
      },
      logger,
    );
    dispatcher.dispatch(delivery(1));
    await waitUntil(() => order.length === 2);
    await dispatcher.close();
    expect(order).toEqual(["record", "report"]);
  });

  it("reports a plain handler's own outcomes", async () => {
    const { reports, sink } = collect();
    const answers: Outcome[] = ["not_accepted", "uncertain"];
    const dispatcher = new Dispatcher(
      () => answers.shift() ?? "uncertain",
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1));
    dispatcher.dispatch(delivery(2));
    await waitUntil(() => reports.length === 2);
    await dispatcher.close();
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: NOT_ACCEPTED, detail: "" },
      { deliveryId: 2n, outcome: UNCERTAIN, detail: "" },
    ]);
  });

  it("treats a result outside the outcome values as uncertain", async () => {
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      () => "nonsense" as unknown as Outcome,
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports).toEqual([{ deliveryId: 1n, outcome: UNCERTAIN, detail: "" }]);
  });

  it("reports a throwing handler as uncertain with the panicked detail", async () => {
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      () => {
        throw new Error("boom");
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: UNCERTAIN, detail: "handler panicked" },
    ]);
  });

  it("rejects a handler that throws after being awaited", async () => {
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      async () => {
        await Promise.resolve();
        throw new Error("later");
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports[0]?.detail).toBe("handler panicked");
  });

  it("reports a late handler as uncertain and moves to the next delivery", async () => {
    const { reports, sink } = collect();
    let secondRan = false;
    const dispatcher = new Dispatcher(
      async (message: Message): Promise<Outcome> => {
        if (message.text === "late") {
          await new Promise((resolve) => setTimeout(resolve, 1000));
          return "accepted";
        }
        secondRan = true;
        return "accepted";
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1, "late", 20));
    dispatcher.dispatch(delivery(2, "next"));
    await waitUntil(() => reports.length === 2);
    await dispatcher.close();
    expect(secondRan).toBe(true);
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: UNCERTAIN, detail: "time limit reached" },
      { deliveryId: 2n, outcome: ACCEPTED, detail: "" },
    ]);
  });

  it("reports a delivery queued past its deadline as not accepted", async () => {
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      async (message: Message): Promise<Outcome> => {
        if (message.text === "first") {
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
        return "accepted";
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1, "first", 5000));
    dispatcher.dispatch(delivery(2, "waited", 10));
    await waitUntil(() => reports.length === 2);
    await dispatcher.close();
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: ACCEPTED, detail: "" },
      { deliveryId: 2n, outcome: NOT_ACCEPTED, detail: "waited past its time limit" },
    ]);
  });

  it("reports the closing detail for a delivery dispatched while closing", async () => {
    const { reports, sink } = collect();
    let called = false;
    const dispatcher = new Dispatcher(
      () => {
        called = true;
        return "accepted";
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.markClosing();
    dispatcher.dispatch(delivery(1));
    await dispatcher.close();
    expect(called).toBe(false);
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: NOT_ACCEPTED, detail: "closing" },
    ]);
  });

  it("settles a queued delivery closing and keeps the running handler", async () => {
    const { reports, sink } = collect();
    let started = false;
    const dispatcher = new Dispatcher(
      async (): Promise<Outcome> => {
        started = true;
        await new Promise((resolve) => setTimeout(resolve, 100));
        return "accepted";
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1, "run", 5000));
    await waitUntil(() => started);
    dispatcher.dispatch(delivery(2, "queued", 5000));
    const closing = dispatcher.close();
    await closing;
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: ACCEPTED, detail: "" },
      { deliveryId: 2n, outcome: NOT_ACCEPTED, detail: "closing" },
    ]);
  });

  it("returns from close after the running handler at most at its deadline", async () => {
    const { reports, sink } = collect();
    let started = false;
    const dispatcher = new Dispatcher(
      async (): Promise<Outcome> => {
        started = true;
        await new Promise((resolve) => setTimeout(resolve, 5000));
        return "accepted";
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1, "run", 200));
    await waitUntil(() => started);
    const first = performance.now();
    await dispatcher.close();
    const elapsed = performance.now() - first;
    expect(elapsed).toBeGreaterThanOrEqual(150);
    expect(elapsed).toBeLessThan(2000);
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: UNCERTAIN, detail: "time limit reached" },
    ]);
  });

  it("aborts the handler's signal at the delivery's deadline", async () => {
    const { reports, sink } = collect();
    let aborted: Promise<void> | undefined;
    const dispatcher = new Dispatcher(
      (message, signal) => {
        aborted = new Promise<void>((resolve) => {
          if (signal.aborted) {
            resolve();
            return;
          }
          signal.addEventListener("abort", () => resolve(), { once: true });
        });
        return new Promise<Outcome>(() => undefined);
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1, "wait", 30));
    await aborted;
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports[0]?.outcome).toBe(UNCERTAIN);
    expect(reports[0]?.detail).toBe("time limit reached");
  });

  it("leaves a handler that rejects after its deadline ignored", async () => {
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      async (): Promise<Outcome> => {
        await new Promise((resolve) => setTimeout(resolve, 100));
        throw new Error("late rejection");
      },
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1, "late", 10));
    await waitUntil(() => reports.length === 1);
    expect(reports[0]?.detail).toBe("time limit reached");
    // Give the handler time to reject; an unhandled rejection would fail this run.
    await new Promise((resolve) => setTimeout(resolve, 150));
    await dispatcher.close();
  });

  it("reports acceptance even when the accepted record fails", async () => {
    const errors: unknown[] = [];
    const failing: Logger = {
      debug: () => undefined,
      warn: () => undefined,
      error: (_message, attrs) => errors.push(attrs),
    };
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      () => "accepted",
      async () => {
        throw new Error("store failed");
      },
      sink,
      failing,
    );
    dispatcher.dispatch(delivery(1));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports[0]?.outcome).toBe(ACCEPTED);
    expect(errors).toHaveLength(1);
  });

  it("keeps settling deliveries when the report sink throws once", async () => {
    const { reports } = collect();
    let calls = 0;
    const sink = (report: DeliveryReport): void => {
      calls += 1;
      if (calls === 1) {
        throw new Error("sink failed");
      }
      reports.push(report);
    };
    const dispatcher = new Dispatcher(
      () => "accepted",
      async () => undefined,
      sink,
      logger,
    );
    dispatcher.dispatch(delivery(1));
    dispatcher.dispatch(delivery(2));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports[0]?.deliveryId).toBe(2n);
  });
});

describe("the dispatcher's file deliveries", () => {
  function fileDelivery(id: number, limitMs = 4000): IncomingDelivery {
    return {
      ...delivery(id, "", limitMs),
      file: create(FileMessageSchema, { offerId: "7c1e5f2a-0000-4000-8000-000000000000" }),
      senderUniqueAddress: "alice [3f2a1c]@a".repeat(1) + "a".repeat(63),
      senderAllowed: true,
    };
  }

  it("hands a file delivery to the engine, not the handler, and answers after the report", async () => {
    const order: string[] = [];
    const { sink } = collect();
    const dispatcher = new Dispatcher(
      () => {
        order.push("handler");
        return "accepted";
      },
      async () => {
        order.push("record");
      },
      (report) => {
        order.push(`report:${report.outcome === ACCEPTED ? "accepted" : "other"}`);
        sink(report);
      },
      logger,
      () => {
        order.push("file");
        return () => order.push("answer");
      },
    );
    dispatcher.dispatch(fileDelivery(1));
    await waitUntil(() => order.includes("answer"));
    await dispatcher.close();
    expect(order).toEqual(["file", "report:accepted", "answer"]);
  });

  it("reports a file delivery the engine handled without an answer as accepted", async () => {
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      () => "not_accepted",
      async () => undefined,
      sink,
      logger,
      () => undefined,
    );
    dispatcher.dispatch(fileDelivery(1));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports).toEqual([{ deliveryId: 1n, outcome: ACCEPTED, detail: "" }]);
  });

  it("reports a throwing file sink as uncertain and runs no answer", async () => {
    const { reports, sink } = collect();
    const errors: unknown[] = [];
    const failing: Logger = {
      debug: () => undefined,
      warn: () => undefined,
      error: (_message, attrs) => errors.push(attrs),
    };
    const dispatcher = new Dispatcher(
      () => "accepted",
      async () => undefined,
      sink,
      failing,
      () => {
        throw new Error("engine failed");
      },
    );
    dispatcher.dispatch(fileDelivery(1));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports).toEqual([
      { deliveryId: 1n, outcome: UNCERTAIN, detail: "handler panicked" },
    ]);
    expect(errors).toHaveLength(1);
  });

  it("reports a file sink that misses the deadline as uncertain", async () => {
    const { reports, sink } = collect();
    const dispatcher = new Dispatcher(
      () => "accepted",
      async () => undefined,
      sink,
      logger,
      () => new Promise<void>(() => undefined),
    );
    dispatcher.dispatch(fileDelivery(1, 20));
    await waitUntil(() => reports.length === 1);
    await dispatcher.close();
    expect(reports[0]?.outcome).toBe(UNCERTAIN);
    expect(reports[0]?.detail).toBe("time limit reached");
  });
});
