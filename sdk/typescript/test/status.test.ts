import { describe, expect, it } from "vitest";

import {
  AgentStatus,
  DeliveryOutcome,
  ErrorCode,
  NotRegisteredReason,
  RelayFailureReason,
} from "../src/gen/pkg/peers/localpb/local_pb.js";
import {
  Code,
  codeName,
  outcomeToProto,
  reasonName,
  registrationStatus,
  relayReasonName,
  reportStatus,
  statusFromProto,
} from "../src/status.js";

function pascal(name: string): string {
  return name
    .toLowerCase()
    .split("_")
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join("");
}

describe("the error codes", () => {
  it("gives every generated error code its Code entry with the same number", () => {
    const generated = Object.entries(ErrorCode).filter(([, value]) => typeof value === "number");
    for (const [name, value] of generated) {
      expect((Code as Record<string, number>)[pascal(name)], name).toBe(value);
    }
    expect(Object.keys(Code)).toHaveLength(generated.length);
  });

  it("names a code by its generated name, or by its number when unknown", () => {
    expect(codeName(Code.NotFound)).toBe("not_found");
    expect(codeName(Code.RelayFailed)).toBe("relay_failed");
    expect(codeName(99)).toBe("99");
  });
});

describe("the status conversions", () => {
  it("maps a wire status to the status union", () => {
    expect(statusFromProto(undefined)).toBe("unset");
    expect(statusFromProto(AgentStatus.UNSPECIFIED)).toBe("unknown");
    expect(statusFromProto(AgentStatus.IDLE)).toBe("idle");
    expect(statusFromProto(AgentStatus.BUSY)).toBe("busy");
    expect(statusFromProto(AgentStatus.WAITING)).toBe("waiting");
    expect(statusFromProto(AgentStatus.SHELL)).toBe("shell");
    expect(statusFromProto(9)).toBe("unknown");
  });

  it("states no status at registration for unset and reports the others", () => {
    expect(registrationStatus("unset")).toBeUndefined();
    expect(registrationStatus("idle")).toBe(AgentStatus.IDLE);
    expect(registrationStatus("unknown")).toBe(AgentStatus.UNSPECIFIED);
    expect(reportStatus("unset")).toBe(AgentStatus.UNSPECIFIED);
    expect(reportStatus("unknown")).toBe(AgentStatus.UNSPECIFIED);
    expect(reportStatus("busy")).toBe(AgentStatus.BUSY);
    expect(reportStatus("shell")).toBe(AgentStatus.SHELL);
  });

  it("maps a handler outcome to the wire", () => {
    expect(outcomeToProto("accepted")).toBe(DeliveryOutcome.ACCEPTED);
    expect(outcomeToProto("not_accepted")).toBe(DeliveryOutcome.NOT_ACCEPTED);
    expect(outcomeToProto("uncertain")).toBe(DeliveryOutcome.UNCERTAIN);
  });
});

describe("the reason names", () => {
  it("names a not_registered reason", () => {
    expect(reasonName(NotRegisteredReason.UNSPECIFIED)).toBe("");
    expect(reasonName(NotRegisteredReason.BROKER_DEGRADED)).toBe("broker_degraded");
    expect(reasonName(99)).toBe("99");
  });

  it("names a relay failure reason", () => {
    expect(relayReasonName(RelayFailureReason.UNSPECIFIED)).toBe("");
    expect(relayReasonName(RelayFailureReason.NO_KEY)).toBe("no_key");
    expect(relayReasonName(99)).toBe("99");
  });
});
