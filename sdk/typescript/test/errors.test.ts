import { create } from "@bufbuild/protobuf";
import { Code as ConnectCode, ConnectError } from "@connectrpc/connect";
import { describe, expect, it } from "vitest";

import {
  AmbiguousError,
  BrokerDegradedError,
  BrokerError,
  BrokerOfflineError,
  BrokerUnavailableError,
  BusyError,
  ConnectionLostError,
  DeliveryUnknownError,
  DELIVERY_UNKNOWN_TEXT,
  EARLIER_SESSION_ID_TEXT,
  EMPTY_TOPIC_NAME_TEXT,
  InboxUnwritableError,
  InternalError,
  InvalidArgumentError,
  InvalidNameError,
  LISTING_NOT_MADE_TEXT,
  NotFoundError,
  NotRegisteredError,
  NotVisibleError,
  NOT_REGISTERED_TEXT,
  PairingRejectedError,
  PeersError,
  PeerUnreachableError,
  PermissionDeniedError,
  QuotaExceededError,
  RefusedError,
  RelayFailedError,
  REMEMBERED_SESSION_ID_TEXT,
  REPORT_SESSION_PLAIN_TEXT,
  SEND_NOT_MADE_TEXT,
  SESSION_FAILED_TEXT,
  SESSION_ID_TEXT,
  SESSION_MEMORY_TEXT,
  SESSION_PROCESS_TEXT,
  SESSION_SAME_PROCESS_TEXT,
  SESSION_TOPICS_TEXT,
  TooLargeError,
  UnspecifiedError,
  VersionMismatchError,
  brokerErrorFrom,
  deliveryUnknown,
  notRegistered,
} from "../src/errors.js";
import {
  ErrorCode,
  ErrorDetailSchema,
  RelayFailureReason,
} from "../src/gen/pkg/peers/localpb/local_pb.js";
import { Code } from "../src/status.js";

type BrokerErrorClass = new (...args: never[]) => BrokerError;

const classes: Record<string, BrokerErrorClass> = {
  Unspecified: UnspecifiedError,
  InvalidArgument: InvalidArgumentError,
  TooLarge: TooLargeError,
  NotFound: NotFoundError,
  Ambiguous: AmbiguousError,
  NotVisible: NotVisibleError,
  PeerUnreachable: PeerUnreachableError,
  InboxUnwritable: InboxUnwritableError,
  DeliveryUnknown: DeliveryUnknownError,
  PairingRejected: PairingRejectedError,
  PermissionDenied: PermissionDeniedError,
  NotRegistered: NotRegisteredError,
  VersionMismatch: VersionMismatchError,
  QuotaExceeded: QuotaExceededError,
  Internal: InternalError,
  BrokerOffline: BrokerOfflineError,
  BrokerDegraded: BrokerDegradedError,
  RelayFailed: RelayFailedError,
  ConnectionLost: ConnectionLostError,
  Refused: RefusedError,
  Busy: BusyError,
};

function pascal(name: string): string {
  return name
    .toLowerCase()
    .split("_")
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join("");
}

function generatedCodes(): Array<[string, ErrorCode]> {
  const out: Array<[string, ErrorCode]> = [];
  for (const [name, value] of Object.entries(ErrorCode)) {
    if (typeof value === "number") {
      out.push([name, value]);
    }
  }
  return out;
}

function refusal(code: ErrorCode, text = "refused"): ConnectError {
  return new ConnectError(text, ConnectCode.FailedPrecondition, {}, [
    { desc: ErrorDetailSchema, value: create(ErrorDetailSchema, { code, message: text }) },
  ]);
}

describe("the Broker error classes", () => {
  it("gives every generated error code its Code entry and its own class", () => {
    const mapped = generatedCodes().map(([name, value]) => {
      const key = pascal(name);
      expect((Code as Record<string, number>)[key], key).toBe(value);
      const type = classes[key];
      expect(type, key).toBeDefined();
      const error = brokerErrorFrom(refusal(value));
      expect(error, key).toBeInstanceOf(BrokerError);
      expect(error, key).toBeInstanceOf(type);
      return { error, type };
    });
    for (const { error, type } of mapped) {
      for (const other of Object.values(classes)) {
        if (other !== type) {
          expect(error).not.toBeInstanceOf(other);
        }
      }
    }
  });

  it("keeps an unknown code's number", () => {
    const error = brokerErrorFrom(refusal(99 as ErrorCode, "odd")) as BrokerError;
    expect(error.constructor).toBe(BrokerError);
    expect(error.code).toBe(99);
    expect(error.message).toBe("99: odd");
  });

  it("renders a refusal's message as its code name and the Broker's text", () => {
    const error = brokerErrorFrom(refusal(ErrorCode.INVALID_ARGUMENT, "bad")) as InvalidArgumentError;
    expect(error.text).toBe("bad");
    expect(error.message).toBe("invalid_argument: bad");
  });

  it("carries the Broker's fingerprint and the relay failure reason", () => {
    const detail = create(ErrorDetailSchema, {
      code: ErrorCode.RELAY_FAILED,
      message: "relay failed",
      originatingBrokerFingerprint: Uint8Array.from([0xab, 0xcd]),
      relayReason: RelayFailureReason.NO_KEY,
    });
    const error = brokerErrorFrom(
      new ConnectError("relay failed", ConnectCode.Unavailable, {}, [
        { desc: ErrorDetailSchema, value: detail },
      ]),
    ) as BrokerError;
    expect(error).toBeInstanceOf(RelayFailedError);
    expect(error.broker).toBe("abcd");
    expect(error.relayReason).toBe("no_key");
  });

  it("returns an error without an ErrorDetail unchanged", () => {
    const plain = new Error("boom");
    expect(brokerErrorFrom(plain)).toBe(plain);
    const connect = new ConnectError("boom", ConnectCode.Internal);
    expect(brokerErrorFrom(connect)).toBe(connect);
    expect(brokerErrorFrom(undefined)).toBeUndefined();
  });
});

describe("the errors the SDK produces itself", () => {
  it("keeps the two forms of DeliveryUnknownError apart", () => {
    const answered = brokerErrorFrom(
      refusal(ErrorCode.DELIVERY_UNKNOWN, "lost"),
    ) as DeliveryUnknownError;
    expect(answered.brokerAnswered).toBe(true);
    expect(answered.message).toBe("delivery_unknown: lost");

    const made = deliveryUnknown("the connection dropped");
    expect(made.brokerAnswered).toBe(false);
    expect(made.message).toBe(
      DELIVERY_UNKNOWN_TEXT.replace("{cause}", "the connection dropped"),
    );
    expect(made.message.startsWith("delivery_unknown:")).toBe(false);
  });

  it("keeps dollar patterns in the delivery-unknown cause", () => {
    const made = deliveryUnknown("a$&b$$c");
    expect(made.message).toBe(DELIVERY_UNKNOWN_TEXT.replace("{cause}", () => "a$&b$$c"));
    expect(made.message.endsWith("a$&b$$c")).toBe(true);
    expect(made.message.includes("{cause}")).toBe(false);
  });

  it("builds the not_registered refusal", () => {
    const error = notRegistered();
    expect(error).toBeInstanceOf(NotRegisteredError);
    expect(error.code).toBe(Code.NotRegistered);
    expect(error.message).toBe(`not_registered: ${NOT_REGISTERED_TEXT}`);
  });

  it("takes the connector's text on a Hello version mismatch", () => {
    const unavailable = new BrokerUnavailableError(
      "version_mismatch",
      "the running Broker speaks local protocol version 2; this program speaks version 1",
      "restart the Broker of this account with the same peers version as this program, " +
        "either with `peers-broker install` or by running `peers-broker run` in a terminal; " +
        "this program reconnects by itself",
    );
    const error = new VersionMismatchError({
      code: Code.VersionMismatch,
      text: unavailable.detail,
      unavailable,
    });
    expect(error).toBeInstanceOf(VersionMismatchError);
    expect(error.unavailable).toBe(unavailable);
    expect(error.message).toBe(
      "the running Broker speaks local protocol version 2; this program speaks version 1. " +
        "To fix it, restart the Broker of this account with the same peers version as this " +
        "program, either with `peers-broker install` or by running `peers-broker run` in a " +
        "terminal; this program reconnects by itself",
    );
  });

  it("appends a remedy to a BrokerUnavailableError's message", () => {
    const withRemedy = new BrokerUnavailableError(
      "no_broker",
      "no Broker runs for this account",
      "run peers-broker install",
    );
    expect(withRemedy.message).toBe(
      "no Broker runs for this account. To fix it, run peers-broker install",
    );
    expect(withRemedy.phase).toBe("no_broker");
    expect(withRemedy.detail).toBe("no Broker runs for this account");
    expect(withRemedy.remedy).toBe("run peers-broker install");

    const without = new BrokerUnavailableError("unavailable", "the socket did not answer");
    expect(without.message).toBe("the socket did not answer");
    expect(without.remedy).toBe("");
  });

  it("renders a name refusal as the rule it broke", () => {
    const error = new InvalidNameError("contains whitespace");
    expect(error).toBeInstanceOf(PeersError);
    expect(error.rule).toBe("contains whitespace");
    expect(error.message).toBe("the name contains whitespace");
  });

  it("builds errors that are Error objects", () => {
    const error = new PeersError("boom");
    expect(error).toBeInstanceOf(Error);
    expect(error.message).toBe("boom");
  });
});

describe("the texts the SDK produces", () => {
  it("keeps the contract texts byte for byte", () => {
    expect(NOT_REGISTERED_TEXT).toBe("the agent is not registered with the Broker");
    expect(EMPTY_TOPIC_NAME_TEXT).toBe("the topic name must not be empty");
    expect(SEND_NOT_MADE_TEXT).toBe("the send was not made: {cause}");
    expect(LISTING_NOT_MADE_TEXT).toBe("the listing was not made: {cause}");
    expect(DELIVERY_UNKNOWN_TEXT).toBe(
      "the send ended without the Broker's answer, so the message may already have been delivered: {cause}",
    );
    expect(SESSION_ID_TEXT).toBe(
      "the session id must be 1 to 256 bytes of UTF-8 without control or format characters",
    );
    expect(EARLIER_SESSION_ID_TEXT).toBe(
      "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters",
    );
    expect(REMEMBERED_SESSION_ID_TEXT).toBe(
      "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters",
    );
    expect(SESSION_PROCESS_TEXT).toBe(
      "the session report must give a positive process id and start time",
    );
    expect(SESSION_SAME_PROCESS_TEXT).toBe(
      "every registration of this agent must report the same process",
    );
    expect(SESSION_TOPICS_TEXT).toBe(
      "an agent registered with its session takes its topics from the Broker; give it no topics to join",
    );
    expect(SESSION_MEMORY_TEXT).toBe(
      "an agent registered without its session takes no session memory",
    );
    expect(SESSION_FAILED_TEXT).toBe("the session report could not be made: {cause}");
    expect(REPORT_SESSION_PLAIN_TEXT).toBe(
      "this agent was registered without its session",
    );
  });
});
