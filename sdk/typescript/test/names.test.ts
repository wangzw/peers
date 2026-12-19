import { describe, expect, it } from "vitest";

import {
  InvalidArgumentError,
  InvalidNameError,
  STABLE_ID_TEXT,
} from "../src/errors.js";
import {
  checkName,
  checkStableId,
  cleanSignature,
  hasSessionIdForm,
  normalizeName,
  wireText,
} from "../src/names.js";
import { Code } from "../src/status.js";

const ZWJ = "\u200D";
const NBSP = " ";
const PRIVATE_USE = "";
const COMBINING_ACUTE = "́";
const REPLACEMENT = "�";
const HIGH_SURROGATE = "\uD800";
const LOW_SURROGATE = "\uDC00";
const SURROGATE_PAIR = "😀";
const BOM = "\uFEFF";
const BACKSLASH = "\\";

function refusal(name: string): InvalidNameError {
  try {
    checkName(name);
  } catch (error) {
    expect(error).toBeInstanceOf(InvalidNameError);
    return error as InvalidNameError;
  }
  throw new Error(`checkName accepted ${JSON.stringify(name)}`);
}

function stableRefusal(value: string): InvalidArgumentError {
  try {
    checkStableId(value);
  } catch (error) {
    expect(error).toBeInstanceOf(InvalidArgumentError);
    return error as InvalidArgumentError;
  }
  throw new Error(`checkStableId accepted ${JSON.stringify(value)}`);
}

describe("the name rule", () => {
  it("names each broken rule with the envelope's text", () => {
    const cases: Array<[string, string]> = [
      ["", "is empty"],
      ["a".repeat(129), "is longer than 128 bytes"],
      ["a\u0001b", "contains a control or format character"],
      ["a" + ZWJ + "b", "contains a control or format character"],
      ["a b", "contains whitespace"],
      ["a" + NBSP + "b", "contains whitespace"],
      ["Bot", "contains an uppercase letter"],
      ["a@b", 'contains "@"'],
      ["a*b", 'contains "*"'],
      [PRIVATE_USE, "has no character a receiver can read"],
    ];
    for (const [name, rule] of cases) {
      const error = refusal(name);
      expect(error.rule, JSON.stringify(name)).toBe(rule);
      expect(error.message, JSON.stringify(name)).toBe(`the name ${rule}`);
    }
  });

  it("reports the first broken rule", () => {
    expect(refusal("A B").rule).toBe("contains whitespace");
    expect(refusal("a b@c").rule).toBe("contains whitespace");
    expect(refusal("A@b").rule).toBe("contains an uppercase letter");
    expect(refusal("A".repeat(129)).rule).toBe("is longer than 128 bytes");
  });

  it("accepts a compliant name", () => {
    checkName("bot");
    checkName("a".repeat(128));
    checkName("école");
    checkName("x-y_z#1");
    checkName("a" + COMBINING_ACUTE);
  });

  it("accepts a trailing hyphen the rule does not cut", () => {
    checkName("bot-");
    checkName("-");
    checkName("a--");
    checkName("a".repeat(127) + "-");
  });

  it("judges lone surrogates as U+FFFD", () => {
    expect(wireText(HIGH_SURROGATE)).toBe(REPLACEMENT);
    expect(wireText(LOW_SURROGATE)).toBe(REPLACEMENT);
    expect(wireText(SURROGATE_PAIR)).toBe("\u{1F600}");
    expect(wireText("a" + HIGH_SURROGATE + LOW_SURROGATE + "b")).toBe("a\u{10000}b");
    expect(wireText("a" + HIGH_SURROGATE + "b")).toBe("a" + REPLACEMENT + "b");
    checkName(HIGH_SURROGATE.repeat(42));
    expect(refusal(HIGH_SURROGATE.repeat(43)).rule).toBe("is longer than 128 bytes");
  });

  it("accepts a multibyte name of exactly 128 bytes and refuses one of 129", () => {
    checkName("é".repeat(64));
    expect(refusal("é".repeat(64) + "a").rule).toBe("is longer than 128 bytes");
    checkName("\u{1F600}".repeat(32));
    expect(refusal("\u{1F600}".repeat(32) + "a").rule).toBe("is longer than 128 bytes");
  });

  it("refuses U+FEFF as a format character, not as whitespace", () => {
    // JavaScript's /\s/ matches U+FEFF; the generated Cf table names it first.
    expect(/\s/.test(BOM)).toBe(true);
    expect(refusal(BOM + "a").rule).toBe("contains a control or format character");
    expect(refusal("a" + BOM).rule).toBe("contains a control or format character");
  });

  it("finds an uppercase letter through the generated lowerChanges table", () => {
    expect(refusal("Bot").rule).toBe("contains an uppercase letter");
    expect(refusal("École").rule).toBe("contains an uppercase letter");
    expect(refusal("İ").rule).toBe("contains an uppercase letter");
  });

  it("refuses a name the receiver could not read a character of", () => {
    expect(refusal(PRIVATE_USE).rule).toBe("has no character a receiver can read");
    expect(refusal(BACKSLASH).rule).toBe("has no character a receiver can read");
  });
});

describe("the stable identifier rule", () => {
  it("accepts a stable identifier of 1 to 512 bytes", () => {
    checkStableId("a");
    checkStableId("a".repeat(512));
    checkStableId("é".repeat(256));
    checkStableId(HIGH_SURROGATE);
  });

  it("refuses a stable identifier outside the rule with the table's text", () => {
    const values = [
      "",
      "a".repeat(513),
      "é".repeat(256) + "a",
      "a\u0001b",
      "a" + ZWJ + "b",
      HIGH_SURROGATE.repeat(171),
    ];
    for (const value of values) {
      const error = stableRefusal(value);
      expect(error.code, JSON.stringify(value)).toBe(Code.InvalidArgument);
      expect(error.text, JSON.stringify(value)).toBe(STABLE_ID_TEXT);
      expect(error.message, JSON.stringify(value)).toBe(
        `invalid_argument: ${STABLE_ID_TEXT}`,
      );
    }
  });
});

describe("the session identifier form", () => {
  it("accepts a session id of 1 to 256 bytes", () => {
    expect(hasSessionIdForm("a")).toBe(true);
    expect(hasSessionIdForm("session-1")).toBe(true);
    expect(hasSessionIdForm("é".repeat(128))).toBe(true);
    expect(hasSessionIdForm("\u{1F600}".repeat(64))).toBe(true);
    expect(hasSessionIdForm(SURROGATE_PAIR)).toBe(true);
  });

  it("refuses a session id outside the rule", () => {
    const values = [
      "",
      "a".repeat(257),
      "é".repeat(128) + "a",
      "\u{1F600}".repeat(64) + "a",
      "a\u0000b",
      "a\u001fb",
      "a\u007fb",
      "a\u009fb",
      "a" + ZWJ + "b",
      "a" + BOM + "b",
      "a\u200Eb",
      "a" + HIGH_SURROGATE + "b",
      "a" + LOW_SURROGATE + "b",
      HIGH_SURROGATE,
      LOW_SURROGATE,
    ];
    for (const value of values) {
      expect(hasSessionIdForm(value), JSON.stringify(value)).toBe(false);
    }
  });

  it("judges a lone surrogate as not valid UTF-8, unlike the stable identifier rule", () => {
    checkStableId(HIGH_SURROGATE);
    expect(hasSessionIdForm(HIGH_SURROGATE)).toBe(false);
    expect(hasSessionIdForm(LOW_SURROGATE)).toBe(false);
    expect(hasSessionIdForm("a" + HIGH_SURROGATE + LOW_SURROGATE + "b")).toBe(true);
  });
});

describe("the helpers behind the rules", () => {
  it("normalizes a name as the envelope rule does", () => {
    expect(normalizeName("a\u0001b" + ZWJ + "c")).toBe("abc");
    expect(normalizeName("  A B  ")).toBe("a-b");
    expect(normalizeName("Bot")).toBe("bot");
    expect(normalizeName("é".repeat(65))).toBe("é".repeat(64));
    expect(normalizeName("a".repeat(127) + "-b")).toBe("a".repeat(127));
  });

  it("drops a trailing hyphen only when the cut left it", () => {
    expect(normalizeName("bot-")).toBe("bot-");
    expect(normalizeName("-")).toBe("-");
    expect(normalizeName("a--")).toBe("a--");
    expect(normalizeName("a".repeat(127) + "-")).toBe("a".repeat(127) + "-");
    expect(normalizeName("a".repeat(127) + "-b")).toBe("a".repeat(127));
  });

  it("cleans a signature as a receiving session sees it", () => {
    expect(cleanSignature('a"b<c>d' + BACKSLASH + "e")).toBe("abcde");
    expect(cleanSignature("  bot  ")).toBe("bot");
    expect(cleanSignature(PRIVATE_USE)).toBe("");
    expect(cleanSignature("a".repeat(100))).toBe("a".repeat(64));
    expect(cleanSignature("a" + COMBINING_ACUTE)).toBe("a" + COMBINING_ACUTE);
  });
});
