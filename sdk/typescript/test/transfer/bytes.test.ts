import { describe, expect, it } from "vitest";

import {
  cutUtf8,
  exactBytes,
  isWithin,
  isValidUtf8,
  memberValue,
  replaceInvalid,
  utf8,
} from "../../src/transfer/bytes.js";
import { quoteUntrusted } from "../../src/transfer/notice.js";

describe("replaceInvalid", () => {
  it("writes one U+FFFD for each invalid byte, not for a whole subpart", () => {
    expect(replaceInvalid(Buffer.from([0xe2, 0x82]))).toBe("��");
    expect(replaceInvalid(Buffer.from([0x61, 0xff, 0x62]))).toBe("a�b");
    expect(replaceInvalid(Buffer.from([0xf0, 0x9f]))).toBe("��");
  });

  it("writes one U+FFFD for an overlong form, a surrogate and a value past U+10FFFF", () => {
    expect(replaceInvalid(Buffer.from([0xc0, 0xaf]))).toBe("��");
    expect(replaceInvalid(Buffer.from([0xed, 0xa0, 0x80]))).toBe("���");
    expect(replaceInvalid(Buffer.from([0xf4, 0x90, 0x80, 0x80]))).toBe("����");
  });

  it("decodes valid multi-byte sequences", () => {
    expect(replaceInvalid(utf8("aé中😀"))).toBe("aé中😀");
  });
});

describe("isValidUtf8", () => {
  it("accepts valid bytes and refuses an invalid one", () => {
    expect(isValidUtf8(utf8("text"))).toBe(true);
    expect(isValidUtf8(Buffer.from([0xff]))).toBe(false);
    expect(isValidUtf8(Buffer.from([0xe2, 0x82]))).toBe(false);
  });
});

describe("exactBytes", () => {
  it("returns the member's own UTF-8 when it has no bytes field", () => {
    expect(exactBytes("a/b", new Uint8Array(0))).toEqual(utf8("a/b"));
  });

  it("returns the bytes field when it is invalid UTF-8 and the member's replacement form", () => {
    const bytes = Buffer.from([0x61, 0xff]);
    expect(exactBytes("a�", bytes)).toEqual(bytes);
  });

  it("refuses a bytes field that is valid UTF-8", () => {
    expect(exactBytes("x", utf8("x"))).toBeUndefined();
  });

  it("refuses a member that is not the replacement form of its bytes", () => {
    expect(exactBytes("a?", Buffer.from([0x61, 0xff]))).toBeUndefined();
  });
});

describe("memberValue", () => {
  it("keeps valid bytes as the member and leaves the bytes field empty", () => {
    expect(memberValue(utf8("a/b"))).toEqual({ text: "a/b", bytes: new Uint8Array(0) });
  });

  it("keeps invalid bytes as the bytes field and writes the replacement form", () => {
    const bytes = Buffer.from([0x61, 0xff]);
    const value = memberValue(bytes);
    expect(value.text).toBe("a�");
    expect(Buffer.from(value.bytes)).toEqual(bytes);
  });
});

describe("cutUtf8", () => {
  it("cuts to at most the byte bound on a character boundary", () => {
    expect(cutUtf8("abc", 10)).toBe("abc");
    expect(cutUtf8("abc", 2)).toBe("ab");
    // "é" is two bytes; a cut between them backs up to the boundary.
    expect(cutUtf8("aéb", 2)).toBe("a");
    expect(Buffer.byteLength(cutUtf8("aéb", 3), "utf8")).toBe(3);
    expect(cutUtf8("😀", 3)).toBe("");
    expect(cutUtf8("😀", 4)).toBe("😀");
    // A refusal's detail is cut at 1024 bytes.
    expect(Buffer.byteLength(cutUtf8("x".repeat(2000), 1024), "utf8")).toBe(1024);
  });
});

describe("quoteUntrusted", () => {
  it("writes the envelope's fixed quoted form, never a JSON encoder's", () => {
    expect(quoteUntrusted('a"b\\c')).toBe('"a\\"b\\\\c"');
    expect(quoteUntrusted("a\nb\tc")).toBe('"a\\u000ab\\u0009c"');
    expect(quoteUntrusted("<>&/")).toBe('"<>&/"');
    expect(quoteUntrusted("\u0085")).toBe('"\\u0085"');
    expect(quoteUntrusted(" ")).toBe('"\\u2028"');
    expect(quoteUntrusted("�")).toBe('"�"');
  });

  it("writes a printable astral code point literally and a tag-block one as a surrogate pair", () => {
    expect(quoteUntrusted("\u{1F600}")).toBe('"\u{1F600}"');
    expect(quoteUntrusted("\u{E0041}")).toBe('"\\udb40\\udc41"');
    expect(quoteUntrusted("\uD800")).toBe('"�"');
  });
});

describe("isWithin", () => {
  it("matches itself and every path below it by whole components", () => {
    expect(isWithin(utf8("/a/b"), utf8("/a/b"), false)).toBe(true);
    expect(isWithin(utf8("/a/b/c"), utf8("/a/b"), false)).toBe(true);
    expect(isWithin(utf8("/a/bc"), utf8("/a/b"), false)).toBe(false);
    expect(isWithin(utf8("/a/b"), utf8("/a/b/"), false)).toBe(true);
  });

  it("folds each code point's simple lowercase when the volume does", () => {
    expect(isWithin(utf8("/A/B"), utf8("/a/b"), true)).toBe(true);
    expect(isWithin(utf8("/A/B"), utf8("/a/b"), false)).toBe(false);
    expect(isWithin(utf8("/Ärger"), utf8("/ärger"), true)).toBe(true);
    expect(isWithin(utf8("/Ärger"), utf8("/ärger"), false)).toBe(false);
  });

  it("compares exact bytes", () => {
    const path = Buffer.concat([utf8("/a/"), Buffer.from([0xff])]);
    expect(isWithin(path, utf8("/a"), false)).toBe(true);
    expect(isWithin(path, Buffer.concat([utf8("/a/"), Buffer.from([0xfe])]), false)).toBe(false);
  });
});
