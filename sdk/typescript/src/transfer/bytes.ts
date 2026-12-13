/**
 * The exact-byte forms of a file message's path and name members. A path on
 * the wire may not be valid UTF-8, so a member keeps its exact bytes and a
 * replacement form in which each invalid byte is one U+FFFD.
 */

import { lower } from "../unicodeTables.js";

const SLASH = 0x2f;
/** Returns the exact bytes of a string's UTF-8 encoding. */
export function utf8(text: string): Buffer {
  return Buffer.from(text, "utf8");
}

/** Reports whether bytes are valid UTF-8. */
export function isValidUtf8(bytes: Uint8Array): boolean {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  try {
    decoder.decode(bytes);
    return true;
  } catch {
    return false;
  }
}

/**
 * Decodes bytes to a string with one U+FFFD for each invalid byte, as Go's
 * range over a string yields them. TextDecoder is not usable for this, since
 * it replaces a whole maximal subpart with one U+FFFD.
 */
export function replaceInvalid(bytes: Uint8Array): string {
  let out = "";
  let index = 0;
  while (index < bytes.length) {
    const length = sequenceLength(bytes, index);
    if (length === 0) {
      out += "�";
      index += 1;
      continue;
    }
    out += Buffer.from(bytes.subarray(index, index + length)).toString("utf8");
    index += length;
  }
  return out;
}

/** Returns the length of the valid UTF-8 sequence at index, or 0 for an invalid byte. */
function sequenceLength(bytes: Uint8Array, index: number): number {
  const first = bytes[index] ?? 0;
  if (first <= 0x7f) {
    return 1;
  }
  if (first >= 0xc2 && first <= 0xdf) {
    return continuation(bytes, index, 1, 0x80, 0xbf) ? 2 : 0;
  }
  if (first >= 0xe0 && first <= 0xef) {
    const low = first === 0xe0 ? 0xa0 : 0x80;
    const high = first === 0xed ? 0x9f : 0xbf;
    return continuation(bytes, index, 1, low, high) && continuation(bytes, index, 2, 0x80, 0xbf)
      ? 3
      : 0;
  }
  if (first >= 0xf0 && first <= 0xf4) {
    const low = first === 0xf0 ? 0x90 : 0x80;
    const high = first === 0xf4 ? 0x8f : 0xbf;
    return continuation(bytes, index, 1, low, high) &&
      continuation(bytes, index, 2, 0x80, 0xbf) &&
      continuation(bytes, index, 3, 0x80, 0xbf)
      ? 4
      : 0;
  }
  return 0;
}

/** continuation reports whether the byte at index + offset lies in the range. */
function continuation(
  bytes: Uint8Array,
  index: number,
  offset: number,
  low: number,
  high: number,
): boolean {
  const byte = bytes[index + offset];
  return byte !== undefined && byte >= low && byte <= high;
}

/**
 * Returns the exact bytes of a wire member: its bytes field when it has one,
 * which must be invalid UTF-8 and the member's replacement form, otherwise
 * the member's own UTF-8. It returns undefined when the bytes field is
 * malformed.
 */
export function exactBytes(text: string, bytes: Uint8Array): Buffer | undefined {
  if (bytes.length > 0) {
    if (isValidUtf8(bytes) || replaceInvalid(bytes) !== text) {
      return undefined;
    }
    return Buffer.from(bytes);
  }
  return utf8(text);
}

/** Splits exact bytes into the member's text and its bytes field. */
export function memberValue(bytes: Uint8Array): { text: string; bytes: Uint8Array } {
  if (isValidUtf8(bytes)) {
    return { text: Buffer.from(bytes).toString("utf8"), bytes: new Uint8Array(0) };
  }
  return { text: replaceInvalid(bytes), bytes: new Uint8Array(bytes) };
}

/**
 * Reports whether a path equals an entry or lies below it by whole `/`
 * components, comparing exact bytes and folding each code point to its simple
 * lowercase when the volume is case-insensitive.
 */
export function isWithin(path: Uint8Array, entry: Uint8Array, insensitive: boolean): boolean {
  const target = insensitive ? foldCase(path) : path;
  const candidate = insensitive ? foldCase(entry) : entry;
  let end = candidate.length;
  while (end > 0 && candidate[end - 1] === SLASH) {
    end -= 1;
  }
  if (target.length === end && equalBytes(target, candidate, end)) {
    return true;
  }
  return target.length > end && target[end] === SLASH && equalBytes(target, candidate, end);
}

/** equalBytes reports whether the first `length` bytes of both values are equal. */
function equalBytes(target: Uint8Array, candidate: Uint8Array, length: number): boolean {
  for (let index = 0; index < length; index++) {
    if ((target[index] ?? 0) !== (candidate[index] ?? 0)) {
      return false;
    }
  }
  return true;
}

/**
 * Returns bytes with each valid code point mapped to its simple lowercase, as
 * the generated table records it; an invalid byte is left unchanged.
 */
export function foldCase(bytes: Uint8Array): Buffer {
  const out: number[] = [];
  let index = 0;
  while (index < bytes.length) {
    const length = sequenceLength(bytes, index);
    if (length === 0) {
      out.push(bytes[index] ?? 0);
      index += 1;
      continue;
    }
    const code = Buffer.from(bytes.subarray(index, index + length)).toString("utf8").codePointAt(0) ?? 0;
    pushCodePoint(out, simpleLower(code));
    index += length;
  }
  return Buffer.from(out);
}

/** simpleLower returns a code point's simple lowercase from the generated table. */
function simpleLower(code: number): number {
  let low = 0;
  let high = lower.length / 2 - 1;
  while (low <= high) {
    const middle = (low + high) >> 1;
    const from = lower[middle * 2] ?? 0;
    const to = lower[middle * 2 + 1] ?? 0;
    if (code < from) {
      high = middle - 1;
    } else if (code > from) {
      low = middle + 1;
    } else {
      return to;
    }
  }
  return code;
}

/** pushCodePoint appends a code point's UTF-8 encoding. */
function pushCodePoint(out: number[], code: number): void {
  if (code <= 0x7f) {
    out.push(code);
  } else if (code <= 0x7ff) {
    out.push(0xc0 | (code >> 6), 0x80 | (code & 0x3f));
  } else if (code <= 0xffff) {
    out.push(0xe0 | (code >> 12), 0x80 | ((code >> 6) & 0x3f), 0x80 | (code & 0x3f));
  } else {
    out.push(
      0xf0 | (code >> 18),
      0x80 | ((code >> 12) & 0x3f),
      0x80 | ((code >> 6) & 0x3f),
      0x80 | (code & 0x3f),
    );
  }
}

/** cutUtf8 cuts a string to at most `max` UTF-8 bytes on a character boundary. */
export function cutUtf8(text: string, max: number): string {
  const bytes = Buffer.from(text, "utf8");
  if (bytes.length <= max) {
    return text;
  }
  let end = max;
  while (end > 0 && (bytes[end] ?? 0) >= 0x80 && (bytes[end] ?? 0) <= 0xbf) {
    end -= 1;
  }
  return bytes.subarray(0, end).toString("utf8");
}
