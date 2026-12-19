/**
 * The name rule and the stable identifier rule, applied to the bytes the SDK
 * sends.
 */

import { InvalidArgumentError, InvalidNameError, STABLE_ID_TEXT } from "./errors.js";
import { Code } from "./status.js";
import { cc, cf, lowerChanges, print, space } from "./unicodeTables.js";

const MAX_NAME_BYTES = 128;
const MAX_STABLE_ID_BYTES = 512;
const MAX_SESSION_ID_BYTES = 256;
const MAX_SIGNATURE_RUNES = 64;

const encoder = new TextEncoder();

/**
 * Returns `value` as the SDK encodes it: each lone surrogate becomes U+FFFD and
 * a surrogate pair stays the one code point it encodes.
 */
export function wireText(value: string): string {
  let out = "";
  for (const char of value) {
    const code = char.codePointAt(0) ?? 0;
    out += code >= 0xd800 && code <= 0xdfff ? "�" : char;
  }
  return out;
}

function inRanges(ranges: readonly number[], code: number): boolean {
  let low = 0;
  let high = ranges.length / 2 - 1;
  while (low <= high) {
    const middle = (low + high) >> 1;
    const start = ranges[middle * 2] ?? 0;
    const end = ranges[middle * 2 + 1] ?? -1;
    if (code < start) {
      high = middle - 1;
    } else if (code > end) {
      low = middle + 1;
    } else {
      return true;
    }
  }
  return false;
}

function isControl(code: number): boolean {
  return inRanges(cc, code);
}

function isFormat(code: number): boolean {
  return inRanges(cf, code);
}

function isSpace(code: number): boolean {
  return inRanges(space, code);
}

function changesUnderLowercasing(code: number): boolean {
  return inRanges(lowerChanges, code);
}

function isPrintable(code: number): boolean {
  return inRanges(print, code);
}

function codePoints(value: string): readonly number[] {
  const out: number[] = [];
  for (const char of value) {
    out.push(char.codePointAt(0) ?? 0);
  }
  return out;
}

function fromCodePoints(codes: readonly number[]): string {
  let out = "";
  for (const code of codes) {
    out += String.fromCodePoint(code);
  }
  return out;
}

function hasAny(value: string, predicate: (code: number) => boolean): boolean {
  for (const char of value) {
    if (predicate(char.codePointAt(0) ?? 0)) {
      return true;
    }
  }
  return false;
}

function hasControlOrFormat(value: string): boolean {
  return hasAny(value, (code) => isControl(code) || isFormat(code));
}

function trimSpace(codes: readonly number[]): readonly number[] {
  let start = 0;
  let end = codes.length;
  while (start < end && isSpace(codes[start] ?? 0)) {
    start += 1;
  }
  while (end > start && isSpace(codes[end - 1] ?? 0)) {
    end -= 1;
  }
  return codes.slice(start, end);
}

function truncateToBytes(codes: readonly number[], max: number): readonly number[] {
  const out: number[] = [];
  let size = 0;
  for (const code of codes) {
    const width = encoder.encode(String.fromCodePoint(code)).length;
    if (size + width > max) {
      break;
    }
    out.push(code);
    size += width;
  }
  return out;
}

/**
 * Returns `signature` as a receiving session sees it: double quotes, angle
 * brackets, backslashes, unprintable code points and surrounding whitespace
 * are dropped, and at most 64 code points are kept.
 */
export function cleanSignature(signature: string): string {
  const kept: number[] = [];
  for (const code of codePoints(signature)) {
    if (code === 0x22 || code === 0x3c || code === 0x3e || code === 0x5c) {
      continue;
    }
    if (isPrintable(code)) {
      kept.push(code);
    }
  }
  return fromCodePoints(trimSpace(kept).slice(0, MAX_SIGNATURE_RUNES));
}

/**
 * Returns `name` as the envelope rule normalizes it: control and format
 * characters dropped, surrounding whitespace trimmed, the result lowercased
 * and every remaining whitespace character replaced by a hyphen. A result
 * longer than 128 bytes is cut to 128 bytes on a character boundary, and a
 * trailing hyphen left by the cut is dropped; a shorter result keeps its
 * trailing hyphen.
 */
export function normalizeName(name: string): string {
  const kept: number[] = [];
  for (const code of codePoints(name)) {
    if (!isControl(code) && !isFormat(code)) {
      kept.push(code);
    }
  }
  const hyphenated: number[] = [];
  for (const code of trimSpace(kept)) {
    if (isSpace(code)) {
      hyphenated.push(0x2d);
    } else if (changesUnderLowercasing(code)) {
      for (const char of String.fromCodePoint(code).toLowerCase()) {
        hyphenated.push(char.codePointAt(0) ?? 0);
      }
    } else {
      hyphenated.push(code);
    }
  }
  if (encoder.encode(fromCodePoints(hyphenated)).length <= MAX_NAME_BYTES) {
    return fromCodePoints(hyphenated);
  }
  const cut = [...truncateToBytes(hyphenated, MAX_NAME_BYTES)];
  while (cut.length > 0 && cut[cut.length - 1] === 0x2d) {
    cut.pop();
  }
  return fromCodePoints(cut);
}

/**
 * Throws `InvalidNameError` naming the first rule `name` breaks, as
 * `envelope.CheckName` judges the bytes the SDK sends; returns otherwise.
 */
export function checkName(name: string): void {
  const text = wireText(name);
  if (text === "") {
    throw new InvalidNameError("is empty");
  }
  if (encoder.encode(text).length > MAX_NAME_BYTES) {
    throw new InvalidNameError("is longer than 128 bytes");
  }
  if (hasControlOrFormat(text)) {
    throw new InvalidNameError("contains a control or format character");
  }
  if (hasAny(text, isSpace)) {
    throw new InvalidNameError("contains whitespace");
  }
  if (hasAny(text, changesUnderLowercasing)) {
    throw new InvalidNameError("contains an uppercase letter");
  }
  if (text.includes("@")) {
    throw new InvalidNameError('contains "@"');
  }
  if (text.includes("*")) {
    throw new InvalidNameError('contains "*"');
  }
  if (cleanSignature(text) === "") {
    throw new InvalidNameError("has no character a receiver can read");
  }
  if (normalizeName(text) !== text) {
    throw new InvalidNameError("is not in normalized form");
  }
}

/**
 * Throws `InvalidArgumentError` with the stable identifier text when
 * `stableId` is not 1 to 512 bytes of UTF-8 without control or format
 * characters; returns otherwise.
 */
export function checkStableId(stableId: string): void {
  const text = wireText(stableId);
  const size = encoder.encode(text).length;
  if (size < 1 || size > MAX_STABLE_ID_BYTES || hasControlOrFormat(text)) {
    throw new InvalidArgumentError({ code: Code.InvalidArgument, text: STABLE_ID_TEXT });
  }
}

/**
 * Reports whether `value` has the form of a session id: 1 to 256 bytes of
 * UTF-8 without control or format characters. A string that holds a lone
 * surrogate is not valid UTF-8.
 */
export function hasSessionIdForm(value: string): boolean {
  if (typeof value !== "string" || value === "") {
    return false;
  }
  let size = 0;
  for (const char of value) {
    const code = char.codePointAt(0) ?? 0;
    if (code >= 0xd800 && code <= 0xdfff) {
      return false;
    }
    size += encoder.encode(char).length;
    if (size > MAX_SESSION_ID_BYTES) {
      return false;
    }
  }
  return !hasControlOrFormat(value);
}
