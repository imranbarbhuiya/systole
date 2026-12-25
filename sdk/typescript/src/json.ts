/** Any value JSON can hold. */
export type Json = string | number | boolean | null | Json[] | { [key: string]: Json };

type Dropped = symbol | ((...args: never[]) => unknown);

/**
 * What `T` looks like after a trip through JSON: a `Date` is a string, `undefined` is `null`, and
 * methods are gone.
 */
export type Jsonify<T> = unknown extends T
  ? Json
  : [T] extends [never]
    ? never
    : T extends { toJSON(): infer J }
      ? Jsonify<J>
      : T extends string | number | boolean | null
        ? T
        : T extends undefined | void
          ? null
          : T extends Dropped | bigint
            ? never
            : T extends readonly unknown[]
              ? { -readonly [K in keyof T]: Jsonify<T[K]> }
              : T extends object
                ? { -readonly [K in keyof T as K extends symbol ? never : T[K] extends Dropped ? never : K]: JsonField<T[K]> }
                : never;

type JsonField<T> = unknown extends T ? Json : undefined extends T ? Jsonify<Exclude<T, undefined>> | undefined : Jsonify<T>;

/** The JSON text of a value. A value JSON leaves out, such as `undefined`, becomes `null`. */
export function encode(value: unknown): string {
  return JSON.stringify(value) ?? "null";
}

export function decode(text: string): Json {
  const value: Json = JSON.parse(text);
  return value;
}

const hasBuffer = typeof Buffer === "function" && typeof Buffer.byteLength === "function";
let encoder: TextEncoder | undefined;

export function byteLength(text: string): number {
  if (hasBuffer) return Buffer.byteLength(text, "utf8");
  return (encoder ??= new TextEncoder()).encode(text).length;
}

function badText(kind: string, value: string, maxBytes: number): TypeError {
  return new TypeError(`${kind} must be 1 to ${maxBytes} bytes without control characters: ${JSON.stringify(value.slice(0, 80))}`);
}

/** Checks a name or a key against the server's rules in one allocation-free pass. */
export function checkText(kind: string, value: string, maxBytes = 200): string {
  const len = value.length;
  if (len === 0) throw badText(kind, value, maxBytes);
  let bytes = 0;
  for (let i = 0; i < len; i++) {
    const c = value.charCodeAt(i);
    if (c < 0x80) {
      if (c < 0x20 || c === 0x7f) throw badText(kind, value, maxBytes);
      bytes += 1;
    } else if (c < 0x800) {
      if (c <= 0x9f) throw badText(kind, value, maxBytes);
      bytes += 2;
    } else if (c >= 0xd800 && c <= 0xdbff && i + 1 < len) {
      const next = value.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i++;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
    if (bytes > maxBytes) throw badText(kind, value, maxBytes);
  }
  return value;
}

/** Also refuses `.` and `..`, because a URL can't carry them as a path segment. Not for a unique key, which never is one. */
export function checkName(kind: string, value: string, maxBytes = 200): string {
  if (value.charCodeAt(0) === 46 && (value === "." || value === "..")) throw new TypeError(`${kind} must not be "${value}"`);
  return checkText(kind, value, maxBytes);
}

/** A name as one segment of a URL's path. */
export function segment(kind: string, value: string): string {
  return encodeURIComponent(checkName(kind, value));
}

export function whole(what: string, value: number, min: number, max: number): number {
  if (!Number.isInteger(value) || value < min || value > max) throw new TypeError(`${what} must be a whole number from ${min} to ${max}, not ${value}`);
  return value;
}
