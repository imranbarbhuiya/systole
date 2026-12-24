export interface Traceparent {
  traceId: string;
  spanId: string;
  flags: number;
}

/** Version, trace, span and flags. A later version than 00 may have more after them. */
const PATTERN = /^(?!ff)([0-9a-f]{2})-(?!0{32})([0-9a-f]{32})-(?!0{16})([0-9a-f]{16})-([0-9a-f]{2})(-[!-~]{0,144})?$/;

/** Reads a W3C `traceparent` by the rules of the server. `undefined` if it isn't one. */
export function parseTraceparent(text: string): Traceparent | undefined {
  const [, version, traceId, spanId, flags, more] = PATTERN.exec(text) ?? [];
  if (traceId === undefined || spanId === undefined || flags === undefined || (version === "00" && more !== undefined)) return undefined;
  return { traceId, spanId, flags: parseInt(flags, 16) };
}
