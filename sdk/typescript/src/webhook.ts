import { decode, type Json } from "./json.ts";
import { parseTraceparent } from "./traceparent.ts";
import { Fields } from "./wire.ts";

/** The job a push queue sends. */
export interface PushedJob {
  id: string;
  queue: string;
  name: string;
  attempt: number;
  payload: Json;
  /**
   * The W3C trace context the job was added with, from a header of the same name. The signature
   * doesn't cover it, so use it for tracing only. `null` if it is missing or malformed.
   */
  traceparent: string | null;
}

export class WebhookVerificationError extends Error {
  override readonly name = "WebhookVerificationError";
}

export interface VerifyWebhookOptions {
  /** `whsec_...`. Several while you replace one. */
  secret: string | readonly string[];
  /** A `Headers`, or an object with lower-case names like Node's `request.headers`. */
  headers: Headers | Readonly<Record<string, string | readonly string[] | undefined>>;
  /** The body exactly as it arrived. Parsing it and writing it again breaks the signature. */
  body: string | Uint8Array;
  /** How old or how far ahead the request may be. Default 300. */
  toleranceSeconds?: number;
}

/**
 * Checks that a request came from your Systole server and is recent, and returns its job. Throws
 * `WebhookVerificationError` otherwise. A repeat within the tolerance passes: use the job's id and
 * attempt to spot one.
 */
export async function verifyWebhook(options: VerifyWebhookOptions): Promise<PushedJob> {
  const id = header(options.headers, "webhook-id");
  const timestamp = header(options.headers, "webhook-timestamp");
  const signatures = header(options.headers, "webhook-signature");

  const seconds = /^\d{1,12}$/.test(timestamp) ? Number(timestamp) : NaN;
  const tolerance = options.toleranceSeconds ?? 300;
  if (!(Math.abs(Date.now() / 1000 - seconds) <= tolerance)) throw new WebhookVerificationError("The timestamp is missing or outside the tolerance");

  const encoder = new TextEncoder();
  const body = typeof options.body === "string" ? encoder.encode(options.body) : options.body;
  const prefix = encoder.encode(`${id}.${timestamp}.`);
  const signed = new Uint8Array(prefix.length + body.length);
  signed.set(prefix);
  signed.set(body, prefix.length);

  const secrets = typeof options.secret === "string" ? [options.secret] : options.secret;
  if (secrets.length === 0) throw new TypeError("verifyWebhook needs a secret");
  const keys = await Promise.all(
    secrets.map((secret) => crypto.subtle.importKey("raw", secretBytes(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"])),
  );
  for (const signature of signatures.split(" ")) {
    if (!signature.startsWith("v1,")) continue;
    const bytes = fromBase64(signature.slice(3));
    if (bytes === undefined) continue;
    for (const key of keys) {
      // `verify` compares in constant time.
      if (await crypto.subtle.verify("HMAC", key, bytes, signed)) return { ...readJob(body, id), traceparent: traceparentIn(options.headers) };
    }
  }
  throw new WebhookVerificationError("No signature matches");
}

function readJob(body: Uint8Array, id: string): Omit<PushedJob, "traceparent"> {
  try {
    const job = new Fields(decode(new TextDecoder().decode(body)));
    if (job.string("id") !== id) throw new Error("The body is for another job than webhook-id");
    return { id, queue: job.string("queue"), name: job.string("name"), attempt: job.number("attempt"), payload: job.json("payload") };
  } catch (cause) {
    throw new WebhookVerificationError("The signature is right, but the body is not a job", { cause });
  }
}

function traceparentIn(headers: VerifyWebhookOptions["headers"]): string | null {
  const value = headers instanceof Headers ? headers.get("traceparent") : headers["traceparent"];
  return typeof value === "string" && parseTraceparent(value) ? value : null;
}

function header(headers: VerifyWebhookOptions["headers"], name: string): string {
  const value = headers instanceof Headers ? headers.get(name) : headers[name];
  if (typeof value !== "string" || value === "") throw new WebhookVerificationError(`The request has no ${name} header`);
  return value;
}

function secretBytes(secret: string): Uint8Array<ArrayBuffer> {
  const bytes = fromBase64(secret.replace(/^whsec_/, ""));
  if (bytes === undefined || bytes.length === 0) throw new TypeError('The secret must be "whsec_" and base64');
  return bytes;
}

function fromBase64(text: string): Uint8Array<ArrayBuffer> | undefined {
  try {
    return Uint8Array.from(atob(text), (char) => char.charCodeAt(0));
  } catch {
    return undefined;
  }
}
