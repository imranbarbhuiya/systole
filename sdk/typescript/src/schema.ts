import { InvalidPayloadError } from "./errors.ts";
import type { Json, Jsonify } from "./json.ts";

export interface StandardIssue {
  readonly message: string;
  readonly path?: ReadonlyArray<PropertyKey | { readonly key: PropertyKey }> | undefined;
}

export type StandardResult<Output> =
  | { readonly value: Output; readonly issues?: undefined }
  | { readonly issues: ReadonlyArray<StandardIssue> };

/** The part of the Standard Schema interface (https://standardschema.dev) this package uses. */
export interface StandardSchema<Input = unknown, Output = Input> {
  readonly "~standard": {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (value: unknown) => StandardResult<Output> | Promise<StandardResult<Output>>;
    readonly types?: { readonly input: Input; readonly output: Output } | undefined;
  };
}

/** From job name to the validator of its payload. */
export type JobDefinitions = Readonly<Record<string, StandardSchema>>;

/** The definitions of a client made without `jobs`: any name, any payload. */
export type UntypedJobs = Readonly<Record<string, StandardSchema<unknown, Json>>>;

type Types<S extends StandardSchema> = NonNullable<S["~standard"]["types"]>;
/** What `enqueue` accepts for a job. */
export type PayloadInput<S extends StandardSchema> = Types<S>["input"];
/** What the handler of a job receives. */
export type PayloadOutput<S extends StandardSchema> = Types<S>["output"];

/** Names the payload of each job, for a typed `enqueue` and typed handlers. */
export function defineJobs<const Jobs extends JobDefinitions>(jobs: Jobs): Jobs {
  return jobs;
}

/**
 * Declares a payload type without checking it at run time. Fine when only your own code enqueues.
 * Otherwise use a validator.
 */
export function payload<T>(): StandardSchema<T, Jsonify<T>> {
  return {
    "~standard": {
      version: 1,
      vendor: "systole",
      // The caller vouches for the type; that is what this helper is for.
      validate: (value) => ({ value: value as Jsonify<T> }),
    },
  };
}

/** Runs a validator. A value that doesn't fit will not fit next time either, so there is no retry. */
export async function validate<Output>(what: string, schema: StandardSchema<unknown, Output>, value: Json): Promise<Output> {
  const result = await schema["~standard"].validate(value);
  if (result.issues === undefined) return result.value;
  const issues = result.issues.slice(0, 5).map((issue) => {
    const path = (issue.path ?? []).map((part) => String(typeof part === "object" ? part.key : part)).join(".");
    return path === "" ? issue.message : `${path}: ${issue.message}`;
  });
  throw new InvalidPayloadError(`${what} is not valid: ${issues.join("; ")}`, { retry: false });
}
