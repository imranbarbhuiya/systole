import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { Systole } from "../src/index.ts";
import type { Network } from "./harness.ts";

/** The path of the systole program, for tests that need the real one. */
export const binary = process.env["SYSTOLE_TEST_SERVER"] ?? "";

/** A real server that can die and come back on the same port with the same data. */
export class Server {
  url = "";
  #dir = "";
  #child: ChildProcess | undefined;
  readonly #program: string;

  constructor(program = binary) {
    this.#program = program;
  }

  async start(): Promise<this> {
    this.#dir ||= await mkdtemp(join(tmpdir(), "systole-test-"));
    const child = spawn(resolve(this.#program), ["serve", "--addr", this.url === "" ? "127.0.0.1:0" : new URL(this.url).host, "--workers", "2"], {
      cwd: this.#dir,
      env: { ...process.env, SYSTOLE_TOKEN: "" },
      stdio: ["ignore", "ignore", "pipe"],
    });
    this.#child = child;
    for await (const line of createInterface({ input: child.stderr! })) {
      const address = /^Listening on (\S+)$/.exec(line)?.[1];
      if (address === undefined) continue;
      this.url = address;
      child.stderr!.resume();
      return this;
    }
    throw new Error("The server did not start");
  }

  async kill(): Promise<void> {
    if (!this.#child || this.#child.exitCode !== null || this.#child.signalCode !== null) return;
    const gone = once(this.#child, "exit");
    this.#child.kill("SIGKILL");
    await gone;
  }

  async remove(): Promise<void> {
    await this.kill();
    if (this.#dir !== "") await rm(this.#dir, { recursive: true });
  }

  client(network?: Network): Systole {
    return new Systole({ url: this.url, token: "", retries: 0, ...(network && { fetch: network.fetch }) });
  }
}
