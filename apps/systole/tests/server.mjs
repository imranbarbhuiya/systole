import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { request } from "node:http";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";

export const binary = resolve(process.argv[2] || "./systole");

export async function start(dir, token = "", extra = [], executable = binary) {
  const child = spawn(executable, ["serve", "--addr", "127.0.0.1:0", "--workers", "2", ...extra], {
    cwd: dir,
    env: { ...process.env, SYSTOLE_TOKEN: token },
    stdio: ["ignore", "ignore", "pipe"],
  });
  const exited = once(child, "exit");
  const lines = createInterface({ input: child.stderr });
  const timer = setTimeout(() => child.kill("SIGKILL"), 15000);
  let url;
  try {
    const line = await Promise.race([
      new Promise(resolve => lines.on("line", line => {
        if (line.startsWith("Listening on ")) resolve(line);
        else console.error(line);
      })),
      exited.then(([code]) => { throw Error("Server exited " + code); }),
    ]);
    assert.match(line, /^Listening on http:\/\/127\.0\.0\.1:\d+$/);
    url = line.split(" ").at(-1);

  } catch (err) {
    child.kill("SIGKILL");
    throw err;
  } finally {
    clearTimeout(timer);
  }
  const headers = token ? { Authorization: "Bearer " + token } : {};
  async function stop(signal = "SIGTERM") {
    child.kill(signal);
    const timer = setTimeout(() => child.kill("SIGKILL"), 8000);
    try {
      const [code, cause] = await exited;
      if (signal === "SIGTERM") assert.equal(code, 0, "unclean shutdown " + cause);
      else assert.equal(cause, signal);
    } finally {
      clearTimeout(timer);
    }
  }
  return { child, url, headers, stop };
}

export function exchange(s, method, path, body, headers = {}) {
  return new Promise((resolve, reject) => {
    const data = typeof body === "string" ? body : JSON.stringify(body);
    const req = request(s.url + path, {
      method,
      headers: { ...s.headers, ...(data === undefined ? {} : {
        "Content-Type": "application/json", "Content-Length": Buffer.byteLength(data),
      }), ...headers },
    }, res => {
      const chunks = [];
      res.on("data", chunk => chunks.push(chunk));
      res.on("error", reject);
      res.on("end", () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString(), headers: res.headers }));
    });
    req.setTimeout(10000, () => req.destroy(Error("Timeout " + path)));
    req.on("error", reject);
    req.end(data);
  });
}

export async function eventually(fn) {
  for (let i = 0; i < 80; i++) {
    if (await fn()) return;
    await sleep(50);
  }
  assert.fail("Timed out waiting for " + fn);
}
