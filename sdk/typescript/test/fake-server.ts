// An in-memory server written from docs/design.md, with only what the tests need.
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

type Json = string | number | boolean | null | Json[] | { [key: string]: Json };
type Body = { [key: string]: Json };
type State = "ready" | "active" | "waiting" | "completed" | "failed" | "cancelled";

interface Job {
  id: number;
  queue: string;
  group: string | null;
  name: string;
  state: State;
  priority: number;
  runAt: number;
  attempt: number;
  maxAttempts: number;
  claimNo: number;
  leaseUntil: number;
  worker: string;
  backoff: { kind: string; base_ms: number; max_ms: number };
  uniqueKey: string | null;
  uniqueUntil: number | null;
  schedule: string | null;
  createdAt: number;
  startedAt: number | null;
  finishedAt: number | null;
  progress: number;
  error: string | null;
  result: Json;
  payload: Json;
  waitsFor: string | null;
  attempts: Body[];
  steps: Map<string, Json>;
  signals: Map<string, Json>;
}

class Refusal extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}
const invalid = (message: string) => new Refusal(400, "invalid", message);
const notFound = () => new Refusal(404, "not_found", "no such thing");
const leaseLost = () => new Refusal(409, "lease_lost", "this lease is no longer current");

function only(body: Body, ...fields: string[]): void {
  for (const key of Object.keys(body)) if (!fields.includes(key)) throw invalid(`unknown field "${key}"`);
}
function str(value: Json | undefined, what: string): string {
  if (typeof value !== "string" || value === "" || Buffer.byteLength(value) > 200) throw invalid(`bad ${what}`);
  return value;
}
function int(value: Json | undefined, what: string, fallback?: number): number {
  if (value === undefined && fallback !== undefined) return fallback;
  if (typeof value !== "number" || !Number.isInteger(value)) throw invalid(`bad ${what}`);
  return value;
}
function obj(value: Json | undefined, what: string): Body {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw invalid(`bad ${what}`);
  return value;
}
function arr(value: Json | undefined, what: string): Json[] {
  if (!Array.isArray(value)) throw invalid(`bad ${what}`);
  return value;
}

export interface FakeServer {
  url: string;
  close(): Promise<void>;
}

export async function startFakeServer(token: string): Promise<FakeServer> {
  const jobs = new Map<number, Job>();
  const queues = new Map<string, { paused: boolean; max_active: number; max_active_per_group: number; rate_limit: Json; push: Json }>();
  const schedules = new Map<string, Body>();
  const streams = new Map<ServerResponse, { queues?: Set<string>; jobs: boolean }>();
  let lastId = 0;

  const queueOf = (name: string) => {
    let queue = queues.get(name);
    if (!queue) queues.set(name, (queue = { paused: false, max_active: 0, max_active_per_group: 0, rate_limit: null, push: null }));
    return queue;
  };
  const emit = (queue: string, event: string, data: Body) => {
    for (const [stream, wanted] of streams) {
      if (wanted.queues && !wanted.queues.has(queue)) continue;
      if (event === "job" && !wanted.jobs) continue;
      stream.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    }
  };
  const stateOf = (job: Job) => (job.state === "ready" && job.runAt > Date.now() ? "scheduled" : job.state);
  const move = (job: Job, state: State) => {
    job.state = state;
    if (state === "completed" || state === "failed" || state === "cancelled") job.finishedAt = Date.now();
    if (state === "cancelled") emit(job.queue, "cancelled", { id: String(job.id), queue: job.queue });
    emit(job.queue, "job", { id: String(job.id), queue: job.queue, state: stateOf(job) });
    if (state !== "active" && [...jobs.values()].some((other) => claimable(other, job.queue))) emit(job.queue, "ready", { queue: job.queue });
  };
  const claimable = (job: Job, queue: string) => job.queue === queue && job.state === "ready" && job.runAt <= Date.now();

  function enqueue(body: Body, schedule: string | null = null): Body {
    only(body, "queue", "group", "name", "payload", "priority", "delay_ms", "run_at", "max_attempts", "backoff", "unique_key", "unique_for_ms");
    if (body["delay_ms"] !== undefined && body["run_at"] !== undefined) throw invalid("delay_ms and run_at");
    const now = Date.now();
    const queue = str(body["queue"], "queue");
    const uniqueKey = body["unique_key"] === undefined ? null : str(body["unique_key"], "unique_key");
    if (uniqueKey !== null) {
      for (const job of jobs.values()) {
        const open = job.uniqueUntil === null ? ["ready", "active", "waiting"].includes(job.state) : job.uniqueUntil > now;
        if (job.queue === queue && job.uniqueKey === uniqueKey && open) return { id: String(job.id), duplicate: true };
      }
    }
    const backoff = obj(body["backoff"] ?? {}, "backoff");
    only(backoff, "kind", "base_ms", "max_ms");
    const job: Job = {
      id: ++lastId,
      queue,
      group: body["group"] === undefined ? null : str(body["group"], "group"),
      name: typeof body["name"] === "string" ? body["name"] : "",
      state: "ready",
      priority: int(body["priority"], "priority", 0),
      runAt: int(body["run_at"], "run_at", now + int(body["delay_ms"], "delay_ms", 0)),
      attempt: 0,
      maxAttempts: int(body["max_attempts"], "max_attempts", 5),
      claimNo: 0,
      leaseUntil: 0,
      worker: "",
      backoff: { kind: backoff["kind"] === "fixed" ? "fixed" : "exponential", base_ms: int(backoff["base_ms"], "base_ms", 1000), max_ms: int(backoff["max_ms"], "max_ms", 3_600_000) },
      uniqueKey,
      uniqueUntil: body["unique_for_ms"] === undefined ? null : now + int(body["unique_for_ms"], "unique_for_ms"),
      schedule,
      createdAt: now,
      startedAt: null,
      finishedAt: null,
      progress: 0,
      error: null,
      result: null,
      payload: body["payload"] ?? null,
      waitsFor: null,
      attempts: [],
      steps: new Map(),
      signals: new Map(),
    };
    queueOf(queue);
    jobs.set(job.id, job);
    move(job, "ready");
    return { id: String(job.id), duplicate: false };
  }

  function find(id: string): Job {
    const job = jobs.get(Number(id));
    if (!job) throw notFound();
    return job;
  }
  function leased(id: string, body: Body): Job {
    const job = find(id);
    if (job.state !== "active" || body["lease"] !== `${job.id}.${job.claimNo}` || job.leaseUntil <= Date.now()) throw leaseLost();
    return job;
  }
  function failAttempt(job: Job, error: string, retry: boolean, inMs?: number): void {
    job.attempts.push({ attempt: job.attempt, worker: job.worker, started_at: job.startedAt, ended_at: Date.now(), error });
    job.error = error;
    if (!retry || job.attempt >= job.maxAttempts) return move(job, "failed");
    const { kind, base_ms, max_ms } = job.backoff;
    job.runAt = Date.now() + (inMs ?? (kind === "fixed" ? base_ms : Math.min(base_ms * 2 ** (job.attempt - 1), max_ms)));
    move(job, "ready");
  }

  function claim(body: Body): Body {
    only(body, "queues", "limit", "worker", "lease_ms");
    const leaseMs = int(body["lease_ms"], "lease_ms", 30_000);
    if (leaseMs < 1_000 || leaseMs > 3_600_000) throw invalid("bad lease_ms");
    let limit = int(body["limit"], "limit", 1);
    if (limit < 1) throw invalid("bad limit");
    const claimed: Body[] = [];
    for (const name of arr(body["queues"], "queues").map((queue) => str(queue, "queue"))) {
      const queue = queueOf(name);
      let room = queue.max_active === 0 ? Infinity : queue.max_active - [...jobs.values()].filter((job) => job.queue === name && job.state === "active").length;
      const due = queue.paused ? [] : [...jobs.values()].filter((job) => claimable(job, name));
      due.sort((a, b) => b.priority - a.priority || a.runAt - b.runAt || a.id - b.id);
      for (const job of due) {
        if (limit <= 0 || room <= 0) break;
        if (job.group !== null && queue.max_active_per_group > 0) {
          const active = [...jobs.values()].filter((j) => j.queue === name && j.group === job.group && j.state === "active");
          if (active.length >= queue.max_active_per_group) continue;
        }
        limit--;
        room--;
        job.attempt++;
        job.claimNo++;
        job.worker = str(body["worker"], "worker");
        job.startedAt = Date.now();
        job.leaseUntil = Date.now() + leaseMs;
        move(job, "active");
        claimed.push({ ...full(job), lease: `${job.id}.${job.claimNo}` });
      }
    }
    return { jobs: claimed };
  }

  function summary(job: Job): Body {
    return {
      id: String(job.id), queue: job.queue, group: job.group, name: job.name, state: stateOf(job), priority: job.priority, run_at: job.runAt,
      attempt: job.attempt, max_attempts: job.maxAttempts, worker: job.worker || null, lease_until: job.leaseUntil || null,
      backoff: job.backoff, unique_key: job.uniqueKey, schedule: job.schedule, created_at: job.createdAt,
      started_at: job.startedAt, finished_at: job.finishedAt, progress: job.progress, error: job.error,
    };
  }
  function full(job: Job): Body {
    return {
      ...summary(job), payload: job.payload, result: job.result, attempts: job.attempts,
      steps: [...job.steps].map(([key, result]) => ({ key, result })),
      signals: [...job.signals].map(([name, payload]) => ({ name, payload })),
    };
  }
  function queueBody(name: string): Body {
    const queue = queueOf(name);
    const counts = { ready: 0, active: 0, waiting: 0, completed: 0, failed: 0, cancelled: 0 };
    for (const job of jobs.values()) if (job.queue === name) counts[job.state]++;
    return { name, ...queue, push: queue.push === null ? null : { url: obj(queue.push, "push")["url"] ?? null }, counts };
  }

  function route(method: string, url: URL, body: Json): [number, Body] {
    const [, version, kind, a, b, c] = url.pathname.split("/").map(decodeURIComponent);
    const at = `${method} /${version}/${kind}`;
    const is = (route: string, parts: number) => at === route && url.pathname.split("/").length === parts + 3;
    const query = url.searchParams;

    if (is("POST /v1/jobs", 0)) {
      const answer = enqueue(obj(body, "body"));
      return [answer["duplicate"] ? 200 : 201, answer];
    }
    if (is("POST /v1/jobs", 1) && a === "batch") {
      const list = arr(obj(body, "body")["jobs"], "jobs").map((job) => obj(job, "job"));
      const before = lastId;
      try {
        return [201, { jobs: list.map((job) => enqueue(job)) }];
      } catch (error) {
        while (lastId > before) jobs.delete(lastId--); // All or nothing.
        throw error;
      }
    }
    if (is("GET /v1/jobs", 0)) {
      if (query.has("group") && !query.has("queue")) throw invalid("group requires queue");
      const state = query.get("state");
      const found = [...jobs.values()].reverse().filter(
        (job) =>
          (query.get("queue") ?? job.queue) === job.queue &&
          (query.get("group") ?? job.group) === job.group &&
          (query.get("name") ?? job.name) === job.name &&
          job.id < Number(query.get("before") ?? Infinity) &&
          (state === null || state === job.state || state === stateOf(job)),
      );
      return [200, { jobs: found.slice(0, Number(query.get("limit") ?? 50)).map(summary) }];
    }
    if (is("GET /v1/jobs", 1)) return [200, full(find(a!))];
    if (is("POST /v1/claim", 0)) return [200, claim(obj(body, "body"))];
    if (is("POST /v1/complete", 0)) {
      const results = arr(obj(body, "body")["jobs"], "jobs").map((entry): Body => {
        const item = obj(entry, "job");
        only(item, "id", "lease", "result");
        try {
          const job = leased(str(item["id"], "id"), item);
          job.result = item["result"] ?? null;
          move(job, "completed");
          return { ok: true };
        } catch (error) {
          if (!(error instanceof Refusal)) throw error;
          return { error: { code: error.code, message: error.message } };
        }
      });
      return [200, { results }];
    }
    if (is("POST /v1/jobs", 2) && b === "cancel") {
      const job = find(a!);
      if (!["ready", "active", "waiting"].includes(job.state)) throw new Refusal(409, "conflict", `the job is ${job.state}`);
      move(job, "cancelled");
      return [200, { state: stateOf(job) }];
    }
    if (is("POST /v1/jobs", 2) && b === "retry") {
      const job = find(a!);
      if (!["failed", "cancelled", "completed"].includes(job.state)) throw new Refusal(409, "conflict", `the job is ${job.state}`);
      Object.assign(job, { runAt: Date.now(), attempt: 0, finishedAt: null });
      move(job, "ready");
      return [200, { state: stateOf(job) }];
    }
    if (is("POST /v1/jobs", 2) && b === "fail") {
      const fields = obj(body, "body");
      only(fields, "lease", "error", "retry", "retry_in_ms");
      const job = leased(a!, fields);
      failAttempt(job, String(fields["error"]), fields["retry"] !== false, fields["retry_in_ms"] === undefined ? undefined : int(fields["retry_in_ms"], "retry_in_ms"));
      return [200, { state: stateOf(job) }];
    }
    if (is("POST /v1/jobs", 2) && b === "heartbeat") {
      const fields = obj(body, "body");
      only(fields, "lease", "lease_ms", "progress");
      const job = find(a!);
      if (job.state === "cancelled" && fields["lease"] === `${job.id}.${job.claimNo}`) return [200, { lease_until: job.leaseUntil, cancelled: true }];
      leased(a!, fields);
      job.leaseUntil = Date.now() + int(fields["lease_ms"], "lease_ms", 30_000);
      job.progress = int(fields["progress"], "progress", job.progress);
      return [200, { lease_until: job.leaseUntil, cancelled: false }];
    }
    if (is("PUT /v1/jobs", 3) && b === "steps") {
      const fields = obj(body, "body");
      only(fields, "lease", "result");
      const job = leased(a!, fields);
      const key = str(c, "step key");
      if (!job.steps.has(key)) job.steps.set(key, fields["result"] ?? null);
      return [200, { result: job.steps.get(key) ?? null }];
    }
    if (is("POST /v1/jobs", 2) && b === "wait") {
      const fields = obj(body, "body");
      only(fields, "lease", "signal", "timeout_ms");
      const job = leased(a!, fields);
      job.waitsFor = fields["signal"] === undefined ? null : str(fields["signal"], "signal");
      job.runAt = Date.now() + int(fields["timeout_ms"], "timeout_ms");
      job.attempt--;
      if (job.waitsFor !== null && job.signals.has(job.waitsFor)) {
        job.runAt = Date.now();
        move(job, "ready");
      } else move(job, "waiting");
      return [200, { state: stateOf(job) }];
    }
    if (is("POST /v1/jobs", 3) && b === "signals") {
      const job = find(a!);
      const name = str(c, "signal name");
      if (["completed", "failed", "cancelled"].includes(job.state)) throw new Refusal(409, "conflict", `the job is ${job.state}`);
      if (!job.signals.has(name)) job.signals.set(name, body);
      if (job.state === "waiting" && job.waitsFor === name) {
        job.runAt = Date.now();
        move(job, "ready");
      }
      return [200, { state: stateOf(job) }];
    }
    if (is("GET /v1/queues", 0)) return [200, { queues: [...queues.keys()].map(queueBody) }];
    if (is("GET /v1/queues", 1)) {
      if (!queues.has(a!)) throw notFound();
      return [200, queueBody(a!)];
    }
    if (is("PUT /v1/queues", 1)) {
      const fields = obj(body, "body");
      only(fields, "paused", "max_active", "max_active_per_group", "rate_limit", "push");
      Object.assign(queueOf(str(a, "queue")), fields);
      if ([...jobs.values()].some((job) => claimable(job, a!))) emit(a!, "ready", { queue: a! });
      return [200, { ok: true }];
    }
    if (is("GET /v1/schedules", 0)) return [200, { schedules: [...schedules.values()] }];
    if (is("PUT /v1/schedules", 1)) {
      const fields = obj(body, "body");
      only(fields, "cron", "every_ms", "timezone", "job", "paused");
      if ((fields["cron"] === undefined) === (fields["every_ms"] === undefined)) throw invalid("cron or every_ms");
      schedules.set(a!, {
        name: a!, cron: fields["cron"] ?? null, every_ms: fields["every_ms"] ?? null, timezone: fields["timezone"] ?? "UTC",
        job: obj(fields["job"], "job"), paused: fields["paused"] ?? false, next_at: Date.now() + 60_000, last_at: null, last_job: null,
      });
      return [200, { ok: true }];
    }
    if (is("DELETE /v1/schedules", 1)) {
      if (!schedules.delete(a!)) throw notFound();
      return [200, { ok: true }];
    }
    if (is("POST /v1/schedules", 2) && b === "run") {
      const schedule = schedules.get(a!);
      if (!schedule) throw notFound();
      schedule["last_job"] = enqueue(obj(schedule["job"], "job"), a!)["id"] ?? null;
      schedule["last_at"] = Date.now();
      return [200, { ok: true }];
    }
    throw notFound();
  }

  async function handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const url = new URL(request.url ?? "/", "http://fake");
    const send = (status: number, body: Body) => {
      response.writeHead(status, { "content-type": "application/json" });
      response.end(JSON.stringify(body));
    };
    try {
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(chunk as Buffer);
      if (request.headers.authorization !== `Bearer ${token}`) throw new Refusal(401, "unauthorized", "bad token");
      if (url.pathname === "/v1/events") {
        response.writeHead(200, { "content-type": "text/event-stream" });
        response.write(": hello\n\n");
        const only = url.searchParams.get("queues");
        streams.set(response, {
          ...(only && { queues: new Set(only.split(",")) }),
          jobs: url.searchParams.get("jobs") === "true",
        });
        response.on("close", () => streams.delete(response));
        return;
      }
      const text = Buffer.concat(chunks).toString();
      if (/\[{129}/.test(text)) throw invalid("JSON nested too deeply");
      send(...route(request.method ?? "", url, text === "" ? null : (JSON.parse(text) as Json)));
    } catch (error) {
      if (error instanceof Refusal) send(error.status, { error: { code: error.code, message: error.message } });
      else send(500, { error: { code: "bug", message: String(error) } });
    }
  }

  // Leases and waits that end, and delayed jobs that come due.
  let lastTick = Date.now();
  const tick = setInterval(() => {
    const now = Date.now();
    for (const job of jobs.values()) {
      if (job.state === "active" && job.leaseUntil <= now) failAttempt(job, "lease expired", true);
      else if (job.state === "waiting" && job.runAt <= now) move(job, "ready");
      else if (job.state === "ready" && job.runAt > lastTick && job.runAt <= now) emit(job.queue, "ready", { queue: job.queue });
    }
    lastTick = now;
  }, 10);
  const comments = setInterval(() => streams.forEach((_, stream) => stream.write(":\n\n")), 15_000);

  const server = createServer((request, response) => void handle(request, response));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    async close() {
      clearInterval(tick);
      clearInterval(comments);
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}
