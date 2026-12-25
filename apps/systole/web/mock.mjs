#!/usr/bin/env node
// A stand-in for the Systole server, for working on the dashboard without building the program.
// It follows docs/design.md with invented, changing data held in memory, and serves index.html
// under the same strict Content-Security-Policy as the real server.
//
//   node apps/systole/web/mock.mjs [--port 0] [--rate 6] [--empty] [--hostile] [--drop 20]
//
//   --rate N     jobs enqueued per second, on average (default 6)
//   --empty      start with no queues, jobs or schedules, and enqueue nothing
//   --hostile    add jobs with markup in every field, huge payloads, long errors, right-to-left text
//   --drop N     cut every event stream after N seconds, to exercise reconnecting
//   SYSTOLE_TOKEN=secret   require that token, as the real server does
//
// Not the real thing: cron is approximated, limits are simplified, and nothing is stored.

import http from 'node:http';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';

const arg = (name, fallback) => {
  const i = process.argv.indexOf('--' + name);
  return i < 0 ? fallback : process.argv[i + 1] ?? true;
};
const flag = (name) => process.argv.includes('--' + name);
const RATE = Number(arg('rate', 6));
const DROP = Number(arg('drop', 0));
const EMPTY = flag('empty');
const TOKEN = process.env.SYSTOLE_TOKEN || '';
const PAGE = new URL('./index.html', import.meta.url);

const now = () => Date.now();
const rand = (n) => Math.floor(Math.random() * n);
const pick = (list) => list[rand(list.length)];
const STATES = ['ready', 'active', 'waiting', 'completed', 'failed', 'cancelled', 'held', 'blocked'];

// ---- state ----------------------------------------------------------------------------------

const queues = new Map();
const jobs = new Map();
const schedules = new Map();
const uniques = new Map();
const streams = new Set();
let nextId = 1;

class Refusal extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}
const invalid = (message) => new Refusal(400, 'invalid', message);
const notFound = (what) => new Refusal(404, 'not_found', `no such ${what}`);
const conflict = (message) => new Refusal(409, 'conflict', message);

function queue(name) {
  let q = queues.get(name);
  if (!q) {
    q = { name, paused: false, max_active: 0, max_active_per_group: 0, rate_limit: null, push: null, keep_done_ms: null, keep_failed_ms: null, redact_after_ms: null, claims: [],
      counts: Object.fromEntries(STATES.map((s) => [s, 0])) };
    queues.set(name, q);
  }
  return q;
}

const shown = (j) => (j.state === 'ready' && j.run_at > now() ? 'scheduled' : j.state);

function emit(event, data) {
  const text = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const s of streams) {
    if (event === 'job' && !s.jobs) continue;
    if (!s.only || s.only.has(data.queue)) s.res.write(text);
  }
}

function move(j, state) {
  const q = queue(j.queue);
  if (j.state) q.counts[j.state]--;
  q.counts[state]++;
  j.state = state;
  if (state === 'completed' || state === 'failed' || state === 'cancelled') {
    j.finished_at = now();
    if (j.unique_key) uniques.delete(j.queue + '\n' + j.unique_key);
  }
  if (state === 'cancelled') emit('cancelled', { id: String(j.id), queue: j.queue });
  if (j.finished_at && q.redact_after_ms === 0) queueMicrotask(() => redact(j));
  emit('job', { id: String(j.id), queue: j.queue, state: shown(j) });
  if (state === 'ready' && j.run_at <= now() && !q.paused) emit('ready', { queue: j.queue });
  if (['completed', 'failed', 'cancelled'].includes(state)) for (const other of jobs.values()) if (other.state === 'blocked') settleLinks(other);
}

const counts = (link, state) => state === 'completed' || (link.when === 'finished' && ['failed', 'cancelled'].includes(state));
function settleLinks(j) {
  for (const x of j.links) if (!x.state && counts(x, jobs.get(x.id)?.state)) x.state = jobs.get(x.id).state;
  if (j.state === 'blocked' && j.links.every((x) => x.state)) (j.run_at = now()), move(j, 'ready');
}

const NAME = (s, what) => {
  if (typeof s !== 'string' || !s.length || Buffer.byteLength(s) > 200 || /[\x00-\x1f\x7f]/.test(s)) {
    throw invalid(`${what} must be 1 to 200 bytes with no control characters`);
  }
  return s;
};
const known = (body, fields, what) => {
  if (!body || typeof body !== 'object' || Array.isArray(body)) throw invalid(`${what} must be an object`);
  for (const k of Object.keys(body)) if (!fields.includes(k)) throw invalid(`unknown field "${k}"`);
};
const int = (v, min, max, what) => {
  if (!Number.isInteger(v) || v < min || v > max) throw invalid(`${what} must be a whole number from ${min} to ${max}`);
  return v;
};
const JOB_FIELDS = ['queue', 'name', 'payload', 'priority', 'delay_ms', 'run_at', 'max_attempts', 'backoff', 'unique_key', 'unique_for_ms', 'on_duplicate', 'on_lost', 'after'];

function checkJob(b) {
  known(b, JOB_FIELDS, 'a job');
  NAME(b.queue, 'queue');
  if (b.name !== undefined && b.name !== '') NAME(b.name, 'name');
  if (b.unique_key !== undefined) NAME(b.unique_key, 'unique_key');
  if (b.delay_ms !== undefined && b.run_at !== undefined) throw invalid('give delay_ms or run_at, not both');
  if (b.priority !== undefined) int(b.priority, -100, 100, 'priority');
  if (b.delay_ms !== undefined) int(b.delay_ms, 0, 1e12, 'delay_ms');
  if (b.run_at !== undefined) int(b.run_at, 0, 1e14, 'run_at');
  if (b.max_attempts !== undefined) int(b.max_attempts, 1, 1000, 'max_attempts');
  if (b.on_lost !== undefined && !['retry', 'hold'].includes(b.on_lost)) throw invalid('on_lost must be retry or hold');
  if (b.on_duplicate !== undefined && (!['keep', 'replace'].includes(b.on_duplicate) || b.unique_key === undefined)) throw invalid('on_duplicate must be keep or replace, with a unique_key');
  if (b.after !== undefined) {
    known(b.after, ['jobs', 'when'], 'after');
    if (!Array.isArray(b.after.jobs) || !b.after.jobs.length || !b.after.jobs.every((id) => jobs.has(Number(id)))) throw invalid('after must name jobs that exist');
    if (b.delay_ms !== undefined || b.run_at !== undefined) throw invalid("a job with after can't have delay_ms or run_at");
  }
  if (b.backoff !== undefined) {
    known(b.backoff, ['kind', 'base_ms', 'max_ms'], 'backoff');
    if (b.backoff.kind !== undefined && !['fixed', 'exponential'].includes(b.backoff.kind)) throw invalid('backoff.kind must be fixed or exponential');
  }
  return b;
}

function enqueue(b, extra = {}) {
  const key = b.unique_key === undefined ? null : b.queue + '\n' + b.unique_key;
  const at = now();
  if (key && uniques.has(key)) {
    const old = jobs.get(uniques.get(key)), replaced = b.on_duplicate === 'replace' && !b.after && old.state === 'ready' && old.claim_no === 0;
    if (replaced) {
      Object.assign(old, { name: b.name ?? '', payload: b.payload ?? null, priority: b.priority ?? 0, run_at: b.run_at ?? at + (b.delay_ms ?? 0), max_attempts: b.max_attempts ?? 5, on_lost: b.on_lost ?? 'retry' });
      move(old, 'ready');
    }
    return { id: String(old.id), duplicate: true, replaced };
  }
  const j = {
    id: nextId++, queue: b.queue, name: b.name ?? '', state: '', priority: b.priority ?? 0,
    run_at: b.run_at ?? at + (b.delay_ms ?? 0), attempt: 0, max_attempts: b.max_attempts ?? 5,
    worker: '', lease_until: 0, claim_no: 0,
    backoff: { kind: 'exponential', base_ms: 1000, max_ms: 3600000, ...b.backoff },
    unique_key: b.unique_key ?? null, schedule: null, created_at: at, started_at: null, finished_at: null,
    progress: 0, error: null, result: null, payload: b.payload ?? null,
    attempts: [], steps: [], signals: [], on_lost: b.on_lost ?? 'retry', links: [...new Set(b.after?.jobs)].map((id) => ({ id: Number(id), when: b.after.when ?? 'completed', state: null })), ...extra,
  };
  jobs.set(j.id, j);
  if (key) uniques.set(key, j.id);
  move(j, j.links.length ? 'blocked' : 'ready');
  settleLinks(j);
  return { id: String(j.id), duplicate: false, replaced: false };
}

const brief = (j) => ({
  id: String(j.id), queue: j.queue, name: j.name, state: shown(j), priority: j.priority, run_at: j.run_at,
  attempt: j.attempt, max_attempts: j.max_attempts, worker: j.worker, lease_until: j.lease_until,
  backoff: j.backoff, on_lost: j.on_lost, unique_key: j.unique_key, schedule: j.schedule, created_at: j.created_at,
  started_at: j.started_at, finished_at: j.finished_at, progress: j.progress, redacted: j.redacted ?? false, error: j.error,
});
const after = (j) => (j.links.length ? j.links.map((x) => ({ id: String(x.id), state: x.state ?? (jobs.has(x.id) ? shown(jobs.get(x.id)) : null), waiting: j.state === 'blocked' && x.state === null })) : null);
const full = (j) => ({ ...brief(j), result: j.result, payload: j.payload, attempts: j.attempts, steps: j.steps, signals: j.signals, after: after(j) });
const queueView = (q) => ({ name: q.name, paused: q.paused, max_active: q.max_active, max_active_per_group: q.max_active_per_group, rate_limit: q.rate_limit,
  keep_done_ms: q.keep_done_ms, keep_failed_ms: q.keep_failed_ms, redact_after_ms: q.redact_after_ms,
  push: q.push && { url: q.push.url }, counts: q.counts, oldest_ready_at: oldestReady(q.name) });
const oldestReady = (name) => {
  let at = null;
  for (const j of jobs.values()) if (j.queue === name && shown(j) === 'ready') { const t = Math.max(j.run_at, j.created_at); if (at === null || t < at) at = t; }
  return at;
};
const scheduleView = ({ interval, ...s }) => s;

function job(id) {
  const j = /^\d+$/.test(id) ? jobs.get(Number(id)) : null;
  if (!j) throw notFound('job');
  return j;
}

function holder(id, lease) {
  const j = job(id);
  if (!['active', 'held'].includes(j.state) || lease !== `${j.id}.${j.claim_no}`) throw new Refusal(409, 'lease_lost', 'the lease is no longer current');
  if (j.state === 'held') {
    j.attempts.pop();
    j.error = null;
    j.lease_until = now() + 30000;
    move(j, 'active');
  }
  return j;
}

// ---- state changes --------------------------------------------------------------------------

function claimable(q, at) {
  if (q.paused || (q.max_active && q.counts.active >= q.max_active)) return false;
  if (!q.rate_limit) return true;
  q.claims = q.claims.filter((t) => t > at - q.rate_limit.per_ms);
  return q.claims.length < q.rate_limit.limit;
}

function claim(names, limit, worker, leaseMs) {
  const at = now();
  const out = [];
  for (const name of names) {
    const q = queues.get(name);
    if (!q) continue;
    const due = [...jobs.values()].filter((j) => j.queue === name && j.state === 'ready' && j.run_at <= at)
      .sort((a, b) => b.priority - a.priority || a.run_at - b.run_at || a.id - b.id);
    for (const j of due) {
      if (out.length >= limit || !claimable(q, at)) break;
      q.claims.push(at);
      j.attempt++;
      j.claim_no++;
      j.worker = worker;
      j.lease_until = at + leaseMs;
      j.started_at = at;
      move(j, 'active');
      out.push(j);
    }
  }
  return out;
}

function complete(j, result) {
  j.result = result ?? null;
  j.progress = 100;
  j.lease_until = 0;
  move(j, 'completed');
}

function fail(j, error, retry = true, retryIn, hold = false) {
  const at = now();
  j.attempts.push({ attempt: j.attempt, worker: j.worker, started_at: j.started_at, ended_at: at, error });
  j.error = error;
  j.lease_until = 0;
  if (hold) return move(j, 'held');
  if (!retry || j.attempt >= j.max_attempts) return move(j, 'failed');
  const { kind, base_ms, max_ms } = j.backoff;
  j.run_at = at + (retryIn ?? (kind === 'fixed' ? base_ms : Math.min(base_ms * 2 ** (j.attempt - 1), max_ms)));
  move(j, 'ready');
}

function wait(j, signal, timeoutMs) {
  j.attempt--;
  j.lease_until = 0;
  if (signal && j.signals.some((s) => s.name === signal)) return move(j, 'ready');
  j.waiting_for = signal ?? null;
  j.run_at = now() + timeoutMs;
  move(j, 'waiting');
}

function signal(j, name, payload) {
  if (!j.signals.some((s) => s.name === name)) j.signals.push({ name, payload });
  if (j.state === 'waiting' && j.waiting_for === name) {
    j.run_at = now();
    move(j, 'ready');
  }
}

function cancel(j) {
  if (!['ready', 'waiting', 'active', 'held', 'blocked'].includes(j.state)) throw conflict(`a ${j.state} job cannot be cancelled`);
  j.lease_until = 0;
  move(j, 'cancelled');
}

function redact(j) {
  if (!j.finished_at) throw conflict('only a completed, failed or cancelled job can be redacted');
  Object.assign(j, { redacted: true, payload: null, result: null, error: null, steps: [], signals: [] });
  for (const a of j.attempts) a.error = '';
}

function retry(j) {
  if (j.redacted) throw conflict("a redacted job can't be retried, because its payload is gone");
  if (!['failed', 'cancelled', 'completed', 'held'].includes(j.state)) throw conflict(`a ${shown(j)} job cannot be retried`);
  Object.assign(j, { attempt: 0, run_at: now(), finished_at: null, progress: 0, error: null });
  move(j, j.links.some((x) => !x.state) ? 'blocked' : 'ready');
  settleLinks(j);
}

function run(j) {
  if (j.state !== 'ready') throw conflict(`a ${j.state} job cannot be run now`);
  if (j.run_at <= now()) return;
  j.run_at = now();
  move(j, 'ready');
}

function settle(j, result) {
  if (j.state !== 'held') throw conflict('only a held job can be settled');
  j.error = null;
  complete(j, result);
}

function byKey(r) {
  known(r, ['queue', 'unique_key'], 'the body');
  if (!uniques.has(r.queue + '\n' + r.unique_key)) throw notFound('job');
  return jobs.get(uniques.get(r.queue + '\n' + r.unique_key));
}

const EVERY = { '@hourly': 3600e3, '@daily': 86400e3, '@midnight': 86400e3, '@weekly': 7 * 86400e3 };
function cronInterval(cron) {
  const minutes = /^\*\/(\d+) \* \* \* \*$/.exec(cron);
  return EVERY[cron] ?? (minutes ? minutes[1] * 60e3 : cron === '* * * * *' ? 60e3 : 3600e3);
}

function putSchedule(name, b) {
  known(b, ['cron', 'every_ms', 'timezone', 'job', 'paused'], 'a schedule');
  if ((b.cron == null) === (b.every_ms == null)) throw invalid('give cron or every_ms');
  if (b.every_ms != null) int(b.every_ms, 1000, 1e12, 'every_ms');
  checkJob(b.job);
  const old = schedules.get(name);
  const interval = b.every_ms ?? cronInterval(b.cron);
  schedules.set(name, {
    name, cron: b.cron ?? null, every_ms: b.every_ms ?? null, timezone: b.cron == null ? null : b.timezone ?? 'UTC',
    job: b.job, paused: b.paused ?? false, next_at: old?.next_at ?? now() + interval,
    last_at: old?.last_at ?? null, last_job: old?.last_job ?? null, interval,
  });
}

function runSchedule(s) {
  const { id } = enqueue(s.job, { schedule: s.name });
  s.last_at = now();
  s.last_job = id;
}

// ---- pretend workers ------------------------------------------------------------------------

const WORK = [
  { queue: 'mail', share: 5, lanes: 6, ms: [150, 900], fail: 0.03,
    names: ['welcome', 'receipt', 'password-reset', 'weekly-digest'],
    payload: () => ({ to: `${pick(['ada', 'grace', 'linus', 'margaret', 'edsger'])}${rand(900)}@example.com`, locale: pick(['en', 'de', 'ja', 'pt-BR']) }),
    errors: ['SMTP 451 4.7.1 try again later', 'connect ETIMEDOUT 203.0.113.25:587', 'mailbox unavailable: 550 5.1.1 user unknown'] },
  { queue: 'billing', share: 2, lanes: 3, ms: [400, 2500], fail: 0.08,
    names: ['charge-card', 'issue-invoice', 'sync-ledger'],
    payload: () => ({ account: 'acct_' + (1e5 + rand(9e5)), amount_cents: 500 + rand(40000), currency: pick(['usd', 'eur', 'gbp']) }),
    errors: ['card_declined: insufficient_funds', 'gateway returned 502 Bad Gateway', 'idempotency key reused with different parameters'] },
  { queue: 'media', share: 2, lanes: 2, ms: [1500, 9000], fail: 0.05,
    names: ['transcode', 'thumbnail', 'extract-audio'],
    payload: () => ({ asset: 'ast_' + rand(1e6).toString(36), preset: pick(['1080p', '720p', 'webp-320']), bytes: rand(4e9) }),
    errors: ['ffmpeg exited with code 1: moov atom not found', 'out of disk space on /scratch'] },
  { queue: 'webhooks', share: 3, lanes: 8, ms: [80, 600], fail: 0.1,
    names: ['deliver'],
    payload: () => ({ event: pick(['order.paid', 'order.refunded', 'user.created']), endpoint: `http://hooks.internal/${rand(40)}` }),
    errors: ['endpoint answered 500', 'endpoint answered 429, Retry-After 30', 'no answer within the lease'] },
  { queue: 'onboarding', share: 0.25, lanes: 2, ms: [300, 1200], fail: 0, workflow: true,
    names: ['provision-account'],
    payload: () => ({ org: pick(['Northwind', 'Initech', 'Umbrella', 'Hooli']) + ' ' + rand(100), plan: pick(['team', 'business']), seats: 3 + rand(200) }),
    errors: [] },
];
const WORKERS = ['worker-a1', 'worker-a2', 'worker-b1', 'worker-b2', 'worker-c1'];
const done = (list, key, result) => list.some((s) => s.key === key) || list.push({ key, result });

function finish(j, w) {
  if (w.workflow) {
    done(j.steps, 'create-org', { org_id: 'org_' + j.id });
    done(j.steps, 'send-contract', { envelope: 'env_' + (j.id * 7919).toString(36) });
    if (!j.signals.some((s) => s.name === 'approve')) {
      done(j.steps, '$wait:approve', now() + 30 * 60e3);
      return wait(j, 'approve', 30 * 60e3);
    }
    done(j.steps, 'grant-access', { seats: j.payload?.seats ?? 0 });
    return complete(j, { approved: j.signals.find((s) => s.name === 'approve').payload });
  }
  if (Math.random() < w.fail) return fail(j, pick(w.errors));
  complete(j, Math.random() < 0.5 ? null : { ms: now() - j.started_at, ok: true });
}

let beat = 0;
function tick() {
  const at = now();
  beat += 0.25;
  // Only the redacting: the jobs' own numbers are kept below, whatever their queue says.
  for (const j of jobs.values()) {
    const after = queues.get(j.queue)?.redact_after_ms;
    if (after != null && j.finished_at && !j.redacted && j.finished_at + after <= at) redact(j);
  }
  // Arrivals come in waves, so the dashboard has a pulse to show.
  const wave = 0.55 + 0.45 * Math.sin(beat / 9) + (Math.sin(beat / 2.3) > 0.93 ? 1.5 : 0);
  const shares = WORK.reduce((n, w) => n + w.share, 0);
  for (const w of EMPTY ? [] : WORK) {
    let n = (RATE * 0.25 * wave * w.share) / shares;
    n = Math.floor(n) + (Math.random() < n % 1 ? 1 : 0);
    while (n-- > 0) enqueue({ queue: w.queue, name: pick(w.names), payload: w.payload(), ...(Math.random() < 0.03 ? { delay_ms: 20e3 + rand(600e3) } : {}) });
  }
  for (const j of jobs.values()) {
    if (j.state === 'active' && j.sim && at >= j.sim.end) finish(j, j.sim.work);
    else if (j.state === 'active' && j.sim) j.progress = Math.min(99, Math.round((100 * (at - j.started_at)) / (j.sim.end - j.started_at)));
    else if (j.state === 'active' && j.lease_until <= at) fail(j, 'lease expired', true, undefined, j.on_lost === 'hold');
    else if (j.state === 'waiting' && j.run_at <= at) move(j, 'ready');
  }
  for (const w of WORK) {
    const q = queues.get(w.queue);
    if (!q) continue;
    const free = Math.max(0, w.lanes * Math.max(1, RATE / 6) - q.counts.active);
    for (const j of claim([w.queue], Math.ceil(free), pick(WORKERS), 30000)) {
      j.sim = { work: w, end: at + w.ms[0] + rand(w.ms[1] - w.ms[0]) };
    }
  }
  for (const s of schedules.values()) {
    if (s.paused || s.next_at > at) continue;
    runSchedule(s);
    while (s.next_at <= at) s.next_at += s.interval;
  }
  if (jobs.size > 8000) {
    for (const j of jobs.values()) {
      if (jobs.size <= 7000) break;
      if (j.state === 'completed' || j.state === 'cancelled') {
        queue(j.queue).counts[j.state]--;
        jobs.delete(j.id);
      }
    }
  }
}

// ---- starting data --------------------------------------------------------------------------

function seed() {
  const at = now();
  for (let i = 0; i < 3200; i++) {
    const w = WORK[i % 11 < 5 ? 0 : i % 11 < 7 ? 1 : i % 11 < 9 ? 3 : i % 11 < 10 ? 2 : 4];
    if (w.workflow && i % 5) continue;
    const age = (3200 - i) * 26e3 + rand(20e3);
    const { id } = enqueue({ queue: w.queue, name: pick(w.names), payload: w.payload() });
    const j = jobs.get(Number(id));
    const ran = w.ms[0] + rand(w.ms[1] - w.ms[0]);
    Object.assign(j, { created_at: at - age, run_at: at - age, started_at: at - age + 400, attempt: 1, worker: pick(WORKERS), claim_no: 1 });
    const roll = Math.random();
    if (w.workflow) {
      j.steps.push({ key: 'create-org', result: { org_id: 'org_' + j.id } }, { key: 'send-contract', result: { envelope: 'env_' + j.id } },
        { key: '$wait:approve', result: at + 20 * 60e3 });
      j.attempt = 0;
      j.waiting_for = 'approve';
      j.run_at = at + 20 * 60e3;
      move(j, 'waiting');
    } else if (roll < w.fail * 1.5) {
      j.attempt = j.max_attempts;
      for (let a = 1; a <= j.max_attempts; a++) {
        const t = at - age + a * a * 1500;
        j.attempts.push({ attempt: a, worker: pick(WORKERS), started_at: t, ended_at: t + ran, error: pick(w.errors) });
      }
      j.error = j.attempts.at(-1).error;
      move(j, 'failed');
      j.finished_at = j.attempts.at(-1).ended_at;
    } else if (roll < w.fail * 1.5 + 0.01) {
      move(j, 'cancelled');
      j.finished_at = at - age + 5000;
    } else {
      j.result = roll < 0.5 ? null : { ms: ran, ok: true };
      j.progress = 100;
      move(j, 'completed');
      j.finished_at = j.started_at + ran;
    }
  }
  queue('webhooks').push = { url: 'http://hooks.internal/systole', secret: 'whsec_bW9jaw==' };
  queue('media').max_active = 4;
  queue('billing').rate_limit = { limit: 30, per_ms: 1000 };
  queue('exports').paused = true;
  for (let i = 0; i < 14; i++) enqueue({ queue: 'exports', name: 'monthly-report', payload: { month: '2026-' + String(1 + (i % 12)).padStart(2, '0') }, priority: i % 3 ? 0 : 10 });
  for (const amount of [1200, 4990]) {
    const j = jobs.get(Number(enqueue({ queue: 'payments', name: 'charge', payload: { amount }, on_lost: 'hold', unique_key: 'order-' + amount }).id));
    Object.assign(j, { attempt: 1, claim_no: 1, worker: pick(WORKERS), created_at: at - 95e3, started_at: at - 90e3 });
    fail(j, 'lease expired', true, undefined, true);
  }
  const parts = Array.from({ length: 4 }, (_, i) => enqueue({ queue: 'exports', name: 'part', payload: i }).id);
  move(jobs.get(Number(parts[0])), 'completed');
  enqueue({ queue: 'exports', name: 'join-parts', after: { jobs: parts } });
  const stuck = enqueue({ queue: 'exports', name: 'broken-part', payload: 9 }).id;
  move(jobs.get(Number(stuck)), 'failed');
  enqueue({ queue: 'exports', name: 'needs-broken-part', after: { jobs: [stuck, parts[1]] } });
  putSchedule('nightly-cleanup', { cron: '0 3 * * *', timezone: 'Europe/Berlin', job: { queue: 'media', name: 'purge-scratch', payload: { older_than_days: 7 } } });
  putSchedule('digest', { cron: '@hourly', job: { queue: 'mail', name: 'weekly-digest', payload: { segment: 'active' } } });
  putSchedule('ledger-sync', { every_ms: 45000, job: { queue: 'billing', name: 'sync-ledger', payload: null, max_attempts: 3 } });
  putSchedule('usage-rollup', { every_ms: 900000, paused: true, job: { queue: 'billing', name: 'rollup-usage' } });
}

function seedHostile() {
  const markup = '<img src=x onerror="alert(1)"><script>alert(2)</script><b>bold</b> &amp; "quotes" \'single\'';
  const rtl = 'فشل الاتصال بالخادم: انتهت المهلة بعد 30 ثانية (محاولة 3 من 5) שגיאה';
  const long = 'TimeoutError: upstream did not answer. '.repeat(260).slice(0, 10000);
  const add = (body, patch) => Object.assign(jobs.get(Number(enqueue(body).id)), patch);
  const dead = (j, error) => {
    j.attempt = j.max_attempts;
    j.started_at = now() - 60e3;
    for (let a = 1; a <= j.max_attempts; a++) j.attempts.push({ attempt: a, worker: markup, started_at: now() - 90e3 + a * 5e3, ended_at: now() - 88e3 + a * 5e3, error });
    j.error = error;
    move(j, 'failed');
  };
  dead(add({ queue: markup, name: markup, payload: { html: markup, nested: { '<script>': [markup, null, 1e21] } }, unique_key: markup }, {}), markup);
  dead(add({ queue: 'تقارير', name: 'تقرير-شهري', payload: { عنوان: rtl, mixed: 'abc ' + rtl + ' xyz' } }, {}), rtl);
  dead(add({ queue: 'mail', name: 'long-error', payload: { note: 'error is 10,000 characters' } }, {}), long);
  dead(add({ queue: 'mail', name: 'unbroken', payload: 'x'.repeat(6000) }, {}), 'E'.repeat(5000));
  dead(add({ queue: 'q'.repeat(200), name: 'n'.repeat(200), payload: { '\u202Ereversed': 'zalgo t̷̛͎e̸͉͝x̶̣̓t̴̰̾ 👩‍👩‍👧‍👦 \u0000 nul' }, unique_key: 'k'.repeat(200) }, {}), 'line one\nline two\n\ttabbed\r\nwindows line\n' + markup);
  const big = { rows: Array.from({ length: 9000 }, (_, i) => ({ i, id: 'row_' + i.toString(36), text: 'The quick brown fox jumps over the lazy dog ' + i, ok: i % 7 !== 0 })) };
  const huge = add({ queue: 'media', name: 'huge-payload', payload: big }, {});
  huge.attempt = 1;
  huge.started_at = now() - 4000;
  huge.result = big;
  huge.steps.push({ key: markup, result: markup }, { key: 'big-step', result: big.rows.slice(0, 400) }, { key: '$sleep:cooldown', result: now() + 60e3 });
  huge.signals.push({ name: markup, payload: { by: markup } });
  move(huge, 'completed');
  putSchedule(markup, { cron: '*/5 * * * *', timezone: 'Asia/Kolkata', job: { queue: markup, name: markup, payload: markup } });
}

// ---- HTTP -----------------------------------------------------------------------------------

function policy(html) {
  const hash = (tag) => `'sha256-${createHash('sha256').update(new RegExp(`<${tag}>([\\s\\S]*?)</${tag}>`).exec(html)?.[1] ?? '').digest('base64')}'`;
  return `default-src 'none'; script-src ${hash('script')}; style-src ${hash('style')}; connect-src 'self'; img-src data:; font-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`;
}

function body(req, limit) {
  return new Promise((resolve, reject) => {
    const parts = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size <= limit) parts.push(c);
    });
    req.on('end', () => {
      if (size > limit) return reject(new Refusal(413, 'too_large', 'the body is too large'));
      const text = Buffer.concat(parts).toString();
      if (!text) return resolve(undefined);
      try {
        resolve(JSON.parse(text));
      } catch {
        reject(invalid('the body is not JSON'));
      }
    });
    req.on('error', reject);
  });
}

function metrics() {
  const lines = ['# TYPE systole_jobs gauge'];
  for (const q of queues.values()) for (const s of STATES) lines.push(`systole_jobs{queue=${JSON.stringify(q.name)},state="${s}"} ${q.counts[s]}`);
  return lines.join('\n') + '\n';
}

async function api(req, url) {
  const m = req.method;
  const seg = url.pathname.split('/').slice(1).map(decodeURIComponent);
  const read = (limit = 1 << 20) => body(req, limit);
  if (seg[0] !== 'v1') throw notFound('route');
  const [, a, b, c, d] = seg;
  const n = seg.length - 1;

  if (a === 'jobs' && n === 1 && m === 'POST') return [0, enqueue(checkJob(await read()))];
  if (a === 'jobs' && b === 'batch' && n === 2 && m === 'POST') {
    const req2 = await read(16 << 20);
    known(req2, ['jobs', 'then'], 'a batch');
    if (!Array.isArray(req2.jobs) || req2.jobs.length > 1000) throw invalid('jobs must be a list of up to 1,000');
    req2.jobs.forEach(checkJob);
    if (req2.then) checkJob(req2.then.job);
    const made = req2.jobs.map((j) => enqueue(j));
    return [200, { jobs: made, ...(req2.then && { then: enqueue({ ...req2.then.job, after: { jobs: made.map((j) => j.id), when: req2.then.when } }) }) }];
  }
  if (a === 'jobs' && (b === 'cancel' || b === 'run') && n === 2 && m === 'POST') {
    const j = byKey(await read());
    b === 'cancel' ? cancel(j) : run(j);
    return [200, { state: shown(j) }];
  }
  if (a === 'jobs' && n === 1 && m === 'GET') {
    const p = url.searchParams;
    const state = p.get('state');
    if (state && state !== 'scheduled' && !STATES.includes(state)) throw invalid('unknown state');
    const before = p.has('before') ? Number(p.get('before')) : Infinity;
    const limit = p.has('limit') ? int(Number(p.get('limit')), 1, 200, 'limit') : 50;
    const out = [];
    for (let id = Math.min(nextId - 1, before - 1); id > 0 && out.length < limit; id--) {
      const j = jobs.get(id);
      if (!j || (state && j.state !== state && shown(j) !== state)) continue;
      if (p.get('unique_key') && uniques.get(p.get('queue') + '\n' + p.get('unique_key')) !== id) continue;
      if ((p.get('queue') && j.queue !== p.get('queue')) || (p.get('name') && j.name !== p.get('name'))) continue;
      out.push(brief(j));
    }
    return [200, { jobs: out }];
  }
  if (a === 'jobs' && n === 2 && m === 'GET') return [200, full(job(b))];
  if (a === 'jobs' && n === 3 && m === 'POST') {
    const j = ['cancel', 'retry', 'run', 'settle', 'redact'].includes(c) ? job(b) : null;
    if (c === 'cancel') cancel(j);
    else if (c === 'run') run(j);
    else if (c === 'settle') settle(j, (await read())?.result);
    else if (c === 'retry') retry(j);
    else if (c === 'redact') redact(j);
    else {
      const r = await read();
      if (c === 'complete') (known(r, ['lease', 'result'], 'the body'), complete(holder(b, r.lease), r.result));
      else if (c === 'fail') (known(r, ['lease', 'error', 'retry', 'retry_in_ms', 'hold'], 'the body'), fail(holder(b, r.lease), String(r.error), r.retry ?? true, r.retry_in_ms, r.hold));
      else if (c === 'wait') (known(r, ['lease', 'signal', 'timeout_ms'], 'the body'), wait(holder(b, r.lease), r.signal, int(r.timeout_ms, 0, 1e12, 'timeout_ms')));
      else if (c === 'heartbeat') {
        known(r, ['lease', 'lease_ms', 'progress'], 'the body');
        const j2 = job(b);
        if (j2.state === 'cancelled') return [200, { lease_until: 0, cancelled: true }];
        const h = holder(b, r.lease);
        h.lease_until = now() + (r.lease_ms ?? 30000);
        if (r.progress !== undefined) h.progress = int(r.progress, 0, 100, 'progress');
        return [200, { lease_until: h.lease_until, cancelled: false }];
      } else throw notFound('route');
    }
    return [200, { state: shown(job(b)) }];
  }
  if (a === 'jobs' && c === 'signals' && n === 4 && m === 'POST') {
    const j = job(b);
    signal(j, NAME(d, 'signal'), (await read()) ?? null);
    return [200, { state: shown(j) }];
  }
  if (a === 'jobs' && c === 'steps' && n === 4 && m === 'PUT') {
    const r = await read();
    known(r, ['lease', 'result'], 'the body');
    const j = holder(b, r.lease);
    done(j.steps, NAME(d, 'step'), r.result);
    return [200, { result: j.steps.find((s) => s.key === d).result }];
  }
  if (a === 'claim' && n === 1 && m === 'POST') {
    const r = await read();
    known(r, ['queues', 'limit', 'worker', 'lease_ms'], 'the body');
    const got = claim(r.queues ?? [], r.limit ?? 1, r.worker ?? '', r.lease_ms ?? 30000);
    return [200, { jobs: got.map((j) => ({ id: String(j.id), lease: `${j.id}.${j.claim_no}`, queue: j.queue, name: j.name, payload: j.payload,
      attempt: j.attempt, max_attempts: j.max_attempts, lease_until: j.lease_until, on_lost: j.on_lost, steps: j.steps, signals: j.signals, after: after(j) })) }];
  }
  if (a === 'complete' && n === 1 && m === 'POST') {
    const r = await read(16 << 20);
    return [200, { results: (r.jobs ?? []).map((x) => {
      try {
        complete(holder(String(x.id), x.lease), x.result);
        return { ok: true };
      } catch (e) {
        return { error: { code: e.code ?? 'invalid', message: e.message } };
      }
    }) }];
  }
  if (a === 'queues' && n === 1 && m === 'GET') return [200, { queues: [...queues.values()].map(queueView) }];
  if (a === 'queues' && n === 2 && m === 'GET') {
    if (!queues.has(b)) throw notFound('queue');
    return [200, queueView(queues.get(b))];
  }
  if (a === 'queues' && n === 2 && m === 'PUT') {
    const r = await read();
    known(r, ['paused', 'max_active', 'max_active_per_group', 'rate_limit', 'push', 'keep_done_ms', 'keep_failed_ms', 'redact_after_ms'], 'the body');
    if (r.paused !== undefined && typeof r.paused !== 'boolean') throw invalid('paused must be true or false');
    for (const k of ['max_active', 'max_active_per_group']) if (r[k] !== undefined) int(r[k], 0, 1e6, k);
    for (const k of ['keep_done_ms', 'keep_failed_ms', 'redact_after_ms']) if (r[k] != null) int(r[k], 0, 315_360_000_000, k);
    if (r.rate_limit) {
      known(r.rate_limit, ['limit', 'per_ms'], 'rate_limit');
      int(r.rate_limit.limit, 1, 1e9, 'rate_limit.limit');
      int(r.rate_limit.per_ms, 1, 1e12, 'rate_limit.per_ms');
    }
    if (r.push) {
      known(r.push, ['url', 'secret'], 'push');
      if (!/^http:\/\//.test(r.push.url)) throw invalid('push.url must be an http URL');
    }
    const q = queue(NAME(b, 'queue'));
    const resumed = q.paused && r.paused === false;
    Object.assign(q, r);
    if (resumed && q.counts.ready) emit('ready', { queue: q.name });
    return [200, queueView(q)];
  }
  if (a === 'schedules' && n === 1 && m === 'GET') return [200, { schedules: [...schedules.values()].map(scheduleView) }];
  if (a === 'schedules' && n === 2 && m === 'PUT') return (putSchedule(NAME(b, 'schedule'), await read()), [200, { ok: true }]);
  if (a === 'schedules' && n >= 2 && !schedules.has(b)) throw notFound('schedule');
  if (a === 'schedules' && n === 2 && m === 'DELETE') return (schedules.delete(b), [200, { ok: true }]);
  if (a === 'schedules' && c === 'run' && n === 3 && m === 'POST') return (runSchedule(schedules.get(b)), [200, { ok: true }]);
  throw notFound('route');
}

function events(req, res, url) {
  const only = url.searchParams.get('queues');
  const stream = { res, jobs: url.searchParams.get('jobs') === 'true', only: only ? new Set(only.split(',')) : null };
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', 'X-Accel-Buffering': 'no' });
  res.write(': connected\n\n');
  streams.add(stream);
  const ping = setInterval(() => res.write(': ping\n\n'), 15000);
  const cut = DROP ? setTimeout(() => res.destroy(), DROP * 1000) : null;
  req.on('close', () => {
    clearInterval(ping);
    clearTimeout(cut);
    streams.delete(stream);
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://mock');
  const send = (status, value, type = 'application/json') => {
    const text = typeof value === 'string' ? value : JSON.stringify(value);
    res.writeHead(status, { 'Content-Type': type, 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff' });
    res.end(text);
  };
  try {
    if (url.pathname === '/healthz') return send(200, 'ok\n', 'text/plain');
    if (url.pathname === '/' && req.method === 'GET') {
      const html = readFileSync(PAGE, 'utf8').replace(/url\(([\w-]+\.woff2)\)/g, (_, f) => `url(data:font/woff2;base64,${readFileSync(new URL(f, PAGE), 'base64')})`);
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Security-Policy': policy(html),
        'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer' });
      return res.end(html);
    }
    if (TOKEN) {
      if (req.headers.authorization !== 'Bearer ' + TOKEN) throw new Refusal(401, 'unauthorized', 'a token is needed');
    } else if (req.headers.origin && new URL(req.headers.origin).host !== req.headers.host) {
      throw new Refusal(401, 'unauthorized', 'requests from other origins are refused');
    }
    if (url.pathname === '/readyz') return send(200, 'ok\n', 'text/plain');
    if (url.pathname === '/metrics') return send(200, metrics(), 'text/plain; version=0.0.4');
    if (url.pathname === '/v1/events' && req.method === 'GET') return events(req, res, url);
    const [status, value] = await api(req, url);
    send(status || (value.duplicate ? 200 : 201), value);
  } catch (e) {
    if (!(e instanceof Refusal)) console.error(e);
    send(e.status ?? 500, { error: { code: e.code ?? 'internal', message: e.message } });
  }
});

if (!EMPTY) seed();
if (flag('hostile')) seedHostile();
const timer = setInterval(tick, 250);
server.listen(Number(arg('port', 0)), '127.0.0.1', () => {
  console.log(`mock systole on http://127.0.0.1:${server.address().port}/` + (TOKEN ? ' (token required)' : ''));
});
for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    clearInterval(timer);
    for (const s of streams) s.res.destroy();
    server.close(() => process.exit(0));
    server.closeAllConnections();
  });
}
