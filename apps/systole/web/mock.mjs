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
// What it does and where it cheats is in mock-core.mjs.

import http from 'node:http';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { api, metrics, options, Refusal, seed, seedHostile, streams, tick } from './mock-core.mjs';

const arg = (name, fallback) => {
  const i = process.argv.indexOf('--' + name);
  return i < 0 ? fallback : process.argv[i + 1] ?? true;
};
const flag = (name) => process.argv.includes('--' + name);
options.rate = Number(arg('rate', 6));
const DROP = Number(arg('drop', 0));
options.empty = flag('empty');
const TOKEN = process.env.SYSTOLE_TOKEN || '';
const PAGE = new URL('./index.html', import.meta.url);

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
        reject(new Refusal(400, 'invalid', 'the body is not JSON'));
      }
    });
    req.on('error', reject);
  });
}

function events(req, res, url) {
  const only = url.searchParams.get('queues');
  const stream = { write: (text) => res.write(text), end: () => res.destroy(), jobs: url.searchParams.get('jobs') === 'true', only: only ? new Set(only.split(',')) : null };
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
    const [status, value] = await api(req.method, url, (limit = 1 << 20) => body(req, limit));
    send(status || (value.duplicate ? 200 : 201), value);
  } catch (e) {
    if (!(e instanceof Refusal)) console.error(e);
    send(e.status ?? 500, { error: { code: e.code ?? 'internal', message: e.message } });
  }
});

if (!options.empty) seed();
if (flag('hostile')) seedHostile();
const timer = setInterval(tick, 250);
server.listen(Number(arg('port', 0)), '127.0.0.1', () => {
  console.log(`mock systole on http://127.0.0.1:${server.address().port}/` + (TOKEN ? ' (token required)' : ''));
});
for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    clearInterval(timer);
    for (const s of streams) s.end();
    server.close(() => process.exit(0));
    server.closeAllConnections();
  });
}
