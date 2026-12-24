// Set PLAYWRIGHT to an installed package directory if it isn't on the module path.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { exchange, start } from "./server.mjs";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT || "playwright");
const dir = await mkdtemp(join(tmpdir(), "systole-dashboard-"));
let browser, s;
try {
  const token = randomUUID();
  s = await start(dir, token);
  console.log("testing", s.url);
  const api = async (method, path, data) => {
    const r = await exchange(s, method, "/v1/" + path, data);
    assert.ok(r.status === 200 || r.status === 201, r.body);
    return JSON.parse(r.body);
  };

  browser = await chromium.launch({ chromiumSandbox: true, args: ["--mute-audio"] });
  const page = await browser.newPage();
  const errors = [];
  page.on("pageerror", e => errors.push(e.message));
  page.on("console", m => {
    if (m.type() === "error" || /Content Security Policy/i.test(m.text())) errors.push(m.text());
  });
  page.setDefaultTimeout(5000);
  await page.addInitScript(key => sessionStorage.setItem("systole.token", key), token);
  const live = page.waitForResponse(r => r.url() === s.url + "/v1/events?jobs=true" && r.status() === 200);
  await page.goto(s.url + "/#/queues");
  await live;
  await page.locator("body[data-conn=live]").waitFor();
  const queue = "mail";
  const { id } = await api("POST", "jobs", { queue, group: "customer <42>" });
  const click = async (selector, path) => {
    const response = page.waitForResponse(r => r.url() === s.url + "/v1/" + path && r.request().method() !== "GET");
    await page.locator(selector).click();
    assert.equal((await response).status(), 200);
  };
  const pause = page.locator('[data-k="pause:mail"]');
  await pause.waitFor({ timeout: 3500 });
  await pause.click();
  await click("dialog button[type=submit]", "queues/mail");
  assert.equal((await api("GET", "queues/mail")).paused, true);
  await page.getByRole("button", { name: "Resume", exact: true }).waitFor();
  await click('[data-k="pause:mail"]', "queues/mail");
  assert.equal((await api("GET", "queues/mail")).paused, false);
  await page.locator('[data-k="limits:mail"]').click();
  await page.getByLabel("Jobs per group at once", { exact: false }).fill("2");
  await click("dialog button[type=submit]", "queues/mail");
  assert.equal((await api("GET", "queues/mail")).max_active_per_group, 2);
  await page.getByText("2 per group", { exact: true }).waitFor();
  const job = "jobs/" + id;
  await api("POST", job + "/cancel");
  await page.goto(s.url + "/#/" + job);
  await page.getByText("customer <42>", { exact: true }).waitFor();
  await page.locator('[data-k="retry"]').click();
  await click("dialog button[type=submit]", job + "/retry");
  assert.equal((await api("GET", job)).state, "ready");

  const { jobs: [{ lease }] } = await api("POST", "claim", { queues: [queue] });
  await api("POST", job + "/wait", { lease, signal: "approval", timeout_ms: 30000 });
  await page.locator('[data-k="sig:name"]').fill("approval");
  await page.locator('[data-k="sig:body"]').fill('{"ok":true}');
  await page.locator('[data-k="sig:send"]').click();
  await click("dialog button[type=submit]", job + "/signals/approval");
  const resumed = await api("GET", job);
  assert.equal(resumed.state, "ready");
  assert.deepEqual(resumed.signals, [{ name: "approval", payload: { ok: true } }]);
  await page.getByText("Signals (1)", { exact: true }).waitFor();
  const delayed = await api("POST", "jobs", { queue, delay_ms: 60000 });
  await page.getByRole("navigation").getByRole("link", { name: "Jobs", exact: true }).click();
  const filtered = page.waitForResponse(r => r.url().includes("state=scheduled") && r.status() === 200);
  await page.locator("select").filter({ has: page.locator('option[value="scheduled"]') }).selectOption("scheduled");
  await filtered;
  await page.locator('[data-k="j:' + delayed.id + '"]').waitFor();
  assert.equal(await page.locator("tr.job").count(), 1);
  await api("POST", "jobs/batch", { jobs: Array(65).fill({ queue, delay_ms: 60000 }) });
  await page.getByRole("button", { name: /Show .* newer jobs/ }).waitFor();

  // A delayed job runs now, a blocked one says what it waits for, a held one is settled.
  await page.goto(s.url + "/#/jobs/" + delayed.id);
  await click('[data-k="run"]', "jobs/" + delayed.id + "/run");
  assert.equal((await api("GET", "jobs/" + delayed.id)).state, "ready");
  await page.locator('[data-k="run"]').waitFor({ state: "detached" });

  const [first, second] = (await api("POST", "jobs/batch", { jobs: [{ queue: "pay", on_lost: "hold" }, { queue: "later", delay_ms: 60000 }] })).jobs;
  const last = await api("POST", "jobs", { queue: "pay", after: { jobs: [first.id, second.id] } });
  const { jobs: [paid] } = await api("POST", "claim", { queues: ["pay"] });
  assert.equal(paid.id, first.id);
  await api("POST", `jobs/${first.id}/fail`, { lease: paid.lease, error: "no answer", hold: true });
  await page.goto(s.url + "/#/jobs/" + last.id);
  await page.getByRole("heading", { name: "Waiting for 2 jobs of 2", exact: true }).waitFor();
  await page.locator(`[data-k="a:${second.id}"]`).waitFor();
  await page.locator(`[data-k="a:${first.id}"]`).click();
  await page.getByText("Was its work done?", { exact: true }).waitFor();
  await page.getByText("no answer", { exact: true }).first().waitFor();
  await page.locator('[data-k="settle"]').click();
  await page.getByLabel("Result, as JSON", { exact: false }).fill('{"receipt":7}');
  await click("dialog button[type=submit]", `jobs/${first.id}/settle`);
  const settled = await api("GET", "jobs/" + first.id);
  assert.equal(settled.state, "completed");
  assert.deepEqual(settled.result, { receipt: 7 });
  await page.getByText("Was its work done?", { exact: true }).waitFor({ state: "detached" });
  await page.goto(s.url + "/#/jobs/" + last.id);
  await page.getByRole("heading", { name: "Waiting for 1 job of 2", exact: true }).waitFor();
  await page.locator('[data-k="cancel"]').click();
  await click("dialog button[type=submit]", `jobs/${last.id}/cancel`);
  assert.equal((await api("GET", "jobs/" + last.id)).state, "cancelled");

  // A failed job it needs is named, and a held job can be retried from the list too.
  const broken = await api("POST", "jobs", { queue: "pay", on_lost: "hold" });
  const needs = await api("POST", "jobs", { queue: "pay", after: { jobs: [broken.id] } });
  const again = (await api("POST", "claim", { queues: ["pay"] })).jobs[0];
  await api("POST", `jobs/${broken.id}/fail`, { lease: again.lease, error: "bad card", retry: false });
  await page.goto(s.url + "/#/jobs/" + needs.id);
  await page.getByText(`Job ${broken.id} failed. Retry it to let this job run.`, { exact: true }).waitFor();
  // One that only needs them to end isn't told to retry what already ended.
  const other = await api("POST", "jobs", { queue: "other" });
  const any = await api("POST", "jobs", { queue: "pay", after: { jobs: [broken.id, other.id], when: "finished" } });
  await page.goto(s.url + "/#/jobs/" + any.id);
  await page.getByRole("heading", { name: "Waiting for 1 job of 2", exact: true }).waitFor();
  assert.equal(await page.getByText("Retry it to let this job run").count(), 0);
  // Redacting takes the payload off the page and the retry with it.
  await page.goto(s.url + "/#/jobs/" + broken.id);
  await page.getByText("bad card", { exact: true }).first().waitFor();
  await page.locator('[data-k="redact"]').click();
  await click("dialog button[type=submit]", `jobs/${broken.id}/redact`);
  await page.getByText("This job is redacted.", { exact: false }).waitFor();
  assert.equal(await page.locator('[data-k="retry"]').count(), 0);
  assert.equal(await page.getByText("bad card").count(), 0);
  await page.goto(s.url + "/#/queues/pay");
  await page.locator('[data-k="limits:pay"]').click();
  await page.locator('[data-k="keep_failed_ms"]').fill("48");
  await page.locator('[data-k="redact_after_ms"]').fill("0");
  await click("dialog button[type=submit]", "queues/pay");
  const saved = await api("GET", "queues/pay");
  assert.deepEqual([saved.keep_done_ms, saved.keep_failed_ms, saved.redact_after_ms], [null, 172_800_000, 0]);
  await page.getByText("at once, when they finish", { exact: true }).waitFor();
  await page.locator('[data-k="limits:pay"]').click();
  assert.equal(await page.locator('[data-k="keep_failed_ms"]').inputValue(), "2");
  await page.locator('[data-k="redact_after_ms"]').fill("");
  await click("dialog button[type=submit]", "queues/pay");
  assert.equal((await api("GET", "queues/pay")).redact_after_ms, null);

  await page.goto(s.url + "/#/queues");
  await page.getByRole("columnheader", { name: "blocked", exact: true }).waitFor();
  assert.deepEqual(errors, []);
  console.log("ok authenticated Chromium, live updates, pause, resume, retry, signal, scheduled filter, run now, settle, redact, blocked jobs, console and CSP");
} finally {
  try { await browser?.close(); } finally {
    try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
  }
}
