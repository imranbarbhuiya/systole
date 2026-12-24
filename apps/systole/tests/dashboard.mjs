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
  assert.deepEqual(errors, []);
  console.log("ok authenticated Chromium, live updates, pause, resume, retry, signal, scheduled filter, console and CSP");
} finally {
  try { await browser?.close(); } finally {
    try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
  }
}
