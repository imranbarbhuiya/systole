// Checks the built site: run `bun run build` first.
import { describe, expect, test } from "bun:test";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { readBench, show } from "../lib/bench.js";
import { render, resolve } from "../lib/markdown.js";
import { clients } from "../site.js";
import run from "../data/run.json";

const dist = join(import.meta.dirname, "../dist"), root = join(import.meta.dirname, "../..");
const files = readdirSync(dist, { recursive: true }).filter((f) => /\.(html|md|txt|js)$/.test(f) && !f.startsWith("fonts"));
const read = (f) => readFileSync(join(dist, f), "utf8");
const html = files.filter((f) => f.endsWith(".html") && f !== "demo.html"); // the demo is the dashboard, not a page of ours
const words = (f) => read(f).replace(/<style>.*?<\/style>/s, "").replace(/<script\b.*?<\/script>/gs, "").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ");

test("every page has one h1, a title, a description and unique ids", () => {
  expect(html.length).toBeGreaterThan(12);
  const titles = new Set();
  for (const f of html) {
    const s = read(f), ids = [...s.matchAll(/ id="([^"]+)"/g)].map((m) => m[1]);
    expect([f, s.match(/<h1\b/g)?.length]).toEqual([f, 1]);
    expect([f, ids.filter((id, i) => ids.indexOf(id) !== i)]).toEqual([f, []]);
    expect(s).toMatch(/<meta name="description" content="[^"]{30,}/);
    titles.add(s.match(/<title>(.*?)<\/title>/)[1]);
  }
  expect(titles.size).toBe(html.length);
});

test("a shared link has a picture, a title and a description", () => {
  for (const f of html) {
    const s = read(f), meta = (k) => s.match(new RegExp(`<meta (?:property|name)="${k}" content="([^"]+)"`))?.[1];
    for (const k of ["og:type", "og:site_name", "og:title", "og:description", "og:image:alt", "twitter:card"]) expect([f, k, !!meta(k)]).toEqual([f, k, true]);
    const png = readFileSync(join(dist, new URL(meta("og:image")).pathname));
    expect([png.toString("latin1", 1, 4), png.readUInt32BE(16), png.readUInt32BE(20)]).toEqual(["PNG", Number(meta("og:image:width")), Number(meta("og:image:height"))]);
    if (f !== "404.html") expect(s).toContain(`<link rel="canonical" href="${meta("og:url")}">`);
  }
  const about = JSON.parse(read("index.html").match(/<script type="application\/ld\+json">(.*?)<\/script>/s)[1]);
  expect(about["@type"]).toBe("SoftwareApplication");
});

test("links inside the site lead somewhere, also to their headings", () => {
  const redirects = read("../dist/_redirects").split("\n").map((l) => l.split(" ")[0]);
  const broken = [];
  for (const f of html) {
    for (const [, href] of read(f).matchAll(/(?:href|src)="([^"]+)"/g)) {
      if (/^(https?:|data:|mailto:)/.test(href)) continue;
      const [path, hash] = href.split("#"), here = "/" + f.replace(/(^|\/)index\.html$|\.html$/, "");
      const to = path || here, page = to === "/" ? "index.html" : to.slice(1) + ".html";
      const file = existsSync(join(dist, page)) ? page : to.slice(1);
      if (!existsSync(join(dist, file)) && !redirects.includes(to)) broken.push(`${f}: ${href}`);
      else if (hash && !read(file).includes(`id="${hash}"`)) broken.push(`${f}: ${href}`);
    }
  }
  expect(broken).toEqual([]);
});

test("links to files in the repository exist", () => {
  const missing = [];
  for (const f of html)
    for (const [, path] of read(f).matchAll(/href="https:\/\/github\.com\/imranbarbhuiya\/systole\/(?:blob|tree)\/main\/([^"#]+)/g))
      if (!existsSync(join(root, path))) missing.push(`${f}: ${path}`);
  expect(missing).toEqual([]);
});

test("every client is on the start page: a sample and a link", () => {
  for (const c of clients) expect([c.name, read("start.html").includes(`>${c.name}</label>`), read("start.html").includes(`href="/docs/${c.slug}">${c.name}</a>`)]).toEqual([c.name, true, true]);
});

test("no page names a runtime that the client no longer supports", () => {
  for (const f of files) {
    if (f === "changes.html") continue;
    expect([f, /\bdeno\b/i.test(read(f))]).toEqual([f, false]);
  }
});

test('"exactly once" is only ever denied', () => {
  for (const f of [...html, "llms.txt", "curl.txt"])
    for (const m of words(f).matchAll(/exactly[ -]once/gi)) expect(words(f).slice(Math.max(0, m.index - 60), m.index)).toMatch(/\b(no|never|not|can't|don't)\b/i);
});

describe("numbers", () => {
  const b = readBench(root);
  test("charts show the newest results, and each page with a chart links to their run", () => {
    for (const f of ["index.html", "compare.html"]) {
      expect(read(f)).toContain(b.run);
      expect(read(f)).toContain(b.command);
      expect(read(f)).toContain(`<b>${show(b.add64.me.value, 0)}</b>`);
    }
    expect(read("compare.html").match(/class="me"/g).length).toBe(read("compare.html").match(/<figure class="bars">/g).length);
  });
  // These sentences are written by hand. If a new run makes one untrue, change the page.
  test("what the pages say about the order is still true", () => {
    expect(b.add64.safeRank).toBe(1); // home: "does best when many clients add jobs"
    expect(b.add16.me.lost).toBe(false);
    expect(b.add16.of).toBe(8); // "Eight setups"
    expect(b.cpuAdd1.me.value).toBeGreaterThan(3 * b.cpuAdd16.me.value); // compare: "a single client needs much more"
    expect(b.cpuDone1.me.value).toBeGreaterThan(3 * b.cpuDone16.me.value);
  });
  test("the recorded run lost nothing", () => {
    expect(run.marks.missing).toBe(0);
    expect(run.marks.foundAfterRestart).toBe(run.marks.confirmedAtKill);
    expect(run.ev.filter((e) => e[2] === "add").length).toBe(run.marks.confirmed);
  });
});

test("Markdown links go to a page here, or to GitHub", () => {
  const pages = { "docs/webhooks.md": "/docs/webhooks" };
  expect(resolve("webhooks.md#a", "docs/design.md", pages)).toBe("/docs/webhooks#a");
  expect(resolve("../bench/README.md", "docs/design.md", pages)).toBe("https://github.com/imranbarbhuiya/systole/blob/main/bench/README.md");
  expect(resolve("examples", "sdk/rust/README.md", pages)).toBe("https://github.com/imranbarbhuiya/systole/tree/main/sdk/rust/examples");
  expect(resolve("#x", "a.md", pages)).toBe("#x");
});

test("the Markdown copies have no relative links, and every table has its own name", () => {
  const left = [];
  for (const f of files.filter((f) => /^docs\/.*\.md$/.test(f)))
    for (const [, href] of read(f).replace(/^```[\s\S]*?^```/gm, "").matchAll(/\]\(([^)\s]+)/g)) if (!/^(https?:|mailto:|#)/.test(href)) left.push(`${f}: ${href}`);
  expect(left).toEqual([]);
  for (const f of html) expect([f, /aria-label="Table"/.test(read(f))]).toEqual([f, false]);
});

test("rustdoc's hidden lines stay hidden, attributes don't", () => {
  const { html } = render("```rust\n# fn hidden() {}\n#[derive(Clone)]\nstruct Shown;\n```", "a.md", {});
  expect(html).not.toContain("hidden");
  expect(html).toContain("derive");
});

test("the worker sends curl to the text, and everyone else to the page", async () => {
  const worker = (await import("../worker.js")).default, asked = [];
  const env = { ASSETS: { fetch: async (r) => (asked.push(new URL(r.url).pathname), new Response("x")) } };
  const get = (path, agent) => worker.fetch(new Request("https://x.test" + path, { headers: { "user-agent": agent } }), env);
  expect((await get("/", "curl/8.7.1")).headers.get("vary")).toBe("user-agent");
  await get("/", "Mozilla/5.0");
  const plain = await worker.fetch(new Request("http://x.test/?a=1", { headers: { "user-agent": "Mozilla/5.0" } }), env);
  expect([plain.status, plain.headers.get("location")]).toEqual([301, "https://x.test/?a=1"]);
  const page = await worker.fetch(new Request("http://x.test/docs/design", { headers: { "user-agent": "curl/8.7.1" } }), env);
  expect([page.status, page.headers.get("location")]).toEqual([301, "https://x.test/docs/design"]);
  await get("/start", "curl/8.7.1");
  expect(asked).toEqual(["/curl.txt", "/", "/start"]);
});
