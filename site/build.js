// Builds the whole site into dist/. Everything it says about Systole comes from the repository it sits in.
import { createHash } from "node:crypto";
import { cpSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import compare from "./pages/compare.js";
import credits from "./pages/credits.js";
import features from "./pages/features.js";
import home from "./pages/home.js";
import missing from "./pages/missing.js";
import start from "./pages/start.js";
import { readBench } from "./lib/bench.js";
import { layout } from "./lib/layout.js";
import { raw, render } from "./lib/markdown.js";
import * as site from "./site.js";

const here = import.meta.dirname, root = join(here, ".."), dist = join(here, "dist");
const read = (file) => readFileSync(join(root, file), "utf8");
const write = (file, text) => { mkdirSync(dirname(join(dist, file)), { recursive: true }); writeFileSync(join(dist, file), text); };

rmSync(dist, { recursive: true, force: true });
cpSync(join(here, "public"), dist, { recursive: true });

const js = await Bun.build({ entrypoints: [join(here, "src/main.js")], outdir: join(dist, "a"), minify: true, splitting: true, target: "browser", naming: "[name]-[hash].[ext]" });
if (!js.success) throw new AggregateError(js.logs, "The script didn't build");
// The demo is the dashboard's own page, with a script before its script that plays the server.
const play = await Bun.build({ entrypoints: [join(here, "src/demo.js")], outdir: join(dist, "a"), minify: true, format: "iife", target: "browser", naming: "[name]-[hash].[ext]" });
if (!play.success) throw new AggregateError(play.logs, "The demo's script didn't build");
const sha = (text) => `'sha256-${createHash("sha256").update(text).digest("base64")}'`;
const dashboard = read("apps/systole/web/index.html").replace("url(anton.woff2)", "url(/fonts/anton.woff2)").split("<script>");
if (dashboard.length !== 2) throw new Error("The dashboard has more than one script now, so the demo needs a look");
write("demo.html", dashboard.join(`<script src="/a/${play.outputs[0].path.split("/").pop()}"></script>\n<script>`));
const demoPolicy = `default-src 'none'; script-src 'self' ${sha(dashboard[1].split("</script>")[0])}; style-src ${sha(dashboard[0].match(/<style>(.*?)<\/style>/s)[1])}; img-src data:; font-src 'self'; connect-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'`;
const script = "/a/" + js.outputs.find((o) => o.kind === "entry-point").path.split("/").pop();
const theme = `try{const t=localStorage.getItem("systole-theme");if(t)document.documentElement.dataset.theme=t}catch{}if(matchMedia("(hover:hover) and (pointer:fine) and (forced-colors:none) and (prefers-reduced-motion:no-preference)").matches){const d=document.documentElement;d.dataset.bleed="";addEventListener("load",()=>{if(!d.classList.contains("js"))delete d.dataset.bleed})}`;
const styles = await Bun.build({ entrypoints: [join(here, "src/style.css")], minify: true, external: ["/fonts/*", "/*.svg"] });
if (!styles.success) throw new AggregateError(styles.logs, "The styles didn't build");
let css = (await styles.outputs[0].text()).trim();
// Older browsers don't know light-dark(). They get the day. Bun 1.4, which Cloudflare builds with, already
// rewrites it for them; Bun 1.5 leaves it in.
const twofold = (css.match(/[^{}]+\{[^{}]*light-dark\([^{}]*\}/g) ?? []).map((r) => r.replace(/light-dark\(([^,()]+),[^()]+\)/g, "$1")).join("");
if (twofold) css += `@supports not (color:light-dark(red,red)){${twofold}}`;

// Apps keep a link's picture for long, so a new one needs a new address.
const card = createHash("sha256").update(readFileSync(join(here, "public/card.png"))).digest("hex").slice(0, 8);
const paths = [];
function page(path, title, body, more = {}) {
  write(path === "/" ? "index.html" : `${path.slice(1)}.html`, layout({ path, title, body, css, script, theme, card, ...more }));
  if (!more.noindex) paths.push(path);
}

const bench = readBench(root), run = JSON.parse(readFileSync(join(here, "data/run.json"), "utf8"));
page("/", site.title, home({ bench, run }));
page("/start", "Start", start(), { description: "Download one program, add a job with curl, and run it from TypeScript, Python, Rust or any language." });
page("/features", "What it does", features(), { description: "Retries, workflows that sleep, schedules, limits per customer, held payments, webhooks, alerts, backups, metrics and MCP, with the command for each." });
page("/compare", "How it compares", compare({ bench }), { description: "Systole measured beside BullMQ, River, Graphile Worker, pg-boss, Faktory and beanstalkd: the charts, the run the numbers come from, and what Systole doesn't do." });
page("/credits", "Credits", credits(), { description: "Who made Systole and what it builds on: the language, the typefaces and the drawings. Also what this site counts." });
page("/404", "Failed for good", missing(), { noindex: true });

// The docs. A client's README counts once it is in sdk/.
const clients = site.clients.filter((c) => existsSync(join(root, c.file)));
const docs = [...site.docs, ...clients];
const pages = Object.fromEntries([...docs.map((d) => [d.file, `/docs/${d.slug}`]), ["CHANGELOG.md", "/changes"], ["README.md", "/"]]);
const clean = (text) => text.replaceAll("Node 22+, Bun and Deno", "Node 22+ and Bun").replaceAll("for Node, Bun and Deno", "for Node and Bun");
const aside = (toc) => {
  const short = toc.filter((t) => toc.length < 28 || t.depth === 2);
  return `<aside><details><summary>On this page</summary><ul>${short.map((t) => `<li${t.depth === 3 ? ' class="d3"' : ""}><a href="#${t.id}">${t.html}</a></li>`).join("")}</ul></details></aside>`;
};
const from = (file) => `<p class="mute fine"><a href="${site.repo}/blob/main/${file}">${file}</a> in the repository. This page is made from it.</p>`;
for (const d of docs) {
  const text = clean(read(d.file)).replace(/^# .*/, `# ${clients.includes(d) ? `${d.name} client` : d.name}`), { html, toc } = render(text, d.file, pages);
  const client = clients.includes(d);
  page(`/docs/${d.slug}`, client ? `${d.name} client` : d.name, `<div class="w page docs">${aside(toc)}<div class="prose">${html}${from(d.file)}</div></div>`, { description: client ? `Systole's ${d.name} package for background jobs. ${d.about}` : d.about });
  write(`docs/${d.slug}.md`, raw(text, d.file, pages));
}
const row = (d) => `<a href="/docs/${d.slug}"><b>${d.name}</b><span>${d.about}</span></a>`;
page("/docs", "Docs", `<div class="w page"><h1>Docs</h1><p class="lead">New here? <a href="/start">Start</a> takes a minute. An agent can read <a href="/llms.txt">llms.txt</a>.</p>
<h2 class="h2 more">Clients</h2><div class="list">${clients.map(row).join("")}</div><h2 class="h2 more">The server</h2><div class="list">${site.docs.map(row).join("")}</div></div>`, { description: "The clients for each language, the HTTP API, webhooks, backups and metrics." });
const changes = render(clean(read("CHANGELOG.md")), "CHANGELOG.md", pages);
page("/changes", "Changes", `<div class="w page"><div class="prose">${changes.html}</div></div>`, { description: "What each version of Systole changed." });

// For machines, and for people in a terminal.
const list = (all) => all.map((d) => `- [${d.name}](${site.url}/docs/${d.slug}.md): ${d.about}`).join("\n");
write("llms.txt", `# ${site.title}\n\n> ${site.description}\n\nA job can run more than once: use its id to make repeats harmless. Early: written in Blood, a pre-alpha language, and nobody runs it in production yet. One process on one machine, no TLS of its own.\n\n## Install\n\n\`\`\`sh\n${site.install}\n\`\`\`\n\nThen open http://127.0.0.1:7717. An MCP server is at /mcp, or run \`systole mcp\`.\n\n## Clients\n\n${list(clients)}\n\n## Server\n\n${list(site.docs)}\n\n## More\n\n- [Source](${site.repo})\n`);
write("curl.txt", `
            /\\
  _____    /  \\      _____    S Y S T O L E
       \\__/    \\    /
                \\  /          ${site.tagline.toLowerCase()}
                 \\/

  One small program, one SQLite file, any language over HTTP.

  macOS    curl -fsSL ${site.url}/macos | tar xz
  Linux    curl -fsSL ${site.url}/linux | tar xz
  then     ./systole serve

  Docs     ${site.url}/docs
  Source   ${site.repo}

  Early: written in Blood, which is pre-alpha. Nobody runs it in production yet.

`);
write("_redirects", Object.entries(site.targets).map(([k, t]) => `/${k} ${site.download}/systole-${t}.tar.gz 302\n`).join(""));
write("robots.txt", `User-agent: *\nAllow: /\nSitemap: ${site.url}/sitemap.xml\n`);
write("sitemap.xml", `<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${paths.map((p) => `<url><loc>${site.url}${p}</loc></url>`).join("")}</urlset>`);
write("_headers", `/*
  Content-Security-Policy: default-src 'none'; script-src 'self' ${sha(theme)} https://static.cloudflareinsights.com; style-src 'unsafe-inline'; img-src 'self'; font-src 'self'; connect-src 'self'; frame-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'
  X-Content-Type-Options: nosniff
  Referrer-Policy: strict-origin-when-cross-origin
  Permissions-Policy: camera=(), microphone=(), geolocation=()
  Strict-Transport-Security: max-age=31536000
/demo
  ! Content-Security-Policy
  Content-Security-Policy: ${demoPolicy}
  X-Robots-Tag: noindex
/a/*
  Cache-Control: public, max-age=31536000, immutable
/fonts/*
  Cache-Control: public, max-age=31536000, immutable
${docs.map((d) => `/docs/${d.slug}.md\n  Content-Type: text/markdown; charset=utf-8\n`).join("")}`);
console.log(`${paths.length} pages, Systole ${bench.version}, script ${script}`);
