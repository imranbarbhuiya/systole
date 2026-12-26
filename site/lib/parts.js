// Pieces that more than one page uses.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createHighlighter, createCssVariablesTheme } from "shiki";
import * as site from "../site.js";
import blood from "./blood.js";

const here = join(import.meta.dirname, "..");
export const esc = (s) => s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll('"', "&quot;");
export const snippet = (name) => readFileSync(join(here, "snippets", name), "utf8").trimEnd();

const langs = ["ts", "js", "json", "sh", "python", "rust", "yaml", "nginx", "sql", "docker", "blood"];
const theme = createCssVariablesTheme({ name: "paper", variablePrefix: "--c-", fontStyle: false });
const highlighter = await createHighlighter({ themes: [theme], langs: langs.map((l) => (l === "blood" ? blood : l)) });
const alias = { bash: "sh", shell: "sh", typescript: "ts", tsx: "ts", javascript: "js", py: "python", rs: "rust", dockerfile: "docker" };
export function code(text, lang = "") {
  const name = alias[lang] ?? lang;
  const html = highlighter.codeToHtml(text, { lang: langs.includes(name) ? name : "text", theme: "paper" });
  return html.replace(/<pre[^>]*>/, '<pre tabindex="0">').replaceAll('<span class="line">', "<span>");
}

export const command = (text, shown = text) =>
  `<div class="cmd"><code>${esc(shown)}</code><button type="button" class="copy" data-copy="${esc(text)}" disabled><i>copy</i><span class="sr"> the command</span></button></div>`;

let groups = 0;
/** Tabs that need no JavaScript: radio buttons and CSS. */
export function tabs(legend, list) {
  const g = `t${++groups}`;
  return `<div class="tabs" role="radiogroup" aria-label="${legend}">${list
    .map((t, i) => `<input type="radio" name="${g}" id="${g}${i}"${i ? "" : " checked"}><label for="${g}${i}">${t.name}</label>`)
    .join("")}<div class="panes">${list.map((t) => `<div>${t.note ? `<p class="pane-note">${t.note}</p>` : ""}${t.html}</div>`).join("")}</div></div>`;
}
export const workers = () => tabs("Language", [
  { name: "TypeScript", note: "<code>npm install systole</code>, for Node 22+ and Bun.", html: code(snippet("worker.ts"), "ts") },
  { name: "Python", note: "<code>pip install systole-client</code>, for functions and asyncio.", html: code(snippet("worker.py"), "python") },
  { name: "Rust", note: "<code>cargo add systole</code>, for Tokio.", html: code(snippet("worker.rs"), "rust") },
  { name: "Blood", note: "Tested with Blood 0.0.20 and 0.0.23. First <a href=\"/docs/blood\">add the client and the rights it needs</a>. Here <code>send_welcome</code> and <code>send_tips</code> return a <code>str</code>.", html: code(snippet("worker.blood"), "blood") },
  { name: "Any language", note: "Steps and sleeps are routes too. <a href=\"/docs/design#http-api\">The HTTP API</a> has them all.", html: code(snippet("worker.sh"), "sh") },
]);

export const source = (b) => `<p class="fine">Medians of ${b.runs} runs on one GitHub Linux machine, ${b.date}, Systole ${b.version}. From <a href="${b.run}">this run</a> of <code>${esc(b.command)}</code>. <a href="${site.repo}/blob/main/${b.file}">Every number, with ranges</a>.</p>`;
