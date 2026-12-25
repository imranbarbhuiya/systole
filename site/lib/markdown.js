// Renders the repository's own Markdown, so the docs here are never older than the code.
import { posix } from "node:path";
import { Marked } from "marked";
import * as site from "../site.js";
import { code } from "./parts.js";

/** GitHub's ids for headings, so links into a page work in both places. */
const slug = (text) => text.toLowerCase().trim().replace(/[^\p{L}\p{N}\s_-]/gu, "").replace(/\s/g, "-");

/** Where a relative link of `file` leads: to a page here if there is one, else to GitHub. */
export function resolve(href, file, pages) {
  if (/^[a-z]+:/i.test(href) || href.startsWith("#")) return href;
  const [path, hash] = href.split("#"), full = posix.normalize(posix.join(posix.dirname(file), path));
  const end = hash ? `#${hash}` : "";
  if (pages[full]) return pages[full] + end;
  return `${site.repo}/${/\.\w+$/.test(full) ? "blob" : "tree"}/main/${full}${end}`;
}

/** The Markdown itself, for agents: its relative links become full addresses. */
export function raw(text, file, pages) {
  let fenced = false;
  return text.split("\n").map((l) => {
    if (/^\s*(```|~~~)/.test(l)) fenced = !fenced;
    return fenced ? l : l.replace(/\]\(([^)\s]+)/g, (all, href) => {
      const to = resolve(href, file, pages);
      return to.startsWith("/") ? `](${site.url}${to.replace(/^(\/docs\/[^#]+)/, "$1.md")}` : `](${to}`;
    });
  }).join("\n");
}

export function render(text, file, pages) {
  const seen = {}, toc = [];
  let under = "";
  const marked = new Marked({
    gfm: true,
    renderer: {
      heading({ tokens, depth }) {
        const html = this.parser.parseInline(tokens), plain = this.parser.parseInline(tokens, this.parser.textRenderer).replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/&amp;/g, "&");
        let id = slug(plain);
        under = plain;
        if (id in seen) id += `-${++seen[id]}`; else seen[id] = 0;
        if (depth === 1) return `<h1 id="${id}">${html}</h1>`;
        if (depth < 4) toc.push({ id, html: html.replace(/<\/?a\b[^>]*>/g, ""), depth });
        return `<h${depth} id="${id}">${/<a\b/.test(html) ? html : `<a class="anc" href="#${id}">${html}</a>`}</h${depth}>`;
      },
      link({ href, title, tokens }) {
        return `<a href="${resolve(href, file, pages)}"${title ? ` title="${title}"` : ""}>${this.parser.parseInline(tokens)}</a>`;
      },
      code({ text, lang = "" }) {
        const name = lang.split(/[\s,]/)[0];
        // rustdoc hides lines that start with "# ".
        return code(name === "rust" ? text.split("\n").filter((l) => !/^\s*#( |$)/.test(l)).join("\n") : text, name);
      },
      table(token) {
        const row = (cells, tag) => `<tr>${cells.map((c) => `<${tag}${tag === "th" ? ' scope="col"' : ""}>${this.parser.parseInline(c.tokens)}</${tag}>`).join("")}</tr>`;
        return `<div class="scroll" tabindex="0" role="group" aria-label="${`Table: ${under || file}`.replaceAll("&", "&amp;").replaceAll('"', "&quot;")}"><table><thead>${row(token.header, "th")}</thead><tbody>${token.rows.map((r) => row(r, "td")).join("")}</tbody></table></div>`;
      },
    },
  });
  return { html: marked.parse(text), toc };
}
