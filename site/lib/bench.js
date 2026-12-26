// The site's only source of benchmark numbers: the newest bench/results/v*.md. Nothing is typed in by hand.
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";

const names = {
  bullmq: "BullMQ, Redis defaults",
  "bullmq-aof": "BullMQ, Redis flushing every write",
  "pg-boss": "pg-boss",
  graphile: "Graphile Worker",
  river: "River",
  faktory: "Faktory",
  beanstalkd: "beanstalkd, flushing every write",
  systole: "Systole",
};

const cells = (line) => line.split("|").slice(1, -1).map((c) => c.trim());
const number = (cell) => {
  const n = Number(cell.replace(/\[.*/, "").replace(/[^\d.]/g, ""));
  return /\d/.test(cell) ? n : null;
};

export function readBench(root) {
  const byVersion = (a, b) => a.localeCompare(b, "en", { numeric: true });
  const file = readdirSync(join(root, "bench/results")).filter((f) => /^v[\d.]+\.md$/.test(f)).sort(byVersion).pop();
  const text = readFileSync(join(root, "bench/results", file), "utf8");
  const tables = {};
  for (const part of text.split(/^## /m).slice(1)) {
    const lines = part.split("\n"), rows = lines.filter((l) => l.startsWith("|"));
    if (rows.length < 3) continue;
    tables[lines[0].trim()] = { head: cells(rows[0]), rows: rows.slice(2).map(cells) };
  }
  const table = (start) => {
    const key = Object.keys(tables).find((k) => k.startsWith(start));
    if (!key) throw new Error(`${file} has no table "${start}"`);
    return tables[key];
  };
  const missing = table("SIGKILL"), lostColumn = missing.head.indexOf("Missing");
  const lost = Object.fromEntries(missing.rows.map((r) => [r[0], number(r[lostColumn]) > 0]));
  const version = file.slice(1, -3);
  const metric = (start, column, { unit, lower = false, digits = 0 }) => {
    const t = table(start), at = t.head.indexOf(column);
    if (at < 0) throw new Error(`${file}: "${start}" has no column "${column}"`);
    const rows = t.rows
      .map((r) => ({ id: r[0], name: r[0] === "systole" ? `Systole ${version}` : (names[r[0]] ?? r[0]), value: number(r[at]), lost: lost[r[0]] }))
      .filter((r) => r.value !== null)
      .sort((a, b) => (lower ? a.value - b.value : b.value - a.value));
    const safe = rows.filter((r) => !r.lost), me = rows.find((r) => r.id === "systole");
    return { rows, unit, lower, digits, me, rank: rows.indexOf(me) + 1, of: rows.length, safeRank: safe.indexOf(me) + 1, safeOf: safe.length, best: rows[0], safeBest: safe[0] };
  };
  const run = text.match(/\[Run \d+\]\((\S+?)\)/)?.[1], command = text.match(/`(python3 run\.py[^`]+)`/)?.[1];
  const date = text.match(/\b(\d{4}-\d{2}-\d{2})\b/)?.[1], runs = Number(text.match(/(\d+) run\(s\) per tool/)?.[1]);
  if (!run || !command || !date || !runs) throw new Error(`${file} doesn't say which run it came from`);
  return {
    file: `bench/results/${file}`, version, run, command, date, runs,
    add1: metric("Enqueue", "1", { unit: "jobs/s" }),
    add16: metric("Enqueue", "16", { unit: "jobs/s" }),
    add64: metric("Enqueue", "64", { unit: "jobs/s" }),
    batch: metric("Enqueue", "Batch × 100, one producer", { unit: "jobs/s" }),
    done1: metric("Claim", "1", { unit: "jobs/s" }),
    done16: metric("Claim", "16", { unit: "jobs/s" }),
    done64: metric("Claim", "64", { unit: "jobs/s" }),
    pickup: metric("Pickup", "p50", { unit: "ms", lower: true, digits: 1 }),
    cpuAdd1: metric("Server CPU", "Adding, 1", { unit: "µs", lower: true }),
    cpuDone1: metric("Server CPU", "Finishing, 1", { unit: "µs", lower: true }),
    cpuAdd16: metric("Server CPU", "Adding, 16", { unit: "µs", lower: true }),
    cpuDone16: metric("Server CPU", "Finishing, 16", { unit: "µs", lower: true }),
    memory: metric("Memory", "Server peak", { unit: "MiB", lower: true }),
    size: metric("Server and store", "Compressed", { unit: "MiB", lower: true, digits: 1 }),
  };
}

export const show = (value, digits) => value.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits });
const esc = (s) => s.replaceAll("&", "&amp;").replaceAll("<", "&lt;");
export function bars(m, heading, note = "") {
  const max = Math.max(...m.rows.map((r) => r.value));
  return `<figure class="bars"><figcaption><h3>${heading}</h3><p>${note}${m.lower ? "Lower is better." : "Higher is better."}</p></figcaption>
<table><thead class="sr"><tr><th>System</th><th>${m.unit}</th></tr></thead><tbody>${m.rows
    .map((r) => `<tr${r.id === "systole" ? ' class="me"' : r.lost ? ' class="lost"' : ""}><th scope="row">${esc(r.name)}${r.lost ? ' <small>lost jobs</small>' : ""}</th><td><i style="--v:${(r.value / max).toFixed(4)}"></i><b>${show(r.value, m.digits)}</b> <span>${m.unit}</span></td></tr>`)
    .join("")}</tbody></table></figure>`;
}
