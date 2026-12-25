// Draws the picture that links to the site show, and the icons that can't be SVG, into public/.
// bun scripts/images.mjs [path/to/chrome]
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { path } from "../lib/trace.js";
import * as site from "../site.js";

const chrome = process.argv[2] ?? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const pub = join(import.meta.dirname, "../public"), dir = mkdtempSync(join(tmpdir(), "systole-images-"));
const file = (name) => pathToFileURL(join(pub, name)).href;
function shoot(html, width, height) {
  const page = join(dir, "page.html"), png = join(dir, "page.png");
  writeFileSync(page, `<!doctype html><meta charset="utf-8">${html}`);
  execFileSync(chrome, ["--headless=new", `--user-data-dir=${join(dir, "profile")}`, "--no-first-run", "--hide-scrollbars", "--force-device-scale-factor=1", "--default-background-color=00000000", "--virtual-time-budget=3000", `--window-size=${width},${height}`, `--screenshot=${png}`, pathToFileURL(page).href], { stdio: "ignore", timeout: 60_000 });
  return readFileSync(png);
}

// The beats around the kill, from the run the site replays. No numbers: a picture can't link to where they came from.
const { ev, marks } = JSON.parse(readFileSync(join(import.meta.dirname, "../data/run.json"), "utf8"));
const W = 1200, H = 216, t0 = marks.kill - 2900, t1 = marks.up + 3300, x = (t) => (((t - t0) * W) / (t1 - t0)).toFixed(1);
const line = path(ev.filter((e) => e[1] === "mail"), { t0, t1, width: W, base: 158, height: 104, step: 0.5 });
const tag = (t, text) => `<g transform="translate(${x(t)} 14)"><rect x="-1.5" width="3" height="${H}" fill="#c9142f"/><rect width="${text.length * 12.1 + 20}" height="34" fill="#c9142f"/><text x="10" y="24">${text}</text></g>`;
const grid = (id, size, color) => `<pattern id="${id}" width="${size}" height="${size}" patternUnits="userSpaceOnUse"><path d="M${size} 0H0V${size}" fill="none" stroke="${color}"/></pattern>`;
writeFileSync(join(pub, "card.png"), shoot(`<style>
@font-face{font-family:Anton;src:url(${file("fonts/anton.woff2")})}@font-face{font-family:Kinky;src:url(${file("fonts/openmono-kinky-400.woff2")})}
*{margin:0;box-sizing:border-box}body{width:1200px;height:630px;overflow:hidden;background:#fffdfb;color:#1a1210;position:relative;font:27px/1.5 Kinky}
header{display:flex;align-items:center;gap:14px;padding:36px 56px 0}header svg{width:62px}header b{font:400 38px/1 Anton;letter-spacing:.02em}header span{margin-left:auto;font-size:24px}
h1{font:400 112px/1.13 Anton;padding:14px 56px 0}h1 i{font-style:normal;display:inline-block;line-height:1.13;background:#c9142f;color:#fffdfb;padding:.01em .16em;clip-path:polygon(0 4%,14% 1%,31% 4%,52% 0,73% 3%,100% 1%,99% 37%,100% 71%,98.6% 97%,76% 100%,51% 97%,27% 100%,1% 98%,.6% 60%,0 31%)}
.strip{position:absolute;left:0;bottom:0}text{font:20px Kinky;fill:#fffdfb}</style>
<header><svg viewBox="0 0 44 28"><path d="M2 16h9l3-5 4 5h3L25 2l5 24 4-10h8" fill="none" stroke="#c9142f" stroke-width="3" stroke-linejoin="round" stroke-linecap="round"/></svg><b>SYSTOLE</b><span>${new URL(site.url).host}</span></header>
<h1>Background jobs<br>that survive <i>kill -9</i></h1><p style="padding:14px 56px 0">One small program, one SQLite file, any language.</p>
<svg class="strip" width="${W}" height="${H}">${grid("a", 6, "#fbe3e1")}${grid("b", 30, "#f2b8b5")}<rect width="${W}" height="${H}" fill="url(#a)"/><rect width="${W}" height="${H}" fill="url(#b)"/><path d="${line}" fill="none" stroke="#1a1210" stroke-width="3.5" stroke-linejoin="round"/>${tag(marks.kill, "kill -9")}${tag(marks.up, "back")}</svg>`, 1200, 630));

const icon = readFileSync(join(pub, "favicon.svg"), "utf8");
const draw = (size) => shoot(`<style>*{margin:0}svg{display:block;width:${size}px;height:${size}px}</style>${icon}`, size, size);
writeFileSync(join(pub, "apple-touch-icon.png"), draw(180));
// An .ico file may hold a PNG as it is: 6 bytes of header, 16 for the one entry.
const png = draw(32), head = Buffer.alloc(22);
head.writeUInt16LE(1, 2); head.writeUInt16LE(1, 4); head[6] = head[7] = 32;
head.writeUInt16LE(1, 10); head.writeUInt16LE(32, 12); head.writeUInt32LE(png.length, 14); head.writeUInt32LE(22, 18);
writeFileSync(join(pub, "favicon.ico"), Buffer.concat([head, png]));
rmSync(dir, { recursive: true, force: true });
