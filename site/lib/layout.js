import * as site from "../site.js";
import { dia } from "./dia.js";

const mark = `<svg viewBox="0 0 44 28" aria-hidden="true"><path d="M2 16h9l3-5 4 5h3L25 2l5 24 4-10h8"/></svg>`;
const nav = [["/start", "Start"], ["/features", "Features"], ["/compare", "Compare"], ["/docs", "Docs"], ["/changes", "Changes"]];

// For search engines.
const about = {
  "@context": "https://schema.org", "@type": "SoftwareApplication", name: site.title, description: site.description, url: `${site.url}/`, image: `${site.url}/card.png`,
  applicationCategory: "DeveloperApplication", operatingSystem: "macOS, Linux", license: `${site.repo}/blob/main/LICENSE`, sameAs: site.repo,
  offers: { "@type": "Offer", price: "0", priceCurrency: "USD" }, author: { "@type": "Person", name: "Parbez", url: "https://parbez.me" },
};

export function layout({ path, title, description = site.description, body, css, script, theme, card, noindex }) {
  const full = path === "/" ? `${site.title}: ${site.tagline}` : `${title} · ${site.title}`;
  const canonical = site.url + (path === "/" ? "/" : path);
  const e = (s) => s.replaceAll("&", "&amp;").replaceAll('"', "&quot;").replaceAll("<", "&lt;");
  return `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${e(full)}</title><meta name="description" content="${e(description)}">
${noindex ? '<meta name="robots" content="noindex">' : `<link rel="canonical" href="${canonical}">`}
<meta property="og:type" content="website"><meta property="og:site_name" content="Systole"><meta property="og:url" content="${canonical}"><meta property="og:title" content="${e(full)}"><meta property="og:description" content="${e(description)}"><meta property="og:image" content="${site.url}/card.png?${card}"><meta property="og:image:type" content="image/png"><meta property="og:image:width" content="1200"><meta property="og:image:height" content="630"><meta property="og:image:alt" content="${site.tagline}. Below it a heart monitor's line goes flat at a kill and beats again."><meta property="og:locale" content="en_US"><meta name="twitter:card" content="summary_large_image">
<meta name="color-scheme" content="light dark"><meta name="theme-color" media="(prefers-color-scheme: light)" content="#fffdfb"><meta name="theme-color" media="(prefers-color-scheme: dark)" content="#0b0a0a">
<link rel="icon" href="/favicon.ico" sizes="32x32"><link rel="icon" href="/favicon.svg" type="image/svg+xml"><link rel="apple-touch-icon" href="/apple-touch-icon.png"><link rel="alternate" type="text/plain" href="/llms.txt" title="For agents">
<link rel="preload" href="/fonts/anton.woff2" as="font" type="font/woff2" crossorigin><link rel="preload" href="/fonts/openmono-kinky-400.woff2" as="font" type="font/woff2" crossorigin>
${path === "/" ? `<script type="application/ld+json">${JSON.stringify(about)}</script>` : ""}<script>${theme}</script><style>${css}</style><noscript><style>.sw,.kill,.copy,.card .btns{display:none!important}</style></noscript><script type="module" src="${script}"></script></head>
<body><svg width="0" height="0" style="position:absolute" aria-hidden="true"><pattern id="g1" width="6" height="6" patternUnits="userSpaceOnUse"><path class="gl1" d="M6 0H0V6" fill="none"/></pattern><pattern id="g2" width="30" height="30" patternUnits="userSpaceOnUse"><path class="gl2" d="M30 0H0V30" fill="none"/></pattern></svg><a class="skip" href="#main">Skip to content</a>
<header class="w top"><a class="logo" href="/" aria-label="Systole, home">${mark}<b>SYSTOLE</b></a>
<nav aria-label="Main">${nav.map(([href, name]) => `<a href="${href}"${path === href || path.startsWith(href + "/") ? ' aria-current="page"' : ""}>${name}</a>`).join("")}<a href="${site.repo}">GitHub</a></nav>
<div class="sw"><button type="button" id="sound" aria-label="Sound" aria-pressed="false" title="Turn sound on"><svg viewBox="0 0 24 24" aria-hidden="true"><path class="horn" d="M4 9.5v5h3.5L12 18.5v-13L7.5 9.5z"/><path class="wv" d="M15.5 9a4.2 4.2 0 0 1 0 6M18 6.5a7.8 7.8 0 0 1 0 11"/><path class="no" d="M16 9.5l5 5M21 9.5l-5 5"/></svg></button><button type="button" id="theme">Night</button></div></header>
<main id="main" tabindex="-1">${body}</main>
<footer class="w foot"><button type="button" class="nap" id="nap" aria-describedby="nap-says" disabled><span class="sr">Wake Dia</span>${dia("sleep")}</button>
<div><p id="nap-says" class="says" role="status"></p>
<p>Written in <a href="${site.blood}">Blood</a>. MIT licensed. Made by <a href="https://parbez.me">Parbez</a>.</p>
<p class="mute">An independent project. Blood's makers don't run or endorse it. <a href="/credits">Credits</a></p>
<p class="mute"><button type="button" class="ln-btn" id="states" hidden>Job states found: <span id="count">0</span> of 9</button></p></div></footer>
<div id="tell" class="sr" role="status"></div><div id="toast" role="status" aria-live="polite"></div>
</body></html>`;
}
