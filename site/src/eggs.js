// The two finales. Hold → and the page's pulse races until it stops; type kill -9 and it stops at once.
// Either way every word comes back to its place. That is the product's promise, so it has to be true here too.
const SECONDS = 15;

function split() {
  const words = [], undo = [];
  const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT, {
    acceptNode: (n) => (n.data.trim() && !n.parentElement.closest("script,style,svg,pre,button,dialog,dl,.sr,.st,.says,#toast,option") ? NodeFilter.FILTER_ACCEPT : NodeFilter.FILTER_REJECT),
  });
  const nodes = [];
  while (walk.nextNode()) nodes.push(walk.currentNode);
  for (const node of nodes) {
    const box = node.parentElement.getBoundingClientRect();
    if (!box.width || box.bottom < -40 || box.top > innerHeight + 40) continue;
    const holder = document.createDocumentFragment(), made = [];
    for (const part of node.data.split(/(\s+)/)) {
      if (!part) continue;
      if (!part.trim()) { const gap = document.createTextNode(part); holder.append(gap); made.push(gap); continue; }
      // A line may break after a hyphen, so it still can.
      for (const [i, piece] of part.split(/(?<=\p{L}-)(?=\p{L})/u).entries()) {
        const w = document.createElement("span");
        w.className = "wd"; w.textContent = piece; w.first = !i;
        holder.append(w); made.push(w); words.push(w);
      }
    }
    const from = node.data;
    node.replaceWith(holder);
    undo.push(() => { if (made[0]?.parentNode) { made[0].before(document.createTextNode(from)); for (const m of made) m.remove(); } });
  }
  for (const el of document.querySelectorAll(".st")) { el.first = true; words.push(el); }
  return { words, restore() { for (const u of undo) u(); for (const w of words) w.style.transform = ""; } };
}

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
let busy = false;

export async function arrest(app, page = split(), finale = false) {
  if (busy) return;
  busy = true;
  const { words } = page, n = words.filter((w) => w.first).length;
  const flat = document.createElement("div");
  flat.id = "flat"; flat.setAttribute("aria-hidden", "true");
  flat.innerHTML = '<svg viewBox="0 0 1000 220" preserveAspectRatio="none"><path d="M0 130H1000"/></svg>';
  const line = flat.firstChild.firstChild;
  app.sound?.flat(true);
  const falls = words.map((w) => {
    const drop = innerHeight - w.getBoundingClientRect().top + 60;
    return w.animate([{ transform: w.style.transform || "none" }, { transform: `translate(${(Math.random() - 0.5) * 90}px, ${drop}px) rotate(${(Math.random() - 0.5) * 140}deg)` }],
      { duration: 620 + Math.random() * 380, delay: Math.random() * 220, easing: "cubic-bezier(.5,0,.9,.6)", fill: "forwards" });
  });
  await wait(700);
  document.body.append(flat);
  line.animate([{ clipPath: "inset(-200px 100% -200px 0)" }, { clipPath: "inset(-200px 0 -200px 0)" }], { duration: 900 });
  await wait(1700);
  app.sound?.flat(false);
  app.sound?.heart();
  line.setAttribute("d", "M0 130H430l14-22 16 22h16l22-112 26 172 18-60h26q22-46 46 0H1000");
  falls.forEach((f, i) => {
    const at = getComputedStyle(words[i]).transform;
    f.cancel();
    words[i].style.transform = "";
    words[i].animate([{ transform: at }, { transform: "translateY(-7px)", offset: 0.72 }, { transform: "none" }], { duration: 620, delay: (i % 12) * 14, easing: "cubic-bezier(.2,.8,.3,1)", fill: "backwards" });
  });
  flat.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 700, delay: 250, fill: "forwards" });
  await wait(1000);
  const back = words.filter((w) => w.first && w.isConnected && w.textContent).length;
  page.restore();
  flat.remove();
  busy = false;
  app.over();
  if (!(finale && app.found("completed"))) app.toast(`The page is back. ${back} of ${n} words, none lost.`);
}

export function start(app) {
  if (busy) return null;
  const page = split(), t0 = performance.now();
  let last = t0, phase = 1, n = 0, hit = 0, level = 0, frame = 0, over = false;
  app.found("active");
  const shake = (amount) => page.words.forEach((w, i) => {
    w.style.transform = `translate(${(Math.sin(i * 2.4 + n) * 18 * amount).toFixed(1)}px, ${(-(9 + (i % 5) * 8) * amount).toFixed(1)}px) rotate(${(Math.sin(i * 1.7 + n * 0.8) * 11 * amount).toFixed(1)}deg)`;
  });
  const step = (now) => {
    const dt = Math.min(60, now - last);
    last = now;
    level = Math.min(1, (now - t0) / (SECONDS * 1000));
    const length = 60 / (72 + 116 * level);
    phase += dt / 1000 / length;
    if (phase >= 1) { phase %= 1; hit = 1; app.sound?.beat(n, length, level); n++; }
    hit *= Math.exp(-dt / 130);
    app.pace.rate = 1 + 2.2 * level;
    shake((0.12 + level ** 1.4) * hit);
    if (level >= 1) { over = true; app.killServer(); void arrest(app, page, true); return; }
    frame = requestAnimationFrame(step);
  };
  frame = requestAnimationFrame(step);
  return {
    release() {
      if (over) return;
      over = true;
      cancelAnimationFrame(frame);
      page.restore();
      app.over();
      if (performance.now() - t0 > 1500) app.found("cancelled");
    },
  };
}
