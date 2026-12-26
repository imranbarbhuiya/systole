import run from "../data/run.json";
import { trace } from "../lib/trace.js";

const $ = (id) => document.getElementById(id);
const root = document.documentElement;
root.classList.add("js");
const still = matchMedia("(prefers-reduced-motion: reduce)");
const store = { get: (k) => { try { return localStorage.getItem(k); } catch { return null; } }, set: (k, v) => { try { localStorage.setItem(k, v); } catch { /* private mode: forget it */ } } };

// ---- Colours. Canvas needs plain values, so ask the browser what each token is right now.
const probe = document.createElement("i");
probe.hidden = true;
probe.style.forcedColorAdjust = "none"; // a canvas keeps its own colours, also where the system chooses the others
document.body.append(probe);
let C = {};
function colours() {
  for (const k of ["pa", "ink", "mute", "red", "on", "redt", "g1", "g2"]) {
    probe.style.color = `var(--${k})`;
    C[k] = getComputedStyle(probe).color;
  }
}
colours();

// ---- The recorded run. V is what the paper has seen; pieces map it to recorded time, so a jump keeps what is printed.
const { ev, marks } = run, FROM = 1500, TO = ev.at(-1)[0] + 700;
const lane = (q) => ev.filter((e) => e[1] === q);
const lanes = ["mail", "thumbnails", "billing", "reports"].map(lane), mail = lanes[0];
const tape = {
  V: 0, parts: [{ v: 0, t: FROM }],
  get t() { const p = this.parts.at(-1); return p.t + this.V - p.v; },
  step(ms) { this.V += ms; if (this.t > TO) this.cut(FROM); },
  cut(t) {
    // The counts go on over a jump. They never fall: that would look like lost jobs.
    for (const c of tallies) {
      const a = c.read(this.t), b = c.read(t);
      c.before += Math.max(a.added - b.added, a.finished - b.finished, 0);
    }
    this.parts.push({ v: this.V, t });
    while (this.parts.length > 2 && this.parts[1].v < this.V - 30000) this.parts.shift(); // off the paper
  },
  at(v) {
    for (let i = this.parts.length - 1; i >= 0; i--) if (v >= this.parts[i].v) return this.parts[i].t + v - this.parts[i].v;
    const p = this.parts[0], t = p.t + v - p.v;
    return p.v === 0 && t > 0 ? t : null;
  },
};
const down = () => tape.t >= marks.kill && tape.t < marks.up;
/** Counts one queue or all, plus what earlier replays have added. */
const tally = (events) => ({
  before: 0,
  read(t = tape.t) {
    let added = this.before, finished = this.before;
    for (const [at, , kind] of events) { if (at > t) break; if (kind === "add") added++; else if (kind === "done") finished++; }
    return { added, finished };
  },
});
const tallies = [tally(mail), tally(ev)];
const notes = [[marks.kill, "kill -9", 1], [marks.up, `back, ready in ${marks.up - marks.start} ms`, 1]];
for (const [t, , kind, id] of mail) if (kind === "fail") {
  notes.push([t, `job ${id} fails`, 0]);
  const again = mail.find((e) => e[2] === "done" && e[3] === id);
  if (again) notes.push([again[0], `job ${id} again, done`, 0]);
}

function fit(canvas) {
  const w = canvas.clientWidth, h = canvas.clientHeight, d = Math.min(2, devicePixelRatio || 1);
  if (canvas.width !== Math.round(w * d) || canvas.height !== Math.round(h * d)) { canvas.width = Math.round(w * d); canvas.height = Math.round(h * d); }
  const x = canvas.getContext("2d");
  x.setTransform(d, 0, 0, d, 0, 0);
  return [x, w, h];
}
const set = (el, text) => { if (el && el.textContent !== String(text)) el.textContent = text; };

// ---- The strip. Like real ECG paper at 25 mm/s, a small square is 40 ms and a large one 200 ms.
const strip = $("strip"), SQUARE = 6, PX = 0.15;
function drawStrip() {
  const [x, w, h] = fit(strip), pen = w * (w < 700 ? 0.84 : 0.8), base = h * 0.66, A = h * 0.39;
  const off = (((tape.V * PX - pen) % 30) + 30) % 30;
  x.fillStyle = C.pa; x.fillRect(0, 0, w, h);
  for (const [s, c] of [[SQUARE, C.g1], [SQUARE * 5, C.g2]]) {
    x.strokeStyle = c; x.lineWidth = 1; x.beginPath();
    for (let i = -(off % s); i < w; i += s) { x.moveTo(Math.round(i) + 0.5, 0); x.lineTo(Math.round(i) + 0.5, h); }
    for (let j = 0; j <= h; j += s) { x.moveTo(0, j + 0.5); x.lineTo(w, j + 0.5); }
    x.stroke();
  }
  x.strokeStyle = C.ink; x.lineWidth = 2.1; x.lineJoin = "round"; x.beginPath();
  let on = false;
  for (let i = 0; i <= pen; i++) {
    const t = tape.at(tape.V - (pen - i) / PX);
    if (t === null) { on = false; continue; }
    const y = base - A * trace(mail, t);
    if (on) x.lineTo(i, y); else x.moveTo(i, y);
    on = true;
  }
  x.stroke();
  x.textBaseline = "middle"; x.font = "13px Kinky, monospace";
  tape.parts.forEach((p, i) => {
    const start = i || p.v ? p.v : -FROM, end = tape.parts[i + 1]?.v ?? tape.V;
    const place = (t) => { const v = p.v + t - p.t; return v < start || v > end ? null : pen - (tape.V - v) * PX; };
    x.fillStyle = C.redt;
    for (const [t, , kind] of mail) if (kind === "add") { const X = place(t); if (X !== null && X > -2) x.fillRect(X - 1, h - 20, 2, 10); }
    for (const [t, text, red] of notes) {
      const X = place(t), W = x.measureText(text).width + 14;
      if (X === null || X < -W) continue;
      const y = red ? 26 : 52;
      x.fillStyle = red ? C.red : C.ink;
      x.fillRect(X - 0.75, y, 1.5, (red ? h - 46 : base - 10) - y);
      if (i + 1 < tape.parts.length && (end - p.v - t + p.t) * PX < W + 60) continue; // the next jump's label needs the room
      x.fillRect(X, y - 12, W, 24);
      x.fillStyle = red ? C.on : C.pa; x.fillText(text, X + 7, y + 1);
    }
  });
  x.fillStyle = C.redt; x.beginPath(); x.arc(pen, base - A * trace(mail, tape.t), 4.5, 0, 7); x.fill();
  if (w > 900) {
    x.font = "12.5px Kinky, monospace";
    const text = "red ticks: jobs confirmed", W = x.measureText(text).width;
    x.fillStyle = C.pa; x.fillRect(w - W - 26, h - 27, W + 14, 22); x.fillStyle = C.mute; x.fillText(text, w - W - 19, h - 15);
  }
  const c = tallies[0].read();
  set($("s-added"), c.added); set($("s-done"), c.finished); set($("s-wait"), c.added - c.finished); set($("s-lost"), down() ? "?" : 0);
}

// ---- The monitor: the sweep overwrites the old trace from left to right, like the one beside a bed.
const monitor = $("monitor"), KEYS = ["#e0263f", "#1fa595", "#c08a2a", "#a27fe0"], NAMES = ["mail", "thumbnails", "billing", "reports"];
function drawMonitor() {
  const [x, w, h] = fit(monitor), px = 0.13, row = h / 4, head = (tape.V % (w / px)) * px;
  x.fillStyle = "#050505"; x.fillRect(0, 0, w, h);
  x.strokeStyle = "#191716"; x.lineWidth = 1; x.beginPath();
  for (let i = 0; i < w; i += 26) { x.moveTo(i + 0.5, 0); x.lineTo(i + 0.5, h); }
  for (let j = 0; j < h; j += row / 4) { x.moveTo(0, Math.round(j) + 0.5); x.lineTo(w, Math.round(j) + 0.5); }
  x.stroke();
  lanes.forEach((events, q) => {
    const base = row * (q + 0.72), A = row * 0.45;
    x.strokeStyle = KEYS[q]; x.lineWidth = 2; x.lineJoin = "round"; x.beginPath();
    let on = false;
    for (let i = 0; i <= w; i++) {
      const t = i > head && i < head + 34 ? null : tape.at(tape.V - (i <= head ? head - i : head + w - i) / px);
      if (t === null) { on = false; continue; }
      const y = base - A * trace(events, t);
      if (on) x.lineTo(i, y); else x.moveTo(i, y);
      on = true;
    }
    x.stroke();
    x.fillStyle = KEYS[q]; x.beginPath(); x.arc(head, base - A * trace(events, tape.t), 3.5, 0, 7); x.fill();
    x.font = "13px Kinky, monospace"; x.textBaseline = "top";
    const W = x.measureText(NAMES[q]).width;
    x.fillStyle = "#050505"; x.fillRect(8, row * q + 6, W + 10, 18); x.fillStyle = "#f1eeec"; x.fillText(NAMES[q], 13, row * q + 8);
  });
  if (down()) {
    x.font = "400 40px Anton, sans-serif"; x.textAlign = "center"; x.textBaseline = "middle";
    x.fillStyle = "#050505e0"; x.fillRect(w / 2 - 110, h / 2 - 38, 220, 76); x.fillStyle = "#f4566a"; x.fillText("KILL -9", w / 2, h / 2 + 2); x.textAlign = "left";
  }
  const c = tallies[1].read();
  set($("m-added"), c.added); set($("m-done"), c.finished); set($("m-wait"), c.added - c.finished); set($("m-lost"), down() ? "?" : 0);
}

const shown = new Set();
const views = [[strip, drawStrip], [monitor, drawMonitor]].filter(([el]) => el);
const draw = (all) => { for (const [el, f] of views) if (all || shown.has(el)) f(); };
const pace = { rate: 1 };
let last = 0, frame = 0, sound = null, player = null, wanted = false, steady = false, called = false;
function tick(now) {
  frame = 0;
  const dt = Math.min(60, now - last), was = tape.t;
  last = now;
  const dead = down();
  tape.step(dt * pace.rate * (root.hasAttribute("data-rest") ? 0.5 : 1));
  if (dead && !down()) wound?.heal();
  if (called && !racing && !down() && (tape.t > marks.up + 4000 || tape.t < marks.kill - 400)) called = false;
  if (sound && !racing) {
    const heard = steady || called;
    if (heard) for (const e of mail) if (e[2] === "done" && e[0] > was && e[0] <= tape.t) sound.beep();
    sound.flat(heard && down());
  }
  draw();
  go();
}
function go() {
  if (frame || still.matches || document.hidden || !shown.size) { if (!frame) sound?.flat(false); return; }
  frame = requestAnimationFrame(tick);
}
if (views.length) {
  tape.step(still.matches ? 11300 : 4900);
  const seen = new IntersectionObserver((list) => {
    for (const e of list) if (e.isIntersecting) shown.add(e.target); else shown.delete(e.target);
    last = performance.now(); draw(); go();
  });
  for (const [el] of views) seen.observe(el);
  new ResizeObserver(() => draw(true)).observe(views[0][0]);
  document.fonts.ready.then(() => draw(true));
}
document.addEventListener("visibilitychange", () => { last = performance.now(); go(); });
still.addEventListener("change", () => { last = performance.now(); if (still.matches) wound?.clear(); go(); });
function killServer() {
  if (!still.matches) { called = true; cue(); }
  if (down() && !still.matches) return; // it is dead already
  tape.cut(marks.kill - 350);
  if (still.matches) { tape.step(5200); draw(true); }
}
// The button bleeds until the server is back.
let bleed = null, wound = null;
for (const b of document.querySelectorAll(".kill")) b.addEventListener("click", async () => {
  killServer();
  if (still.matches) return;
  bleed ??= import("./wound.js").then(({ open }) => { wound = open({ button: b, strip: strip.parentElement, isDown: down, isNight }); }).catch(() => {});
  await bleed;
  wound?.hit();
});

// ---- Day and night, sound, copy
const isNight = () => (root.dataset.theme ? root.dataset.theme === "night" : matchMedia("(prefers-color-scheme: dark)").matches);
const theme = $("theme"), paint = () => { theme.textContent = isNight() ? "Day" : "Night"; colours(); draw(true); };
theme.addEventListener("click", () => { root.dataset.theme = isNight() ? "day" : "night"; store.set("systole-theme", root.dataset.theme); paint(); });
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", paint);
paint();

// Whatever a visitor sets off themselves turns the sound on, unless they have turned it off before.
// The steady beat of the paper is heard only by those who pressed the speaker, or for a while after a kill.
// What they chose with the speaker is kept for the next page. `sound` is there only while something can be heard.
const speaker = $("sound");
async function hear(on) {
  if (on === wanted) return;
  wanted = on;
  speaker.setAttribute("aria-pressed", on);
  speaker.title = on ? "Turn sound off" : "Turn sound on";
  if (!on) { player?.stop(); player = sound = null; return; }
  const { open } = await import("./sound.js");
  if (!wanted || player) return;
  const mine = player = open();
  await mine.ready;
  if (player === mine) sound = mine;
}
const choose = (on) => { steady = on; void hear(on).catch(() => {}); };
const recall = () => { const v = store.get("systole-sound"); if (v) choose(v === "on"); };
speaker.addEventListener("click", () => { const on = !wanted; store.set("systole-sound", on ? "on" : "off"); choose(on); });
/** Plays something the visitor set off. The first time, the sound has to be loaded. */
function cue(play) {
  if (sound) return play?.(sound);
  if (store.get("systole-sound") !== "off") void hear(true).then(() => { if (sound) play?.(sound); }).catch(() => {});
}
for (const type of ["pointerup", "click", "keydown"]) addEventListener(type, () => player?.wake(), true);
addEventListener("storage", (e) => { if (e.key === "systole-sound") recall(); });
addEventListener("pageshow", (e) => { if (e.persisted) recall(); });
recall();

const tell = (text) => { const s = $("tell"); s.textContent = ""; setTimeout(() => (s.textContent = text), 60); };
for (const b of document.querySelectorAll(".copy")) {
  b.disabled = false;
  const label = b.querySelector("i");
  b.addEventListener("click", async () => {
    try { await navigator.clipboard.writeText(b.dataset.copy); label.textContent = "copied"; tell("Copied."); found("ready"); } catch { label.textContent = "can't copy"; tell("The browser didn't allow copying."); }
    setTimeout(() => (label.textContent = "copy"), 1600);
  });
}

// ---- The dashboard: the picture gives way to the real one. A small screen follows the link to its own page.
const demo = $("demo");
if (demo) {
  const open = demo.querySelector(".try"), [about, note] = demo.querySelectorAll("figcaption p"), [again, close] = note.querySelectorAll("button");
  let frame = null;
  open.addEventListener("click", (e) => {
    if (e.metaKey || e.ctrlKey || e.shiftKey || matchMedia("(max-width:900px)").matches) return;
    e.preventDefault();
    if (frame) return;
    frame = Object.assign(document.createElement("iframe"), { src: "/demo", title: "Systole's dashboard, with made-up jobs" });
    open.firstChild.textContent = "Starting";
    frame.addEventListener("load", () => { demo.dataset.on = ""; about.hidden = true; note.hidden = false; frame.focus(); }, { once: true });
    open.before(frame);
  });
  again.addEventListener("click", () => frame.contentWindow.location.replace("/demo"));
  close.addEventListener("click", () => { frame.remove(); frame = null; delete demo.dataset.on; about.hidden = false; note.hidden = true; open.firstChild.textContent = "Try the dashboard"; open.focus({ preventScroll: true }); });
}

if (matchMedia("(min-width:1000px)").matches) for (const d of document.querySelectorAll("aside details")) d.open = true;

// ---- The scrollbar
if ("bleed" in root.dataset) {
  const no = () => delete root.dataset.bleed; // the browser's own is back
  import("./blood.js").then(({ open }) => { const bar = open({ root, isNight, drip: () => steady && sound?.drip() }); theme.addEventListener("click", bar.redraw); }).catch(no);
}

// ---- Messages
let hush = 0;
function toast(text) {
  const box = $("toast");
  box.textContent = text; box.classList.add("on");
  clearTimeout(hush);
  hush = setTimeout(() => box.classList.remove("on"), 5200);
}

// ---- Nine job states to find
const states = {
  ready: "Get ready to run it: copy the install command.",
  active: "Raise the pulse. Hold → on a keyboard, or press and hold the strip.",
  completed: "Keep holding until the end.",
  cancelled: "Let go too early.",
  failed: "Go to a page that doesn't exist.",
  held: "Tell Dia what happened to the payment.",
  waiting: "Wake somebody who is waiting for work.",
  scheduled: "Come back on another day.",
  blocked: "Waits for the other eight.",
};
const have = new Set((store.get("systole-states") ?? "").split(",").filter((s) => s in states));
const button = $("states");
button.hidden = false;
set($("count"), have.size);
function found(state) {
  if (have.has(state)) return false;
  have.add(state);
  const all = have.size === 8 && !have.has("blocked");
  if (all) have.add("blocked");
  store.set("systole-states", [...have].join(","));
  set($("count"), have.size);
  toast(all ? "All nine job states found. The heart may rest now: open the list below." : `You found a job state: ${state}. ${have.size} of 9.`);
  return true;
}
button.addEventListener("click", () => {
  const box = document.createElement("dialog");
  box.setAttribute("aria-labelledby", "nine");
  box.innerHTML = `<h2 id="nine">Nine job states</h2><ul class="nine">${Object.entries(states).map(([s, how]) => `<li${have.has(s) ? ' class="on"' : ""}><b>${have.has(s) ? s : "?"}</b><span>${how}${have.has(s) ? '<span class="sr"> Found.</span>' : ""}</span></li>`).join("")}</ul><form method="dialog" class="btns">${have.size === 9 ? `<button class="btn" value="rest">${root.hasAttribute("data-rest") ? "Back to work" : "Let the heart rest"}</button> ` : ""}<button class="btn">Close</button></form>`;
  box.addEventListener("close", () => { if (box.returnValue === "rest") rest(!root.hasAttribute("data-rest")); box.remove(); button.focus(); });
  document.body.append(box);
  box.showModal();
});
function rest(on) {
  root.toggleAttribute("data-rest", on);
  store.set("systole-rest", on ? "1" : "");
  napper.dataset.mood = on ? "happy" : "sleep";
  paint();
}

// ---- Dia
const nap = $("nap"), napper = nap.querySelector(".dia"), says = $("nap-says");
const lines = [
  "mm? oh. no jobs. good.",
  "I'm Dia, short for diastole. The part between two beats.",
  "Systole does the pushing. I do the resting. A heart needs both.",
  "at rest, a heart spends more time on me than on the work. think about that.",
  "Dia knows somebody at blood-lang.org. hold → there too.",
  "I remember every job. it's only one file.",
  "zzz",
];
// An arrow in a line is drawn as the key to press.
const key = Object.assign(document.createElement("kbd"), { innerHTML: '<span aria-hidden="true">→</span><span class="sr">right arrow</span>' });
let line = 0, dozing = 0, pokes = 0, angry = false;
nap.disabled = false;
// Poke it too often and the other Dia looks out for a moment.
async function snap() {
  angry = true;
  clearTimeout(dozing);
  const { dread } = await import("../lib/dia.js");
  nap.insertAdjacentHTML("beforeend", dread(""));
  const beast = nap.lastElementChild;
  beast.setAttribute("aria-hidden", "true"); beast.removeAttribute("role");
  beast.getBoundingClientRect();
  beast.dataset.mood = "no";
  nap.classList.add("snap");
  says.textContent = "WHAT.";
  cue((s) => s.heart());
  setTimeout(() => {
    beast.remove(); nap.classList.remove("snap");
    napper.dataset.mood = "sleep"; says.textContent = "zzz";
    dozing = setTimeout(() => { says.textContent = ""; }, 4000);
    pokes = 0; angry = false;
  }, 1900);
}
nap.addEventListener("click", () => {
  if (angry) return;
  if (++pokes === 5 && !root.hasAttribute("data-rest")) { snap().catch(() => { angry = false; }); return; }
  says.replaceChildren(...lines[line].split("→").flatMap((t, i) => (i ? [key, t] : [t])));
  napper.dataset.mood = line === lines.length - 1 ? "sleep" : line % 3 === 2 ? "happy" : "awake";
  line = (line + 1) % lines.length;
  found("waiting");
  clearTimeout(dozing);
  dozing = setTimeout(() => { pokes = 0; says.textContent = ""; napper.dataset.mood = root.hasAttribute("data-rest") ? "happy" : "sleep"; }, 9000);
});
if (store.get("systole-rest") && have.size === 9) rest(true);

// Its eyes follow the pointer, and the button that has the focus.
function lookAt(face, x, y, reach = 6) {
  const r = face.getBoundingClientRect(), dx = x - r.left - r.width / 2, dy = y - r.top - r.height / 2, far = Math.hypot(dx, dy) || 1, by = (Math.min(1, far / 160) * reach) / far;
  face.style.setProperty("--lx", `${(dx * by).toFixed(1)}px`);
  face.style.setProperty("--ly", `${(dy * by).toFixed(1)}px`);
}

// The dead one, on the page that isn't there. It looks while you move, and plays dead when you stop.
const poke = $("poke");
if (poke) {
  const body = poke.querySelector(".corpse"), tells = $("poke-says");
  const last = ["thump.", "that was gas. hearts do that.", "attempt 6 of 5. still no.", "put it in the list of failures and walk away.", "I'm on my break. it's a long one."];
  let n = 0, lie = 0;
  const peek = () => { body.classList.add("up"); clearTimeout(lie); lie = setTimeout(() => body.classList.remove("up"), 1500); };
  poke.disabled = false;
  addEventListener("pointermove", (e) => { lookAt(body, e.clientX, e.clientY, 5.5); peek(); });
  poke.addEventListener("focus", peek);
  poke.addEventListener("click", () => {
    body.classList.remove("beat"); body.getBoundingClientRect(); body.classList.add("beat");
    tells.textContent = last[n++ % last.length];
    cue((s) => s.heart());
  });
}

const card = $("held");
if (card) {
  const face = card.parentElement.querySelector(".dia"), out = card.querySelector(".out"), state = card.querySelector(".state"), buttons = card.querySelector(".btns");
  const names = { yes: "Dia bites a coin and grins with far too many teeth.", no: "Dia roars, then grits its teeth to go again." };
  const mood = (name) => {
    face.dataset.mood = "";
    face.getBoundingClientRect(); // so a second press plays it again
    face.dataset.mood = name;
    face.setAttribute("aria-label", names[name]);
  };
  const look = (x, y) => lookAt(face, x, y);
  card.closest("section").addEventListener("pointermove", (e) => look(e.clientX, e.clientY));
  buttons.addEventListener("focusin", (e) => { const r = e.target.getBoundingClientRect(); look(r.left + r.width / 2, r.top + r.height / 2); });
  buttons.addEventListener("click", (e) => {
    const yes = e.target.dataset.paid;
    if (yes === undefined) return;
    mood(yes ? "yes" : "no");
    cue((s) => s.heart());
    state.textContent = yes ? "completed" : "ready";
    out.innerHTML = yes ? "Good. <code>systole settle 1042</code> marks it completed, and nobody is charged again." : "Then <code>systole retry 1042</code> runs it again, with all its attempts.";
    found("held");
  });
}

// ---- Hidden things: hold an arrow key, or type kill -9
let racing = null, loading = false, typed = "";
const context = { tape, marks, pace, toast, found, killServer, get sound() { return sound; }, over() { racing = null; pace.rate = 1; } };
async function race() {
  if (racing || loading || still.matches) return;
  loading = true;
  cue();
  const { start } = await import("./eggs.js");
  loading = false;
  if (holding) racing = start(context);
}
let holding = false;
const release = () => { holding = false; racing?.release(); };
addEventListener("keydown", (e) => {
  if (e.metaKey || e.ctrlKey || e.altKey || e.target.closest?.("input, textarea, select, dialog, pre, .scroll")) return;
  if (e.key === "ArrowRight" || e.key === "ArrowLeft") {
    if (!e.repeat || still.matches) return;
    e.preventDefault();
    if (!holding) { holding = true; race(); }
  } else if (e.key.length === 1) {
    typed = (typed + e.key).slice(-7);
    if (typed.endsWith("kill ")) e.preventDefault(); // or the space would scroll the page
    if (typed !== "kill -9") return;
    typed = "";
    e.preventDefault();
    killServer();
    if (!still.matches && !racing) import("./eggs.js").then(({ arrest }) => arrest(context));
  }
});
addEventListener("keyup", (e) => { if (e.key.startsWith("Arrow")) release(); });
addEventListener("blur", release);
if (strip) {
  let press = 0;
  const up = () => { clearTimeout(press); if (holding) release(); };
  strip.addEventListener("pointerdown", () => { press = setTimeout(() => { holding = true; race(); }, 450); });
  for (const type of ["pointerup", "pointercancel", "pointerleave"]) strip.addEventListener(type, up);
  strip.addEventListener("contextmenu", (e) => { if (holding) e.preventDefault(); });
}

if (document.body.querySelector("[data-failed]")) found("failed");
const today = new Date().toDateString(), first = store.get("systole-first");
if (!first) store.set("systole-first", today); else if (first !== today) found("scheduled");
console.log("%c♥ systole", "color:#c9142f;font:24px Anton,Impact", "\nHold →. Type kill -9. Nothing gets lost.\nhttps://github.com/imranbarbhuiya/systole");
