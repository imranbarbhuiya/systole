// Runs in the demo, which is the real dashboard page: it answers the page's requests in the browser, so
// nothing is sent anywhere. The jobs are made up.
import { api, options, Refusal, seed, streams, tick } from "../../apps/systole/web/mock-core.mjs";

// Two minutes have passed before the page opens, so its chart has something to show.
const past = new Map(), second = () => Math.floor((Date.now() + options.clock) / 1000);
Object.assign(options, { trouble: 0.25, everyQueue: true, clock: -125_000 });
seed(600);
const watch = { jobs: true, only: null, write(text) {
  const said = text.match(/^data: (.*"state":"(?:completed|failed)".*)$/m);
  if (said) past.get(second()).push(JSON.parse(said[1]));
} };
streams.add(watch);
for (; options.clock < 0; options.clock += 250) {
  if (!past.has(second())) past.set(second(), []);
  tick();
}
streams.delete(watch);
setInterval(tick, 250);

function events(signal) {
  const bytes = new TextEncoder();
  let stream, ping;
  const stop = () => { clearInterval(ping); streams.delete(stream); };
  return new Response(new ReadableStream({
    start(out) {
      stream = { jobs: true, only: null, write: (text) => out.enqueue(bytes.encode(text)) };
      stream.write(": connected\n\n");
      streams.add(stream);
      ping = setInterval(() => stream.write(": ping\n\n"), 15_000);
      signal?.addEventListener("abort", () => { stop(); out.error(signal.reason); });
    },
    cancel: stop,
  }));
}
// `ring`, `slot` and `tally` belong to the page's own script. It fills its charts with them from the events it hears.
function remember() {
  for (const [t, jobs] of past) { for (const j of jobs) tally(t, j.queue, j.state); ring.up[slot(t)] = 1; }
  past.clear();
}

const answer = (status, value) => new Response(JSON.stringify(value), { status });
globalThis.fetch = async (path, { method = "GET", body, signal } = {}) => {
  const url = new URL(path, location.origin);
  if (url.pathname === "/v1/events") { remember(); return events(signal); }
  await new Promise((done) => setTimeout(done, 30));
  try {
    const [status, value] = await api(method, url, async () => (body === undefined ? undefined : JSON.parse(body)));
    return answer(status || (value.duplicate ? 200 : 201), value);
  } catch (e) {
    if (!(e instanceof Refusal)) throw e;
    return answer(e.status, { error: { code: e.code, message: e.message } });
  }
};

if (self === top) {
  const note = document.createElement("p"), home = document.createElement("a");
  note.className = "notice";
  home.href = "/";
  home.textContent = "Back to the website";
  note.append("A demo with made-up jobs. It runs in your browser and sends nothing. ", home);
  document.querySelector("header").before(note);
} else {
  // It sits in a dark part of the page.
  try { localStorage.getItem("systole.theme") ?? localStorage.setItem("systole.theme", "dark"); } catch {}
}
