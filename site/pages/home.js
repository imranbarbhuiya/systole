import * as site from "../site.js";
import { bars } from "../lib/bench.js";
import { dread } from "../lib/dia.js";
import { command, source, workers } from "../lib/parts.js";
import { strips } from "../lib/strips.js";
import { path, trace } from "../lib/trace.js";

// The strip without JavaScript: the same recorded run, around the kill.
function stillStrip(run) {
  const mail = run.ev.filter((e) => e[1] === "mail"), { kill, up, start } = run.marks;
  const T0 = 4300, PX = 0.15, W = 1600, H = 270, x = (t) => (t - T0) * PX;
  const tag = (t, text) => `<g class="tg red" transform="translate(${x(t).toFixed(1)} 14)"><rect x="-1" width="2" height="210"/><rect width="${text.length * 7.35 + 12}" height="22"/><text x="6" y="15">${text}</text></g>`;
  const ticks = mail.filter((e) => e[2] === "add" && e[0] > T0 && x(e[0]) < W).map((e) => `<rect class="tk" x="${(x(e[0]) - 1).toFixed(1)}" y="${H - 20}" width="2" height="10"/>`).join("");
  return `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="xMidYMid slice" aria-hidden="true"><rect class="gr1" width="${W}" height="${H}"/><rect class="gr2" width="${W}" height="${H}"/><path class="ln" d="${path(mail, { t0: T0, t1: T0 + W / PX, width: W, base: H * 0.66, height: H * 0.39, step: 1.5 })}"/>${ticks}${tag(kill, "kill -9")}${tag(up, `back, ready in ${up - start} ms`)}</svg>`;
}

const rhythms = [
  ["retry", "A failed job tries again", "It waits a little longer each time. After the last try it stays in the list of failures until you look at it."],
  ["sleep", "A workflow can sleep for days", "Each finished step is saved. The job wakes up, skips what it has done and goes on. A crash doesn't change that."],
  ["hold", "A payment can wait for you", "If a worker dies halfway, nobody knows whether the customer paid. Systole can stop and ask, instead of charging twice."],
  ["limits", "One customer can't take it all", "Give jobs a group and cap how many of each group run at once. The others keep their pace."],
  ["schedule", "Every night at three", "Cron or a fixed interval, in any time zone. A job you add is a job you can schedule."],
  ["after", "One job after many", "Resize a thousand pictures, then publish the album when all of them are done."],
];

export default ({ bench: b, run }) => {
  const { marks } = run, end = run.ev.filter((e) => e[1] === "mail" && e[0] <= marks.up);
  const added = end.filter((e) => e[2] === "add").length, finished = end.filter((e) => e[2] === "done").length;
  return `
<div class="w"><h1 class="big">Background jobs<br>that survive <span class="st">kill -9</span></h1>
<div class="two"><p class="lead">Systole is a job server in one small program. Your jobs live in one SQLite file, and any language can use it over HTTP. No Redis, no Postgres.</p>
<div>${command(site.install)}
<p class="early"><b>Early.</b> Written in Blood, a language that is itself pre-alpha. Nobody runs it in production yet. <a href="/start">Linux and Docker</a></p></div></div></div>
<div class="strip" role="img" aria-label="A heart monitor's paper strip, where each beat is a finished job. One job fails and beats again later. The server is killed and the line goes flat. After the restart the beats go on, and no confirmed job is missing.">${stillStrip(run)}<canvas id="strip"></canvas></div>
<div class="w bar"><button type="button" class="kill">kill -9 the server</button>
<dl><div><dt>confirmed</dt><dd id="s-added">${added}</dd></div><div><dt>done</dt><dd id="s-done">${finished}</dd></div><div><dt>waiting</dt><dd id="s-wait">${added - finished}</dd></div><div><dt>lost</dt><dd id="s-lost">0</dd></div></dl>
<span class="src">One queue, replayed from <a href="${site.repo}/blob/main/site/data/run.json">a recorded run</a> of Systole ${marks.version}. Each beat is a job, and each replay adds to the counts.</span></div>

<section class="s w"><h2>What it does, as heartbeats</h2><div class="rh">${rhythms.map(([k, h, p]) => `<div>${strips[k]}<h3>${h}</h3><p>${p}</p></div>`).join("")}</div>
<p class="more">There is more: webhooks, priorities, rate limits, alerts, backups. <a href="/features">See everything it does</a></p></section>

<section class="night"><div class="w"><h2>Keep an eye on it</h2><p class="in"><span class="live">This is the whole recorded run, four queues at once. </span>The dashboard is built in: start the server and open port 7717.</p>
<div class="mon"><canvas id="monitor" role="img" aria-label="Four traces like on a bedside monitor, one for each queue: mail, thumbnails, billing and reports. All four go flat when the server is killed, and come back."></canvas>
<dl class="v"><div><dt>confirmed</dt><dd id="m-added">0</dd></div><div><dt>done</dt><dd id="m-done">0</dd></div><div><dt>waiting</dt><dd id="m-wait">0</dd></div><div><dt>lost</dt><dd id="m-lost">0</dd></div></dl></div>
<figure class="shot" id="demo"><div class="screen"><img src="/dashboard.webp" width="1160" height="760" loading="lazy" decoding="async" alt="The dashboard's overview: how many jobs are ready, running, waiting, held, blocked and failed, a list of what needs a person, a chart of finished jobs, and a table of queues."><a class="try live" href="/demo"><span>Try the dashboard</span></a></div>
<figcaption><p>A picture of the dashboard, with made-up jobs. You can retry, cancel, settle and pause from it, and so can an AI agent over MCP.</p>
<p hidden>The real dashboard with made-up jobs. It runs in your browser and sends nothing. <button type="button" class="ln-btn">Start over</button> <button type="button" class="ln-btn">Close it</button> <a href="/demo">Full page</a></p></figcaption></figure></div></section>

<section class="s w"><h2>A worker is a few lines</h2><p class="in">This one sends a welcome mail, sleeps for a day and sends some tips. Restart it whenever you like. While it sleeps, the job takes no worker.</p>${workers()}</section>

<section class="s w"><h2>Did the customer pay?</h2><p class="in">A worker died in the middle of a payment. Most queues run the job again. Tell Systole to hold it, and it asks.</p>
<div class="held">${dread("Dia, a heart sewn back together. It is watching you.")}
<div class="card" id="held"><div class="row"><span>job <b>1042</b></span><span>queue <b>payments</b></span><span>state <b class="state">held</b></span></div>
<p class="q">The worker is gone. Did the payment for order 42 go through?</p>
<div class="btns"><button type="button" class="btn" data-paid="1">Yes, it did</button><button type="button" class="btn" data-paid="">No, it didn't</button></div>
<p class="out" role="status">If it did, <code>systole settle 1042</code> marks the job completed. If not, <code>systole retry 1042</code> runs it again.</p></div></div></section>

<section class="s w"><h2>Three promises</h2><div class="prom">
<div><h3>A confirmed job is never lost</h3><p>The server answers only after the job is flushed to disk. Tests cut the power at every disk write and kill the server under load.</p></div>
<div><h3>A job may run more than once</h3><p>If a worker dies, its job runs again, unless you ask to hold it. No queue can honestly promise "exactly once" for what your code does outside.</p></div>
<div><h3>A late worker can't overwrite</h3><p>Each claim gets its own lease. If another worker has taken over, the old one is refused.</p></div></div></section>

<section class="s w"><h2>How fast it is</h2><p class="in">It does best when many clients add jobs at the same time. One write to the disk then saves many of them.</p>
<div class="charts three">${bars(b.add64, "Add jobs, 64 clients")}${bars(b.done16, "Finish jobs, 16 workers")}${bars(b.add1, "Add jobs, one client")}</div>
<p class="fine">"Lost jobs" means that setup lost jobs it had confirmed when its server was killed in the same run.</p>${source(b)}
<p class="more"><a href="/compare">All charts</a></p></section>

<section class="s w"><h2>What it doesn't do</h2><ul class="pick">
<li><b>Failover.</b> Systole is one process on one machine.</li>
<li><b>Commit a job together with your Postgres data, by itself.</b> The TypeScript client has <a href="/docs/typescript#postgres-outbox">an outbox</a> for that.</li>
<li><b>TLS.</b> On a network, put Caddy or nginx in front.</li></ul></section>

<section class="s w"><h2>Try it in a minute</h2><p class="in">One download, no account, nothing to configure. Delete the program and its <code>systole.db</code> files, and it is gone.</p>
<div class="steps"><div>${command(site.install)}</div></div><p class="more"><a href="/start">Add a first job and run it</a></p></section>`;
};
