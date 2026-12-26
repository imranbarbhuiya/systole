import * as site from "../site.js";
import { bars, show } from "../lib/bench.js";
import { source } from "../lib/parts.js";

export default ({ bench: b }) => {
  const lost = b.add16.rows.filter((r) => r.lost).map((r) => r.name);
  const line = (m, what) => `<tr><td>${what}</td><td>${show(m.me.value, m.digits)} ${m.unit}</td><td>${m.rank} of ${m.of}</td><td>${m.safeRank === 1 ? "<b>1</b>" : m.safeRank} of ${m.safeOf}</td></tr>`;
  return `<div class="w page"><h1>How it compares</h1><p class="lead">Eight setups, the same machine, the same jobs. Systole is one small program that keeps what it confirmed.</p>
<section class="s"><h2>Where Systole stands</h2><div class="scroll stand" tabindex="0" role="group" aria-label="Table: where Systole stands"><table><thead><tr><th scope="col">Measure</th><th scope="col">Systole</th><th scope="col">Rank</th><th scope="col">Rank, lost none</th></tr></thead><tbody>
${line(b.add64, "Add, 64 clients")}${line(b.add16, "Add, 16 clients")}${line(b.add1, "Add, one client")}
${line(b.done16, "Finish, 16 workers")}${line(b.done1, "Finish, one worker")}
${line(b.pickup, "Pick up, median")}
${line(b.cpuAdd16, "Server CPU to add a job")}${line(b.cpuDone16, "Server CPU to finish a job")}
${line(b.memory, "Memory at peak")}${line(b.size, "Download")}</tbody></table></div>
<p class="fine">The last column leaves out the setups that lost jobs. ${lost.length ? `${lost.join(" and ")} lost jobs they had confirmed when their server was killed, because these settings save to disk only now and then. They are striped in the charts.` : "no setup lost a confirmed job when its server was killed."} Killing a server isn't cutting the power, which this doesn't measure.</p>${source(b)}</section>
<section class="s"><h2>Adding jobs</h2><p class="in">Every setup answers only when the job is accepted. Systole flushes many jobs with one write, so it gains the most from many clients.</p><div class="charts">${bars(b.add64, "64 clients")}${bars(b.add16, "16 clients")}${bars(b.add1, "One client")}${bars(b.batch, "Batches of 100, one client")}</div></section>
<section class="s"><h2>Finishing jobs</h2><p class="in">From taking the job to its confirmed end.</p><div class="charts">${bars(b.done16, "16 workers")}${bars(b.done1, "One worker")}${bars(b.done64, "64 workers")}${bars(b.pickup, "Time until a worker has a new job", "The median, at 200 jobs a second. ")}</div></section>
<section class="s"><h2>What it takes to run</h2><p class="in">The server together with its store: Redis or Postgres for most. The processor time is for one job, with 16 clients. With a single client Systole needs much more, ${show(b.cpuAdd1.me.value, 0)} µs to add a job and ${show(b.cpuDone1.me.value, 0)} µs to finish it, because nothing shares its write.</p><div class="charts">${bars(b.cpuAdd16, "Server CPU, adding a job")}${bars(b.cpuDone16, "Server CPU, finishing a job")}${bars(b.size, "Download, compressed")}${bars(b.memory, "Memory at the peak")}</div></section>
<section class="s"><h2>What it doesn't do</h2><ul class="pick">
<li><b>Failover.</b> Systole is one process on one machine.</li>
<li><b>Commit a job together with your Postgres data, by itself.</b> The TypeScript client has <a href="/docs/typescript#postgres-outbox">an outbox</a> for that.</li></ul></section>
<section class="s"><h2>Check it yourself</h2><p class="in">The benchmark is in the repository, with every setup's configuration. If one of them is unfair to a tool you know well, <a href="${site.repo}/issues">open an issue</a>. <a href="${site.repo}/blob/main/bench/README.md">How to run it</a>.</p></section></div>`;
};
