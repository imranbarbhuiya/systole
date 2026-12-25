import * as site from "../site.js";
export default () => `<div class="w page"><div class="prose"><h1>Credits</h1>
<p>Systole is an independent project by <a href="https://parbez.me">Parbez</a>, <a href="${site.repo}">MIT licensed</a>. It is not made, run or endorsed by the makers of Blood.</p>
<h2>Blood</h2><p>Systole is written in <a href="${site.blood}">Blood</a>, by Anomaly. The red, the two typefaces and the page that jumps when you hold an arrow key are a nod to its website. The code, the drawings and the sounds here are our own.</p>
<h2>Type</h2><p>Headlines are set in Anton, copyright the Anton Project Authors. Text is set in OpenMono Kinky, Anomaly's typeface built on Iosevka by Renzhi Li. Both are under the SIL Open Font License: <a href="/fonts/anton-OFL.txt">Anton's</a>, <a href="/fonts/OpenMono-OFL.txt">OpenMono's</a>.</p>
<h2>Dia</h2><p>Dia is short for diastole, the rest between two beats. Dia was drawn for this site, and sleeps at the bottom of each page.</p>
<h2>Numbers</h2><p>The strip replays a recorded run. <a href="${site.repo}/blob/main/site/scripts/record.mjs">The script that recorded it</a> is in the repository. The charts are built from <a href="${site.repo}/tree/main/bench/results">the benchmark's own results</a>.</p>
<h2>Privacy</h2><p>No cookies. Cloudflare, which serves this site, counts visits and loading times without identifying anyone. Your theme and the job states you found are kept in your own browser.</p></div></div>`;
