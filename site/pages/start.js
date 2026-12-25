import * as site from "../site.js";
import { code, command, snippet, tabs, workers } from "../lib/parts.js";

const get = (target) => command(site.get(target));
export default () => `<div class="w page"><h1>Start</h1><p class="lead">You need nothing else: no Redis, no database, no account.</p>
<div class="steps">
<div><h2>1. Run the server</h2>${tabs("System", [
  { name: "macOS", note: "Apple silicon, version 15 or newer.", html: get("macos") },
  { name: "Linux x86", html: get("linux") },
  { name: "Linux ARM", html: get("linux-arm") },
  { name: "Docker", note: "It listens to other machines there, so it needs a token. Send it as <code>Authorization: Bearer change-me</code>.", html: command("docker run -p 7717:7717 -v systole:/data -e SYSTOLE_TOKEN=change-me ghcr.io/imranbarbhuiya/systole:latest") },
])}<p class="fine">It makes <code>systole.db</code> in the folder where you start it. Your jobs live there, and in the small files SQLite keeps beside it. The short address leads to <a href="${site.repo}/releases/latest">the newest release on GitHub</a>, which also has checksums.</p></div>
<div><h2>2. Look at the dashboard</h2><p>Open <a href="http://127.0.0.1:7717">127.0.0.1:7717</a>. It is empty, and that is about to change.</p></div>
<div><h2>3. Add a job</h2><p>From a terminal, or from anything that can send a request.</p>${code(snippet("add.sh"), "sh")}<p class="fine">When the answer arrives, the job is on disk. Kill the server now if you like.</p></div>
<div><h2>4. Run it</h2><p>A worker takes jobs from a queue. Write <code>sendWelcome</code> and <code>sendTips</code> yourself. They can only print something for now.</p>${workers()}</div>
<div><h2>5. Go on</h2><p>Read about <a href="/docs/typescript">TypeScript</a>, <a href="/docs/python">Python</a> or <a href="/docs/rust">Rust</a>, see <a href="/features">what else it does</a>, or let <a href="/features#agents">an AI agent</a> use it. To reach the server over a network, set <code>SYSTOLE_TOKEN</code> and put Caddy or nginx in front for TLS.</p></div>
</div></div>`;
