import { dia } from "../lib/dia.js";
export default () => `<div class="w page" data-failed><div class="dead"><div><h1><span class="st">failed</span> for good</h1>
<p class="lead">This page had five attempts, and none of them found it. It is in the list of failures now.</p>
<p class="more"><a href="/">Go home</a>, or look in <a href="/docs">the docs</a>.</p></div>${dia("worry", "Dia, a small worried heart")}</div></div>`;
