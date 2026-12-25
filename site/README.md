# The website

[systole.parbez.me](https://systole.parbez.me), a static site on Cloudflare Workers.

```sh
bun install
bun run dev      # builds, then serves it like Cloudflare does
bun run build && bun test
```

It is built from the rest of the repository, so most changes need nothing here:

| What | Comes from |
|---|---|
| Benchmark charts and ranks | The newest `bench/results/v*.md` |
| Docs | `docs/*.md` and the clients' READMEs. A new client is listed once `sdk/<name>/README.md` exists, if `site.js` knows it |
| Changes | `CHANGELOG.md` |
| The strip and the monitor | `data/run.json`. Record a new one with `node scripts/record.mjs path/to/systole` |
| Code samples | `snippets/` |
| The dashboard to try, `/demo` | `apps/systole/web/index.html`. `src/demo.js` plays the server with `mock-core.mjs` from the same folder. `test/answers.json` is what a real server said; after a change to the API, record it again: `SYSTOLE_BIN=path/to/systole bun test demo` |

The address, the install commands and the list of docs are in `site.js`. The page text is in `pages/`. A test fails when a new benchmark makes a sentence untrue.

`public/dashboard.webp` is a screenshot of `/demo`, taken by hand. `bun scripts/images.mjs` draws `card.png`, which links to the site show, and the icons made from `favicon.svg`.

There is more here than it says on the page. Hold <kbd>→</kbd>.

The fonts are Anton and OpenMono, both under the SIL Open Font License, which lies beside them.
