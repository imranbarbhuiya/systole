// Everything about the site that is likely to change, in one place.
export const url = "https://systole.parbez.me";
export const repo = "https://github.com/imranbarbhuiya/systole";
export const blood = "https://blood-lang.org";
export const title = "Systole";
export const tagline = "Background jobs that survive kill -9";
export const description =
  "Systole is a job server in one small program. Your jobs live in one SQLite file, and any language can use it over HTTP. No Redis, no Postgres.";
export const download = `${repo}/releases/latest/download`;
// Short addresses for the downloads. The build writes them to _redirects.
export const targets = { macos: "macos-arm64", linux: "linux-amd64", "linux-arm": "linux-arm64" };
export const get = (target) => `curl -fsSL ${url}/${target} | tar xz\n./systole serve`;
export const install = get("macos");

// Pages made from the repository's own Markdown. A client shows up here once its README is in sdk/.
export const docs = [
  { slug: "design", file: "docs/design.md", name: "Design and HTTP API", about: "Every route, state and promise, and how the server works." },
  { slug: "webhooks", file: "docs/webhooks.md", name: "Webhooks", about: "Queues without a worker, and Slack or Discord over a local proxy." },
  { slug: "backups", file: "docs/backups.md", name: "Backups", about: "Copy a running server, every night, and restore it." },
  { slug: "metrics", file: "docs/metrics.md", name: "Metrics", about: "What Prometheus gets, with queries and alerts." },
];
export const clients = [
  { slug: "typescript", name: "TypeScript", about: "Client, worker, workflows and a Postgres outbox. Node 22+ and Bun." },
  { slug: "rust", name: "Rust", about: "Client, worker and workflows for Tokio." },
  { slug: "python", name: "Python", about: "Client and worker for plain functions and asyncio." },
  { slug: "blood", name: "Blood", about: "Client and worker in the language Systole is written in." },
].map((c) => ({ ...c, file: `sdk/${c.slug}/README.md` }));
