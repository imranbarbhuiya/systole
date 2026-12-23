// Runs a report every weekday at 9:00 in Berlin, and once now.
// Start a server, then: npm run build && node examples/cron.ts
import { Systole, Worker } from "systole";

const systole = new Systole();

const worker = new Worker(systole, {
  queues: ["reports"],
  handlers: {
    daily: (_, ctx) => console.log(`Report, job ${ctx.id}`),
  },
}).start();

process.once("SIGTERM", () => void worker.stop());
process.once("SIGINT", () => void worker.stop());

await systole.schedules.put("daily-report", {
  cron: "0 9 * * 1-5",
  timezone: "Europe/Berlin",
  job: { queue: "reports", name: "daily" },
});
await systole.schedules.run("daily-report");

for (const { name, nextAt } of await systole.schedules.list()) console.log(`${name} runs next at ${new Date(nextAt).toISOString()}`);
