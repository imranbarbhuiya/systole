// Adds a job and runs it. Start a server, then: npm run build && node examples/enqueue-and-work.ts
import { Systole, Worker, defineJobs, payload } from "systole";

const jobs = defineJobs({
  // `payload` only declares the type. A Zod, Valibot or ArkType schema here checks it too.
  welcome: payload<{ to: string }>(),
});

const systole = new Systole({ jobs });

const worker = new Worker(systole, {
  queues: ["mail"],
  concurrency: 5,
  handlers: {
    welcome: async ({ to }, ctx) => {
      console.log(`Sending mail to ${to}, attempt ${ctx.attempt} of ${ctx.maxAttempts}`);
      return { sentAt: new Date() };
    },
  },
}).start();

process.once("SIGTERM", () => void worker.stop());
process.once("SIGINT", () => void worker.stop());

const { id, duplicate } = await systole.enqueue({
  queue: "mail",
  name: "welcome",
  payload: { to: "ada@example.com" },
  uniqueKey: "welcome:ada",
});
console.log(duplicate ? `Job ${id} was already there` : `Added job ${id}. Press Ctrl+C to stop.`);
