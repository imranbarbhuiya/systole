// Payouts that must never silently run twice, and a report after the last one.
// Start a server (0.3 or newer), then: npm run build && node examples/payout.ts
//   node examples/payout.ts settle <job id>    after you looked up a held one at the bank
import { OutcomeUnknownError, Systole, Worker, defineJobs, payload, type NewJob } from "systole";

const jobs = defineJobs({ payout: payload<{ to: string; cents: number }>(), report: payload<{ day: string }>() });
const systole = new Systole({ jobs });
const [command, id] = process.argv.slice(2);

/** Stands in for a bank that sometimes doesn't answer. */
async function bank(to: string): Promise<{ transfer: string }> {
  if (to === "bob") throw new Error("connection reset");
  return { transfer: `transfer-to-${to}` };
}

if (command === "settle" && id !== undefined) {
  await systole.jobs.settle(id, { transfer: "looked up by hand" });
  console.log(`Settled ${id}`);
} else {
  const worker = new Worker(systole, {
    queues: ["payouts"],
    handlers: {
      payout: async ({ to }) => {
        try {
          return await bank(to);
        } catch (cause) {
          // The money may be on its way. This holds the job until a person settles, retries or cancels it.
          throw new OutcomeUnknownError(`The bank didn't say whether it paid ${to}`, { cause });
        }
      },
      report: ({ day }, ctx) => {
        for (const job of ctx.after ?? []) console.log(`${day}: payout ${job.id} is ${job.state ?? "deleted"}`);
      },
    },
  }).start();

  process.once("SIGTERM", () => void worker.stop());
  process.once("SIGINT", () => void worker.stop());

  const payouts = ["ada", "bob"].map((to): NewJob<typeof jobs> => ({
    queue: "payouts",
    name: "payout",
    payload: { to, cents: 4200 },
    uniqueKey: `payout:${to}`,
    onLost: "hold", // The same if this program dies in the middle of one.
  }));
  // The report runs once every payout has ended, however it ended. A held one hasn't.
  const { then } = await systole.enqueueManyThen(payouts, { queue: "payouts", name: "report", payload: { day: "today" }, uniqueKey: "report:today" }, { when: "finished" });
  console.log(`Report ${then.id} waits for ${payouts.length} payouts`);

  await new Promise((resolve) => setTimeout(resolve, 1_000));
  for (const job of await systole.jobs.list({ queue: "payouts", state: "held" })) console.log(`node examples/payout.ts settle ${job.id}`);
}
