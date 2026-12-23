// A refund that a person has to approve. Start a server, then:
//   npm run build && node examples/approval.ts
//   node examples/approval.ts approve <job id>
import { Systole, Worker, defineJobs, payload } from "systole";

const systole = new Systole({ jobs: defineJobs({ refund: payload<{ order: string; cents: number }>() }) });
const [command, id] = process.argv.slice(2);

if (command === "approve" && id !== undefined) {
  await systole.signal(id, "approval", { by: "ada" });
  console.log(`Approved ${id}`);
} else {
  const worker = new Worker(systole, {
    queues: ["refunds"],
    handlers: {
      // After each wait, this starts again from the top. Saved steps return their results at once.
      refund: async ({ order, cents }, ctx) => {
        await ctx.step("ask", () => console.log(`Refund ${cents} cents for ${order}? node examples/approval.ts approve ${ctx.id}`));

        // The job holds no worker while it waits. You can stop this program and start it again.
        const approval = await ctx.waitForSignal("approval", { timeoutMs: 24 * 60 * 60 * 1000 });
        if (approval.timedOut) return { refunded: false };

        // A crash right after the refund repeats this step, so the payment service gets a key to spot that.
        const receipt = await ctx.step("pay", () => ({ refund: `refund-${ctx.id}`, cents }));

        await ctx.sleep("settle", 2_000);
        console.log("Refunded", receipt, "approved by", approval.payload);
        return { refunded: true, ...receipt };
      },
    },
  }).start();

  process.once("SIGTERM", () => void worker.stop());
  process.once("SIGINT", () => void worker.stop());
  await systole.enqueue({ queue: "refunds", name: "refund", payload: { order: "A-1001", cents: 4200 }, uniqueKey: "refund:A-1001" });
}
