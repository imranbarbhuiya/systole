import { Systole, Worker, defineJobs, payload } from "systole";

const systole = new Systole({ jobs: defineJobs({ welcome: payload<{ to: string }>() }) });

new Worker(systole, {
  queues: ["mail"],
  handlers: {
    welcome: async ({ to }, ctx) => {
      await ctx.step("send", () => sendWelcome(to));
      await ctx.sleep("a-day", 24 * 60 * 60 * 1000);
      await ctx.step("tips", () => sendTips(to));
    },
  },
}).start();
