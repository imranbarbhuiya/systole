// A relay in a process that a test can kill. With `hangAt`, it stops for ever at that step.
import { Pool } from "pg";
import { Systole } from "../src/index.ts";
import { Outbox } from "../src/outbox.ts";

const { table, url, hangAt, batchSize } = JSON.parse(process.argv[2]!) as { table: string; url: string; hangAt?: string; batchSize?: number };
let sent = 0;

function reached(step: string): Promise<void> | undefined {
  if (step !== hangAt) return undefined;
  console.log(`at ${step}`);
  return new Promise(() => {});
}

const pool = new Pool({ connectionString: process.env["SYSTOLE_TEST_POSTGRES"], max: 2 });
const client = new Systole({
  url,
  token: "",
  fetch: async (address, init) => {
    const body = JSON.parse(String(init.body)) as { jobs?: unknown[] };
    sent += body.jobs?.length ?? 1;
    const response = await fetch(address, init);
    const text = await response.text();
    await reached("sent");
    return new Response(text, response);
  },
});
const relay = new Outbox(client, { table })
  .relay({
    run: async (sql, params) => {
      if (sql.includes("ready_at = NULL")) await reached("refusing");
      const result = await pool.query(sql, params);
      if (sql.includes("RETURNING") && result.rows.length > 0) await reached("claimed");
      if (sql.startsWith("DELETE")) await reached("deleted");
      return result;
    },
    pollIntervalMs: 50,
    leaseMs: 1_000,
    ...(batchSize !== undefined && { batchSize }),
    onError: (error, row) => console.log(`error ${row?.id}: ${error}`),
  })
  .start();
console.log("started");

process.once("SIGTERM", async () => {
  await relay.stop();
  await pool.end();
  console.log(`total ${sent}`);
});
