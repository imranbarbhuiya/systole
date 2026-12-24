// How fast one relay empties an outbox. Needs the same two variables as the tests:
//   node test/outbox-load.ts [jobs] [batchSize]
import { randomUUID } from "node:crypto";
import { Outbox } from "../src/outbox.ts";
import { fill, onPool, pool, real, shared } from "./outbox-harness.ts";

if (typeof real.skip === "string") throw new Error(real.skip);
const count = Number(process.argv[2] ?? 50_000);
const batchSize = Number(process.argv[3] ?? 500);
const table = `outbox_${randomUUID().replaceAll("-", "")}`;
const client = shared.client();
const outbox = new Outbox(client, { table });
await outbox.createTable(onPool);
try {
  await fill(table, "load", count);
  let left = count;
  const run = async (sql: string, params: string[]) => {
    const result = await pool.query(sql, params);
    if (sql.startsWith("DELETE")) left -= result.rowCount ?? 0;
    return result;
  };
  const start = performance.now();
  const relay = outbox.relay({ run, batchSize }).start();
  while (left > 0) await new Promise((resolve) => setTimeout(resolve, 5));
  const seconds = (performance.now() - start) / 1_000;
  await relay.stop();
  const { ready } = (await client.queues.get("load")).counts;
  if (ready !== count) throw new Error(`${ready} jobs arrived, not ${count}`);
  console.log(`${count} jobs in ${seconds.toFixed(1)} s, ${Math.round(count / seconds)}/s, batches of ${batchSize}`);
} finally {
  await pool.query(`DROP TABLE ${table}`);
  await pool.end();
  await shared.remove();
}
// The harness also starts a server that only the test runner would close.
process.exit();
