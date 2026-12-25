import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'
import { writeSync } from 'node:fs'

const opts = JSON.parse(process.argv[2])
const { tool, port, role, n, c, batch, rate, warm, pool, notify, token, recovery } = opts
const name = 'bench'
const connectionString = 'postgres://postgres:' + token + '@127.0.0.1:' + port + '/postgres'
const pad = 'x'.repeat(opts.pad)
const now = () => Math.round((performance.timeOrigin + performance.now()) * 1000)
const output = value => writeSync(1, JSON.stringify(value) + '\n')
const seen = new Set()
const latency = []
const handled = Promise.withResolvers()
function handle({ id, sent, data }) {
  const start = now()
  assert.equal(data, pad)
  assert(Number.isSafeInteger(id) && id >= 0 && (recovery || id < n) && !seen.has(id), 'unexpected or duplicate id ' + id)
  seen.add(id)
  if (rate && id >= warm) latency.push(start - sent)
  if (seen.size === n) handled.resolve()
}

async function bull() {
  const { Queue, Worker } = await import('bullmq')
  const connection = { host: '127.0.0.1', port, maxRetriesPerRequest: role === 'work' ? null : 0 }
  const q = new Queue(name, { connection })
  await q.waitUntilReady()
  return {
    async put(items) {
      if (items.length === 1) assert((await q.add(name, items[0])).id)
      else assert.equal((await q.addBulk(items.map(data => ({ name, data })))).length, items.length)
    },
    async work() {
      const done = Promise.withResolvers()
      let completed = 0
      const worker = new Worker(name, async job => handle(job.data), { connection, concurrency: c })
      worker.on('completed', () => { if (++completed === n) done.resolve() })
      worker.on('failed', (_, err) => done.reject(err))
      worker.on('error', done.reject)
      await done.promise
    },
    async count() {
      const { completed, ...rest } = await q.getJobCounts('wait', 'active', 'failed', 'delayed', 'paused', 'prioritized')
      return Object.values(rest).reduce((a, b) => a + b, 0)
    }
  }
}

async function postgres() {
  const { Client } = await import('pg')
  const probe = new Client({ connectionString })
  await probe.connect()
  const table = tool === 'pg-boss' ? "pgboss.job where state <> 'completed'" : 'graphile_worker._private_jobs'
  const count = async () => Number((await probe.query('select count(*) from ' + table)).rows[0].count)
  // Both frameworks can return from the handler before the database commits.
  async function confirmed() {
    await handled.promise
    while (await count()) await sleep(1)
  }
  if (tool === 'pg-boss') {
    const { PgBoss } = await import('pg-boss')
    const boss = new PgBoss({ connectionString, max: pool, useListenNotify: notify })
    boss.on('error', err => { throw err })
    await boss.start()
    await boss.createQueue(name, { notify })
    return {
      count,
      async put(items) {
        if (items.length === 1) assert(await boss.send(name, items[0]))
        else await boss.insert(name, items.map(data => ({ data })))
      },
      async work() {
        await boss.work(name, { batchSize: c, burstWhenBatchFull: opts.burstWhenBatchFull }, async jobs => {
          for (const j of jobs) handle(j.data)
        })
        await confirmed()
      }
    }
  }
  const { run, makeWorkerUtils, Logger } = await import('graphile-worker')
  const config = { connectionString, maxPoolSize: pool,
    logger: new Logger(() => (level, message) => {
      if (level === 'error') throw Error(message)
    }) }
  const utils = await makeWorkerUtils(config)
  await utils.migrate()
  return {
    count,
    async put(items) {
      if (items.length === 1) assert((await utils.addJob(name, items[0])).id)
      else assert.equal((await utils.addJobs(items.map(payload => ({ identifier: name, payload })))).length, items.length)
    },
    async work() {
      await run({ ...config, concurrency: c, taskList: { [name]: async payload => handle(payload) } })
      await confirmed()
    }
  }
}

// Only the selected adapter belongs in this process's memory measurements.
const driver = await (tool === 'systole' ? (await import('./systole.mjs')).systole(opts, handle) :
  tool.startsWith('bullmq') ? bull() : postgres())
const cpu = () => { const { user, system } = process.cpuUsage(); return (user + system) / 1e6 }
const rss = () => Math.round(process.memoryUsage.rss() / 1024)
const idle = rss()
const result = { idle }
if (role === 'count') result.count = await driver.count()
else if (role === 'crash') {
  for (let id = 0; ; id++) {
    await driver.put([{ id, sent: now(), data: pad }])
    output(id)
  }
} else if (role === 'work') {
  output('ready')
  const start = performance.now(), used = cpu()
  await driver.work(n)
  result.seconds = (performance.now() - start) / 1000
  result.cpu = cpu() - used
  assert.equal(seen.size, n)
  assert.equal(await driver.count(), 0)
  result.verified = n
  if (recovery) result.ids = [...seen]
  if (rate) result.latency = latency
} else {
  async function send(from, end) {
    let next = from
    const start = performance.now()
    await Promise.all(Array.from({ length: c }, async () => {
      while (next < end) {
        const first = next
        next += batch
        if (rate) {
          const target = start + first * 1000 / rate
          while (performance.now() < target) await sleep(Math.max(0, target - performance.now()))
          result.lagMs = Math.max(result.lagMs ?? 0, performance.now() - target)
        }
        const sent = now()
        await driver.put(Array.from({ length: batch }, (_, i) => ({ id: first + i, sent, data: pad })))
      }
    }))
    return (performance.now() - start) / 1000
  }
  if (!rate) await send(0, warm)
  const used = cpu()
  result.seconds = await send(rate ? 0 : warm, n)
  result.cpu = cpu() - used
}
result.peak = process.resourceUsage().maxRSS
// stdout can exceed the pipe buffer for raw samples. Wait for the write.
process.stdout.write(JSON.stringify(result) + '\n', () => process.exit(0))
