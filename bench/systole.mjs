import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'
import { Systole, SystoleError, Worker } from '../sdk/typescript/dist/index.js'

const queue = 'bench'

export function systole({ port, token, c }, handle) {
  const client = new Systole({ url: 'http://127.0.0.1:' + port, token })
  async function count() {
    try {
      const { ready, active, waiting, failed } = (await client.queues.get(queue)).counts
      return ready + active + waiting + failed
    } catch (error) {
      if (error instanceof SystoleError && error.code === 'not_found') return 0
      throw error
    }
  }
  return {
    count,
    async put(items) {
      const jobs = items.map(payload => ({ queue, name: queue, payload }))
      const answers = jobs.length === 1 ? [await client.enqueue(jobs[0])] : await client.enqueueMany(jobs)
      assert.equal(answers.length, jobs.length)
      for (const { id, duplicate } of answers) assert(typeof id === 'string' && !duplicate)
    },
    async work(n) {
      const done = Promise.withResolvers()
      let handled = 0
      const worker = new Worker(client, {
        queues: [queue],
        concurrency: c,
        handlers: { [queue]: payload => {
          handle(payload)
          if (++handled === n) done.resolve()
        } },
        onError: done.reject
      }).start()
      await done.promise
      // A handler returns before the server has confirmed its result.
      while (await count()) await sleep(1)
      // Stop claiming. The process exits after verification, like the other
      // adapters. An idle claim can take another three seconds to return.
      void worker.stop()
    }
  }
}
