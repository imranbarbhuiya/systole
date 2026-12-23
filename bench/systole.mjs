import assert from 'node:assert/strict'
import { createInterface } from 'node:readline'

export async function systole({ port, token, sseFallbackMs, c, role }, handle) {
  const url = 'http://127.0.0.1:' + port + '/v1/'
  const headers = { authorization: 'Bearer ' + token, 'content-type': 'application/json' }
  async function request(path, data, signal) {
    const res = await fetch(url + path, {
      method: data ? 'POST' : 'GET', headers, body: JSON.stringify(data), signal
    })
    if (!res.ok) throw Error(path + ' ' + res.status + ' ' + await res.text())
    return res
  }
  const api = async (...args) => (await request(...args)).json()
  const queue = 'bench'
  const abort = new AbortController()
  let generation = 0
  let wake
  if (role === 'work') {
    const res = await request('events?queues=' + queue, undefined, abort.signal)
    const lines = createInterface({ input: (await import('node:stream')).Readable.fromWeb(res.body) })
    lines.on('line', line => {
      if (/^event:\s*ready\s*$/.test(line)) {
        generation++
        wake?.()
      }
    })
    lines.on('close', () => { if (!abort.signal.aborted) throw Error('SSE closed') })
  }
  return {
    async put(items) {
      const jobs = items.map(payload => ({ queue, payload }))
      const answers = jobs.length === 1 ? [await api('jobs', jobs[0])] :
        (await api('jobs/batch', { jobs })).jobs
      assert.equal(answers.length, jobs.length)
      for (const a of answers) assert(typeof a.id === 'string' && a.duplicate === false)
    },
    async work(n) {
      while (n > 0) {
        const before = generation
        const { jobs } = await api('claim', { queues: [queue], limit: c, worker: 'bench' })
        if (!jobs.length) {
          if (generation === before) await new Promise(resolve => {
            const timer = setTimeout(resolve, sseFallbackMs)
            wake = () => { clearTimeout(timer); resolve() }
          })
          continue
        }
        for (const j of jobs) handle(j.payload)
        const { results } = await api('complete', { jobs: jobs.map(({ id, lease }) => ({ id, lease })) })
        assert.equal(results.length, jobs.length)
        for (const r of results) assert.equal(r.ok, true)
        n -= jobs.length
      }
    },
    async count() {
      const counts = (await api('queues')).queues.find(q => q.name === queue)?.counts
      return counts ? counts.ready + counts.active + counts.failed : 0
    }
  }
}
