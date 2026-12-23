import assert from 'node:assert/strict'
import http from 'node:http'
import { createInterface } from 'node:readline'
import { json } from 'node:stream/consumers'

// node:http, because Node's fetch spends about three times the CPU per request and would be measured
// instead of the server.
export async function systole({ port, token, sseFallbackMs, c, role }, handle) {
  const agent = new http.Agent({ keepAlive: true, maxSockets: c })
  async function request(path, data, options) {
    const body = data && JSON.stringify(data)
    const res = await new Promise((resolve, reject) => {
      const headers = { authorization: 'Bearer ' + token }
      if (body) Object.assign(headers, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) })
      http.request({ host: '127.0.0.1', port, path: '/v1/' + path, method: body ? 'POST' : 'GET', headers, agent, ...options }, resolve)
        .on('error', reject)
        .end(body)
    })
    if (res.statusCode >= 300) throw Error(path + ' ' + res.statusCode + ' ' + JSON.stringify(await json(res)))
    return res
  }
  const api = async (...args) => json(await request(...args))
  const queue = 'bench'
  let generation = 0
  let wake
  let events
  let closed = false
  if (role === 'work') {
    events = await request('events?queues=' + queue, undefined, { agent: false })
    const lines = createInterface({ input: events })
    lines.on('line', line => {
      if (/^event:\s*ready\s*$/.test(line)) {
        generation++
        wake?.()
      }
    })
    lines.on('close', () => { if (!closed) throw Error('SSE closed') })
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
    },
    close() {
      closed = true
      agent.destroy()
      events?.destroy()
    }
  }
}
