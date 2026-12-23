import assert from 'node:assert/strict'
import http from 'node:http'
import { json } from 'node:stream/consumers'
import test from 'node:test'
import { systole } from './systole.mjs'

const jobs = [{ id: '41', lease: '41.2', payload: { id: 0 } },
              { id: '42', lease: '42.1', payload: { id: 1 } }]

async function connect(t, options, answer, handle) {
  const server = http.createServer(async (req, res) => {
    assert.equal(req.headers.authorization, 'Bearer test')
    const value = await answer(req.url, req.method === 'POST' ? await json(req) : undefined, res)
    if (value) res.setHeader('content-type', 'application/json').end(JSON.stringify(value))
  })
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve))
  const adapter = await systole({ port: server.address().port, token: 'test', c: 16, sseFallbackMs: 15000, ...options }, handle)
  t.after(() => {
    adapter.close()
    server.close()
  })
  return adapter
}

test('single and bulk require one new ID per input', async t => {
  let duplicate = false
  const adapter = await connect(t, {}, (url, body) => {
    const answers = jobs.map(({ id }) => ({ id, duplicate }))
    if (url === '/v1/jobs') {
      assert.deepEqual(body, { queue: 'bench', payload: { id: 0 } })
      return answers[0]
    }
    assert.equal(url, '/v1/jobs/batch')
    assert.deepEqual(body.jobs, jobs.map(({ payload }) => ({ queue: 'bench', payload })))
    return { jobs: answers }
  })
  await adapter.put([jobs[0].payload])
  await adapter.put(jobs.map(j => j.payload))
  duplicate = true
  await assert.rejects(adapter.put([jobs[0].payload]), assert.AssertionError)
})

test('an error status is not a confirmed enqueue', async t => {
  const adapter = await connect(t, {}, (url, body, res) => {
    res.statusCode = 503
    return { error: { code: 'overloaded', message: 'busy' } }
  })
  await assert.rejects(adapter.put([jobs[0].payload]), /503.*overloaded/)
})

test('empty claim sleeps until ready, completion echoes leases and checks each result', { timeout: 2000 }, async t => {
  let claims = 0
  let stream
  let rejectLast = false
  const seen = []
  const adapter = await connect(t, { role: 'work' }, (url, body, res) => {
    if (url === '/v1/events?queues=bench') {
      stream = res
      res.flushHeaders()
      return
    }
    if (url === '/v1/claim') {
      assert.deepEqual(body, { queues: ['bench'], limit: 16, worker: 'bench' })
      if (++claims > 1) return { jobs }
      setTimeout(() => stream.write('event: ready\ndata: {"queue":"bench"}\n\n'), 20)
      return { jobs: [] }
    }
    assert.equal(url, '/v1/complete')
    assert.deepEqual(body.jobs, jobs.map(({ id, lease }) => ({ id, lease })))
    return { results: [{ ok: true }, rejectLast ? { error: { code: 'lease_lost' } } : { ok: true }] }
  }, p => seen.push(p.id))
  await adapter.work(2)
  assert.equal(claims, 2)
  assert.deepEqual(seen, [0, 1])
  rejectLast = true
  await assert.rejects(adapter.work(2), assert.AssertionError)
})
