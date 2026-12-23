import assert from 'node:assert/strict'
import test from 'node:test'
import { systole } from './systole.mjs'

const config = { port: 7717, token: 'test', c: 16, sseFallbackMs: 15000 }
const jobs = [{ id: '41', lease: '41.2', payload: { id: 0 } },
              { id: '42', lease: '42.1', payload: { id: 1 } }]

test('single and bulk require one new ID per input', async t => {
  const adapter = await systole(config)
  const reply = t.mock.method(globalThis, 'fetch', async (url, request) => {
    const body = JSON.parse(request.body)
    assert.equal(request.headers.authorization, 'Bearer test')
    const answers = jobs.map(({ id }) => ({ id, duplicate: false }))
    if (url.endsWith('/jobs')) {
      assert.deepEqual(body, { queue: 'bench', payload: { id: 0 } })
      return Response.json(answers[0])
    }
    assert(url.endsWith('/jobs/batch'))
    assert.deepEqual(body.jobs, jobs.map(({ payload }) => ({ queue: 'bench', payload })))
    return Response.json({ jobs: answers })
  })
  await adapter.put([jobs[0].payload])
  await adapter.put(jobs.map(j => j.payload))
  reply.mock.mockImplementation(async () => Response.json({ id: '41', duplicate: true }))
  await assert.rejects(adapter.put([jobs[0].payload]), assert.AssertionError)
})

test('empty claim sleeps until ready, completion echoes leases and checks each result', { timeout: 2000 }, async t => {
  let claims = 0
  let stream
  let rejectLast = false
  t.mock.method(globalThis, 'fetch', async (url, req) => {
    if (url.endsWith('/events?queues=bench')) {
      return new Response(new ReadableStream({ start(controller) { stream = controller } }))
    }
    const body = JSON.parse(req.body)
    if (url.endsWith('/claim')) {
      assert.deepEqual(body, { queues: ['bench'], limit: 16, worker: 'bench' })
      if (++claims === 1) {
        setImmediate(() => stream.enqueue(new TextEncoder().encode('event: ready\ndata: {"queue":"bench"}\n\n')))
        return Response.json({ jobs: [] })
      }
      return Response.json({ jobs })
    }
    assert(url.endsWith('/complete'))
    assert.deepEqual(body.jobs, jobs.map(({ id, lease }) => ({ id, lease })))
    return Response.json({ results: [{ ok: true }, rejectLast ? { error: { code: 'lease_lost' } } : { ok: true }] })
  })
  const seen = []
  const adapter = await systole({ ...config, role: 'work' }, p => seen.push(p.id))
  await adapter.work(2)
  assert.equal(claims, 2)
  assert.deepEqual(seen, [0, 1])
  rejectLast = true
  await assert.rejects(adapter.work(2), assert.AssertionError)
})
