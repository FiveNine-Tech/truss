import assert from 'node:assert/strict'
import test from 'node:test'
import { TrussStore } from '@truss/orchestrator'
import type { RuntimeEventEnvelope } from '@truss/protocol'

test('a listener that resubscribes starts again at the next event', (t) => {
  const store = new TrussStore(':memory:')
  t.after(() => store.close())
  const calls: number[] = []
  function listener({ seq }: RuntimeEventEnvelope) {
    calls.push(seq)
    // Bound the loop if dispatch iterates the live set.
    if (calls.length >= 8) return
    remove()
    remove = store.onEvent(listener)
  }
  let remove = store.onEvent(listener)
  const event = { type: 'peer.disconnected', nodeId: 'test' } as const
  store.appendEvent(event)
  store.appendEvent(event)
  assert.deepEqual(calls, [1, 2])
})

test('nested events use updated registrations and preserve delivery order', (t) => {
  const store = new TrussStore(':memory:')
  t.after(() => store.close())
  const calls: string[] = []
  const record = (name: string) => ({ seq }: RuntimeEventEnvelope) => {
    calls.push(name + seq)
  }
  const scoped = record('scoped')
  const event = { type: 'run.created', runId: '1', workspaceId: 'a' } as const
  store.onEvent(({ seq }) => {
    if (seq !== 1) return
    store.appendEvent(event)
    remove()
    detach()
    store.onEvent(scoped, { workspaceId: 'a' })
    store.onEvent(record('new'), { runId: '1' })
  })
  const remove = store.onEvent(record('removed'))
  const detach = store.onEvent(scoped, { workspaceId: 'a' })
  store.onEvent(scoped, { workspaceId: 'b' })
  store.onEvent(record('stable'))
  store.appendEvent(event)
  store.appendEvent({ ...event, runId: '2', workspaceId: 'b' })
  assert.deepEqual(calls, ['stable1', 'stable2', 'scoped2', 'new2', 'scoped3', 'stable3'])
})
