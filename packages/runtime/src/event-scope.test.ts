import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'
import { tmpdir } from 'node:os'
import test, { type TestContext } from 'node:test'
import { TrussStore } from '@truss/orchestrator'
import type { RpcParamsInput, RuntimeEventEnvelope, WorkerLaunchContext } from '@truss/protocol'
import { TrussRpcClient } from '@truss/transport'
import { TrussRuntime } from './index.js'

async function fixture(t: TestContext) {
  const runtime = new TrussRuntime({ name: 'event-scope' })
  const workers = new Map<string, WorkerLaunchContext>()
  runtime.registerExecutor({
    kind: 'test.worker',
    async start(ctx) {
      workers.set(ctx.runId, ctx)
      return { dispatchId: ctx.dispatchId, async cancel() {} }
    }
  })
  const token = 'test-token'
  const server = await runtime.listen({ token, ws: { host: '127.0.0.1', port: 0 } })
  const client = new TrussRpcClient({ endpoint: `ws://127.0.0.1:${server.wsPort}`, token })
  t.after(async () => {
    await client.close()
    await runtime.close()
  })
  await client.connect()

  function subscribe(params: RpcParamsInput<'events.subscribe'>) {
    const controller = new AbortController()
    const stream = client.subscribe('events.subscribe', params, { signal: controller.signal })
    const events = collect(stream)
    return async () => {
      // The response follows all earlier stream frames, including when no events matched.
      await client.call('node.info')
      controller.abort()
      return events
    }
  }
  const workspace = (name: string) => client.call('workspace.create', { name, rootPath: tmpdir() })
  const start = (workspaceId: string, gateAfter = false) =>
    client.call('run.create', {
      workspaceId,
      tasks: [{ id: 'task', executorKind: 'test.worker', gateAfter }]
    })
  function finish(runId: string, artifact = false) {
    const worker = workers.get(runId)!
    workers.delete(runId)
    if (artifact) {
      worker.emit({
        type: 'artifact',
        artifact: { kind: 'draft', mimeType: 'text/plain', uri: 'test://draft', metadata: {} },
        ts: Date.now()
      })
    }
    worker.emit({ type: 'completed', summary: 'done', ts: Date.now() })
  }
  return { runtime, client, workspace, start, finish, subscribe }
}

async function collect(stream: AsyncIterable<RuntimeEventEnvelope>) {
  const events: RuntimeEventEnvelope[] = []
  for await (const event of stream) events.push(event)
  return events
}

const sequences = (events: RuntimeEventEnvelope[]) => events.map(({ seq }) => seq)

test('either unsubscribe removes a duplicate store listener', (t) => {
  const store = new TrussStore(':memory:')
  t.after(() => store.close())
  const event = { type: 'peer.disconnected', nodeId: 'test' } as const
  for (const index of [0, 1]) {
    const calls: RuntimeEventEnvelope[] = []
    function listener(envelope: RuntimeEventEnvelope) {
      assert.equal(arguments.length, 1)
      calls.push(envelope)
    }
    const remove = [store.onEvent(listener), store.onEvent(listener)]
    const first = store.appendEvent(event)
    remove[index]!()
    store.appendEvent(event)
    assert.equal(calls.length, 1)
    assert.equal(calls[0], first)
    assert.deepEqual(Object.keys(first).sort(), ['event', 'seq', 'ts'])
  }
})

test('self-registration is idempotent within each event scope', (t) => {
  const store = new TrussStore(':memory:')
  t.after(() => store.close())
  const calls: number[] = []
  let filter: { workspaceId?: string } = {}
  function listener(envelope: RuntimeEventEnvelope) {
    assert.equal(arguments.length, 1)
    calls.push(envelope.seq)
    // Bound re-registration even if a new entry extends the active iteration.
    if (calls.length < 8) store.onEvent(listener, { ...filter })
  }
  const remove = store.onEvent(listener)
  store.appendEvent({ type: 'peer.disconnected', nodeId: 'test' })
  assert.deepEqual(calls, [1])
  remove()

  const offA = store.onEvent(listener, { workspaceId: 'a' })
  filter = { workspaceId: 'b' }
  const offB = store.onEvent(listener, filter)
  offA()
  store.appendEvent({ type: 'run.created', runId: '1', workspaceId: 'a' })
  const event = { type: 'run.created', runId: '2', workspaceId: 'b' } as const
  store.appendEvent(event)
  offB()
  store.appendEvent(event)
  assert.deepEqual(calls, [1, 3])
})

test('live workspace events match replay for a fast task', { timeout: 5000 }, async (t) => {
  const { client, workspace, start, finish, subscribe } = await fixture(t)
  const { id: workspaceId } = await workspace('fast')
  const live = subscribe({ workspaceId })
  const { id: runId } = await start(workspaceId)
  finish(runId)
  assert.equal((await client.call('run.get', { runId })).status, 'succeeded')
  const replay = await subscribe({ workspaceId, afterSeq: 0 })()
  assert.ok(replay.some(({ event }) => event.type === 'run.status'))
  assert.deepEqual(sequences(await live()), sequences(replay))
})

test('scoped streams resume across interleaved reviews and annotations', { timeout: 5000 }, async (t) => {
  const { client, workspace, start, finish, subscribe } = await fixture(t)
  const a = await workspace('a')
  const b = await workspace('b')
  const run = await start(a.id, true)
  const other = await start(b.id, true)
  const filters = [
    { runId: run.id },
    { workspaceId: a.id },
    { runId: run.id, workspaceId: a.id },
    { runId: other.id, workspaceId: a.id },
    { workspaceId: b.id },
    { workspaceId: '' }
  ]
  const initial = await subscribe({ runId: run.id, afterSeq: 0 })()
  assert.ok(initial.length > 1)
  const afterSeq = initial[0]!.seq
  const resumed = filters.map((filter) => subscribe({ ...filter, afterSeq }))
  await client.call('node.info')

  async function review(runId: string, decision: 'revise' | 'approve') {
    finish(runId, true)
    const { artifacts } = await client.call('artifact.list', { runId })
    await client.call('artifact.annotate', {
      artifactId: artifacts.at(-1)!.id,
      anchor: { type: 'frame', frameIndex: 0 },
      comment: decision
    })
    const { gates } = await client.call('gate.list', { runId, status: 'open' })
    await client.call('gate.resolve', { gateId: gates[0]!.id, decision })
  }
  await review(run.id, 'revise')
  await review(other.id, 'approve')
  await client.call('mailbox.send', { runId: run.id, from: 'a', to: 'b', body: 'Reviewed' })
  await review(run.id, 'approve')
  const sibling = await start(a.id)
  finish(sibling.id)
  const actual = await Promise.all(resumed.map((stop) => stop()))
  const replay = await Promise.all(filters.map((filter) => subscribe({ ...filter, afterSeq })()))
  const [byRun, byWorkspace, combined, mismatch, otherWorkspace, empty] = replay
  assert.deepEqual(mismatch, [])
  assert.deepEqual(empty, [])
  assert.deepEqual(byRun, combined)
  assert.ok(byRun && byWorkspace && otherWorkspace)
  assert.ok(byWorkspace.length > byRun.length)
  assert.ok(otherWorkspace.length > 0)
  const otherSeqs = new Set(sequences(otherWorkspace))
  assert.ok(byWorkspace.every(({ seq }) => !otherSeqs.has(seq)))
  assert.ok(byRun.every(({ seq }, i) => seq > (byRun[i - 1]?.seq ?? afterSeq)))
  assert.ok(byRun.some(({ seq }, i) => seq > (byRun[i - 1]?.seq ?? afterSeq) + 1))
  assert.deepEqual(
    new Set(byRun.map(({ event }) => event.type)),
    new Set([
      'worker.event',
      'artifact.created',
      'artifact.annotated',
      'gate.opened',
      'gate.resolved',
      'mailbox.message',
      'task.status',
      'run.status'
    ])
  )
  assert.deepEqual(actual.map(sequences), replay.map(sequences))
  assert.deepEqual(actual, replay)
})

test('writes during replay follow the snapshot exactly once', { timeout: 5000 }, async (t) => {
  const { runtime, workspace, start, finish, subscribe } = await fixture(t)
  const { id: workspaceId } = await workspace('handoff')
  const { id: runId } = await start(workspaceId)
  const params = { workspaceId, afterSeq: 0 }
  const controller = new AbortController()
  const received: RuntimeEventEnvelope[] = []
  // Reenter the real handler synchronously, before it can finish sending the snapshot.
  const stream = runtime.createRpcHandlers()['events.subscribe']!(
    params,
    (envelope) => {
      received.push(envelope)
      if (received.length === 1) finish(runId)
    },
    { signal: controller.signal, connectionId: 'handoff', callerScope: 'test' }
  )
  controller.abort()
  await stream
  const replay = await subscribe(params)()
  assert.ok(replay.some(({ event }) => event.type === 'run.status'))
  assert.deepEqual(sequences(received), sequences(replay))
})

test('a failed live send detaches before nested writes drain', { timeout: 5000 }, async (t) => {
  const { runtime, subscribe } = await fixture(t)
  const { store } = runtime
  const handler = runtime.createRpcHandlers()['events.subscribe']!
  const write = (nodeId: string) => store.appendEvent({ type: 'peer.disconnected', nodeId })
  const params = { afterSeq: write('cursor').seq }
  const snapshot = write('snapshot')
  const failed = new AbortController()
  const healthy = new AbortController()
  t.after(() => {
    failed.abort()
    healthy.abort()
  })
  const error = new Error('live send failed')
  const attempted: RuntimeEventEnvelope[] = []
  const received: RuntimeEventEnvelope[] = []
  const stream = handler(
    params,
    (envelope) => {
      attempted.push(envelope)
      if (envelope.seq === snapshot.seq) write('during replay')
      if (attempted.length === 3) {
        write('nested')
        throw error
      }
    },
    { signal: failed.signal, connectionId: 'failed', callerScope: 'test' }
  )
  const result = stream.catch((reason: unknown) => reason)
  const other = handler(params, (event) => received.push(event), {
    signal: healthy.signal, connectionId: 'healthy', callerScope: 'test'
  })
  const live = write('live')
  write('later')
  assert.equal(await result, error)
  assert.equal(getEventListeners(failed.signal, 'abort').length, 0)
  healthy.abort()
  await other
  const replay = await subscribe(params)()
  assert.equal(replay.length, 5)
  assert.deepEqual(received, replay)
  assert.deepEqual(attempted, replay.filter(({ seq }) => seq <= live.seq))
})

test('abort during a live send settles before a subsequent throw', { timeout: 5000 }, async (t) => {
  const { runtime } = await fixture(t)
  const controller = new AbortController()
  let calls = 0
  const stream = runtime.createRpcHandlers()['events.subscribe']!(
    {},
    () => {
      calls++
      controller.abort()
      throw new Error('already cancelled')
    },
    { signal: controller.signal, connectionId: 'abort', callerScope: 'test' }
  )
  const event = { type: 'peer.disconnected', nodeId: 'test' } as const
  runtime.store.appendEvent(event)
  runtime.store.appendEvent(event)
  await stream
  assert.equal(calls, 1)
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0)
})
