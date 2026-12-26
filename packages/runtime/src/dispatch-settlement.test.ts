import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import type { RuntimeEventEnvelope, TaskTarget } from '@truss/protocol'
import { TrussRuntime } from './index.js'

function fixture(t: TestContext) {
  const dataDir = mkdtempSync(join(tmpdir(), 'truss-dispatch-'))
  const runtime = new TrussRuntime({ name: 'coordinator', dataDir })
  // A second connection sees only committed claims and dispatches.
  const db = new DatabaseSync(join(dataDir, 'truss.sqlite'))
  t.after(async () => {
    db.close()
    await runtime.close()
    rmSync(dataDir, { recursive: true, force: true })
  })
  const { store, orchestrator } = runtime
  const { nodeId } = runtime.identity
  const workspace = store.createWorkspace({
    name: 'dispatch', domain: 'test', nodeId, rootPath: dataDir, metadata: {}
  })
  const start = (target?: TaskTarget) => orchestrator.createAndStartRun({
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{ id: 'a', executorKind: 'test', dependsOn: [], input: {}, maxRetries: 1, target }]
  })
  const dispatches = db.prepare(
    `SELECT id, attempt, node_id, status, finished_at IS NOT NULL AS finished
     FROM dispatches ORDER BY attempt`
  )
  const rows = () => dispatches.all().map((row) => ({ ...row }))
  const live: RuntimeEventEnvelope[] = []
  store.onEvent((env) => live.push(env))
  const timeline = () => {
    const replay = store.listEvents({ afterSeq: 0 })
    assert.deepEqual(live, replay)
    return replay.map(({ event }) => {
      if (event.type === 'task.status') return [event.status, event.dispatchId]
      if (event.type === 'worker.event') return [event.event.type, event.dispatchId]
      if (event.type === 'run.status') return [event.status]
      return [event.type]
    })
  }
  return { runtime, store, orchestrator, nodeId, db, start, rows, timeline }
}

test('commits the dispatch before start and publishes synchronous success once', async (t) => {
  const { runtime, store, nodeId, start, rows, timeline } = fixture(t)
  let atStart: ReturnType<typeof rows> = []
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      atStart = rows()
      emit({ type: 'completed', summary: 'done', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  const run = start()
  await setImmediate()
  const { currentDispatchId: id, assignedNodeId } = store.getTask(run.id, 'a')
  assert.equal(assignedNodeId, nodeId)
  assert.deepEqual(timeline(), [
    ['run.created'], ['ready', undefined], ['running', id], ['completed', id],
    ['succeeded', id], ['succeeded']
  ])
  assert.deepEqual(atStart, [{ id, attempt: 1, node_id: nodeId, status: 'running', finished: 0 }])
  assert.deepEqual(rows(), [{ id, attempt: 1, node_id: nodeId, status: 'succeeded', finished: 1 }])
})

test('a late handle cannot publish or accept input for the retry', async (t) => {
  const { runtime, orchestrator, nodeId, start, rows, timeline } = fixture(t)
  const ids: string[] = []
  const inputs: string[] = []
  let complete!: () => void
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      ids.push(dispatchId)
      if (ids.length === 1) {
        emit({ type: 'failed', code: 'RETRY', message: 'again', ts: Date.now() })
        // Return the first handle only after the retry has installed its own.
        await setImmediate()
      } else {
        emit({ type: 'question', questionId: 'q', prompt: 'Continue?', ts: Date.now() })
        complete = () => emit({ type: 'completed', summary: 'done', ts: Date.now() })
      }
      return {
        dispatchId,
        async sendInput() { inputs.push(dispatchId) },
        async cancel() {}
      }
    }
  })
  const run = start()
  await setImmediate()
  const [first, second] = ids
  assert.equal(ids.length, 2)
  assert.notEqual(first, second)
  await orchestrator.sendTaskInput(run.id, 'a', { text: 'hello' })
  assert.deepEqual(inputs, [second])
  complete()
  await setImmediate()
  assert.deepEqual(timeline(), [
    ['run.created'], ['ready', undefined], ['running', first], ['failed', first],
    ['ready', first], ['running', second], ['question', second], ['paused_question', second],
    ['running', second], ['completed', second], ['succeeded', second], ['succeeded']
  ])
  assert.deepEqual(rows(), [
    { id: first, attempt: 1, node_id: nodeId, status: 'failed', finished: 1 },
    { id: second, attempt: 2, node_id: nodeId, status: 'succeeded', finished: 1 }
  ])
})

test('a start exception settles the claimed attempt even without a handle', async (t) => {
  const { runtime, store, nodeId, start, rows } = fixture(t)
  runtime.registerExecutor({
    kind: 'test',
    start() { throw new Error('cannot start') }
  })
  const run = start()
  await setImmediate()
  const task = store.getTask(run.id, 'a')
  assert.equal(task.error, 'cannot start')
  assert.equal(store.getRun(run.id).status, 'failed')
  assert.deepEqual(rows(), [
    { id: task.currentDispatchId, attempt: 1, node_id: nodeId, status: 'failed', finished: 1 }
  ])
})

test('a terminal worker event wins over a late start rejection', async (t) => {
  const { runtime, store, start, rows } = fixture(t)
  runtime.registerExecutor({
    kind: 'test',
    async start({ emit }) {
      emit({ type: 'completed', summary: 'done', ts: Date.now() })
      emit({ type: 'failed', code: 'LATE', message: 'ignore', ts: Date.now() })
      throw new Error('late')
    }
  })
  const run = start()
  await setImmediate()
  assert.equal(store.getTask(run.id, 'a').status, 'succeeded')
  assert.equal(rows().length, 1)
  assert.equal(rows()[0]?.status, 'succeeded')
})

test('a blocked hook holds no write lock and a hook failure settles without placement', async (t) => {
  const { runtime, store, start, db, rows } = fixture(t)
  runtime.registerPlugin({
    id: 'delay',
    version: '1',
    hooks: {
      async beforeDispatch() {
        await setImmediate()
        throw new Error('hook failed')
      }
    }
  })
  const run = start()
  const id = store.getTask(run.id, 'a').currentDispatchId
  db.exec('BEGIN IMMEDIATE; ROLLBACK')
  const pending = rows()
  await setImmediate()
  assert.deepEqual(pending, [{ id, attempt: 1, node_id: '', status: 'running', finished: 0 }])
  assert.deepEqual(rows(), [{ id, attempt: 1, node_id: '', status: 'failed', finished: 1 }])
  assert.equal(store.getTask(run.id, 'a').error, 'hook failed')
})

test('an insert failure rolls back the claim before any worker starts', async (t) => {
  const { runtime, store, db, start, rows } = fixture(t)
  db.exec(`CREATE TRIGGER reject_dispatch BEFORE INSERT ON dispatches
           BEGIN SELECT RAISE(ABORT, 'dispatch insert failed'); END`)
  let starts = 0
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId }) {
      starts++
      return { dispatchId, async cancel() {} }
    }
  })
  const run = start()
  await setImmediate()
  assert.equal(starts, 0)
  const task = store.getTask(run.id, 'a')
  assert.equal(task.attempts, 0)
  assert.equal(task.status, 'ready')
  assert.equal(task.currentDispatchId, null)
  assert.deepEqual(rows(), [])
})

test('places named and capability-based dispatches on the actual peer', { timeout: 5000 }, async (t) => {
  const { runtime, store, start, rows } = fixture(t)
  const peer = new TrussRuntime({ name: 'worker', capabilities: ['gpu'] })
  t.after(() => peer.close())
  peer.registerExecutor({
    kind: 'test',
    async start({ emit, dispatchId }) {
      emit({ type: 'completed', summary: 'done', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  const server = await peer.listen({ token: 'test', ws: { host: '127.0.0.1', port: 0 } })
  await runtime.federation.connectPeer({
    name: 'alias', url: `ws://127.0.0.1:${server.wsPort}`, token: 'test'
  })
  for (const target of [{ node: 'alias' }, { requiredCapabilities: ['gpu'] }]) {
    const run = start(target)
    const { currentDispatchId: id, assignedNodeId } = run.tasks[0]!
    assert.equal(assignedNodeId, peer.identity.nodeId)
    assert.equal(rows().find((row) => row.id === id)?.node_id, assignedNodeId)
    await new Promise<void>((resolve) => {
      const off = store.onEvent(({ event }) => {
        if (event.type !== 'run.status' || event.runId !== run.id) return
        off()
        resolve()
      })
    })
    assert.equal(rows().find((row) => row.id === id)?.status, 'succeeded')
  }
})
