import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import type { RuntimeEventEnvelope, TaskTarget } from '@truss/protocol'
import { TrussOrchestrator } from '@truss/orchestrator'
import { TrussRpcClient } from '@truss/transport'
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
  const start = (target?: TaskTarget, owner = orchestrator) => owner.createAndStartRun({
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
  return { runtime, store, orchestrator, workspace, nodeId, db, start, rows, timeline }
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

for (const mode of ['explicit', 'implicit', 'reused ID', 'reentrant', 'nested listener']) {
  test(`pending input cannot resume a newer question (${mode})`, { timeout: 5000 }, async (t) => {
    const { runtime, store, orchestrator, start, timeline } = fixture(t)
    const nextId = mode === 'reused ID' ? 'q1' : 'q2'
    let askNext!: () => void
    let release!: () => void
    const pending = new Promise<void>((resolve) => { release = resolve })
    const inputs: (string | undefined)[] = []
    runtime.registerExecutor({
      kind: 'test',
      async start({ dispatchId, emit }) {
        const ask = (questionId: string) => emit({ type: 'question', questionId, prompt: 'Continue?', ts: 1 })
        ask('q1')
        askNext = () => ask(nextId)
        return {
          dispatchId,
          async sendInput(message) {
            inputs.push(message.replyToQuestionId)
            if (inputs.length === 1) {
              if (mode === 'reentrant') askNext()
              await pending
            }
          },
          async cancel() {}
        }
      }
    })
    const run = start()
    await setImmediate()
    const task = () => store.getTask(run.id, 'a')
    const dispatch = task().currentDispatchId
    const answer = (replyToQuestionId?: string) =>
      orchestrator.sendTaskInput(run.id, 'a', { text: 'yes', replyToQuestionId })
    const firstId = mode === 'implicit' ? undefined : 'q1'
    if (mode === 'nested listener') {
      let nested = false
      store.onEvent(({ event }) => {
        if (!nested && event.type === 'worker.event' && event.event.type === 'question') {
          nested = true
          askNext()
        }
      })
    }
    const delivery = answer(firstId)
    if (mode !== 'reentrant') askNext()
    const paused = timeline()
    assert.deepEqual(paused.slice(-2), [['question', dispatch], ['paused_question', dispatch]])
    release()
    assert.deepEqual(await delivery, { delivered: true })
    assert.equal(task().status, 'paused_question')
    assert.deepEqual(timeline(), paused)

    if (mode === 'explicit') {
      assert.deepEqual(await answer('q1'), { delivered: true })
      assert.deepEqual(timeline(), paused)
    }
    const secondId = mode === 'implicit' ? undefined : nextId
    assert.deepEqual(await answer(secondId), { delivered: true })
    assert.deepEqual(inputs, mode === 'explicit' ? ['q1', 'q1', 'q2'] : [firstId, secondId])
    assert.equal(task().status, 'running')
    assert.deepEqual(timeline(), [...paused, ['running', dispatch]])
  })
}

for (const fault of ['ABORT', 'IGNORE', 'nested ABORT', 'nested IGNORE', 'listener']) {
  test(`only a committed question supersedes the previous pause (${fault})`, { timeout: 5000 }, async (t) => {
    const { runtime, store, orchestrator, start, db, timeline } = fixture(t)
    const nested = fault.startsWith('nested')
    const committed = fault === 'listener'
    let askNext!: () => void
    if (!committed) {
      const action = fault.endsWith('IGNORE') ? 'IGNORE' : "ABORT, 'question failed'"
      db.exec(`CREATE TRIGGER block_question BEFORE INSERT ON events
        WHEN json_extract(NEW.payload_json, '$.event.questionId') = 'q2'
        BEGIN SELECT RAISE(${action}); END`)
    }
    store.onEvent(({ event }) => {
      if (event.type !== 'worker.event' || event.event.type !== 'question') return
      if (nested && event.event.questionId === 'q1') askNext()
      if (committed && event.event.questionId === 'q2') throw new Error('listener failed')
    })
    runtime.registerExecutor({
      kind: 'test',
      async start({ dispatchId, emit }) {
        askNext = () => emit({ type: 'question', questionId: 'q2', prompt: 'Second?', ts: 1 })
        emit({ type: 'question', questionId: 'q1', prompt: 'First?', ts: 1 })
        return { dispatchId, async sendInput() {}, async cancel() {} }
      }
    })
    const run = start()
    await setImmediate()
    const task = () => store.getTask(run.id, 'a')
    const dispatch = task().currentDispatchId
    const answer = (replyToQuestionId: string) =>
      orchestrator.sendTaskInput(run.id, 'a', { text: 'yes', replyToQuestionId })
    if (!nested) askNext()
    const paused = timeline()
    assert.equal(task().status, 'paused_question')
    assert.deepEqual(paused.slice(3), [
      ['question', dispatch], ['paused_question', dispatch], ...(committed ? [['question', dispatch]] : [])
    ])
    await answer('q1')
    if (committed) {
      assert.equal(task().status, 'paused_question')
      assert.deepEqual(timeline(), paused)
      await answer('q2')
    }
    assert.equal(task().status, 'running')
    assert.deepEqual(timeline(), [...paused, ['running', dispatch]])
  })
}

for (const outcome of ['cancel', 'complete', 'retry', 'retry with input error']) {
  test(`pending input cannot resume a settled dispatch after ${outcome}`, async (t) => {
    const { runtime, store, orchestrator, start, rows, timeline } = fixture(t)
    let release!: () => void
    let rejectInput!: (error: Error) => void
    const pending = new Promise<void>((resolve, reject) => {
      release = resolve
      rejectInput = reject
    })
    const inputs: string[] = []
    let complete!: () => void
    let fail!: () => void
    runtime.registerExecutor({
      kind: 'test',
      async start({ dispatchId, emit }) {
        complete = () => emit({ type: 'completed', summary: 'done', ts: Date.now() })
        fail = () => emit({ type: 'failed', code: 'RETRY', message: 'again', ts: Date.now() })
        emit({ type: 'question', questionId: 'q', prompt: 'Continue?', ts: Date.now() })
        return {
          dispatchId,
          async sendInput() {
            inputs.push(dispatchId)
            if (inputs.length === 1) await pending
          },
          async cancel() {}
        }
      }
    })
    const run = start()
    await setImmediate()
    const task = () => store.getTask(run.id, 'a')
    const answer = () => orchestrator.sendTaskInput(run.id, 'a', { text: 'yes' })
    const first = task().currentDispatchId
    const lateComplete = complete
    const delivery = answer()
    assert.deepEqual(inputs, [first])
    if (outcome === 'cancel') await orchestrator.cancelRun(run.id)
    else if (outcome === 'complete') complete()
    else fail()
    await setImmediate()

    const settled = store.getRun(run.id)
    const dispatches = rows()
    const events = timeline()
    const retry = outcome.startsWith('retry')
    assert.equal(task().status, retry ? 'paused_question' : outcome === 'cancel' ? 'cancelled' : 'succeeded')
    if (outcome === 'retry with input error') {
      rejectInput(new Error('input failed'))
      await assert.rejects(delivery, /input failed/)
    } else {
      release()
      assert.deepEqual(await delivery, { delivered: true })
    }
    lateComplete()
    await setImmediate()
    assert.deepEqual(store.getRun(run.id), settled)
    assert.deepEqual(rows(), dispatches)
    assert.deepEqual(timeline(), events)

    if (retry) {
      const second = task().currentDispatchId
      assert.notEqual(second, first)
      assert.deepEqual(await answer(), { delivered: true })
      assert.deepEqual(inputs, [first, second])
      assert.equal(task().status, 'running')
      assert.deepEqual(timeline(), [...events, ['running', second]])
      complete()
      await setImmediate()
      assert.equal(store.getRun(run.id).status, 'succeeded')
    }
  })
}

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
  assert.equal(task.status, 'failed')
  assert.match(task.error ?? '', /dispatch insert failed/)
  assert.equal(store.getRun(run.id).status, 'failed')
  assert.equal(store.listEvents({ runId: run.id }).at(-1)?.event.type, 'run.status')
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

test('cancellation on running prevents local and both peer launches', async (t) => {
  const { runtime, store, start, orchestrator, rows } = fixture(t)
  const peer = new TrussRuntime({ name: 'worker', capabilities: ['gpu'] })
  t.after(() => peer.close())
  const starts: string[] = []
  const executor = {
    kind: 'test',
    async start({ dispatchId }: { dispatchId: string }) {
      starts.push(dispatchId)
      return { dispatchId, async cancel() {} }
    }
  }
  runtime.registerExecutor(executor)
  peer.registerExecutor(executor)
  const server = await peer.listen({ token: 'test', ws: { host: '127.0.0.1', port: 0 } })
  await runtime.federation.connectPeer({
    name: 'alias', url: `ws://127.0.0.1:${server.wsPort}`, token: 'test'
  })
  const remote = t.mock.method(runtime.federation, 'dispatchOnPeer')
  let nested = false
  store.onEvent(({ event }) => {
    if (event.type === 'task.status' && event.status === 'running') {
      if (!nested) {
        nested = true
        start({ node: 'local' })
      }
      void orchestrator.cancelRun(event.runId)
    }
  })
  for (const target of [{ node: 'local' }, { node: 'alias' }, { requiredCapabilities: ['gpu'] }]) {
    const run = start(target)
    assert.equal(run.status, 'cancelled')
  }
  await setImmediate()
  assert.deepEqual([starts.length, remote.mock.callCount()], [0, 0])
  assert.deepEqual(rows().map((row) => [row.status, row.finished]), Array(4).fill(['cancelled', 1]))
})

test('repeated cancellation releases a remote handle once while cleanup is pending', { timeout: 5000 }, async (t) => {
  const { runtime, store, start, orchestrator } = fixture(t)
  const peer = new TrussRuntime({ name: 'worker' })
  let release!: () => void
  const pending = new Promise<void>(resolve => { release = resolve })
  t.after(async () => {
    release()
    await peer.close()
  })
  let cancellations = 0
  peer.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      emit({ type: 'question', questionId: 'q', prompt: 'Continue?', ts: Date.now() })
      return {
        dispatchId,
        async cancel() {
          cancellations++
          await pending
        }
      }
    }
  })
  const server = await peer.listen({ token: 'test', ws: { host: '127.0.0.1', port: 0 } })
  await runtime.federation.connectPeer({
    name: 'alias', url: `ws://127.0.0.1:${server.wsPort}`, token: 'test'
  })
  let pause!: () => void
  const paused = new Promise<void>(resolve => { pause = resolve })
  store.onEvent(({ event }) => {
    if (event.type === 'task.status' && event.status === 'paused_question') pause()
  })
  const run = start({ node: 'alias' })
  await paused
  const first = orchestrator.cancelRun(run.id)
  const second = await orchestrator.cancelRun(run.id)
  assert.equal(second.status, 'cancelled')
  await setImmediate()
  release()
  assert.deepEqual(await first, second)
  assert.equal(cancellations, 1)
})

test('cancellation commits the whole run before listeners and handle cleanup', async (t) => {
  const { runtime, store, orchestrator, workspace, rows, timeline, db } = fixture(t)
  const starts: string[] = []
  const cleanup: string[] = []
  let late!: () => void
  runtime.registerExecutor({
    kind: 'test',
    async start({ taskId, dispatchId, emit }) {
      starts.push(taskId)
      if (taskId === 'x') late = () => {
        const ts = Date.now()
        emit({ type: 'artifact', artifact: { kind: 'file', uri: 'late', mimeType: 'text/plain', metadata: {} }, ts })
        emit({ type: 'question', questionId: 'late', prompt: 'late', ts })
        emit({ type: 'completed', summary: 'late', ts })
      }
      return {
        dispatchId,
        async cancel() {
          cleanup.push(taskId)
          emit({ type: 'failed', code: 'RETRY', message: 'late', ts: Date.now() })
          throw new Error('cleanup failed')
        }
      }
    }
  })
  const run = orchestrator.createAndStartRun({
    workspaceId: workspace.id, metadata: {},
    tasks: ['a', 'x', 'b'].map(id => ({
      id, dependsOn: id === 'b' ? ['x'] : [], executorKind: 'test', input: {}, maxRetries: 1
    }))
  })
  await setImmediate()
  const before = timeline()
  const snapshot = store.getRun(run.id)
  db.exec(`CREATE TRIGGER fault BEFORE INSERT ON events
    WHEN json_extract(NEW.payload_json, '$.type') = 'run.status' BEGIN SELECT RAISE(IGNORE); END`)
  await assert.rejects(orchestrator.cancelRun(run.id), /Cannot record run.status/)
  assert.deepEqual(store.getRun(run.id), snapshot)
  assert.deepEqual(rows().map(row => row.status), ['running', 'running'])
  assert.deepEqual(timeline(), before)
  assert.deepEqual(cleanup, [])
  db.exec('DROP TRIGGER fault')
  let observed
  store.onEvent(({ event }) => {
    if (event.type !== 'task.status' || event.status !== 'cancelled' || event.taskId !== 'a') return
    observed = db.prepare('SELECT status FROM runs').get()?.status
    late()
    void orchestrator.cancelRun(run.id, 'nested')
  })
  const cancelled = await orchestrator.cancelRun(run.id, 'first')
  assert.equal(observed, 'cancelled')
  assert.deepEqual(await orchestrator.cancelRun(run.id), cancelled)
  assert.deepEqual(cancelled.tasks.map(task => task.error), ['first', 'first', 'first'])
  assert.deepEqual(starts, ['a', 'x'])
  assert.deepEqual(cleanup, ['a', 'x'])
  assert.deepEqual(timeline().slice(before.length), [
    ...snapshot.tasks.map(task => ['cancelled', task.currentDispatchId ?? undefined]), ['cancelled']
  ])
})

test('a cancellation listener error cannot strand a committed handle', async (t) => {
  const { runtime, store, orchestrator, start } = fixture(t)
  let cancellations = 0
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId }) {
      return { dispatchId, async cancel() { cancellations++ } }
    }
  })
  const run = start()
  await setImmediate()
  store.onEvent(({ event }) => {
    if (event.type === 'run.status') throw new Error('listener failed')
  })
  await assert.rejects(orchestrator.cancelRun(run.id), /listener failed/)
  assert.equal((await orchestrator.cancelRun(run.id)).status, 'cancelled')
  assert.equal(cancellations, 1)
})

test('cancellation during ready publication stops the remaining promotions', async (t) => {
  const { store, orchestrator, workspace } = fixture(t)
  store.onEvent(({ event }) => {
    if (event.type === 'task.status' && event.status === 'ready') void orchestrator.cancelRun(event.runId)
  })
  const run = orchestrator.createAndStartRun({
    workspaceId: workspace.id, metadata: {},
    tasks: ['a', 'b'].map(id => ({ id, dependsOn: [], executorKind: 'test', input: {}, maxRetries: 0 }))
  })
  assert.deepEqual(run.tasks.map(task => task.status), ['cancelled', 'cancelled'])
})

test('cancelling from a worker question prevents a stale pause', async (t) => {
  const { runtime, store, orchestrator, start } = fixture(t)
  store.onEvent(({ event }) => {
    if (event.type === 'worker.event') void orchestrator.cancelRun(event.runId)
  })
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      emit({ type: 'question', questionId: 'q', prompt: 'Continue?', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  const run = start()
  await setImmediate()
  assert.equal(store.getTask(run.id, 'a').status, 'cancelled')
})

test('cancellation closes an unplaced attempt before a blocked hook rejects', async (t) => {
  const { runtime, start, orchestrator, rows } = fixture(t)
  runtime.registerPlugin({
    id: 'blocked', version: '1',
    hooks: {
      async beforeDispatch() {
        await setImmediate()
        throw new Error('late')
      }
    }
  })
  const run = start()
  await orchestrator.cancelRun(run.id)
  const atCancel = rows()
  await setImmediate()
  assert.deepEqual(rows(), atCancel)
  assert.equal(atCancel[0]?.status, 'cancelled')
  assert.equal(atCancel[0]?.finished, 1)
})

test('a cancelled legacy runner releases its late handle and ignores its first callback', async (t) => {
  const { store, start, timeline, rows } = fixture(t)
  let late!: () => void
  let releases = 0
  const legacy = new TrussOrchestrator(store, {
    async startDispatch({ dispatchId }, emit) {
      late = () => emit({ type: 'completed', summary: 'late', ts: Date.now() }, 'custom')
      await setImmediate()
      return { nodeId: 'custom', handle: { dispatchId, async cancel() { releases++ } } }
    }
  })
  const run = start(undefined, legacy)
  await legacy.cancelRun(run.id)
  late()
  await setImmediate()
  late()
  assert.equal(releases, 1)
  assert.equal(rows()[0]?.status, 'cancelled')
  assert.deepEqual(timeline(), [
    ['run.created'], ['ready', undefined], ['cancelled', run.tasks[0]!.currentDispatchId], ['cancelled']
  ])
})

test('an ignored claim fails without creating an attempt', async (t) => {
  const { store, db, start, rows } = fixture(t)
  db.exec(`CREATE TRIGGER skip BEFORE UPDATE OF status ON tasks WHEN NEW.status = 'running'
           BEGIN SELECT RAISE(IGNORE); END`)
  const run = start()
  await setImmediate()
  assert.equal(store.getRun(run.id).status, 'failed')
  assert.equal(store.getTask(run.id, 'a').attempts, 0)
  assert.deepEqual(rows(), [])
})

test('a competing writer cannot strand a lone task after claim rollback', async (t) => {
  const { store, db, start, rows } = fixture(t)
  store.onEvent(({ event }) => {
    if (event.type === 'task.status' && event.status === 'ready') db.exec('BEGIN IMMEDIATE')
  })
  const run = start()
  db.exec('ROLLBACK')
  await setImmediate()
  assert.equal(store.getRun(run.id).status, 'failed')
  assert.match(store.getTask(run.id, 'a').error ?? '', /locked/)
  assert.deepEqual(rows(), [])
})

for (const [mode, trigger, action] of [
  ['throw', 'UPDATE OF status ON dispatches', "ABORT, 'finish fault'"],
  ['complete', 'UPDATE OF status ON dispatches', 'IGNORE'],
  ['retry', 'UPDATE OF status ON dispatches', 'IGNORE'],
  ['complete', "INSERT ON events WHEN json_extract(NEW.payload_json, '$.status') = 'succeeded'", 'IGNORE'],
  ['complete', "UPDATE OF status ON tasks WHEN NEW.status = 'succeeded'", "ABORT, 'task fault'"]
] as const) {
  test(`rolls back ${mode} settlement on ${trigger} (${action})`, async (t) => {
    const { runtime, store, db, start, rows } = fixture(t)
    db.exec(`CREATE TRIGGER fault BEFORE ${trigger} BEGIN SELECT RAISE(${action}); END`)
    let starts = 0
    runtime.registerExecutor({
      kind: 'test',
      async start({ dispatchId, emit }) {
        starts++
        if (mode === 'throw') throw new Error('start failed')
        if (mode === 'retry') {
          emit({ type: 'failed', code: 'RETRY', message: 'again', ts: Date.now() })
        } else {
          emit({ type: 'completed', summary: 'done', ts: Date.now() })
        }
        return { dispatchId, async cancel() {} }
      }
    })
    const run = start()
    await setImmediate()
    const task = store.getTask(run.id, 'a')
    assert.equal(starts, 1)
    assert.equal(store.getRun(run.id).status, 'running')
    assert.equal(task.status, 'running')
    assert.match(task.error ?? '', /Cannot settle/)
    assert.deepEqual(rows().map((row) => [row.status, row.finished]), [['running', 0]])
    assert.ok(!store.listEvents({ runId: run.id }).some(({ event }) =>
      event.type === 'run.status' || (event.type === 'task.status' && event.status === 'succeeded')
    ))
  })
}

test('a reentrant completion preserves the review batch over WebSocket', { timeout: 5000 }, async (t) => {
  const { runtime, store, workspace, orchestrator, timeline } = fixture(t)
  const finish = new Map<string, () => void>()
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId, taskId, emit }) {
      finish.set(taskId, () => emit({ type: 'completed', summary: 'ok', ts: Date.now() }))
      return { dispatchId, async cancel() {} }
    }
  })
  const { id: runId } = orchestrator.createAndStartRun({
    workspaceId: workspace.id,
    metadata: {},
    tasks: ['a', 'b'].map((id) => ({
      id, executorKind: 'test', dependsOn: [], input: {}, maxRetries: 0, gateAfter: id === 'a'
    }))
  })
  const server = await runtime.listen({ token: 'test', ws: { host: '127.0.0.1', port: 0 } })
  const client = new TrussRpcClient({ endpoint: `ws://127.0.0.1:${server.wsPort}`, token: 'test' })
  const live: RuntimeEventEnvelope[] = []
  const controller = new AbortController()
  try {
    for await (const env of client.subscribe(
      'events.subscribe', { runId, afterSeq: 0 }, { signal: controller.signal }
    )) {
      live.push(env)
      if (env.seq === 5) {
        // Replay has reached both starts. The next events must arrive live.
        store.onEvent(({ event }) => {
          if (event.type === 'task.status' && event.status === 'review_gate') finish.get('b')!()
        })
        finish.get('a')!()
      }
      if (env.seq === 10) controller.abort()
    }
    assert.deepEqual(live.slice(6).map(({ seq, event }) => [seq, event.type]), [
      [7, 'task.status'], [8, 'gate.opened'], [9, 'worker.event'], [10, 'task.status']
    ])
    assert.deepEqual(live, store.listEvents({ runId }))
    timeline()
  } finally {
    controller.abort()
    await client.close()
  }
})

for (const trigger of [
  "INSERT ON events WHEN json_extract(NEW.payload_json, '$.type') = 'run.status'",
  'UPDATE OF status ON runs'
]) {
  test(`startup failure rolls back run convergence on ignored ${trigger}`, async (t) => {
    const { runtime, store, db, start, timeline } = fixture(t)
    db.exec(`CREATE TRIGGER fault BEFORE ${trigger} BEGIN SELECT RAISE(IGNORE); END`)
    runtime.registerExecutor({ kind: 'test', start() { throw new Error('cannot start') } })
    const run = start()
    await setImmediate()
    assert.equal(store.getTask(run.id, 'a').status, 'failed')
    assert.equal(store.getRun(run.id).status, 'running')
    assert.ok(!store.listEvents({ runId: run.id }).some(({ event }) => event.type === 'run.status'))
    timeline()
  })
}

for (const fault of ['finish', 'diagnostic', 'worker.event', 'cancellation']) {
  test(`a terminal worker rejects fresh input after a failed ${fault} write`, async (t) => {
    const { runtime, orchestrator, store, db, start, rows } = fixture(t)
    let finish!: () => void
    let inputs = 0
    runtime.registerExecutor({
      kind: 'test',
      async start({ dispatchId, emit }) {
        emit({ type: 'question', questionId: 'q', prompt: 'Continue?', ts: Date.now() })
        finish = () => emit({ type: 'completed', summary: 'done', ts: Date.now() })
        return { dispatchId, async sendInput() { inputs++ }, async cancel() {} }
      }
    })
    const run = start()
    await setImmediate()
    const trigger = fault === 'worker.event'
      ? "INSERT ON events WHEN json_extract(NEW.payload_json, '$.type') = 'worker.event'"
      : 'UPDATE OF status ON dispatches'
    db.exec(`CREATE TRIGGER fault BEFORE ${trigger} BEGIN SELECT RAISE(IGNORE); END`)
    if (fault === 'diagnostic') {
      db.exec('CREATE TRIGGER diag BEFORE UPDATE OF error ON tasks BEGIN SELECT RAISE(IGNORE); END')
    }
    if (fault === 'cancellation') await assert.rejects(orchestrator.cancelRun(run.id), /Cannot finish dispatch/)
    finish()
    await setImmediate()
    const task = store.getTask(run.id, 'a')
    assert.equal(task.status, 'paused_question')
    if (fault === 'worker.event') assert.match(task.error ?? '', /worker.event/)
    if (fault === 'diagnostic') {
      assert.throws(() => store.recordSettlementError(task.currentDispatchId!, 'test'), /ignored/)
    }
    const events = store.listEvents({ runId: run.id })
    db.exec('DROP TRIGGER fault; DROP TRIGGER IF EXISTS diag')
    finish()
    await assert.rejects(orchestrator.sendTaskInput(run.id, 'a', { text: 'late' }), /does not accept input/)
    assert.equal(inputs, 0)
    assert.deepEqual(store.getTask(run.id, 'a'), task)
    assert.deepEqual(store.listEvents({ runId: run.id }), events)
    assert.equal((await orchestrator.cancelRun(run.id)).status, 'cancelled')
    assert.equal(rows()[0]?.status, 'cancelled')
  })
}

test('an ignored diagnostic is a write failure only while the claim is eligible', (t) => {
  const { store, workspace, db } = fixture(t)
  const run = store.createRun({
    workspaceId: workspace.id, metadata: {},
    tasks: [{ id: 'a', executorKind: 'test', dependsOn: [], input: {}, maxRetries: 0 }]
  })
  const task = store.updateTask(run.id, 'a', { status: 'ready' })
  db.exec(`CREATE TRIGGER fault BEFORE UPDATE OF status ON tasks WHEN OLD.status = 'ready'
           BEGIN SELECT RAISE(IGNORE); END`)
  const fail = () => store.failReadyTask(workspace.id, task, 'cannot claim')
  assert.throws(fail, /ignored/)
  store.updateRunStatus(run.id, 'cancelled')
  assert.equal(fail(), false)
})
