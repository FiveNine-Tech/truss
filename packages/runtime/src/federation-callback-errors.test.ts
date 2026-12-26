import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import type { WorkerEvent } from '@truss/protocol'
import { TrussRpcClient } from '@truss/transport'
import { TrussRuntime } from './index.js'

const COORDINATOR_TOKEN = 'synthetic-callback-coordinator'
const WORKER_TOKEN = 'synthetic-callback-worker'

type Mode = 'success' | 'failed' | 'end' | 'error' | 'late'

interface DispatchRow {
  id: string
  attempt: number
  node_id: string
  status: string
  finished: number
}

interface Loopback {
  root: string
  client: TrussRpcClient
  coordinator: TrussRuntime
  worker: TrussRuntime
  workerId: string
  workspaceId: string
  starts(): number
  effects(): string[]
  dispatches(runId: string): DispatchRow[]
  restartCoordinator(): Promise<void>
  close(): Promise<void>
}

function waitFor(check: () => boolean, label: string, timeoutMs = 4000): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = performance.now() + timeoutMs
    const tick = (): void => {
      let ready = false
      try { ready = check() } catch (error) { reject(error); return }
      if (ready) { resolve(); return }
      if (performance.now() >= deadline) { reject(new Error(`Timed out waiting for ${label}`)); return }
      setTimeout(tick, 5)
    }
    tick()
  })
}

function captureUnhandled(t: TestContext): unknown[] {
  const seen: unknown[] = []
  const listener = (reason: unknown): void => { seen.push(reason) }
  process.on('unhandledRejection', listener)
  t.after(() => process.off('unhandledRejection', listener))
  return seen
}

function readEffects(file: string): string[] {
  try {
    return readFileSync(file, 'utf8').split('\n').filter(Boolean)
  } catch {
    return []
  }
}

async function openLoopback(mode: Mode): Promise<Loopback> {
  const root = mkdtempSync(join(realpathSync(tmpdir()), 'truss-callback-'))
  const coordinatorDir = join(root, 'coordinator')
  const workerDir = join(root, 'worker')
  mkdirSync(coordinatorDir)
  mkdirSync(workerDir)
  const effectsFile = join(root, 'effects.log')
  let starts = 0
  const recordEffect = (dispatchId: string): void => {
    appendFileSync(effectsFile, `${dispatchId}\n`)
  }

  const worker = new TrussRuntime({ name: 'probe-worker', dataDir: workerDir })
  if (mode === 'end' || mode === 'late') {
    const handlers = worker.createRpcHandlers()
    const dispatch: NonNullable<typeof handlers['federation.dispatch']> = async (params, emit) => {
      starts++
      recordEffect(params.dispatchId)
      emit({ type: 'progress', percent: 50, stage: 'written', ts: Date.now() })
      if (mode === 'late') {
        emit({ type: 'completed', summary: 'done', ts: Date.now() })
        emit({ type: 'progress', percent: 90, stage: 'late', ts: Date.now() })
        emit({ type: 'failed', code: 'LATE', message: 'late failure', retryable: true, ts: Date.now() })
      }
    }
    worker.createRpcHandlers = () => ({ ...handlers, 'federation.dispatch': dispatch })
    worker.registerExecutor({
      kind: 'probe.worker',
      async start() { throw new Error('End handler must bypass the local executor') }
    })
  } else {
    worker.registerExecutor({
      kind: 'probe.worker',
      async start(ctx) {
        starts++
        if (mode === 'error') {
          recordEffect(ctx.dispatchId)
          throw new Error('after write')
        }
        let release!: () => void
        const hold = new Promise<void>((resolve) => { release = resolve })
        void (async () => {
          try {
            await delay(5)
            recordEffect(ctx.dispatchId)
            ctx.emit({ type: 'progress', percent: 50, stage: 'written', ts: Date.now() })
            if (mode === 'success') {
              ctx.emit({ type: 'completed', summary: 'done', ts: Date.now() })
            } else {
              ctx.emit({
                type: 'failed', code: 'EXPLICIT', message: 'explicit terminal failure',
                retryable: true, ts: Date.now()
              })
            }
          } catch {
            // Cancellation can interrupt the background work.
          }
        })()
        return { dispatchId: ctx.dispatchId, async sendInput() {}, async cancel() { release() } }
      }
    })
  }
  const workerServer = await worker.listen({
    token: WORKER_TOKEN,
    ws: { host: '127.0.0.1', port: 0 }
  })
  const workerId = worker.identity.nodeId

  const openCoordinator = async () => {
    const coordinator = new TrussRuntime({ name: 'probe-coordinator', dataDir: coordinatorDir })
    const server = await coordinator.listen({
      token: COORDINATOR_TOKEN,
      ws: { host: '127.0.0.1', port: 0 }
    })
    const client = new TrussRpcClient({
      endpoint: `ws://127.0.0.1:${server.wsPort}`,
      token: COORDINATOR_TOKEN
    })
    await client.connect()
    return { coordinator, client }
  }
  let { coordinator, client } = await openCoordinator()
  const connectPeer = async (): Promise<void> => {
    const peer = await client.call('node.peers.connect', {
      name: 'worker',
      url: `ws://127.0.0.1:${workerServer.wsPort}`,
      token: WORKER_TOKEN,
      expectedFingerprint: worker.getNodeInfo().fingerprint
    })
    assert.equal(peer.nodeId, workerId)
  }
  await connectPeer()
  const workspace = await client.call('workspace.create', {
    name: 'callback', domain: 'probe', rootPath: root, metadata: {}
  })

  const loop: Loopback = {
    root,
    get client() { return client },
    get coordinator() { return coordinator },
    worker,
    workerId,
    workspaceId: workspace.id,
    starts: () => starts,
    effects: () => readEffects(effectsFile),
    dispatches(runId: string) {
      const db = new DatabaseSync(join(coordinatorDir, 'truss.sqlite'))
      try {
        return db.prepare(
          `SELECT id, attempt, node_id, status, finished_at IS NOT NULL AS finished
           FROM dispatches WHERE run_id = ? ORDER BY attempt`
        ).all(runId).map((row) => ({
          id: String(row.id),
          attempt: Number(row.attempt),
          node_id: String(row.node_id),
          status: String(row.status),
          finished: Number(row.finished)
        }))
      } finally {
        db.close()
      }
    },
    async restartCoordinator() {
      await client.close().catch(() => {})
      await coordinator.close()
      ;({ coordinator, client } = await openCoordinator())
      await connectPeer()
    },
    async close() {
      await client.close().catch(() => {})
      await coordinator.close().catch(() => {})
      await worker.close().catch(() => {})
      rmSync(root, { recursive: true, force: true })
    }
  }
  return loop
}

async function submitRun(loop: Loopback, maxRetries = 2): Promise<string> {
  const run = await loop.client.call('run.submit', {
    submissionKey: 'callback-key',
    workspaceId: loop.workspaceId,
    metadata: { probe: true },
    tasks: [{
      id: 'work',
      executorKind: 'probe.worker',
      dependsOn: [],
      target: { node: loop.workerId },
      input: {},
      maxRetries
    }]
  })
  return run.id
}

function wrapDispatch(
  loop: Loopback,
  intercept: (
    event: WorkerEvent,
    nodeId: string,
    next: (event: WorkerEvent, nodeId: string) => void
  ) => void
): void {
  const original = loop.coordinator.federation.dispatchOnPeer.bind(loop.coordinator.federation)
  loop.coordinator.federation.dispatchOnPeer = (peer, params, onEvent) =>
    original(peer, params, (event, nodeId) => intercept(event, nodeId, (nextEvent, nextNode) =>
      onEvent(nextEvent, nextNode)))
}

function assertSingleAttempt(loop: Loopback, runId: string, status: string): void {
  const task = loop.coordinator.store.getTask(runId, 'work')
  assert.equal(task.attempts, 1)
  assert.equal(task.assignedNodeId, loop.workerId)
  assert.ok(task.currentDispatchId)
  const rows = loop.dispatches(runId)
  assert.equal(rows.length, 1)
  assert.equal(rows[0]!.id, task.currentDispatchId)
  assert.equal(rows[0]!.attempt, 1)
  assert.equal(rows[0]!.node_id, loop.workerId)
  assert.equal(rows[0]!.status, status)
  assert.equal(rows[0]!.finished, status === 'running' ? 0 : 1)
  assert.deepEqual(loop.effects(), [task.currentDispatchId])
  assert.equal(loop.starts(), 1)
}

async function runStrictChild(): Promise<void> {
  const cases: [Mode, 'once' | 'always'][] = [
    ['success', 'once'],
    ['success', 'always'],
    ['failed', 'always'],
    ['end', 'always'],
    ['error', 'always']
  ]
  for (const [mode, fault] of cases) {
    const loop = await openLoopback(mode)
    try {
      let thrown = 0
      wrapDispatch(loop, (event, nodeId, next) => {
        if (event.type !== 'progress') {
          if (fault === 'always' || thrown === 0) {
            thrown++
            throw new Error('observer')
          }
        }
        next(event, nodeId)
      })
      const runId = await submitRun(loop, 2)
      await waitFor(() => {
        const task = loop.coordinator.store.getTask(runId, 'work')
        return typeof task.error === 'string' && task.error.includes('observer')
      }, `${mode} callback diagnostic`)
      await delay(50)
      assert.equal(loop.coordinator.store.getTask(runId, 'work').status, 'running')
      await loop.client.call('run.cancel', { runId, reason: 'strict cleanup' })
      await delay(20)
    } finally {
      await loop.close()
    }
  }
  console.log('strict callback child ok')
}

if (process.argv[2] === '--strict-child') {
  await runStrictChild()
} else {
  for (const mode of ['success', 'failed', 'end', 'error'] as const) {
    for (const fault of ['once', 'always'] as const) {
      test(`throwing callback (${fault}) on ${mode} reports local failure without retry`, { timeout: 5000 }, async (t) => {
        const loop = await openLoopback(mode)
        t.after(() => loop.close())
        const unhandled = captureUnhandled(t)
        const attempted: string[] = []
        let thrown = 0
        wrapDispatch(loop, (event, nodeId, next) => {
          if (event.type !== 'progress') {
            attempted.push(event.type === 'failed' ? event.code : event.type)
            if (fault === 'always' || thrown === 0) {
              thrown++
              throw new Error('observer')
            }
          }
          next(event, nodeId)
        })
        const runId = await submitRun(loop, 2)
        await waitFor(() => {
          const task = loop.coordinator.store.getTask(runId, 'work')
          return typeof task.error === 'string' && task.error.includes('observer')
        }, 'callback diagnostic')
        await delay(80)
        assert.deepEqual(unhandled, [])
        const task = loop.coordinator.store.getTask(runId, 'work')
        assert.equal(task.status, 'running')
        assert.equal(loop.coordinator.store.getRun(runId).status, 'running')
        assert.match(task.error ?? '', /delivery failed/)
        assert.match(task.error ?? '', /observer/)
        const expected = mode === 'success'
          ? 'completed'
          : mode === 'failed' ? 'EXPLICIT' : 'PEER_STREAM_ERROR'
        assert.deepEqual(attempted, [expected])
        if (mode === 'success') {
          assert.match(task.error ?? '', /completed/)
          assert.doesNotMatch(task.error ?? '', /outcome unknown/i)
        } else if (mode === 'failed') {
          assert.match(task.error ?? '', /EXPLICIT: explicit terminal failure/)
          assert.doesNotMatch(task.error ?? '', /outcome unknown/i)
        } else if (mode === 'end') {
          assert.match(task.error ?? '', /outcome unknown/i)
          assert.match(task.error ?? '', /without a terminal event/i)
        } else {
          assert.match(task.error ?? '', /outcome unknown/i)
          assert.match(task.error ?? '', /after write/)
        }
        assertSingleAttempt(loop, runId, 'running')
        const events = loop.coordinator.store.listEvents({ runId })
        assert.equal(events.some(({ event }) =>
          event.type === 'worker.event' && event.event.type === 'failed'), false)
        assert.equal(events.some(({ event }) =>
          event.type === 'task.status' && (event.status === 'succeeded' || event.status === 'failed')), false)
        const cancelled = await loop.client.call('run.cancel', { runId, reason: 'cleanup' })
        assert.equal(cancelled.status, 'cancelled')
        assert.equal(loop.coordinator.store.getTask(runId, 'work').status, 'cancelled')
        assertSingleAttempt(loop, runId, 'cancelled')
        await delay(30)
        assert.deepEqual(unhandled, [])
      })
    }
  }

  for (const mode of ['success', 'failed', 'end', 'error'] as const) {
    test(`consecutive getTask read errors on ${mode} route to settlement diagnostic`, { timeout: 5000 }, async (t) => {
      const loop = await openLoopback(mode)
      t.after(() => loop.close())
      const unhandled = captureUnhandled(t)
      const originalGetTask = loop.coordinator.store.getTask.bind(loop.coordinator.store)
      let remaining = 2
      let patched = false
      wrapDispatch(loop, (event, nodeId, next) => {
        if (!patched && event.type !== 'progress') {
          patched = true
          loop.coordinator.store.getTask = (...args) => {
            if (remaining > 0) {
              remaining--
              throw new Error('read fault')
            }
            return originalGetTask(...args)
          }
        }
        next(event, nodeId)
      })
      const runId = await submitRun(loop, 2)
      await waitFor(() => patched && loop.effects().length === 1, 'read fault delivery')
      await delay(80)
      loop.coordinator.store.getTask = originalGetTask
      await waitFor(() =>
        (loop.coordinator.store.getTask(runId, 'work').error ?? '').includes('read fault'),
      'read fault diagnostic')
      await delay(40)
      assert.deepEqual(unhandled, [])
      const task = loop.coordinator.store.getTask(runId, 'work')
      assert.equal(task.status, 'running')
      assert.equal(loop.coordinator.store.getRun(runId).status, 'running')
      assert.match(task.error ?? '', /delivery failed/)
      assert.match(task.error ?? '', /read fault/)
      if (mode === 'success') {
        assert.match(task.error ?? '', /completed/)
      } else if (mode === 'failed') {
        assert.match(task.error ?? '', /EXPLICIT: explicit terminal failure/)
      } else if (mode === 'end') {
        assert.match(task.error ?? '', /without a terminal event/i)
      } else {
        assert.match(task.error ?? '', /after write/)
      }
      assertSingleAttempt(loop, runId, 'running')
      assert.equal(loop.coordinator.store.listEvents({ runId }).some(({ event }) =>
        event.type === 'task.status' && (event.status === 'succeeded' || event.status === 'failed')), false)
      const cancelled = await loop.client.call('run.cancel', { runId, reason: 'cleanup' })
      assert.equal(cancelled.status, 'cancelled')
      assertSingleAttempt(loop, runId, 'cancelled')
    })
  }

  test('appendEvent recording failure on completed reports diagnostic without retry', { timeout: 5000 }, async (t) => {
    const loop = await openLoopback('success')
    t.after(() => loop.close())
    const unhandled = captureUnhandled(t)
    const originalAppend = loop.coordinator.store.appendEvent.bind(loop.coordinator.store)
    let failing = true
    loop.coordinator.store.appendEvent = (event, ...rest) => {
      if (failing && event.type === 'worker.event' && event.event.type === 'completed') {
        throw new Error('write fault')
      }
      return originalAppend(event, ...rest)
    }
    const runId = await submitRun(loop, 2)
    await waitFor(() =>
      (loop.coordinator.store.getTask(runId, 'work').error ?? '').includes('write fault'),
    'write fault diagnostic')
    failing = false
    loop.coordinator.store.appendEvent = originalAppend
    await delay(40)
    assert.deepEqual(unhandled, [])
    const task = loop.coordinator.store.getTask(runId, 'work')
    assert.equal(task.status, 'running')
    assert.equal(loop.coordinator.store.getRun(runId).status, 'running')
    assert.match(task.error ?? '', /write fault/)
    assert.match(task.error ?? '', /completed/)
    assertSingleAttempt(loop, runId, 'running')
    assert.equal(loop.coordinator.store.listEvents({ runId }).some(({ event }) =>
      event.type === 'task.status' && event.status === 'succeeded'), false)
    const cancelled = await loop.client.call('run.cancel', { runId, reason: 'cleanup' })
    assert.equal(cancelled.status, 'cancelled')
    assertSingleAttempt(loop, runId, 'cancelled')
  })

  test('late events after a terminal event do not overwrite committed success', { timeout: 5000 }, async (t) => {
    const loop = await openLoopback('late')
    t.after(() => loop.close())
    const unhandled = captureUnhandled(t)
    const runId = await submitRun(loop, 2)
    await waitFor(() => loop.coordinator.store.getRun(runId).status !== 'running', 'succeeded run')
    await delay(50)
    assert.deepEqual(unhandled, [])
    const task = loop.coordinator.store.getTask(runId, 'work')
    assert.equal(loop.coordinator.store.getRun(runId).status, 'succeeded')
    assert.equal(task.status, 'succeeded')
    assert.equal(task.error, null)
    assertSingleAttempt(loop, runId, 'succeeded')
    const events = loop.coordinator.store.listEvents({ runId })
    const workerEvents = events.filter(({ event }) => event.type === 'worker.event')
    assert.deepEqual(workerEvents.map(({ event }) =>
      event.type === 'worker.event' ? event.event.type : ''), ['progress', 'completed'])
    assert.equal(events.some(({ event }) =>
      event.type === 'task.status' && event.status === 'failed'), false)
  })

  test('restart and same-key replay preserve the local delivery diagnostic', { timeout: 8000 }, async (t) => {
    const loop = await openLoopback('success')
    t.after(() => loop.close())
    const unhandled = captureUnhandled(t)
    wrapDispatch(loop, (event, nodeId, next) => {
      if (event.type !== 'progress') throw new Error('observer')
      next(event, nodeId)
    })
    const runId = await submitRun(loop, 2)
    await waitFor(() => {
      const task = loop.coordinator.store.getTask(runId, 'work')
      return typeof task.error === 'string' && task.error.includes('observer')
    }, 'callback diagnostic')
    const before = loop.coordinator.store.listEvents({ runId })
    await loop.restartCoordinator()
    const recovered = loop.coordinator.store.getTask(runId, 'work')
    assert.equal(loop.coordinator.store.getRun(runId).status, 'failed')
    assert.equal(recovered.status, 'failed')
    assert.match(recovered.error ?? '', /Runtime interrupted/)
    assert.match(recovered.error ?? '', /delivery failed/)
    assert.match(recovered.error ?? '', /observer/)
    assertSingleAttempt(loop, runId, 'failed')
    const afterRestart = loop.coordinator.store.listEvents({ runId })
    assert.ok(afterRestart.length > before.length)
    const replayed = await loop.client.call('run.submit', {
      submissionKey: 'callback-key',
      workspaceId: loop.workspaceId,
      metadata: { probe: true },
      tasks: [{
        id: 'work', executorKind: 'probe.worker', dependsOn: [],
        target: { node: loop.workerId }, input: {}, maxRetries: 2
      }]
    })
    assert.equal(replayed.id, runId)
    assert.equal(replayed.status, 'failed')
    await delay(50)
    assert.equal(loop.starts(), 1)
    assertSingleAttempt(loop, runId, 'failed')
    assert.deepEqual(loop.coordinator.store.listEvents({ runId }), afterRestart)
    assert.deepEqual(unhandled, [])
  })

  test('strict child process exits cleanly for single and continuous callback errors', { timeout: 20000 }, () => {
    const child = spawnSync(process.execPath, [
      '--unhandled-rejections=strict', import.meta.filename, '--strict-child'
    ], {
      encoding: 'utf8',
      timeout: 15000,
      env: { ...process.env, NODE_TEST_CONTEXT: undefined, NODE_NO_WARNINGS: undefined }
    })
    assert.equal(child.status, 0, child.stderr)
    assert.match(child.stdout, /strict callback child ok/)
    assert.match(child.stderr, /delivery failed/)
  })
}
