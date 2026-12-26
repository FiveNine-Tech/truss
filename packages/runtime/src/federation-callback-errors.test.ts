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

type Mode = 'success' | 'failed' | 'explicit' | 'retry' | 'end' | 'error' | 'late'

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
  recordEffect(dispatchId: string): void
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

function opaqueErrors(): [string, () => unknown][] {
  return [
    ['toString-zero', () => ({ toString: 0 })],
    ['null-prototype', () => Object.create(null)],
    ['throwing-message', () => {
      const error = new Error('original')
      Object.defineProperty(error, 'message', {
        get() { throw new Error('message getter failed') }
      })
      return error
    }],
    ['revoked-proxy', () => {
      const { proxy, revoke } = Proxy.revocable({}, {})
      revoke()
      return proxy
    }]
  ]
}

function captureWarnings(t: TestContext): string[] {
  const seen: string[] = []
  const listener = (warning: Error): void => { seen.push(warning.message) }
  process.on('warning', listener)
  t.after(() => process.off('warning', listener))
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
        const attempt = ++starts
        if (mode === 'error') {
          recordEffect(ctx.dispatchId)
          ctx.emit({ type: 'progress', percent: 50, stage: 'written', ts: Date.now() })
          throw new Error('after write')
        }
        let release!: () => void
        const hold = new Promise<void>((resolve) => { release = resolve })
        void (async () => {
          try {
            await delay(5)
            if (mode === 'retry' && attempt === 1) {
              ctx.emit({ type: 'progress', percent: 40, stage: 'written', ts: Date.now() })
              ctx.emit({
                type: 'failed', code: 'TEMP', message: 'explicit retryable failure',
                retryable: true, ts: Date.now()
              })
              return
            }
            recordEffect(ctx.dispatchId)
            ctx.emit({ type: 'progress', percent: 50, stage: 'written', ts: Date.now() })
            if (mode === 'success' || mode === 'retry') {
              ctx.emit({ type: 'completed', summary: 'done', ts: Date.now() })
            } else if (mode === 'explicit') {
              ctx.emit({
                type: 'failed', code: 'BAD', message: 'known',
                retryable: false, ts: Date.now()
              })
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
    recordEffect,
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

async function submitRun(
  loop: Loopback,
  maxRetries = 2,
  targetNode = loop.workerId,
  submissionKey = 'callback-key'
): Promise<string> {
  const run = await loop.client.call('run.submit', {
    submissionKey,
    workspaceId: loop.workspaceId,
    metadata: { probe: true },
    tasks: [{
      id: 'work',
      executorKind: 'probe.worker',
      dependsOn: [],
      target: { node: targetNode },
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
    next: (event: WorkerEvent, nodeId: string) => unknown
  ) => unknown
): void {
  const original = loop.coordinator.federation.dispatchOnPeer.bind(loop.coordinator.federation)
  loop.coordinator.federation.dispatchOnPeer = (peer, params, onEvent) =>
    original(peer, params, (event, nodeId) => intercept(event, nodeId, (nextEvent, nextNode) =>
      onEvent(nextEvent, nextNode)))
}

function injectSingleReadFault(loop: Loopback): void {
  const original = loop.coordinator.store.getTask.bind(loop.coordinator.store)
  loop.coordinator.store.getTask = (...args) => {
    loop.coordinator.store.getTask = original
    throw new Error('single read')
  }
}

function overrideCallbackHook(
  loop: Loopback,
  hook: (error: unknown, context: unknown) => unknown
): void {
  const federation = loop.coordinator.federation as unknown as {
    callbacks: { onDispatchCallbackError?: (error: unknown, context: unknown) => unknown }
  }
  federation.callbacks.onDispatchCallbackError = hook
}

function assertTerminalSuccess(loop: Loopback, runId: string, attempts: number): void {
  const task = loop.coordinator.store.getTask(runId, 'work')
  assert.equal(loop.coordinator.store.getRun(runId).status, 'succeeded')
  assert.equal(task.status, 'succeeded')
  assert.equal(task.error, null)
  assert.equal(task.attempts, attempts)
  const rows = loop.dispatches(runId)
  assert.equal(rows.length, attempts)
  assert.equal(loop.effects().length, 1)
  if (attempts === 1) {
    assertSingleAttempt(loop, runId, 'succeeded')
  } else {
    assert.equal(loop.starts(), attempts)
    assert.deepEqual(rows.map(({ status }) => status), ['failed', 'succeeded'])
    assert.deepEqual(loop.effects(), [rows.at(-1)!.id])
  }
  const workerEvents = loop.coordinator.store.listEvents({ runId })
    .map(({ event }) => event.type === 'worker.event' ? event.event.type : event.type)
  assert.ok(workerEvents.includes('completed'))
  assert.equal(workerEvents.includes('failed') && attempts === 1, false)
}

function assertTerminalFailure(loop: Loopback, runId: string, mode: 'explicit' | 'end' | 'error'): void {
  const task = loop.coordinator.store.getTask(runId, 'work')
  assert.equal(loop.coordinator.store.getRun(runId).status, 'failed')
  assert.equal(task.status, 'failed')
  assert.equal(task.attempts, 1)
  assertSingleAttempt(loop, runId, 'failed')
  const failedEvents = loop.coordinator.store.listEvents({ runId }).filter(({ event }) =>
    event.type === 'worker.event' && event.event.type === 'failed')
  assert.equal(failedEvents.length, 1)
  const failure = failedEvents[0]!
  assert.equal(failure.event.type, 'worker.event')
  if (failure.event.type === 'worker.event' && failure.event.event.type === 'failed') {
    if (mode === 'explicit') {
      assert.equal(failure.event.event.code, 'BAD')
      assert.equal(failure.event.event.message, 'known')
      assert.equal(task.error, 'BAD: known')
    } else {
      assert.equal(failure.event.event.code, 'PEER_STREAM_ERROR')
      assert.equal(failure.event.event.retryable, false)
      assert.match(failure.event.event.message, /outcome unknown/i)
      assert.match(failure.event.event.message, /verify external effects before resubmitting/i)
      assert.match(failure.event.event.message,
        mode === 'end' ? /without a terminal event/i : /after write/)
      assert.equal(task.error, `PEER_STREAM_ERROR: ${failure.event.event.message}`)
    }
  }
  assert.doesNotMatch(task.error ?? '', /progress delivery failed|single read|progress observer/)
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

function installLocalProgressExecutor(
  loop: Loopback,
  mode: 'success' | 'explicit' | 'retry' | 'cancel'
): { starts(): number; late(): void } {
  let starts = 0
  let late: (() => void) | undefined
  loop.coordinator.registerExecutor({
    kind: 'probe.worker',
    async start(ctx) {
      const attempt = ++starts
      const handle = { dispatchId: ctx.dispatchId, async sendInput() {}, async cancel() {} }
      const progress = (): void => {
        ctx.emit({ type: 'progress', percent: 40, stage: 'written', ts: Date.now() })
      }
      if (mode === 'retry' && attempt === 1) {
        injectSingleReadFault(loop)
        progress()
        ctx.emit({
          type: 'failed', code: 'TEMP', message: 'temp', retryable: true, ts: Date.now()
        })
        return handle
      }
      if (mode === 'cancel') {
        injectSingleReadFault(loop)
        progress()
        late = () => ctx.emit({ type: 'completed', summary: 'late', ts: Date.now() })
        return handle
      }
      loop.recordEffect(ctx.dispatchId)
      injectSingleReadFault(loop)
      progress()
      if (mode === 'explicit') {
        ctx.emit({
          type: 'failed', code: 'BAD', message: 'known', retryable: false, ts: Date.now()
        })
      } else {
        ctx.emit({ type: 'completed', summary: 'done', ts: Date.now() })
      }
      return handle
    }
  })
  return { starts: () => starts, late: () => late?.() }
}

async function runStrictChild(): Promise<void> {
  const warnings: string[] = []
  const onWarning = (warning: Error): void => { warnings.push(warning.message) }
  process.on('warning', onWarning)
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

  for (const hookMode of ['sync', 'async'] as const) {
    const loop = await openLoopback('success')
    try {
      warnings.length = 0
      overrideCallbackHook(loop, () => {
        if (hookMode === 'sync') throw new Error('sync hook')
        return Promise.reject(new Error('async hook'))
      })
      wrapDispatch(loop, (event, nodeId, next) => {
        if (event.type !== 'progress') throw new Error('observer')
        next(event, nodeId)
      })
      const runId = await submitRun(loop, 2)
      await waitFor(() => warnings.some((message) =>
        message.includes('callback error handler failed') && message.includes(`${hookMode} hook`)),
      `${hookMode} hook warning`)
      assert.ok(warnings.some((message) =>
        message.includes('completed delivery failed') && message.includes('observer')))
      assert.equal(loop.coordinator.store.getTask(runId, 'work').status, 'running')
      await loop.client.call('run.cancel', { runId, reason: 'strict cleanup' })
    } finally {
      await loop.close()
    }
  }

  {
    const loop = await openLoopback('success')
    try {
      wrapDispatch(loop, (event, nodeId, next) => {
        if (event.type !== 'progress') return Promise.reject(new Error('async observer'))
        return next(event, nodeId)
      })
      const runId = await submitRun(loop, 2)
      await waitFor(() =>
        (loop.coordinator.store.getTask(runId, 'work').error ?? '').includes('async observer'),
      'async observer diagnostic')
      assert.equal(loop.coordinator.store.getTask(runId, 'work').status, 'running')
      await loop.client.call('run.cancel', { runId, reason: 'strict cleanup' })
    } finally {
      await loop.close()
    }
  }

  {
    const loop = await openLoopback('success')
    try {
      warnings.length = 0
      let thrown = false
      wrapDispatch(loop, (event, nodeId, next) => {
        if (event.type === 'progress' && !thrown) {
          thrown = true
          throw new Error('progress observer')
        }
        next(event, nodeId)
      })
      const runId = await submitRun(loop, 2)
      await waitFor(() => loop.coordinator.store.getRun(runId).status === 'succeeded', 'progress success')
      await waitFor(() => warnings.some((message) =>
        message.includes('progress delivery failed') && message.includes('progress observer')),
      'progress observer warning')
      const task = loop.coordinator.store.getTask(runId, 'work')
      assert.equal(task.error, null)
      assertSingleAttempt(loop, runId, 'succeeded')
    } finally {
      await loop.close()
    }
  }

  {
    const loop = await openLoopback('end')
    try {
      warnings.length = 0
      let injected = false
      wrapDispatch(loop, (event, nodeId, next) => {
        if (event.type === 'progress' && !injected) {
          injected = true
          injectSingleReadFault(loop)
        }
        next(event, nodeId)
      })
      const runId = await submitRun(loop, 2)
      await waitFor(() => loop.coordinator.store.getRun(runId).status === 'failed', 'EOF failure')
      await waitFor(() => warnings.some((message) =>
        message.includes('progress delivery failed') && message.includes('single read')),
      'progress read warning')
      const task = loop.coordinator.store.getTask(runId, 'work')
      assert.match(task.error ?? '', /outcome unknown/i)
      assert.match(task.error ?? '', /verify external effects before resubmitting/i)
      assert.match(task.error ?? '', /without a terminal event/i)
      assert.doesNotMatch(task.error ?? '', /single read/)
      assertSingleAttempt(loop, runId, 'failed')
    } finally {
      await loop.close()
    }
  }

  {
    const loop = await openLoopback('success')
    try {
      warnings.length = 0
      const local = installLocalProgressExecutor(loop, 'success')
      const runId = await submitRun(loop, 2, loop.coordinator.identity.nodeId, 'local-strict-key')
      await waitFor(() => loop.coordinator.store.getRun(runId).status === 'succeeded', 'local success')
      await waitFor(() => warnings.some((message) =>
        message.includes('progress delivery failed') && message.includes('single read')),
      'local progress read warning')
      const task = loop.coordinator.store.getTask(runId, 'work')
      assert.equal(task.status, 'succeeded')
      assert.equal(task.error, null)
      assert.equal(local.starts(), 1)
      assert.deepEqual(loop.effects(), [task.currentDispatchId])
    } finally {
      await loop.close()
    }
  }
  for (const [valueName, makeValue] of opaqueErrors()) {
    for (const delivery of ['throw', 'reject'] as const) {
      const loop = await openLoopback('success')
      try {
        warnings.length = 0
        let calls = 0
        wrapDispatch(loop, (event, nodeId, next) => {
          if (event.type !== 'progress') {
            calls++
            if (delivery === 'throw') throw makeValue()
            return Promise.reject(makeValue())
          }
          return next(event, nodeId)
        })
        const runId = await submitRun(loop, 2)
        await waitFor(() =>
          (loop.coordinator.store.getTask(runId, 'work').error ?? '').includes('Unknown error'),
        `${valueName} opaque event diagnostic`)
        await waitFor(() => warnings.some((message) => message.includes('Unknown error')),
          `${valueName} opaque event warning`)
        assert.equal(calls, 1)
        assert.equal(loop.effects().length, 1)
        assert.equal(loop.starts(), 1)
        assert.equal(loop.coordinator.store.getTask(runId, 'work').status, 'running')
        await loop.client.call('run.cancel', { runId, reason: 'strict cleanup' })
      } finally {
        await loop.close()
      }
    }
    for (const hookMode of ['throw', 'reject'] as const) {
      const loop = await openLoopback('success')
      try {
        warnings.length = 0
        let hookCalls = 0
        const marker = `observer-${valueName}-${hookMode}`
        overrideCallbackHook(loop, () => {
          hookCalls++
          if (hookMode === 'throw') throw makeValue()
          return Promise.reject(makeValue())
        })
        wrapDispatch(loop, (event, nodeId, next) => {
          if (event.type !== 'progress') throw new Error(marker)
          next(event, nodeId)
        })
        const runId = await submitRun(loop, 2)
        await waitFor(() => warnings.some((message) =>
          message.includes('callback error handler failed: Unknown error')) &&
          warnings.some((message) => message.includes(`completed delivery failed: ${marker}`)),
        `${valueName} ${hookMode} opaque hook warnings`)
        assert.equal(hookCalls, 1)
        assert.equal(loop.effects().length, 1)
        assert.equal(loop.starts(), 1)
        await loop.client.call('run.cancel', { runId, reason: 'strict cleanup' })
      } finally {
        await loop.close()
      }
    }
  }
  process.off('warning', onWarning)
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

  for (const mode of ['success', 'explicit', 'retry', 'end', 'error'] as const) {
    for (const fault of ['throw', 'read'] as const) {
      test(`progress fault (${fault}) on ${mode} preserves terminal semantics`, { timeout: 5000 }, async (t) => {
        const loop = await openLoopback(mode)
        t.after(() => loop.close())
        const unhandled = captureUnhandled(t)
        const warnings = captureWarnings(t)
        let injected = false
        wrapDispatch(loop, (event, nodeId, next) => {
          if (event.type === 'progress' && !injected) {
            injected = true
            if (fault === 'throw') throw new Error('progress observer')
            injectSingleReadFault(loop)
          }
          next(event, nodeId)
        })
        const runId = await submitRun(loop, 2)
        await waitFor(() => loop.coordinator.store.getRun(runId).status !== 'running', 'terminal run')
        await waitFor(() => warnings.some((message) =>
          message.includes('progress delivery failed') &&
          message.includes(fault === 'throw' ? 'progress observer' : 'single read')),
        'progress warning')
        await delay(30)
        assert.deepEqual(unhandled, [])
        if (mode === 'success') {
          assertTerminalSuccess(loop, runId, 1)
        } else if (mode === 'retry') {
          assertTerminalSuccess(loop, runId, 2)
        } else if (mode === 'explicit') {
          assertTerminalFailure(loop, runId, 'explicit')
        } else {
          assertTerminalFailure(loop, runId, mode)
        }
      })
    }
  }

  test('progress warning then terminal delivery failure keeps final hint and no extra work', { timeout: 5000 }, async (t) => {
    const loop = await openLoopback('end')
    t.after(() => loop.close())
    const unhandled = captureUnhandled(t)
    const warnings = captureWarnings(t)
    let progressFailed = false
    wrapDispatch(loop, (event, nodeId, next) => {
      if (event.type === 'progress' && !progressFailed) {
        progressFailed = true
        throw new Error('progress observer')
      }
      if (event.type !== 'progress') throw new Error('terminal observer')
      next(event, nodeId)
    })
    const runId = await submitRun(loop, 2)
    await waitFor(() =>
      (loop.coordinator.store.getTask(runId, 'work').error ?? '').includes('terminal observer'),
    'terminal diagnostic')
    await waitFor(() => warnings.some((message) =>
      message.includes('progress delivery failed') && message.includes('progress observer')),
    'progress warning')
    await delay(40)
    assert.deepEqual(unhandled, [])
    const task = loop.coordinator.store.getTask(runId, 'work')
    assert.equal(task.status, 'running')
    assert.equal(loop.coordinator.store.getRun(runId).status, 'running')
    assert.match(task.error ?? '', /outcome unknown/i)
    assert.match(task.error ?? '', /verify external effects before resubmitting/i)
    assert.match(task.error ?? '', /without a terminal event/i)
    assert.match(task.error ?? '', /terminal observer/)
    assert.doesNotMatch(task.error ?? '', /progress observer/)
    assertSingleAttempt(loop, runId, 'running')
    const cancelled = await loop.client.call('run.cancel', { runId, reason: 'cleanup' })
    assert.equal(cancelled.status, 'cancelled')
    assertSingleAttempt(loop, runId, 'cancelled')
  })

  for (const mode of ['success', 'explicit', 'retry', 'cancel'] as const) {
    test(`local progress fault preserves ${mode} semantics without extra side effects`, { timeout: 5000 }, async (t) => {
      const loop = await openLoopback('success')
      t.after(() => loop.close())
      const unhandled = captureUnhandled(t)
      const warnings = captureWarnings(t)
      const local = installLocalProgressExecutor(loop, mode)
      const localNode = loop.coordinator.identity.nodeId
      const runId = await submitRun(loop, 2, localNode, `local-${mode}`)
      if (mode === 'cancel') {
        await waitFor(() => warnings.some((message) => message.includes('single read')), 'progress warning')
        const task = loop.coordinator.store.getTask(runId, 'work')
        assert.equal(task.status, 'running')
        assert.equal(task.error, null)
        const cancelled = await loop.client.call('run.cancel', { runId, reason: 'cancel after progress fault' })
        assert.equal(cancelled.status, 'cancelled')
        assert.equal(loop.coordinator.store.getTask(runId, 'work').status, 'cancelled')
        assert.equal(loop.coordinator.store.getTask(runId, 'work').error, 'cancel after progress fault')
        const history = loop.coordinator.store.listEvents({ runId })
        const rows = loop.dispatches(runId)
        assert.equal(rows.length, 1)
        assert.equal(rows[0]!.node_id, localNode)
        assert.equal(rows[0]!.status, 'cancelled')
        assert.equal(rows[0]!.finished, 1)
        assert.deepEqual(loop.effects(), [])
        local.late()
        await delay(30)
        assert.deepEqual(loop.coordinator.store.listEvents({ runId }), history)
        assert.deepEqual(loop.coordinator.store.getTask(runId, 'work'), cancelled.tasks[0])
        assert.deepEqual(loop.effects(), [])
        assert.equal(local.starts(), 1)
        assert.deepEqual(unhandled, [])
        return
      }
      await waitFor(() => loop.coordinator.store.getRun(runId).status !== 'running', 'terminal local run')
      await waitFor(() => warnings.some((message) =>
        message.includes('progress delivery failed') && message.includes('single read')),
      'local progress warning')
      await delay(30)
      assert.deepEqual(unhandled, [])
      const task = loop.coordinator.store.getTask(runId, 'work')
      const rows = loop.dispatches(runId)
      assert.equal(rows.every((row) => row.node_id === localNode), true)
      assert.equal(loop.effects().length, 1)
      if (mode === 'explicit') {
        assert.equal(loop.coordinator.store.getRun(runId).status, 'failed')
        assert.equal(task.status, 'failed')
        assert.equal(task.error, 'BAD: known')
        assert.equal(task.attempts, 1)
        assert.deepEqual(rows.map(({ status }) => status), ['failed'])
        assert.deepEqual(loop.effects(), [rows[0]!.id])
        assert.equal(local.starts(), 1)
      } else {
        assert.equal(loop.coordinator.store.getRun(runId).status, 'succeeded')
        assert.equal(task.status, 'succeeded')
        assert.equal(task.error, null)
        if (mode === 'retry') {
          assert.equal(task.attempts, 2)
          assert.deepEqual(rows.map(({ status }) => status), ['failed', 'succeeded'])
          assert.deepEqual(loop.effects(), [rows[1]!.id])
          assert.equal(local.starts(), 2)
        } else {
          assert.equal(task.attempts, 1)
          assert.deepEqual(rows.map(({ status }) => status), ['succeeded'])
          assert.deepEqual(loop.effects(), [rows[0]!.id])
          assert.equal(local.starts(), 1)
        }
        assert.ok(loop.coordinator.store.listEvents({ runId }).some(({ event }) =>
          event.type === 'worker.event' && event.event.type === 'completed'))
      }
      assert.doesNotMatch(task.error ?? '', /single read/)
    })
  }

  for (const [valueName, makeValue] of opaqueErrors()) {
    for (const rejection of ['throw', 'reject'] as const) {
      test(`${valueName} onEvent ${rejection} stays local with one execution`, { timeout: 5000 }, async (t) => {
        const loop = await openLoopback('success')
        t.after(() => loop.close())
        const unhandled = captureUnhandled(t)
        const warnings = captureWarnings(t)
        let calls = 0
        wrapDispatch(loop, (event, nodeId, next) => {
          if (event.type !== 'progress') {
            calls++
            if (rejection === 'throw') throw makeValue()
            return Promise.reject(makeValue())
          }
          return next(event, nodeId)
        })
        const runId = await submitRun(loop, 2)
        await waitFor(() =>
          (loop.coordinator.store.getTask(runId, 'work').error ?? '').includes('Unknown error'),
        'opaque callback diagnostic')
        await waitFor(() => warnings.some((message) => message.includes('Unknown error')),
          'opaque callback warning')
        await delay(40)
        assert.deepEqual(unhandled, [])
        const task = loop.coordinator.store.getTask(runId, 'work')
        assert.equal(task.status, 'running')
        assert.equal(loop.coordinator.store.getRun(runId).status, 'running')
        assert.match(task.error ?? '', /completed delivery failed: Unknown error/)
        assert.equal(warnings.some((message) =>
          message.includes('[object Object]') || message.includes('message getter failed')), false)
        assert.equal(calls, 1)
        assertSingleAttempt(loop, runId, 'running')
        const cancelled = await loop.client.call('run.cancel', { runId, reason: 'cleanup' })
        assert.equal(cancelled.status, 'cancelled')
        assertSingleAttempt(loop, runId, 'cancelled')
      })
    }

    for (const hookMode of ['throw', 'reject'] as const) {
      test(`${valueName} onDispatchCallbackError ${hookMode} keeps initial diagnostic and one call`, { timeout: 5000 }, async (t) => {
        const loop = await openLoopback('success')
        t.after(() => loop.close())
        const unhandled = captureUnhandled(t)
        const warnings = captureWarnings(t)
        const marker = `observer-${valueName}-${hookMode}`
        let hookCalls = 0
        overrideCallbackHook(loop, () => {
          hookCalls++
          if (hookMode === 'throw') throw makeValue()
          return Promise.reject(makeValue())
        })
        let calls = 0
        wrapDispatch(loop, (event, nodeId, next) => {
          if (event.type !== 'progress') {
            calls++
            throw new Error(marker)
          }
          next(event, nodeId)
        })
        const runId = await submitRun(loop, 2)
        await waitFor(() => warnings.some((message) =>
          message.includes('callback error handler failed: Unknown error')) &&
          warnings.some((message) => message.includes(`completed delivery failed: ${marker}`)),
        'opaque hook warnings')
        await delay(40)
        assert.deepEqual(unhandled, [])
        assert.equal(hookCalls, 1)
        assert.equal(calls, 1)
        assert.equal(warnings.some((message) =>
          message.includes('[object Object]') || message.includes('message getter failed')), false)
        assertSingleAttempt(loop, runId, 'running')
        const cancelled = await loop.client.call('run.cancel', { runId, reason: 'cleanup' })
        assert.equal(cancelled.status, 'cancelled')
        assertSingleAttempt(loop, runId, 'cancelled')
      })
    }
  }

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
