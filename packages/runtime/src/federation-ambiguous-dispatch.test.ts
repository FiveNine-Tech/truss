import assert from 'node:assert/strict'
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import type { TrussRpcServer } from '@truss/transport'
import { TrussRpcClient } from '@truss/transport'
import { TrussRuntime } from './index.js'

const COORDINATOR_TOKEN = 'synthetic-coordinator-token'
const WORKER_TOKEN = 'synthetic-worker-token'

type Mode = 'hold' | 'fail-once' | 'stream-error' | 'success'

interface Harness {
  root: string
  coordinatorDir: string
  client: TrussRpcClient
  coordinator: TrussRuntime
  worker: TrussRuntime
  workerServer: TrussRpcServer
  workerId: string
  starts: string[]
  cancels: { dispatchId: string; reason?: string }[]
  lateCompletions: Map<string, () => void>
  connect(): Promise<void>
  restartCoordinator(): Promise<void>
  effects(): { runId: string; taskId: string; dispatchId: string }[]
  dispatches(runId: string): {
    id: string; attempt: number; node_id: string; status: string; finished: number
  }[]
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

function readEffects(file: string): { runId: string; taskId: string; dispatchId: string }[] {
  try {
    return readFileSync(file, 'utf8').split('\n').filter(Boolean).map((line) => JSON.parse(line))
  } catch {
    return []
  }
}

function terminatePeerSockets(server: TrussRpcServer): void {
  const wss = (server as unknown as {
    wss: { clients: Set<{ terminate(): void }> } | null
  }).wss
  for (const socket of wss?.clients ?? []) socket.terminate()
}

async function createHarness(
  t: TestContext,
  options: { mode: Mode; notifyStart: boolean }
): Promise<Harness> {
  const root = mkdtempSync(join(realpathSync(tmpdir()), 'truss-ambiguous-'))
  const coordinatorDir = join(root, 'coordinator')
  const workerDir = join(root, 'worker')
  mkdirSync(coordinatorDir)
  mkdirSync(workerDir)
  const effectsFile = join(root, 'effects.log')
  const starts: string[] = []
  const cancels: { dispatchId: string; reason?: string }[] = []
  const lateCompletions = new Map<string, () => void>()
  const attempts = new Map<string, number>()

  const worker = new TrussRuntime({
    name: 'probe-worker',
    dataDir: workerDir,
    capabilities: ['probe:compute']
  })
  worker.registerExecutor({
    kind: 'probe.worker',
    async start(ctx) {
      const key = `${ctx.runId}:${ctx.taskId}`
      const attempt = (attempts.get(key) ?? 0) + 1
      attempts.set(key, attempt)
      starts.push(key)
      const recordEffect = (): void => {
        appendFileSync(effectsFile, `${JSON.stringify({
          runId: ctx.runId, taskId: ctx.taskId, dispatchId: ctx.dispatchId
        })}\n`)
      }
      const emitProgress = (): void => {
        if (!options.notifyStart) return
        ctx.emit({
          type: 'progress', percent: 50, stage: 'side-effect-done',
          detail: 'synthetic side effect complete', ts: Date.now()
        })
      }
      if (options.mode === 'stream-error' && attempt === 1) {
        recordEffect()
        emitProgress()
        throw new Error('synthetic stream failure after side effect')
      }

      let releaseHold!: () => void
      const hold = new Promise<void>((resolve) => { releaseHold = resolve })
      const handle = {
        dispatchId: ctx.dispatchId,
        async sendInput() {},
        async cancel(reason?: string) {
          cancels.push({ dispatchId: ctx.dispatchId, reason })
          releaseHold()
        }
      }
      void (async () => {
        try {
          await delay(5)
          if (options.mode === 'fail-once' && attempt === 1) {
            ctx.emit({
              type: 'failed', code: 'PROBE_TRANSIENT',
              message: 'explicit retryable failure', retryable: true, ts: Date.now()
            })
            return
          }
          recordEffect()
          emitProgress()
          if (options.mode === 'hold') {
            lateCompletions.set(ctx.dispatchId, () => ctx.emit({
              type: 'completed', summary: 'late completion',
              output: { dispatchId: ctx.dispatchId }, ts: Date.now()
            }))
            await hold
            return
          }
          ctx.emit({
            type: 'completed', summary: 'synthetic completion',
            output: { dispatchId: ctx.dispatchId }, ts: Date.now()
          })
        } catch {
          // Cancellation or peer disconnect can interrupt the background work.
        }
      })()
      return handle
    }
  })
  const workerServer = await worker.listen({
    token: WORKER_TOKEN,
    ws: { host: '127.0.0.1', port: 0 }
  })

  let coordinator = new TrussRuntime({ name: 'probe-coordinator', dataDir: coordinatorDir })
  let server = await coordinator.listen({
    token: COORDINATOR_TOKEN,
    ws: { host: '127.0.0.1', port: 0 }
  })
  let client = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    token: COORDINATOR_TOKEN
  })
  await client.connect()

  const harness: Harness = {
    root,
    coordinatorDir,
    get client() { return client },
    get coordinator() { return coordinator },
    worker,
    workerServer,
    workerId: worker.identity.nodeId,
    starts,
    cancels,
    lateCompletions,
    async connect() {
      const peer = await client.call('node.peers.connect', {
        name: 'worker',
        url: `ws://127.0.0.1:${workerServer.wsPort}`,
        token: WORKER_TOKEN,
        expectedFingerprint: worker.getNodeInfo().fingerprint
      })
      assert.equal(peer.nodeId, worker.identity.nodeId)
    },
    async restartCoordinator() {
      await client.close().catch(() => {})
      await coordinator.close()
      coordinator = new TrussRuntime({ name: 'probe-coordinator', dataDir: coordinatorDir })
      server = await coordinator.listen({
        token: COORDINATOR_TOKEN,
        ws: { host: '127.0.0.1', port: 0 }
      })
      client = new TrussRpcClient({
        endpoint: `ws://127.0.0.1:${server.wsPort}`,
        token: COORDINATOR_TOKEN
      })
      await client.connect()
    },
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
    }
  }

  t.after(async () => {
    await client.close().catch(() => {})
    await coordinator.close().catch(() => {})
    await worker.close().catch(() => {})
    rmSync(root, { recursive: true, force: true })
  })
  return harness
}

function taskSpec(maxRetries: number, targetNode: string) {
  return {
    id: 'work',
    executorKind: 'probe.worker',
    dependsOn: [],
    target: { node: targetNode },
    input: {},
    maxRetries
  }
}

async function openRun(h: Harness) {
  await h.connect()
  const workspace = await h.client.call('workspace.create', {
    name: 'ambiguous-dispatch', domain: 'probe', rootPath: h.root, metadata: {}
  })
  return workspace.id
}

function assertUnknownFailure(
  h: Harness,
  runId: string,
  expectedDetail: RegExp
): { dispatchId: string; error: string } {
  const workerId = h.workerId
  const run = h.coordinator.store.getRun(runId)
  const task = h.coordinator.store.getTask(runId, 'work')
  assert.equal(run.status, 'failed')
  assert.equal(task.status, 'failed')
  assert.equal(task.attempts, 1)
  assert.equal(task.maxRetries, 2)
  assert.equal(task.assignedNodeId, workerId)
  assert.ok(task.currentDispatchId)
  assert.match(task.error ?? '', /^PEER_STREAM_ERROR: /)
  assert.match(task.error ?? '', /outcome unknown/i)
  assert.match(task.error ?? '', /verify external effects before resubmitting/i)
  assert.match(task.error ?? '', expectedDetail)
  assert.deepEqual(h.dispatches(runId), [{
    id: task.currentDispatchId, attempt: 1, node_id: workerId, status: 'failed', finished: 1
  }])
  assert.equal(h.effects().length, 1)
  const failedEvents = h.coordinator.store.listEvents({ runId }).filter(({ event }) =>
    event.type === 'worker.event' && event.event.type === 'failed')
  assert.equal(failedEvents.length, 1)
  const failure = failedEvents[0]!
  assert.equal(failure.event.type, 'worker.event')
  if (failure.event.type === 'worker.event' && failure.event.event.type === 'failed') {
    assert.equal(failure.event.dispatchId, task.currentDispatchId)
    assert.equal(failure.event.nodeId, workerId)
    assert.equal(failure.event.event.code, 'PEER_STREAM_ERROR')
    assert.equal(failure.event.event.retryable, false)
    assert.match(failure.event.event.message, /outcome unknown/i)
    assert.match(failure.event.event.message, /verify external effects before resubmitting/i)
    assert.match(failure.event.event.message, expectedDetail)
    assert.equal(task.error, `${failure.event.event.code}: ${failure.event.event.message}`)
  }
  return { dispatchId: task.currentDispatchId, error: task.error! }
}

for (const notifyStart of [true, false]) {
  test(`peer drop after side effect keeps original attempt and diagnostic (notify: ${notifyStart})`, { timeout: 5000 }, async (t) => {
    const h = await createHarness(t, { mode: 'hold', notifyStart })
    const workspaceId = await openRun(h)
    const run = await h.client.call('run.create', {
      workspaceId, metadata: { probe: true }, tasks: [taskSpec(2, h.workerId)]
    })
    if (notifyStart) {
      await waitFor(() => h.coordinator.store.listEvents({ runId: run.id }).some(({ event }) =>
        event.type === 'worker.event' && event.event.type === 'progress'), 'progress event')
    }
    await waitFor(() => h.effects().length === 1, 'first side effect')
    const beforeDrop = h.coordinator.store.getTask(run.id, 'work')
    assert.equal(beforeDrop.status, 'running')
    assert.ok(beforeDrop.currentDispatchId)
    assert.equal(beforeDrop.assignedNodeId, h.workerId)

    terminatePeerSockets(h.workerServer)
    await waitFor(() => h.coordinator.store.getRun(run.id).status !== 'running', 'failed run')
    const { dispatchId } = assertUnknownFailure(h, run.id, /Disconnected from ws:\/\/127\.0\.0\.1:\d+/)
    const history = h.coordinator.store.listEvents({ runId: run.id })

    const late = h.lateCompletions.get(dispatchId)
    assert.ok(late)
    late()
    await delay(30)
    assertUnknownFailure(h, run.id, /Disconnected from/)
    assert.deepEqual(h.coordinator.store.listEvents({ runId: run.id }), history)

    await h.connect()
    await delay(60)
    assertUnknownFailure(h, run.id, /Disconnected from/)
    assert.deepEqual(h.coordinator.store.listEvents({ runId: run.id }), history)
    assert.equal(
      h.coordinator.federation.listPeers().find((peer) => peer.nodeId === h.workerId)?.status,
      'connected'
    )
  })
}

for (const notifyStart of [true, false]) {
  test(`connected peer stream error after side effect does not retry (notify: ${notifyStart})`, { timeout: 5000 }, async (t) => {
    const h = await createHarness(t, { mode: 'stream-error', notifyStart })
    const workspaceId = await openRun(h)
    const run = await h.client.call('run.create', {
      workspaceId, metadata: { probe: true }, tasks: [taskSpec(2, h.workerId)]
    })
    await waitFor(() => h.coordinator.store.getRun(run.id).status !== 'running', 'failed run')
    assertUnknownFailure(h, run.id, /synthetic stream failure after side effect/)
    assert.equal(
      h.coordinator.federation.listPeers().find((peer) => peer.nodeId === h.workerId)?.status,
      'connected'
    )
    const history = h.coordinator.store.listEvents({ runId: run.id })
    await delay(60)
    assertUnknownFailure(h, run.id, /synthetic stream failure after side effect/)
    assert.deepEqual(h.coordinator.store.listEvents({ runId: run.id }), history)
  })
}

test('explicit retryable executor failure still retries', { timeout: 5000 }, async (t) => {
  const h = await createHarness(t, { mode: 'fail-once', notifyStart: true })
  const workspaceId = await openRun(h)
  const run = await h.client.call('run.create', {
    workspaceId, metadata: { probe: true }, tasks: [taskSpec(1, h.workerId)]
  })
  await waitFor(() => h.coordinator.store.getRun(run.id).status !== 'running', 'succeeded run')
  const task = h.coordinator.store.getTask(run.id, 'work')
  assert.equal(h.coordinator.store.getRun(run.id).status, 'succeeded')
  assert.equal(task.status, 'succeeded')
  assert.equal(task.attempts, 2)
  assert.equal(task.assignedNodeId, h.workerId)
  assert.equal(h.effects().length, 1)
  assert.deepEqual(h.dispatches(run.id).map(({ attempt, node_id, status }) => ({
    attempt, node_id, status
  })), [
    { attempt: 1, node_id: h.workerId, status: 'failed' },
    { attempt: 2, node_id: h.workerId, status: 'succeeded' }
  ])
  const failed = h.coordinator.store.listEvents({ runId: run.id }).find(({ event }) =>
    event.type === 'worker.event' && event.event.type === 'failed')
  assert.ok(failed)
  if (failed.event.type === 'worker.event' && failed.event.event.type === 'failed') {
    assert.equal(failed.event.event.code, 'PROBE_TRANSIENT')
    assert.equal(failed.event.event.retryable, true)
  }
})

test('successful federated dispatch remains one attempt', { timeout: 5000 }, async (t) => {
  const h = await createHarness(t, { mode: 'success', notifyStart: true })
  const workspaceId = await openRun(h)
  const run = await h.client.call('run.create', {
    workspaceId, metadata: { probe: true }, tasks: [taskSpec(2, h.workerId)]
  })
  await waitFor(() => h.coordinator.store.getRun(run.id).status !== 'running', 'succeeded run')
  const task = h.coordinator.store.getTask(run.id, 'work')
  assert.equal(h.coordinator.store.getRun(run.id).status, 'succeeded')
  assert.equal(task.status, 'succeeded')
  assert.equal(task.attempts, 1)
  assert.equal(task.assignedNodeId, h.workerId)
  assert.equal(h.effects().length, 1)
  assert.deepEqual(h.dispatches(run.id).map(({ attempt, node_id, status }) => ({
    attempt, node_id, status
  })), [{ attempt: 1, node_id: h.workerId, status: 'succeeded' }])
  assert.equal(h.coordinator.store.listEvents({ runId: run.id }).some(({ event }) =>
    event.type === 'worker.event' && event.event.type === 'failed'), false)
})

test('restart and same-key run.submit replay do not replay an ambiguous dispatch', { timeout: 8000 }, async (t) => {
  const h = await createHarness(t, { mode: 'hold', notifyStart: true })
  const workspaceId = await openRun(h)
  const params = {
    submissionKey: 'ambiguous-key',
    workspaceId,
    metadata: { probe: true },
    tasks: [taskSpec(2, h.workerId)]
  }
  const run = await h.client.call('run.submit', params)
  await waitFor(() => h.coordinator.store.listEvents({ runId: run.id }).some(({ event }) =>
    event.type === 'worker.event' && event.event.type === 'progress'), 'progress event')
  await waitFor(() => h.effects().length === 1, 'first side effect')
  terminatePeerSockets(h.workerServer)
  await waitFor(() => h.coordinator.store.getRun(run.id).status !== 'running', 'failed run')
  assertUnknownFailure(h, run.id, /Disconnected from/)
  const history = h.coordinator.store.listEvents({ runId: run.id })
  const dispatches = h.dispatches(run.id)
  const effects = h.effects()

  await h.restartCoordinator()
  assertUnknownFailure(h, run.id, /Disconnected from/)
  assert.deepEqual(h.coordinator.store.listEvents({ runId: run.id }), history)
  assert.deepEqual(h.dispatches(run.id), dispatches)
  assert.deepEqual(h.effects(), effects)

  await h.connect()
  await delay(60)
  const replayed = await h.client.call('run.submit', params)
  assert.equal(replayed.id, run.id)
  assert.equal(replayed.status, 'failed')
  await delay(60)
  assertUnknownFailure(h, run.id, /Disconnected from/)
  assert.deepEqual(h.coordinator.store.listEvents({ runId: run.id }), history)
  assert.deepEqual(h.dispatches(run.id), dispatches)
  assert.deepEqual(h.effects(), effects)
  assert.equal(h.starts.length, 1)

  const replayedAgain = await h.client.call('run.submit', params)
  assert.equal(replayedAgain.id, run.id)
  await delay(30)
  assert.deepEqual(h.effects(), effects)
  assert.deepEqual(h.dispatches(run.id), dispatches)
  assert.equal(h.starts.length, 1)
})
