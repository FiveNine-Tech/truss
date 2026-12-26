import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { mkdirSync, mkdtempSync, realpathSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { TrussRpcClient, TrussRpcError } from '@truss/transport'
import { TrussRuntime } from './index.js'

const OPERATOR_TOKEN = 'synthetic-peer-test-operator'
const ADDITIONAL_TOKEN = 'synthetic-peer-test-additional'
const PEER_TOKEN = 'synthetic-peer-test-compute'
const COORDINATOR_TOKEN = 'synthetic-peer-test-coordinator'

function tempDir(t: TestContext, prefix: string): string {
  const root = mkdtempSync(join(realpathSync(tmpdir()), prefix))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  return root
}

function waitFor(check: () => boolean, label: string, timeoutMs = 5000): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = performance.now() + timeoutMs
    const tick = (): void => {
      let ready = false
      try {
        ready = check()
      } catch (error) {
        reject(error)
        return
      }
      if (ready) {
        resolve()
        return
      }
      if (performance.now() >= deadline) {
        reject(new Error(`Timed out waiting for ${label}`))
        return
      }
      setTimeout(tick, 5)
    }
    tick()
  })
}

const isUnauthorized = (error: unknown): boolean => {
  assert.ok(error instanceof TrussRpcError)
  assert.equal(error.code, 'UNAUTHORIZED')
  return true
}

test('peer credentials run dispatch events, questions, input and cancellation end to end', { timeout: 15000 }, async (t) => {
  const root = tempDir(t, 'truss-peer-flow-')
  const workerDir = join(root, 'worker')
  const coordinatorDir = join(root, 'coordinator')
  mkdirSync(workerDir)
  mkdirSync(coordinatorDir)
  const worker = new TrussRuntime({
    name: 'compute-worker',
    dataDir: workerDir,
    capabilities: ['gpu:test']
  })
  const coordinator = new TrussRuntime({ name: 'coordinator', dataDir: coordinatorDir })
  t.after(async () => {
    await coordinator.close()
    await worker.close()
  })

  const starts: string[] = []
  const inputs: { dispatchId: string; text?: string; replyToQuestionId?: string }[] = []
  const cancels: { dispatchId: string; reason?: string }[] = []
  worker.registerExecutor({
    kind: 'compute.worker',
    requiredCapabilities: ['gpu:test'],
    async start(ctx) {
      starts.push(ctx.dispatchId)
      let releaseInput: (() => void) | undefined
      let releaseHold: (() => void) | undefined
      void (async () => {
        ctx.emit({ type: 'progress', percent: 10, stage: 'started', ts: Date.now() })
        if (ctx.input.askQuestion) {
          ctx.emit({
            type: 'question',
            questionId: 'question-1',
            prompt: 'Choose a profile',
            ts: Date.now()
          })
          await new Promise<void>((resolve) => { releaseInput = resolve })
          ctx.emit({ type: 'progress', percent: 60, stage: 'after-input', ts: Date.now() })
        }
        if (ctx.input.hold) {
          await new Promise<void>((resolve) => { releaseHold = resolve })
          return
        }
        ctx.emit({
          type: 'artifact',
          artifact: {
            kind: 'result',
            mimeType: 'text/plain',
            uri: 'test://peer-result',
            metadata: {}
          },
          ts: Date.now()
        })
        ctx.emit({
          type: 'completed',
          summary: 'done',
          output: { dispatchId: ctx.dispatchId },
          ts: Date.now()
        })
      })()
      return {
        dispatchId: ctx.dispatchId,
        async sendInput(message) {
          inputs.push({ dispatchId: ctx.dispatchId, ...message })
          releaseInput?.()
          releaseInput = undefined
        },
        async cancel(reason) {
          cancels.push({ dispatchId: ctx.dispatchId, reason })
          releaseInput?.()
          releaseHold?.()
        }
      }
    }
  })

  const workerServer = await worker.listen({
    token: OPERATOR_TOKEN,
    additionalTokens: [ADDITIONAL_TOKEN],
    peerTokens: [PEER_TOKEN],
    ws: { host: '127.0.0.1', port: 0 }
  })
  const coordinatorServer = await coordinator.listen({
    token: COORDINATOR_TOKEN,
    ws: { host: '127.0.0.1', port: 0 }
  })
  const client = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${coordinatorServer.wsPort}`,
    token: COORDINATOR_TOKEN
  })
  t.after(() => client.close())
  await client.connect()

  const workerUrl = `ws://127.0.0.1:${workerServer.wsPort}`
  await assert.rejects(
    client.call('node.peers.connect', {
      url: workerUrl,
      token: PEER_TOKEN,
      expectedFingerprint: 'synthetic-wrong-fingerprint'
    }),
    (error: unknown) => error instanceof TrussRpcError && error.code === 'UNAUTHORIZED'
  )
  const connected = await client.call('node.peers.connect', {
    name: 'compute',
    url: workerUrl,
    token: PEER_TOKEN,
    expectedFingerprint: worker.getNodeInfo().fingerprint
  })
  assert.equal(connected.nodeId, worker.identity.nodeId)
  assert.deepEqual(connected.capabilities, ['gpu:test'])
  assert.deepEqual(connected.executors, ['compute.worker'])
  assert.equal(JSON.stringify(connected).includes(PEER_TOKEN), false)

  const workspace = await client.call('workspace.create', {
    name: 'peer-flow',
    domain: 'test',
    rootPath: root,
    metadata: {}
  })
  const capabilityRun = await client.call('run.create', {
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{
      id: 'blocked',
      executorKind: 'compute.worker',
      dependsOn: [],
      target: { node: connected.nodeId, requiredCapabilities: ['gpu:missing'] },
      input: { askQuestion: true },
      maxRetries: 0
    }]
  })
  await waitFor(
    () => coordinator.store.getTask(capabilityRun.id, 'blocked').status === 'failed',
    'capability rejection'
  )
  assert.deepEqual(starts, [])

  const questionRun = await client.call('run.create', {
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{
      id: 'ask',
      executorKind: 'compute.worker',
      dependsOn: [],
      target: { node: connected.nodeId, requiredCapabilities: ['gpu:test'] },
      input: { askQuestion: true },
      maxRetries: 0
    }]
  })
  await waitFor(
    () => coordinator.store.getTask(questionRun.id, 'ask').status === 'paused_question',
    'worker question'
  )
  assert.equal(starts.length, 1)
  const inputResult = await client.call('task.sendInput', {
    runId: questionRun.id,
    taskId: 'ask',
    text: 'high',
    replyToQuestionId: 'question-1'
  })
  assert.deepEqual(inputResult, { delivered: true })
  await waitFor(
    () => coordinator.store.getRun(questionRun.id).status === 'succeeded',
    'question run completion'
  )
  assert.equal(inputs.length, 1)
  assert.equal(inputs[0]!.dispatchId, starts[0])
  assert.equal(inputs[0]!.text, 'high')
  assert.equal(inputs[0]!.replyToQuestionId, 'question-1')
  const questionEvents = coordinator.store.listEvents({ runId: questionRun.id })
    .map(({ event }) => event)
  assert.ok(questionEvents.some((event) =>
    event.type === 'worker.event' &&
    event.event.type === 'progress' &&
    event.event.stage === 'after-input'
  ))
  assert.ok(questionEvents.some((event) =>
    event.type === 'worker.event' && event.event.type === 'question'
  ))
  const artifacts = coordinator.store.listArtifacts({ runId: questionRun.id })
  assert.equal(artifacts.length, 1)
  assert.equal(artifacts[0]!.uri, 'test://peer-result')

  const cancelRun = await client.call('run.create', {
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{
      id: 'hold',
      executorKind: 'compute.worker',
      dependsOn: [],
      target: { node: connected.nodeId },
      input: { hold: true },
      maxRetries: 0
    }]
  })
  await waitFor(() => starts.length === 2, 'held dispatch start')
  await waitFor(
    () => coordinator.store.getTask(cancelRun.id, 'hold').status === 'running',
    'held task running'
  )
  const cancelled = await client.call('run.cancel', {
    runId: cancelRun.id,
    reason: 'operator stop'
  })
  assert.equal(cancelled.status, 'cancelled')
  await waitFor(() => cancels.some((entry) => entry.dispatchId === starts[1]), 'peer cancel delivery')
})

test('peer credentials cannot mutate admin, delete, approval or subscription state', { timeout: 15000 }, async (t) => {
  const root = tempDir(t, 'truss-peer-deny-')
  const worker = new TrussRuntime({ name: 'deny-worker', capabilities: ['test'] })
  const coordinator = new TrussRuntime({ name: 'deny-coordinator' })
  t.after(async () => {
    await coordinator.close()
    await worker.close()
  })

  const starts: string[] = []
  worker.registerExecutor({
    kind: 'deny.worker',
    async start(ctx) {
      starts.push(ctx.dispatchId)
      ctx.emit({ type: 'completed', summary: 'done', ts: Date.now() })
      return { dispatchId: ctx.dispatchId, async cancel() {} }
    }
  })
  const workerServer = await worker.listen({
    token: OPERATOR_TOKEN,
    peerTokens: [PEER_TOKEN],
    ws: { host: '127.0.0.1', port: 0 }
  })
  const coordinatorServer = await coordinator.listen({
    token: COORDINATOR_TOKEN,
    ws: { host: '127.0.0.1', port: 0 }
  })
  const operator = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${workerServer.wsPort}`,
    token: OPERATOR_TOKEN
  })
  const coordinatorClient = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${coordinatorServer.wsPort}`,
    token: COORDINATOR_TOKEN
  })
  const peer = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${workerServer.wsPort}`,
    token: PEER_TOKEN
  }, 'sdk')
  t.after(async () => {
    await Promise.all([operator.close(), coordinatorClient.close(), peer.close()])
  })
  await Promise.all([operator.connect(), coordinatorClient.connect(), peer.connect()])

  const workspace = await operator.call('workspace.create', {
    name: 'denied',
    domain: 'test',
    rootPath: root,
    metadata: {}
  })
  await coordinatorClient.call('node.peers.connect', {
    name: 'deny-worker',
    url: `ws://127.0.0.1:${workerServer.wsPort}`,
    token: PEER_TOKEN,
    expectedFingerprint: worker.getNodeInfo().fingerprint
  })
  const run = await operator.call('run.create', {
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{
      id: 'gated',
      executorKind: 'deny.worker',
      dependsOn: [],
      target: { node: worker.identity.nodeId },
      gateBefore: { prompt: 'Approve?' },
      input: {},
      maxRetries: 0
    }]
  })
  await waitFor(
    () => worker.store.listGates({ runId: run.id, status: 'open' }).length === 1,
    'open gate'
  )
  const gate = worker.store.listGates({ runId: run.id, status: 'open' })[0]!
  const snapshot = () => ({
    workspaces: worker.store.listWorkspaces(),
    runs: worker.store.listRuns(),
    tasks: worker.store.getRun(run.id).tasks,
    gates: worker.store.listGates({ runId: run.id }),
    events: worker.store.listEvents({}),
    peers: coordinator.federation.listPeers().map((record) => ({ ...record, token: undefined }))
  })
  const before = JSON.stringify(snapshot())

  const deniedCalls: [string, () => Promise<unknown>][] = [
    ['node.peers.connect', () => peer.call('node.peers.connect', {
      url: 'ws://127.0.0.1:1', token: PEER_TOKEN
    })],
    ['node.peers.disconnect', () => peer.call('node.peers.disconnect', {
      nodeId: worker.identity.nodeId
    })],
    ['node.peers.list', () => peer.call('node.peers.list', {})],
    ['workspace.create', () => peer.call('workspace.create', {
      name: 'intruder', domain: 'test', rootPath: root, metadata: {}
    })],
    ['workspace.list', () => peer.call('workspace.list', {})],
    ['workspace.delete', () => peer.call('workspace.delete', { workspaceId: workspace.id })],
    ['run.create', () => peer.call('run.create', {
      workspaceId: workspace.id, metadata: {},
      tasks: [{ id: 'intruder', executorKind: 'deny.worker', dependsOn: [], input: {}, maxRetries: 0 }]
    })],
    ['run.submit', () => peer.call('run.submit', {
      submissionKey: 'intruder-key',
      workspaceId: workspace.id,
      metadata: {},
      tasks: [{ id: 'intruder', executorKind: 'deny.worker', dependsOn: [], input: {}, maxRetries: 0 }]
    })],
    ['run.list', () => peer.call('run.list', {})],
    ['run.cancel', () => peer.call('run.cancel', { runId: run.id })],
    ['task.get', () => peer.call('task.get', { runId: run.id, taskId: 'gated' })],
    ['task.sendInput', () => peer.call('task.sendInput', {
      runId: run.id, taskId: 'gated', text: 'intruder'
    })],
    ['gate.list', () => peer.call('gate.list', { runId: run.id })],
    ['gate.resolve', () => peer.call('gate.resolve', { gateId: gate.id, decision: 'approve' })],
    ['artifact.list', () => peer.call('artifact.list', {})],
    ['artifact.get', () => peer.call('artifact.get', { artifactId: 'artifact' })],
    ['artifact.annotate', () => peer.call('artifact.annotate', {
      artifactId: 'artifact', anchor: { type: 'custom', payload: {} }, comment: 'intruder'
    })],
    ['mailbox.send', () => peer.call('mailbox.send', {
      runId: run.id, from: 'peer', to: 'operator', body: {}
    })],
    ['mailbox.list', () => peer.call('mailbox.list', { runId: run.id })]
  ]
  for (const [method, call] of deniedCalls) {
    await assert.rejects(call(), isUnauthorized, `${method} must be denied`)
  }
  const subscribeStarted = performance.now()
  await assert.rejects(
    async () => {
      for await (const _ of peer.subscribe('events.subscribe', { runId: run.id, afterSeq: 0 })) {
        // Denied subscriptions must not register or replay.
      }
    },
    isUnauthorized
  )
  assert.ok(performance.now() - subscribeStarted < 1000, 'Denied subscription must fail promptly')

  assert.deepEqual(await peer.call('node.info'), worker.getNodeInfo())
  await assert.rejects(
    peer.call('federation.sendInput', { dispatchId: 'missing', text: 'x' }),
    (error: unknown) => error instanceof TrussRpcError && error.code === 'NOT_FOUND'
  )
  assert.deepEqual(await peer.call('federation.cancel', { dispatchId: 'missing' }), { cancelled: false })
  await assert.rejects(
    async () => {
      for await (const _ of peer.subscribe('federation.dispatch', {
        runId: run.id,
        taskId: 'intruder',
        dispatchId: 'intruder-dispatch',
        executorKind: 'missing.executor',
        workspace,
        input: {},
        upstreamArtifacts: []
      })) {
        // Missing executors must fail without dispatching.
      }
    },
    (error: unknown) => error instanceof TrussRpcError && error.code === 'NOT_FOUND'
  )

  assert.deepEqual(starts, [])
  assert.equal(JSON.stringify(snapshot()), before)
  assert.equal(worker.store.getWorkspace(workspace.id).id, workspace.id)
  assert.equal(worker.store.getTask(run.id, 'gated').status, 'awaiting_gate')
  assert.equal(worker.store.listGates({ runId: run.id })[0]!.status, 'open')
  assert.equal(coordinator.federation.listPeers()[0]!.status, 'connected')
})

test('legacy tokens keep full access, caller scopes and submission replay semantics with peerTokens set', { timeout: 10000 }, async (t) => {
  const dataDir = tempDir(t, 'truss-peer-submit-')
  const runtime = new TrussRuntime({ name: 'peer-submit', dataDir })
  t.after(() => runtime.close())
  const starts: string[] = []
  runtime.registerExecutor({
    kind: 'submit.worker',
    async start({ runId, taskId, dispatchId, emit }) {
      starts.push(`${runId}:${taskId}`)
      emit({ type: 'completed', summary: 'done', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  const server = await runtime.listen({
    token: OPERATOR_TOKEN,
    additionalTokens: [ADDITIONAL_TOKEN],
    peerTokens: [PEER_TOKEN],
    ws: { host: '127.0.0.1', port: 0 }
  })
  const endpoint = `ws://127.0.0.1:${server.wsPort}`
  const clientA = new TrussRpcClient({ endpoint, token: OPERATOR_TOKEN })
  const clientB = new TrussRpcClient({ endpoint, token: ADDITIONAL_TOKEN })
  const peer = new TrussRpcClient({ endpoint, token: PEER_TOKEN })
  t.after(async () => {
    await Promise.all([clientA.close(), clientB.close(), peer.close()])
  })
  await Promise.all([clientA.connect(), clientB.connect(), peer.connect()])

  const workspace = await clientB.call('workspace.create', {
    name: 'submission',
    domain: 'test',
    rootPath: dataDir,
    metadata: {}
  })
  const base = {
    submissionKey: 'shared-key',
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{ id: 'work', executorKind: 'submit.worker', dependsOn: [], input: {}, maxRetries: 0 }]
  }
  const runA = await clientA.call('run.submit', base)
  assert.equal((await clientA.call('run.submit', base)).id, runA.id)
  await assert.rejects(
    clientA.call('run.submit', { ...base, metadata: { changed: true } }),
    (error: unknown) => error instanceof TrussRpcError && error.code === 'CONFLICT'
  )
  const runB = await clientB.call('run.submit', base)
  assert.notEqual(runA.id, runB.id)
  assert.equal((await clientB.call('run.submit', base)).id, runB.id)
  await waitFor(() => starts.length === 2, 'two submissions')

  await assert.rejects(peer.call('run.submit', base), isUnauthorized)
  assert.equal(peer instanceof TrussRpcClient, true)
  assert.equal((await clientA.call('run.list', { workspaceId: workspace.id })).runs.length, 2)

  const scope = (token: string) =>
    createHash('sha256').update('truss-caller-scope-v1\0').update(token).digest('hex')
  const db = new DatabaseSync(join(dataDir, 'truss.sqlite'))
  try {
    const rows = db.prepare(
      'SELECT caller_scope, submission_key FROM run_submissions ORDER BY caller_scope'
    ).all() as { caller_scope: string; submission_key: string }[]
    assert.equal(rows.length, 2)
    assert.deepEqual(
      rows.map((row) => row.caller_scope).sort(),
      [scope(OPERATOR_TOKEN), scope(ADDITIONAL_TOKEN)].sort()
    )
    assert.ok(rows.every((row) => row.submission_key === 'shared-key'))
    assert.ok(rows.every((row) => !row.caller_scope.includes('synthetic-')))
  } finally {
    db.close()
  }
  assert.equal(new Set(starts).size, 2)
})

test('runtime.listen rejects conflicting peer tokens without echoing them and releases ownership', async (t) => {
  const dataDir = tempDir(t, 'truss-peer-invalid-')
  const runtime = new TrussRuntime({ name: 'invalid-peer-tokens', dataDir })
  const secret = 'synthetic-conflicting-peer-secret'
  await assert.rejects(
    runtime.listen({
      token: secret,
      peerTokens: [secret],
      ws: { host: '127.0.0.1', port: 0 }
    }),
    (error: unknown) => {
      assert.ok(error instanceof Error)
      assert.match(error.message, /duplicate/)
      assert.equal(error.message.includes(secret), false)
      return true
    }
  )
  await assert.rejects(
    new TrussRuntime({ name: 'invalid-peer-empty', dataDir }).listen({
      token: secret,
      peerTokens: [''],
      ws: { host: '127.0.0.1', port: 0 }
    }),
    /must not be empty/
  )
  const next = new TrussRuntime({ name: 'reopened', dataDir })
  t.after(() => next.close())
  const server = await next.listen({ token: secret, ws: { host: '127.0.0.1', port: 0 } })
  assert.ok(server.wsPort)
})
