import assert from 'node:assert/strict'
import { once } from 'node:events'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import test, { type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { TrussRpcClient, TrussRpcError, TrussRpcServer } from '@truss/transport'
import { createMockWorkersPlugin, TrussRuntime } from './index.js'

function schedulerFixture(t: TestContext) {
  const runtime = new TrussRuntime({ name: 'scheduler' })
  t.after(() => runtime.close())
  const workspace = runtime.store.createWorkspace({
    name: 'scheduler',
    domain: 'test',
    nodeId: runtime.identity.nodeId,
    rootPath: tmpdir(),
    metadata: {}
  })
  const input = {
    workspaceId: workspace.id,
    metadata: {},
    tasks: ['a', 'b'].map((id) => ({
      id,
      executorKind: 'test.worker',
      dependsOn: [],
      input: {},
      maxRetries: 1
    }))
  }
  return { runtime, store: runtime.store, input }
}

test('rejects claims for active tasks, stale attempts and cancelled runs', (t) => {
  const { store, input } = schedulerFixture(t)
  const run = store.createRun(input)
  store.updateTask(run.id, 'b', { status: 'ready' })
  assert.equal(store.claimReadyTask(run.id, 'b', 0, 'first')?.attempts, 1)
  assert.equal(store.claimReadyTask(run.id, 'b', 1, 'active'), undefined)
  const retry = store.updateTask(run.id, 'b', { status: 'ready', error: 'try again' })
  assert.equal(store.claimReadyTask(run.id, 'b', 0, 'stale'), undefined)
  assert.deepEqual(store.getTask(run.id, 'b'), retry)

  store.updateRunStatus(run.id, 'cancelled')
  assert.equal(store.claimReadyTask(run.id, 'b', 1, 'late'), undefined)
  assert.deepEqual(store.getTask(run.id, 'b'), retry)
})

for (const order of ['synchronous', 'delayed', 'reverse', 'retry']) {
  test(`starts each ready task once per attempt (${order})`, async (t) => {
    const { runtime, store, input } = schedulerFixture(t)
    const starts: string[] = []
    const complete = new Map<string, () => void>()
    runtime.registerExecutor({
      kind: 'test.worker',
      async start({ runId, taskId, dispatchId, emit }) {
        const { attempts } = store.getTask(runId, taskId)
        starts.push(`${taskId}#${attempts}`)
        const finish = () => emit({ type: 'completed', summary: 'done', ts: Date.now() })
        complete.set(taskId, finish)
        if (taskId === 'a' && (order === 'synchronous' || order === 'retry')) {
          finish()
        } else if (taskId === 'b' && order === 'retry' && attempts === 1) {
          emit({ type: 'failed', code: 'RETRY', message: 'try again', ts: Date.now() })
        }
        return { dispatchId, async cancel() {} }
      }
    })

    for (let i = 0; i < 100; i++) {
      starts.length = 0
      complete.clear()
      const run = runtime.orchestrator.createAndStartRun(input)
      // Let every pending start continuation resume while B is still active.
      await setImmediate()
      const expected = order === 'retry' ? ['a#1', 'b#1', 'b#2'] : ['a#1', 'b#1']
      assert.deepEqual(starts, expected)
      assert.equal(store.getTask(run.id, 'b').status, 'running')
      if (order === 'delayed' || order === 'reverse') {
        assert.equal(store.getTask(run.id, 'a').status, 'running')
        complete.get(order === 'reverse' ? 'b' : 'a')!()
        await setImmediate()
        complete.get(order === 'reverse' ? 'a' : 'b')!()
      } else {
        complete.get('b')!()
      }
      await setImmediate()
      assert.deepEqual(starts, expected)
      const final = store.getRun(run.id)
      assert.equal(final.status, 'succeeded')
      assert.deepEqual(final.tasks.map((task) => task.attempts), [1, order === 'retry' ? 2 : 1])
    }
  })
}

test('rejects invalid auth token and cyclic DAGs', async () => {
  const runtime = new TrussRuntime({
    name: 'auth-test-node',
    plugins: [createMockWorkersPlugin()]
  })
  const server = await runtime.listen({ token: 'good-token', ws: { host: '127.0.0.1', port: 0 } })

  const badClient = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    token: 'wrong-token'
  })
  const goodClient = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    token: 'good-token'
  })

  try {
    await assert.rejects(
      () => badClient.call('node.info', {}),
      (err: unknown) => err instanceof TrussRpcError && err.code === 'UNAUTHORIZED'
    )

    const ws = await goodClient.call('workspace.create', {
      name: 'cycle-ws',
      domain: 'test',
      rootPath: '/tmp/truss-cycle',
      metadata: {}
    })

    await assert.rejects(
      () =>
        goodClient.call('run.create', {
          workspaceId: ws.id,
          metadata: {},
          tasks: [
            { id: 'a', executorKind: 'mock.worker', dependsOn: ['b'], input: {}, maxRetries: 0 },
            { id: 'b', executorKind: 'mock.worker', dependsOn: ['a'], input: {}, maxRetries: 0 }
          ]
        }),
      (err: unknown) => err instanceof TrussRpcError && err.code === 'INVALID_PARAMS'
    )
  } finally {
    await badClient.close()
    await goodClient.close()
    await runtime.close()
  }
})

test('executes federated DAG over Unix socket + WebSocket with retries, HITL question, and review gate revision', async () => {
  const mockPlugin = createMockWorkersPlugin()
  const localNode = new TrussRuntime({
    name: 'coordinator-node',
    capabilities: ['coordinator'],
    plugins: [
      {
        id: 'test.local',
        version: '0.1.0',
        executors: mockPlugin.executors!.filter((e) => e.kind !== 'mock.worker')
      }
    ]
  })
  const remoteNode = new TrussRuntime({
    name: 'gpu-worker-node',
    capabilities: ['gpu:h100'],
    plugins: [
      {
        id: 'test.remote',
        version: '0.1.0',
        executors: mockPlugin.executors!.filter((e) => e.kind === 'mock.worker')
      }
    ]
  })

  const socketPath = join(tmpdir(), `truss-test-${randomUUID().slice(0, 8)}.sock`)
  await localNode.listen({ token: 'local-tok', socketPath })
  const remoteServer = await remoteNode.listen({
    token: 'remote-tok',
    ws: { host: '127.0.0.1', port: 0 }
  })

  const client = new TrussRpcClient({
    endpoint: `unix://${socketPath}`,
    token: 'local-tok'
  })

  try {
    const remoteInfo = remoteNode.getNodeInfo()
    const peer = await client.call('node.peers.connect', {
      url: `ws://127.0.0.1:${remoteServer.wsPort}`,
      token: 'remote-tok',
      expectedFingerprint: remoteInfo.fingerprint
    })
    assert.equal(peer.nodeId, remoteInfo.nodeId)

    const ws = await client.call('workspace.create', {
      name: 'fed-ws',
      domain: 'beam.cad',
      rootPath: '/tmp/truss-fed',
      metadata: {}
    })

    const run = await client.call('run.create', {
      workspaceId: ws.id,
      title: 'Federated Revision Test',
      metadata: {},
      tasks: [
        {
          id: 'plan',
          executorKind: 'mock.planner',
          dependsOn: [],
          input: { delayMs: 10 },
          maxRetries: 0
        },
        {
          id: 'solve',
          executorKind: 'mock.worker',
          dependsOn: ['plan'],
          target: { requiredCapabilities: ['gpu:h100'] },
          maxRetries: 1,
          gateAfter: { prompt: 'Review CAD solve output' },
          input: { failOnce: true, askQuestion: 'Tolerance?', delayMs: 10 }
        },
        {
          id: 'bundle',
          executorKind: 'mock.assembler',
          dependsOn: ['solve'],
          input: { delayMs: 10 },
          maxRetries: 0
        }
      ]
    })

    const ac = new AbortController()
    let revisionsRequested = 0

    for await (const env of client.subscribe(
      'events.subscribe',
      { runId: run.id, afterSeq: 0 },
      { signal: ac.signal }
    )) {
      const ev = env.event
      if (ev.type === 'worker.event' && ev.event.type === 'question') {
        await client.call('task.sendInput', {
          runId: run.id,
          taskId: ev.taskId,
          text: '0.01mm',
          replyToQuestionId: ev.event.questionId
        })
      } else if (ev.type === 'gate.opened') {
        if (revisionsRequested === 0) {
          revisionsRequested += 1
          await client.call('gate.resolve', {
            gateId: ev.gate.id,
            decision: 'revise',
            feedback: 'Tighten tolerance to 0.005mm',
            resolvedBy: 'engineer'
          })
        } else {
          await client.call('gate.resolve', {
            gateId: ev.gate.id,
            decision: 'approve',
            resolvedBy: 'engineer'
          })
        }
      } else if (ev.type === 'run.status' && ev.status !== 'running') {
        ac.abort()
      }
    }

    const finalRun = await client.call('run.get', { runId: run.id })
    assert.equal(finalRun.status, 'succeeded')

    const solveTask = finalRun.tasks.find((t) => t.taskId === 'solve')!
    assert.equal(solveTask.assignedNodeId, remoteInfo.nodeId)
    // Attempt 1 failed (failOnce), Attempt 2 completed & hit review gate (revised), Attempt 3 approved.
    assert.equal(solveTask.attempts, 3)

    const { artifacts } = await client.call('artifact.list', { runId: run.id })
    const solveArtifacts = artifacts.filter((a) => a.taskId === 'solve')
    assert.equal(solveArtifacts.length, 2)
    assert.equal(solveArtifacts[1]!.metadata.revisionFeedback, 'Tighten tolerance to 0.005mm')

    const annotation = await client.call('artifact.annotate', {
      artifactId: solveArtifacts[1]!.id,
      author: 'engineer',
      anchor: { type: 'spatial-3d', partId: 'bracket-01', point: [10, 20, 30] },
      comment: 'Verified clearance'
    })
    const loaded = await client.call('artifact.get', { artifactId: solveArtifacts[1]!.id })
    assert.equal(loaded.annotations.length, 1)
    assert.equal(loaded.annotations[0]!.id, annotation.id)
  } finally {
    await client.close()
    await localNode.close()
    await remoteNode.close()
  }
})

test('an incompatible replacement leaves no routable peer', async (t) => {
  const runtime = new TrussRuntime({ name: 'local' })
  const token = 'test'
  let protocolVersion = 1
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        ...runtime.getNodeInfo(), nodeId: 'remote', executors: ['test'], protocolVersion
      })
    }
  })
  await server.start()
  t.after(async () => {
    await runtime.close()
    await server.stop()
  })
  const options = { url: `ws://127.0.0.1:${server.wsPort}`, token }
  await runtime.federation.connectPeer(options)
  const peer = runtime.federation.resolvePeer('test')
  assert.ok(peer)
  protocolVersion = 2
  await assert.rejects(runtime.federation.connectPeer(options), /RPC protocol version.*1.*2/i)
  assert.equal(runtime.federation.resolvePeer('test'), null)
  assert.equal(peer.client.isConnected, false)
  protocolVersion = 1
  await assert.rejects(peer.client.call('node.info'), /Peer connection closed/)
  await runtime.federation.connectPeer(options)
  protocolVersion = NaN
  await assert.rejects(runtime.federation.connectPeer(options), /invalid node.info/i)
  assert.equal(runtime.federation.resolvePeer('test'), null)
})

for (const replacement of ['compatible', 'incompatible', 'shutdown']) {
  test(`pending peer cannot register after ${replacement} replacement`, { timeout: 5000 }, async (t) => {
    const runtime = new TrussRuntime({ name: 'local' })
    const token = 'test'
    const started = new AbortController()
    const release = new AbortController()
    const server = new TrussRpcServer({
      token,
      ws: { port: 0 },
      handlers: {
        'node.info': async () => {
          const first = !started.signal.aborted
          if (first) {
            started.abort()
            await once(release.signal, 'abort')
          }
          return {
            ...runtime.getNodeInfo(),
            nodeId: first ? 'old' : 'new',
            executors: ['test'],
            protocolVersion: !first && replacement === 'incompatible' ? 2 : 1
          }
        }
      }
    })
    await server.start()
    t.after(async () => {
      release.abort()
      await runtime.close()
      await server.stop()
    })
    const options = { url: `ws://127.0.0.1:${server.wsPort}`, token }
    const ready = once(started.signal, 'abort')
    const old = assert.rejects(runtime.federation.connectPeer(options))
    await ready
    if (replacement === 'shutdown') await runtime.federation.closeAll()
    else if (replacement === 'compatible') await runtime.federation.connectPeer(options)
    else await assert.rejects(runtime.federation.connectPeer(options), /RPC protocol version/)
    release.abort()
    await old
    const expected = replacement === 'compatible' ? ['new'] : []
    assert.deepEqual(runtime.federation.listPeers().map((peer) => peer.nodeId), expected)
    assert.equal(runtime.federation.resolvePeer('test')?.record.nodeId, expected[0])
  })
}

test('a failed pending handshake does not reserve its node ID', { timeout: 5000 }, async (t) => {
  const runtime = new TrussRuntime({ name: 'local' })
  const token = 'test'
  const started = new AbortController()
  const release = new AbortController()
  let probes = 0
  const source = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': async () => {
        probes++
        if (probes === 1) {
          started.abort()
          await once(release.signal, 'abort')
          return { ...runtime.getNodeInfo(), nodeId: 'ghost', executors: ['test'], protocolVersion: 1 }
        }
        return { ...runtime.getNodeInfo(), nodeId: 'other', executors: ['test'], protocolVersion: 2 }
      }
    }
  })
  const alias = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        ...runtime.getNodeInfo(), nodeId: 'nodeB', name: 'ghost', executors: ['test'], protocolVersion: 1
      })
    }
  })
  await source.start()
  await alias.start()
  t.after(async () => {
    release.abort()
    await runtime.close()
    await source.stop()
    await alias.stop()
  })

  const sourceOptions = { url: `ws://127.0.0.1:${source.wsPort}`, token }
  const old = assert.rejects(runtime.federation.connectPeer(sourceOptions))
  await once(started.signal, 'abort')
  await assert.rejects(runtime.federation.connectPeer(sourceOptions), /RPC protocol version/)
  release.abort()
  await old
  assert.deepEqual(runtime.federation.listPeers(), [])

  await runtime.federation.connectPeer({ url: `ws://127.0.0.1:${alias.wsPort}`, token })
  assert.equal(runtime.federation.resolvePeer('test', { node: 'ghost' })?.record.nodeId, 'nodeB')
})
