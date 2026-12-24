import assert from 'node:assert/strict'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import test from 'node:test'
import { TrussRpcClient, TrussRpcError } from '@truss/transport'
import { createMockWorkersPlugin, TrussRuntime } from './index.js'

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
