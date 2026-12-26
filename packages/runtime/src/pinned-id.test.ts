import assert from 'node:assert/strict'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import type { TaskTarget } from '@truss/protocol'
import { TrussRpcClient } from '@truss/transport'
import { generateNodeIdentity, isNodeId, TrussRuntime } from './index.js'

interface Host extends TrussRuntime {
  starts: string[]
}

function createHost(
  label: string,
  name: string,
  dataDir?: string,
  capabilities?: readonly string[]
): Host {
  const runtime = new TrussRuntime({
    name,
    ...(dataDir ? { dataDir } : {}),
    ...(capabilities ? { capabilities } : {})
  })
  const starts: string[] = []
  const host = Object.assign(runtime, { starts })
  runtime.registerExecutor({
    kind: 'probe',
    async start({ dispatchId, emit }) {
      starts.push(label)
      emit({ type: 'completed', summary: label, ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  return host
}

function fixture(
  t: TestContext,
  coordinatorName: string,
  options: {
    bNodeId?: string
    aCapabilities?: readonly string[]
    bCapabilities?: readonly string[]
  } = {}
) {
  const dataDir = mkdtempSync(join(tmpdir(), 'truss-pinned-id-'))
  const bDataDir = join(dataDir, 'b')
  if (options.bNodeId) {
    mkdirSync(bDataDir, { recursive: true })
    writeFileSync(
      join(bDataDir, 'identity.json'),
      JSON.stringify({ ...generateNodeIdentity(), nodeId: options.bNodeId }),
      { mode: 0o600 }
    )
  }
  let coordinator = createHost('C', coordinatorName, dataDir)
  const a = createHost('A', 'a', undefined, options.aCapabilities)
  const b = createHost('B', 'b', options.bNodeId ? bDataDir : undefined, options.bCapabilities)
  t.after(async () => {
    await coordinator.close()
    await a.close()
    await b.close()
    rmSync(dataDir, { recursive: true, force: true })
  })
  const workspace = coordinator.store.createWorkspace({
    name: 'pinned', domain: 'test', nodeId: coordinator.identity.nodeId, rootPath: '.', metadata: {}
  })
  const getCoordinator = () => coordinator
  async function restartCoordinator() {
    await coordinator.close()
    const prior = { ...coordinator.identity }
    coordinator = createHost('C', coordinatorName, dataDir)
    assert.equal(coordinator.identity.nodeId, prior.nodeId)
    assert.equal(coordinator.identity.fingerprint, prior.fingerprint)
  }
  async function listen(host: Host) {
    const server = await host.listen({ token: 'secret', ws: { host: '127.0.0.1', port: 0 } })
    return (name: string, expectedFingerprint?: string) => coordinator.federation.connectPeer({
      name, expectedFingerprint, url: `ws://127.0.0.1:${server.wsPort}`, token: 'secret'
    })
  }
  function dispatchRows(runId: string) {
    const db = new DatabaseSync(join(dataDir, 'truss.sqlite'))
    try {
      return db.prepare(
        `SELECT node_id, status FROM dispatches WHERE run_id = ? ORDER BY attempt`
      ).all(runId).map((row) => ({ ...row }))
    } finally {
      db.close()
    }
  }
  async function run(node: TaskTarget['node'], requiredCapabilities: string[] = []) {
    coordinator.starts.length = 0
    a.starts.length = 0
    b.starts.length = 0
    const run = coordinator.orchestrator.createAndStartRun({
      workspaceId: workspace.id,
      metadata: {},
      tasks: [{
        id: 'task',
        executorKind: 'probe',
        input: {},
        dependsOn: [],
        maxRetries: 0,
        target: { node, requiredCapabilities }
      }]
    })
    const read = () => coordinator.store.getTask(run.id, 'task')
    await t.waitFor(() => assert.ok(['failed', 'succeeded'].includes(read().status)))
    return { task: read(), rows: dispatchRows(run.id) }
  }
  return { a, b, bDataDir, workspace, getCoordinator, restartCoordinator, listen, run }
}

test('generated node IDs use the reserved exact-match format', () => {
  for (let i = 0; i < 8; i += 1) {
    assert.equal(isNodeId(generateNodeIdentity().nodeId), true)
  }
  for (const value of [
    'node_12345678-abc',
    'node_12345678-abcd',
    'node_12345678-ab',
    'node_1234567g-abc',
    'node_12345678-ABC',
    'node-12345678-abc',
    'local',
    'b'
  ]) {
    assert.equal(isNodeId(value), value === 'node_12345678-abc', value)
  }
})

for (const aliasFirst of [false, true]) {
  test(`custom node IDs resolve exactly and stay reserved for the session (alias first: ${aliasFirst})`, async (t) => {
    const { a, b, getCoordinator, listen, run } = fixture(t, 'home', {
      bNodeId: 'worker-42',
      aCapabilities: ['gpu']
    })
    const connectA = await listen(a)
    const connectB = await listen(b)
    const bId = b.identity.nodeId
    assert.equal(bId, 'worker-42')

    if (aliasFirst) {
      await connectA(bId)
      const beforeContact = await run(bId)
      // The shared target field cannot distinguish an unseen custom ID from this name.
      assert.equal(beforeContact.task.status, 'succeeded')
      assert.equal(beforeContact.task.assignedNodeId, a.identity.nodeId)
      assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], ['A'], []])
      assert.deepEqual(beforeContact.rows, [{ node_id: a.identity.nodeId, status: 'succeeded' }])
      await connectB('unique')
    } else {
      await connectB('unique')
      const only = await run(bId)
      assert.equal(only.task.status, 'succeeded')
      assert.equal(only.task.assignedNodeId, bId)
      assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], ['B']])
      assert.deepEqual(only.rows, [{ node_id: bId, status: 'succeeded' }])
      await connectA(bId)
    }

    const pinned = await run(bId)
    assert.equal(pinned.task.status, 'succeeded')
    assert.equal(pinned.task.assignedNodeId, bId)
    assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], ['B']])
    assert.deepEqual(pinned.rows, [{ node_id: bId, status: 'succeeded' }])

    const alias = await run('unique')
    assert.equal(alias.task.status, 'succeeded')
    assert.equal(alias.task.assignedNodeId, bId)
    assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], ['B']])

    const missing = await run(bId, ['gpu'])
    assert.equal(missing.task.status, 'failed')
    assert.equal(missing.task.assignedNodeId, null)
    assert.match(missing.task.error ?? '', /lacks capabilities \[gpu\]/)
    assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], []])
    assert.deepEqual(missing.rows, [{ node_id: '', status: 'failed' }])

    await connectA('same')
    await connectB('same')
    const ambiguous = await run('same')
    assert.equal(ambiguous.task.status, 'failed')
    assert.equal(ambiguous.task.assignedNodeId, null)
    assert.match(ambiguous.task.error ?? '', /Ambiguous node name "same"/)
    assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], []])
    assert.deepEqual(ambiguous.rows, [{ node_id: '', status: 'failed' }])

    await connectA(bId)
    await getCoordinator().federation.disconnectPeer(bId)
    const disconnected = await run(bId)
    assert.equal(disconnected.task.status, 'failed')
    assert.equal(disconnected.task.assignedNodeId, null)
    assert.match(disconnected.task.error ?? '', /not connected/)
    assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], []])
    assert.deepEqual(disconnected.rows, [{ node_id: '', status: 'failed' }])

    await connectB('unique')
    const reconnected = await run(bId)
    assert.equal(reconnected.task.status, 'succeeded')
    assert.equal(reconnected.task.assignedNodeId, bId)
    assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], ['B']])

    await getCoordinator().federation.closeAll()
    await connectA(bId)
    const closed = await run(bId)
    assert.equal(closed.task.status, 'failed')
    assert.equal(closed.task.assignedNodeId, null)
    assert.match(closed.task.error ?? '', /not connected/)
    assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], []])
    assert.deepEqual(closed.rows, [{ node_id: '', status: 'failed' }])
  })
}

test('unseen generated IDs never fall back to a connected alias across trust and restart', async (t) => {
  const { a, b, getCoordinator, restartCoordinator, listen, run } = fixture(t, 'home')
  const connectA = await listen(a)
  const connectB = await listen(b)
  const bId = b.identity.nodeId
  assert.match(bId, /^node_[0-9a-f]{8}-[0-9a-f]{3}$/)

  await connectA(bId)
  const beforeJoin = await run(bId)
  assert.equal(beforeJoin.task.status, 'failed')
  assert.equal(beforeJoin.task.assignedNodeId, null)
  assert.match(beforeJoin.task.error ?? '', /not connected/)
  assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], []])
  assert.deepEqual(beforeJoin.rows, [{ node_id: '', status: 'failed' }])

  await assert.rejects(connectB('untrusted', 'wrong-fingerprint'), /fingerprint mismatch/)
  const afterMismatch = await run(bId)
  assert.equal(afterMismatch.task.status, 'failed')
  assert.equal(afterMismatch.task.assignedNodeId, null)
  assert.match(afterMismatch.task.error ?? '', /not connected/)
  assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], []])
  assert.deepEqual(afterMismatch.rows, [{ node_id: '', status: 'failed' }])

  await restartCoordinator()
  await connectA(bId)
  const afterRestart = await run(bId)
  assert.equal(afterRestart.task.status, 'failed')
  assert.equal(afterRestart.task.assignedNodeId, null)
  assert.match(afterRestart.task.error ?? '', /not connected/)
  assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], []])
  assert.deepEqual(afterRestart.rows, [{ node_id: '', status: 'failed' }])

  await connectB('unique')
  const joined = await run(bId)
  assert.equal(joined.task.status, 'succeeded')
  assert.equal(joined.task.assignedNodeId, bId)
  assert.deepEqual([getCoordinator().starts, a.starts, b.starts], [[], [], ['B']])
  assert.deepEqual(joined.rows, [{ node_id: bId, status: 'succeeded' }])
})

test('unseen generated IDs never fall back to a coordinator with the same name', async (t) => {
  const b = createHost('B', 'b')
  t.after(() => b.close())
  const bId = b.identity.nodeId
  const { a, getCoordinator, listen, run } = fixture(t, bId)
  const connectA = await listen(a)
  await connectA('a-alias')

  const result = await run(bId)
  assert.equal(result.task.status, 'failed')
  assert.equal(result.task.assignedNodeId, null)
  assert.match(result.task.error ?? '', /not connected/)
  assert.deepEqual([getCoordinator().starts, a.starts], [[], []])
  assert.deepEqual(result.rows, [{ node_id: '', status: 'failed' }])
})


for (const aliasFirst of [false, true]) {
  test(`explicit node ID selector pins custom IDs without name fallback (alias first: ${aliasFirst})`, async (t) => {
    const { a, b, bDataDir, getCoordinator, restartCoordinator, listen, run } = fixture(t, 'worker-42', {
      bNodeId: 'worker-42',
      aCapabilities: ['gpu']
    })
    const connectA = await listen(a)
    const connectB = await listen(b)
    const select = { id: 'worker-42' }
    const bId = b.identity.nodeId
    assert.equal(bId, 'worker-42')
    const starts = () => [getCoordinator().starts, a.starts, b.starts]
    const failed = async (node: TaskTarget['node'], pattern: RegExp, capabilities: string[] = []) => {
      const result = await run(node, capabilities)
      assert.equal(result.task.status, 'failed')
      assert.equal(result.task.assignedNodeId, null)
      assert.match(result.task.error ?? '', pattern)
      assert.deepEqual(starts(), [[], [], []])
      assert.deepEqual(result.rows, [{ node_id: '', status: 'failed' }])
      return result
    }
    const succeeded = async (node: TaskTarget['node'], label: string, id: string, capabilities: string[] = []) => {
      const result = await run(node, capabilities)
      assert.equal(result.task.status, 'succeeded')
      assert.equal(result.task.assignedNodeId, id)
      assert.deepEqual(starts(), label === 'C' ? [['C'], [], []] : [[], [], ['B']])
      assert.deepEqual(result.rows, [{ node_id: id, status: 'succeeded' }])
      return result
    }

    // The coordinator shares the custom ID as its name, but no peer has that ID yet.
    await failed(select, /not connected/)
    if (aliasFirst) {
      await connectA('worker-42')
      await failed(select, /not connected/)
      await assert.rejects(connectB('unique', 'wrong-fingerprint'), /fingerprint mismatch/)
      await failed(select, /not connected/)
      await connectB('unique')
    } else {
      await connectB('unique')
      await succeeded(select, 'B', bId)
      await connectA('worker-42')
    }

    await succeeded(select, 'B', bId)
    await failed(select, /lacks capabilities \[gpu\]/, ['gpu'])
    await succeeded('worker-42', 'B', bId)
    await succeeded('unique', 'B', bId)
    await succeeded('local', 'C', getCoordinator().identity.nodeId)

    await getCoordinator().federation.disconnectPeer(bId)
    await failed(select, /not connected/)
    await assert.rejects(connectB('unique', 'wrong-fingerprint'), /fingerprint mismatch/)
    await failed(select, /not connected/)
    await connectB('unique', b.identity.fingerprint)
    await succeeded(select, 'B', bId)

    await getCoordinator().federation.closeAll()
    await connectA('worker-42')
    await failed(select, /not connected/)
    await connectB('unique')
    await succeeded(select, 'B', bId)

    await restartCoordinator()
    await failed(select, /not connected/)
    await connectA('worker-42')
    await failed(select, /not connected/)
    await connectB('unique')
    await succeeded(select, 'B', bId)

    await b.close()
    await t.waitFor(() => {
      assert.equal(
        getCoordinator().federation.listPeers().find((peer) => peer.nodeId === bId)?.status,
        'disconnected'
      )
    })
    const restartedB = createHost('B', 'b', bDataDir)
    t.after(() => restartedB.close())
    assert.equal(restartedB.identity.nodeId, bId)
    const connectRestartedB = await listen(restartedB)
    await connectRestartedB('unique')
    restartedB.starts.length = 0
    const afterWorkerRestart = await run(select)
    assert.equal(afterWorkerRestart.task.status, 'succeeded')
    assert.equal(afterWorkerRestart.task.assignedNodeId, bId)
    assert.deepEqual([getCoordinator().starts, a.starts, restartedB.starts], [[], [], ['B']])
    assert.deepEqual(afterWorkerRestart.rows, [{ node_id: bId, status: 'succeeded' }])
    await restartedB.close()
  })
}

test('explicit selector targets round-trip through RPC and survive restart', async (t) => {
  const { b, workspace, getCoordinator, restartCoordinator, listen } = fixture(t, 'home', {
    bNodeId: 'worker-42'
  })
  await (await listen(b))('unique')
  const coordinator = getCoordinator()
  const server = await coordinator.listen({ token: 'rpc', ws: { host: '127.0.0.1', port: 0 } })
  const client = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    token: 'rpc'
  })
  t.after(() => client.close())
  const run = await client.call('run.create', {
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{
      id: 'task',
      executorKind: 'probe',
      dependsOn: [],
      input: {},
      maxRetries: 0,
      target: { node: { id: 'worker-42' } }
    }]
  })
  const read = () => coordinator.store.getTask(run.id, 'task')
  await t.waitFor(() => assert.ok(['succeeded', 'failed'].includes(read().status)))
  const task = await client.call('task.get', { runId: run.id, taskId: 'task' })
  assert.equal(task.status, 'succeeded')
  assert.equal(task.assignedNodeId, 'worker-42')
  assert.deepEqual(task.target, { node: { id: 'worker-42' } })

  await restartCoordinator()
  const persisted = getCoordinator().store.getTask(run.id, 'task')
  assert.equal(persisted.status, 'succeeded')
  assert.equal(persisted.assignedNodeId, 'worker-42')
  assert.deepEqual(persisted.target, { node: { id: 'worker-42' } })
})
