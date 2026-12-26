import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { generateNodeIdentity, isNodeId, TrussRuntime } from './index.js'

interface Host extends TrussRuntime {
  starts: string[]
}

function createHost(label: string, name: string, dataDir?: string): Host {
  const runtime = new TrussRuntime({ name, ...(dataDir ? { dataDir } : {}) })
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

function fixture(t: TestContext, coordinatorName: string) {
  const dataDir = mkdtempSync(join(tmpdir(), 'truss-pinned-id-'))
  let coordinator = createHost('C', coordinatorName, dataDir)
  const a = createHost('A', 'a')
  const b = createHost('B', 'b')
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
  async function run(node: string) {
    coordinator.starts.length = 0
    a.starts.length = 0
    b.starts.length = 0
    const run = coordinator.orchestrator.createAndStartRun({
      workspaceId: workspace.id,
      metadata: {},
      tasks: [{
        id: 'task', executorKind: 'probe', input: {}, dependsOn: [], maxRetries: 0, target: { node }
      }]
    })
    const read = () => coordinator.store.getTask(run.id, 'task')
    await t.waitFor(() => assert.ok(['failed', 'succeeded'].includes(read().status)))
    return { task: read(), rows: dispatchRows(run.id) }
  }
  return { a, b, getCoordinator, restartCoordinator, listen, run }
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
