import assert from 'node:assert/strict'
import test, { type TestContext } from 'node:test'
import type { TaskTarget } from '@truss/protocol'
import { TrussRuntime } from './index.js'

async function fixture(t: TestContext) {
  const local = new TrussRuntime({ name: 'local-node', capabilities: ['cpu', 'gpu:h100'] })
  const remote = new TrussRuntime({ name: 'worker', capabilities: ['cpu', 'gpu'] })
  t.after(async () => {
    await local.close()
    await remote.close()
  })
  const starts: string[] = []
  for (const host of [local, remote]) {
    for (const [kind, requiredCapabilities] of [
      ['plain', []], ['accelerated', ['cpu', 'gpu']], ['unsupported', ['cpu', 'cuda']]
    ] as const) {
      host.registerExecutor({
        kind, requiredCapabilities,
        async start({ dispatchId, emit }) {
          starts.push(host.name)
          emit({ type: 'completed', summary: 'done', ts: Date.now() })
          return { dispatchId, async cancel() {} }
        }
      })
    }
  }
  const server = await remote.listen({ token: 'test', ws: { host: '127.0.0.1', port: 0 } })
  const peer = await local.federation.connectPeer({
    name: 'alias', url: `ws://127.0.0.1:${server.wsPort}`, token: 'test'
  })
  const workspace = local.store.createWorkspace({
    name: 'test', domain: 'test', nodeId: local.identity.nodeId, rootPath: '.', metadata: {}
  })
  async function run(executorKind: string, target?: TaskTarget) {
    starts.length = 0
    const run = local.orchestrator.createAndStartRun({
      workspaceId: workspace.id, metadata: {},
      tasks: [{ id: 'a', executorKind, dependsOn: [], input: {}, maxRetries: 0, target }]
    })
    const task = () => local.store.getTask(run.id, 'a')
    await t.waitFor(() => assert.ok(['failed', 'succeeded'].includes(task().status)))
    return task()
  }
  return { run, starts, peer }
}

test('explicit targets reject missing task capabilities without fallback', async (t) => {
  const { run, starts, peer } = await fixture(t)
  const targets = [['local', 'gpu'], ['alias', 'gpu:h100'], [peer.nodeId, 'gpu:h100']] as const
  for (const [node, missing] of targets) {
    const task = await run('plain', { node, requiredCapabilities: ['cpu', missing] })
    assert.deepEqual(starts, [])
    assert.equal(task.status, 'failed')
    assert.ok(task.error?.includes(missing))
    assert.equal(task.assignedNodeId, null)
  }
})

test('each host enforces its executor requirements even without task requirements', async (t) => {
  const { run, starts } = await fixture(t)
  for (const node of ['local', 'alias', undefined]) {
    const task = await run('unsupported', { node })
    assert.deepEqual(starts, [])
    assert.match(task.error ?? '', /cuda/)
  }
  assert.equal((await run('accelerated', { node: 'local' })).status, 'failed')
  assert.deepEqual(starts, [])
})

test('the receiver rechecks task requirements against stale peer information', async (t) => {
  const { run, starts, peer } = await fixture(t)
  peer.capabilities.push('cuda')
  for (const node of ['alias', undefined]) {
    const task = await run('plain', { node, requiredCapabilities: ['gpu', 'cuda'] })
    assert.deepEqual(starts, [])
    assert.equal(task.assignedNodeId, peer.nodeId)
    assert.match(task.error ?? '', /cuda/)
  }
})

test('automatic placement and pinned hosts start eligible executors once', async (t) => {
  const { run, starts } = await fixture(t)
  assert.equal((await run('plain')).status, 'succeeded')
  assert.deepEqual(starts, ['local-node'])
  for (const node of ['alias', undefined]) {
    assert.equal((await run('accelerated', { node, requiredCapabilities: ['cpu', 'gpu'] })).status, 'succeeded')
    assert.deepEqual(starts, ['worker'])
  }
  const task = await run('plain', { requiredCapabilities: ['gpu', 'cuda'] })
  assert.equal(task.status, 'failed')
  assert.deepEqual(starts, [])
})
