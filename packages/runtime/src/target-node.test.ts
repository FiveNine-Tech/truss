import assert from 'node:assert/strict'
import test from 'node:test'
import { TrussRuntime } from './index.js'

for (const aliasFirst of [true, false]) {
  test(`explicit targets prefer IDs and reject ambiguous names (alias first: ${aliasFirst})`, async (t) => {
    const a = new TrussRuntime({ name: 'a', capabilities: ['gpu'] })
    const b = new TrussRuntime({ name: 'b' })
    const local = new TrussRuntime({ name: aliasFirst ? a.identity.nodeId : 'home' })
    const starts: string[] = []
    for (const host of [local, a, b]) {
      t.after(() => host.close())
      host.registerExecutor({
        kind: 'test',
        async start({ dispatchId, emit }) {
          starts.push(host.identity.nodeId)
          emit({ type: 'completed', summary: 'done', ts: Date.now() })
          return { dispatchId, async cancel() {} }
        }
      })
    }
    const workspace = local.store.createWorkspace({
      name: 'test', domain: 'test', nodeId: local.identity.nodeId, rootPath: '.', metadata: {}
    })
    async function check(node: string | undefined, expected: TrussRuntime | RegExp, requiredCapabilities?: string[]) {
      starts.length = 0
      const run = local.orchestrator.createAndStartRun({
        workspaceId: workspace.id,
        metadata: {},
        tasks: [{ id: 'task', executorKind: 'test', input: {}, dependsOn: [], maxRetries: 0, target: { node, requiredCapabilities } }]
      })
      const read = () => local.store.getTask(run.id, 'task')
      await t.waitFor(() => assert.ok(['succeeded', 'failed'].includes(read().status)))
      const task = read()
      if (expected instanceof RegExp) {
        assert.deepEqual(starts, [])
        assert.equal(task.status, 'failed')
        assert.match(task.error ?? '', expected)
      } else {
        assert.deepEqual(starts, [expected.identity.nodeId])
        assert.equal(task.assignedNodeId, expected.identity.nodeId)
        assert.equal(task.status, 'succeeded')
      }
    }
    async function listen(host: TrussRuntime) {
      const server = await host.listen({ token: 'secret', ws: { host: '127.0.0.1', port: 0 } })
      return (name: string, expectedFingerprint?: string) => local.federation.connectPeer({
        name, expectedFingerprint, url: `ws://127.0.0.1:${server.wsPort}`, token: 'secret'
      })
    }
    const connectA = await listen(a)
    const connectB = await listen(b)
    if (!aliasFirst) await connectB('unique')
    await connectA(b.identity.nodeId)
    if (aliasFirst) await connectB('unique')
    await check(b.identity.nodeId, b)
    await check(b.identity.nodeId, /gpu/, ['gpu'])
    await check(undefined, a, ['gpu'])
    await check(a.identity.nodeId, a)
    await check('unique', b)
    await local.federation.disconnectPeer(b.identity.nodeId)
    await assert.rejects(connectB('unique', 'wrong'), /fingerprint mismatch/)
    await check(b.identity.nodeId, /not connected/)
    await connectB('shared')
    await connectA('shared')
    await check('shared', /ambiguous/i)
    if (!aliasFirst) {
      await check('home', local)
      await connectA('home')
      await check('home', /ambiguous/i)
    }
    await connectA('local')
    await connectB(local.identity.nodeId)
    await check('local', local)
    await check(local.identity.nodeId, local)
    await check(undefined, local)
  })
}
