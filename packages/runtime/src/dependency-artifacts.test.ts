import assert from 'node:assert/strict'
import { tmpdir } from 'node:os'
import test from 'node:test'
import { TrussRuntime } from './index.js'

for (const scenario of ['revision', 'empty revision', 'retry', 'remote revision']) {
  test(`downstream receives only final dependency artifacts after ${scenario}`, async (t) => {
    const runtime = new TrussRuntime({ name: 'producer' })
    const consumer = scenario === 'remote revision' ? new TrussRuntime({ name: 'remote' }) : runtime
    t.after(async () => {
      await runtime.close()
      if (consumer !== runtime) await consumer.close()
    })
    const { store, orchestrator } = runtime
    const workspace = store.createWorkspace({
      name: 'artifacts', domain: 'test', nodeId: runtime.identity.nodeId, rootPath: tmpdir(), metadata: {}
    })
    const received: string[][] = []
    consumer.registerExecutor({
      kind: 'consume',
      async start({ dispatchId, upstreamArtifacts, emit }) {
        received.push(upstreamArtifacts.map((artifact) => artifact.uri))
        emit({ type: 'completed', summary: 'done', ts: Date.now() })
        return { dispatchId, async cancel() {} }
      }
    })
    if (consumer !== runtime) {
      const server = await consumer.listen({ token: 'test', ws: { host: '127.0.0.1', port: 0 } })
      await runtime.federation.connectPeer({
        url: `ws://127.0.0.1:${server.wsPort}`, token: 'test',
        expectedFingerprint: consumer.getNodeInfo().fingerprint
      })
    }

    const review = scenario !== 'retry'
    const final = scenario === 'empty revision' ? [] : ['file:///first', 'file:///second']
    runtime.registerExecutor({
      kind: 'produce',
      async start({ runId, taskId, dispatchId, emit }) {
        const draft = taskId === 'edit' && store.getTask(runId, taskId).attempts === 1
        const files = taskId === 'plain' ? ['file:///plain'] : draft ? ['file:///draft'] : final
        for (const uri of files) {
          emit({
            type: 'artifact', ts: Date.now(),
            artifact: { kind: 'text', mimeType: 'text/plain', uri, metadata: {} }
          })
        }
        if (draft && !review) {
          emit({ type: 'failed', code: 'RETRY', message: 'retry', ts: Date.now() })
        } else {
          emit({ type: 'completed', summary: 'done', ts: Date.now() })
        }
        return { dispatchId, async cancel() {} }
      }
    })
    const producer = { executorKind: 'produce', input: {}, maxRetries: 1, dependsOn: [] }
    const { id: runId } = orchestrator.createAndStartRun({
      workspaceId: workspace.id, metadata: {},
      tasks: [
        { ...producer, id: 'plain' },
        { ...producer, id: 'edit', gateAfter: review },
        {
          id: 'consume', executorKind: 'consume', input: {}, maxRetries: 0,
          dependsOn: ['edit', 'plain'], target: { node: consumer.identity.nodeId }
        }
      ]
    })
    if (review) {
      for (const decision of ['revise', 'approve'] as const) {
        const open = () => store.listGates({ runId, status: 'open' })[0]
        await t.waitFor(() => assert.ok(open()))
        assert.deepEqual(received, [])
        orchestrator.resolveGate({ gateId: open()!.id, decision, resolvedBy: 'operator' })
      }
    }
    await t.waitFor(() => assert.equal(store.getRun(runId).status, 'succeeded'))
    const history = store.listArtifacts({ runId, taskId: 'edit' })
    assert.deepEqual(history.map((artifact) => artifact.uri), ['file:///draft', ...final])
    assert.deepEqual(received, [['file:///plain', ...final]])
  })
}
