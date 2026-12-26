import assert from 'node:assert/strict'
import { tmpdir } from 'node:os'
import test, { type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { TrussRuntime } from './index.js'

function beforeGateFixture(t: TestContext) {
  const runtime = new TrussRuntime({ name: 'before-gate' })
  t.after(() => runtime.close())
  const workspace = runtime.store.createWorkspace({
    name: 'before-gate',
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
      maxRetries: 0,
      gateBefore: id === 'b'
    }))
  }
  return { runtime, input }
}

test('stale before gates leave the task and gate list unchanged', (t) => {
  const { runtime, input } = beforeGateFixture(t)
  const { store } = runtime
  const { id } = store.createRun(input)
  store.updateTask(id, 'b', { status: 'ready' })
  const active = store.claimReadyTask(id, 'b', 0, 'first')
  assert.equal(store.openBeforeGate(id, 'b', 1, 'active'), undefined)
  assert.deepEqual(store.getTask(id, 'b'), active)

  const retry = store.updateTask(id, 'b', { status: 'ready', error: 'retry' })
  assert.equal(store.openBeforeGate(id, 'b', 0, 'stale'), undefined)
  assert.deepEqual(store.getTask(id, 'b'), retry)
  store.updateRunStatus(id, 'cancelled')
  assert.equal(store.openBeforeGate(id, 'b', 1, 'late'), undefined)
  assert.deepEqual(store.getTask(id, 'b'), retry)
  assert.deepEqual(store.listGates({ runId: id }), [])
})

for (const order of ['synchronous', 'delayed']) {
  test(`opens one before gate and starts B once after approval (${order} A completion)`, async (t) => {
    const { runtime, input } = beforeGateFixture(t)
    const { store, orchestrator } = runtime
    const starts: string[] = []
    const complete = new Map<string, () => void>()
    runtime.registerExecutor({
      kind: 'test.worker',
      async start({ taskId, dispatchId, emit }) {
        starts.push(taskId)
        const finish = () => emit({ type: 'completed', summary: 'done', ts: Date.now() })
        complete.set(taskId, finish)
        if (taskId === 'a' && order === 'synchronous') finish()
        return { dispatchId, async cancel() {} }
      }
    })

    const { id: runId } = orchestrator.createAndStartRun(input)
    // Let the original scheduling pass resume before inspecting the gate.
    await setImmediate()
    if (order === 'delayed') complete.get('a')!()

    const gates = store.listGates({ runId, status: 'open' })
    assert.equal(gates.length, 1)
    const gate = gates[0]!
    assert.equal(gate.phase, 'before')
    assert.equal(gate.taskId, 'b')
    assert.equal(store.getTask(runId, 'b').status, 'awaiting_gate')
    assert.deepEqual(starts, ['a'])
    const events = store.listEvents({ runId }).map(({ event }) => event)
    assert.deepEqual(
      events.filter(
        (e) => e.type === 'gate.opened' || (e.type === 'task.status' && e.status === 'awaiting_gate')
      ),
      [
        { type: 'task.status', runId, taskId: 'b', status: 'awaiting_gate' },
        { type: 'gate.opened', gate }
      ]
    )

    orchestrator.resolveGate({ gateId: gate.id, decision: 'approve', resolvedBy: 'operator' })
    await setImmediate()
    assert.deepEqual(starts, ['a', 'b'])
    assert.equal(store.getTask(runId, 'b').status, 'running')
    complete.get('b')!()
    await setImmediate()
    assert.equal(store.getRun(runId).status, 'succeeded')
    assert.equal(store.getTask(runId, 'b').attempts, 1)
    assert.deepEqual(store.listGates({ runId }).map((g) => g.status), ['approved'])
  })
}
