import assert from 'node:assert/strict'
import { tmpdir } from 'node:os'
import test, { type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import type { TaskSpec, WorkerEvent } from '@truss/protocol'
import { TrussRuntime } from './index.js'

function task(id: string, dependsOn: string[] = []): TaskSpec {
  return { id, dependsOn, executorKind: 'test.worker', input: {}, maxRetries: 0 }
}

async function startDag(t: TestContext, tasks: TaskSpec[]) {
  const runtime = new TrussRuntime({ name: 'dependency-failure' })
  t.after(() => runtime.close())
  const { store, orchestrator } = runtime
  const workspace = store.createWorkspace({
    name: 'dag', domain: 'test', nodeId: runtime.identity.nodeId, rootPath: tmpdir(), metadata: {}
  })
  const starts: string[] = []
  const workers = new Map<string, (event: WorkerEvent) => void>()
  runtime.registerExecutor({
    kind: 'test.worker',
    async start({ taskId, dispatchId, emit }) {
      starts.push(taskId)
      workers.set(taskId, emit)
      return { dispatchId, async cancel() {} }
    }
  })
  const { id: runId } = orchestrator.createAndStartRun({ workspaceId: workspace.id, metadata: {}, tasks })
  // Let local starts return their handles before emitting worker events.
  await setImmediate()
  const events = () => store.listEvents({ runId }).map(({ event }) => event)
  return {
    starts, store, orchestrator, runId,
    fail: () => workers.get('a')!({ type: 'failed', code: 'TEST', message: 'failed', ts: Date.now() }),
    complete: (id: string) => workers.get(id)!({ type: 'completed', summary: 'done', ts: Date.now() }),
    state() {
      const run = store.getRun(runId)
      return {
        run: run.status,
        tasks: Object.fromEntries(run.tasks.map((task) => [task.taskId, task.status]))
      }
    },
    cancellations: () => events().flatMap((e) =>
      e.type === 'task.status' && e.status === 'cancelled' ? [e.taskId] : []
    ).sort(),
    runStatuses: () => events().flatMap((e) => e.type === 'run.status' ? [e.status] : [])
  }
}

const chain = [task('a'), task('b', ['a']), task('c', ['b'])]

for (const order of ['abc', 'acb', 'bac', 'bca', 'cab', 'cba']) {
  test(`propagates failure through A → B → C in submission order ${order}`, async (t) => {
    const dag = await startDag(t, [...order].map((id) => chain.find((task) => task.id === id)!))
    dag.fail()
    await t.waitFor(() => assert.deepEqual(dag.state(), {
      run: 'failed', tasks: { a: 'failed', b: 'cancelled', c: 'cancelled' }
    }), { timeout: 1000 })
    assert.deepEqual(dag.starts, ['a'])
    assert.deepEqual(dag.cancellations(), ['b', 'c'])
    assert.deepEqual(dag.runStatuses(), ['failed'])
  })
}

test('cancels a shared descendant once and waits for an independent branch', async (t) => {
  const dag = await startDag(t, [
    task('end', ['join']), task('join', ['b', 'c', 'other']),
    task('b', ['a']), task('c', ['a']), task('a'), task('other')
  ])
  dag.fail()
  await setImmediate()
  assert.deepEqual(dag.cancellations(), ['b', 'c', 'end', 'join'])
  assert.equal(dag.state().tasks.other, 'running')
  assert.equal(dag.state().run, 'running')
  assert.deepEqual(dag.runStatuses(), [])
  dag.complete('other')
  await setImmediate()
  assert.equal(dag.state().tasks.other, 'succeeded')
  assert.deepEqual(dag.starts, ['a', 'other'])
  assert.deepEqual(dag.cancellations(), ['b', 'c', 'end', 'join'])
  assert.deepEqual(dag.runStatuses(), ['failed'])
})

test('keeps descendants pending through a retry and starts them after success', async (t) => {
  const dag = await startDag(t, [
    task('c', ['b']), task('b', ['a']), { ...task('a'), maxRetries: 1 }
  ])
  dag.fail()
  await setImmediate()
  assert.deepEqual(dag.starts, ['a', 'a'])
  assert.deepEqual(dag.state(), {
    run: 'running', tasks: { a: 'running', b: 'pending', c: 'pending' }
  })
  for (const id of ['a', 'b', 'c']) {
    dag.complete(id)
    await setImmediate()
  }
  assert.deepEqual(dag.starts, ['a', 'a', 'b', 'c'])
  assert.deepEqual(dag.cancellations(), [])
  assert.deepEqual(dag.runStatuses(), ['succeeded'])
})

test('does not repeat cancellation when a listener reenters scheduling', async (t) => {
  const dag = await startDag(t, [...chain, task('other'), task('active')])
  dag.store.onEvent(({ event }) => {
    if (event.type === 'task.status' && event.taskId === 'b' && event.status === 'cancelled') {
      dag.complete('other')
    }
  })
  dag.fail()
  await setImmediate()
  assert.equal(dag.state().run, 'running')
  assert.equal(dag.state().tasks.other, 'succeeded')
  assert.deepEqual(dag.cancellations(), ['b', 'c'])
  dag.complete('active')
  await setImmediate()
  assert.deepEqual(dag.runStatuses(), ['failed'])
})

test('a stale scheduling pass cannot promote a sibling twice', async (t) => {
  const dag = await startDag(t, [task('a'), task('b', ['a']), task('c', ['a']), task('other')])
  const ready: string[] = []
  dag.store.onEvent(({ event }) => {
    if (event.type !== 'task.status' || event.status !== 'ready') return
    ready.push(event.taskId)
    if (event.taskId === 'b') dag.complete('other')
  })
  dag.complete('a')
  await setImmediate()
  assert.equal(dag.state().tasks.other, 'succeeded')
  assert.deepEqual(ready, ['b', 'c'])
  assert.deepEqual(dag.starts.sort(), ['a', 'b', 'c', 'other'])
})

test('pending tasks cannot change after the run ends', async (t) => {
  const { store, runId } = await startDag(t, chain)
  const pending = store.getTask(runId, 'b')
  assert.equal(pending.status, 'pending')
  store.updateRunStatus(runId, 'cancelled')
  for (const status of ['ready', 'cancelled'] as const) {
    assert.equal(store.transitionPendingTask(runId, 'b', status), undefined)
    assert.deepEqual(store.getTask(runId, 'b'), pending)
  }
})

for (const phase of ['before', 'after']) {
  test(`waits for the ${phase} gate and propagates rejection`, async (t) => {
    const dag = await startDag(t, [
      task('c', ['b']), task('b', ['a']),
      { ...task('a'), gateBefore: phase === 'before', gateAfter: phase === 'after' }
    ])
    if (phase === 'after') dag.complete('a')
    const [gate] = dag.store.listGates({ runId: dag.runId, status: 'open' })
    assert.ok(gate)
    assert.deepEqual(dag.state(), {
      run: 'running',
      tasks: { a: phase === 'before' ? 'awaiting_gate' : 'review_gate', b: 'pending', c: 'pending' }
    })
    dag.orchestrator.resolveGate({ gateId: gate.id, decision: 'reject', resolvedBy: 'operator' })
    await setImmediate()
    assert.deepEqual(dag.starts, phase === 'before' ? [] : ['a'])
    assert.deepEqual(dag.cancellations(), phase === 'before' ? ['a', 'b', 'c'] : ['b', 'c'])
    assert.deepEqual(dag.runStatuses(), [phase === 'before' ? 'cancelled' : 'failed'])
  })
}
