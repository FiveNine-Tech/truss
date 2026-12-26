import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import type { GateRecord, RuntimeEventEnvelope, WorkerLaunchContext } from '@truss/protocol'
import { TrussOrchestrator, TrussStore } from '@truss/orchestrator'
import { TrussRuntime } from './index.js'

async function fixture(
  t: TestContext,
  phase: 'before' | 'after' = 'before',
  beforeRun?: (runtime: TrussRuntime, starts: WorkerLaunchContext[]) => void
) {
  const dataDir = mkdtempSync(join(tmpdir(), 'truss-gate-'))
  const runtime = new TrussRuntime({ dataDir, name: 'first' })
  const path = join(dataDir, 'truss.sqlite')
  const db = new DatabaseSync(path)
  const starts: WorkerLaunchContext[] = []
  const live: RuntimeEventEnvelope[] = []
  async function start(ctx: WorkerLaunchContext) {
    starts.push(ctx)
    return { dispatchId: ctx.dispatchId, async cancel() {} }
  }
  runtime.registerExecutor({ kind: 'test.worker', start })

  // Race independent store connections without opening a second runtime.
  const connection = new TrussStore(path)
  const second = {
    store: connection,
    orchestrator: new TrussOrchestrator(connection, {
      async startDispatch(params, onEvent, onAssigned) {
        const { nodeId } = runtime.identity
        onAssigned?.(nodeId)
        const handle = await start({
          ...params, nodeId, signal: new AbortController().signal, emit: event => onEvent(event, nodeId)
        })
        return { nodeId, handle }
      }
    })
  }
  for (const node of [runtime, second]) {
    node.store.onEvent((event) => live.push(event))
  }
  t.after(async () => {
    await setImmediate()
    db.close()
    await second.orchestrator.close()
    connection.close()
    await runtime.close()
    rmSync(dataDir, { recursive: true, force: true })
  })

  const { store, orchestrator } = runtime
  const workspace = store.createWorkspace({
    name: 'gate', domain: 'test', nodeId: runtime.identity.nodeId, rootPath: dataDir, metadata: {}
  })
  beforeRun?.(runtime, starts)
  const { id: runId } = orchestrator.createAndStartRun({
    workspaceId: workspace.id,
    metadata: {},
    tasks: [{
      id: 'a', executorKind: 'test.worker', input: { keep: true }, dependsOn: [],
      maxRetries: 1, gateBefore: phase === 'before', gateAfter: true
    }]
  })
  const complete = () => starts.at(-1)!.emit({ type: 'completed', summary: 'done', ts: Date.now() })
  await setImmediate()
  if (phase === 'after') complete()
  const current = () => store.listGates({ runId, status: 'open' }).at(-1)!
  const task = () => store.getTask(runId, 'a')
  const events = () => second.store.listEvents({ runId, workspaceId: workspace.id })
  const snapshot = () => ({
    run: store.getRun(runId), gates: store.listGates({ runId }), events: events(),
    live: [...live], starts: starts.map((ctx) => ctx.dispatchId)
  })
  const gateId = store.listGates({ runId })[0]!.id
  const answer = { gateId, decision: 'approve', resolvedBy: 'operator' } as const
  return { runtime, db, store, orchestrator, second, runId, starts, live, complete, current, task, events, snapshot, answer }
}

for (const cancel of [true, false]) {
  test(`approval inside gate.opened waits for listeners ${cancel ? 'to cancel' : 'before starting'}`, async (t) => {
    const observed: number[] = []
    const { store, runId, task, live, events, starts, db } = await fixture(t, 'before', (runtime, calls) => {
      runtime.store.onEvent(({ event }) => {
        if (event.type === 'gate.opened') {
          runtime.orchestrator.resolveGate({ gateId: event.gate.id, decision: 'approve', resolvedBy: 'operator' })
        }
        if (event.type === 'gate.resolved') {
          observed.push(calls.length)
          if (cancel) void runtime.orchestrator.cancelRun(event.gate.runId)
        }
      })
    })
    assert.deepEqual(observed, [0])
    assert.equal(starts.length, cancel ? 0 : 1)
    assert.equal(task().attempts, starts.length)
    assert.equal(task().status, cancel ? 'cancelled' : 'running')
    assert.equal(store.getRun(runId).status, task().status)
    assert.equal(db.prepare('SELECT id FROM dispatches').all().length, starts.length)
    assert.deepEqual(live, events())
  })
}

test('a listener error does not skip cancellation or discard committed events', async (t) => {
  const { store, orchestrator, answer, runId, starts, events, live } = await fixture(t)
  store.onEvent(({ event }) => {
    if (event.type === 'gate.resolved') throw new Error('listener failed')
  })
  store.onEvent(({ event }) => {
    if (event.type === 'gate.resolved') void orchestrator.cancelRun(runId)
  })
  assert.throws(() => orchestrator.resolveGate(answer), /listener failed/)
  assert.equal(store.getRun(runId).status, 'cancelled')
  assert.equal(starts.length, 0)
  assert.deepEqual(live, events())
})

test('an interrupted older approval cannot bypass a new before revision', async (t) => {
  const { store, db, runId, orchestrator, answer, snapshot } = await fixture(t)
  const latest = store.createGate({ runId, taskId: 'a', phase: 'before', prompt: 'duplicate' })
  // Older versions could persist approval before failing to update the task.
  db.prepare("UPDATE gates SET status = 'approved', resolved_by = 'operator' WHERE id = ?").run(answer.gateId)
  const before = snapshot()
  assert.throws(
    () => orchestrator.resolveGate({ ...answer, gateId: latest.id, decision: 'revise' }),
    { code: 'CONFLICT' }
  )
  assert.deepEqual(snapshot(), before)
})

for (const conflict of [false, true]) {
  test(`two connections race to give ${conflict ? 'conflicting' : 'identical'} answers`, async (t) => {
    const { store, orchestrator, second, starts, live, task, events, answer } = await fixture(t)
    const read = store.getGate.bind(store)
    let winner: GateRecord | undefined
    // Pause after reading open and commit a competing approval on the other connection.
    store.getGate = (id) => {
      const gate = read(id)
      store.getGate = read
      assert.equal(gate.status, 'open')
      winner = second.orchestrator.resolveGate(answer)
      return gate
    }
    if (conflict) {
      assert.throws(() => orchestrator.resolveGate({ ...answer, decision: 'reject' }), { code: 'CONFLICT' })
    } else {
      assert.deepEqual(orchestrator.resolveGate(answer), winner)
    }
    await setImmediate()
    assert.ok(winner)
    assert.deepEqual(read(answer.gateId), winner)
    assert.equal(starts.length, 1)
    assert.equal(task().attempts, 1)
    assert.equal(task().status, 'running')
    assert.equal(events().filter(({ event }) => event.type === 'gate.resolved').length, 1)
    assert.deepEqual(live, events())
  })
}

for (const phase of ['before', 'after'] as const) {
  test(`reject once at the ${phase} gate and publish only committed events`, async (t) => {
    const { orchestrator, second, answer, events, live, task, runId, starts, snapshot } = await fixture(t, phase)
    const request = { ...answer, decision: 'reject', feedback: 'stop' } as const
    const status = phase === 'before' ? 'cancelled' : 'failed'
    const offset = live.length
    const resolved = orchestrator.resolveGate(request)
    assert.equal(resolved.status, 'rejected')
    assert.equal(starts.length, phase === 'before' ? 0 : 1)
    assert.equal(task().status, status)
    assert.equal(second.store.getRun(runId).status, status)
    assert.deepEqual(live.slice(offset).map(({ event }) => event), [
      { type: 'gate.resolved', gate: resolved },
      { type: 'task.status', runId, taskId: 'a', status, error: 'stop' },
      { type: 'run.status', runId, status }
    ])
    assert.deepEqual(live, events())
    const before = snapshot()
    assert.deepEqual(second.orchestrator.resolveGate(request), resolved)
    for (const change of [answer, { feedback: 'other' }, { resolvedBy: 'other' }]) {
      assert.throws(() => orchestrator.resolveGate({ ...request, ...change }), { code: 'CONFLICT' })
    }
    assert.deepEqual(snapshot(), before)
  })

  test(`cancellation invalidates an open ${phase} gate`, async (t) => {
    const { orchestrator, runId, answer, snapshot } = await fixture(t, phase)
    await orchestrator.cancelRun(runId)
    const before = snapshot()
    assert.throws(() => orchestrator.resolveGate(answer), { code: 'CONFLICT' })
    assert.deepEqual(snapshot(), before)
  })
}

test('only the latest gate for the waiting task can change it', async (t) => {
  const { orchestrator, store, runId, answer, snapshot, starts } = await fixture(t)
  const latest = store.createGate({ runId, taskId: 'a', phase: 'before', prompt: 'new' })
  const before = snapshot()
  assert.throws(() => orchestrator.resolveGate(answer), { code: 'CONFLICT' })
  assert.throws(
    () => orchestrator.resolveGate({ ...answer, gateId: latest.id, decision: 'revise' }),
    { code: 'CONFLICT' }
  )
  assert.deepEqual(snapshot(), before)
  orchestrator.resolveGate({ ...answer, gateId: latest.id })
  await setImmediate()
  assert.equal(starts.length, 1)
  assert.throws(() => orchestrator.resolveGate(answer), { code: 'CONFLICT' })
})

test('a before gate cannot authorize a later attempt', async (t) => {
  const { store, runId, orchestrator, answer, snapshot } = await fixture(t)
  store.updateTask(runId, 'a', { attempts: 1, currentDispatchId: 'previous' })
  const before = snapshot()
  assert.throws(() => orchestrator.resolveGate(answer), { code: 'CONFLICT' })
  assert.deepEqual(snapshot(), before)
})

test('a synchronous worker can receive approval before its start returns', async (t) => {
  const { runtime, answer, runId, live, events } = await fixture(t)
  runtime.registerExecutor({
    kind: 'test.worker',
    async start({ emit, dispatchId }) {
      emit({ type: 'completed', summary: 'done', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  let approval: GateRecord | undefined
  runtime.store.onEvent(({ event }) => {
    if (event.type !== 'gate.opened') return
    approval = runtime.orchestrator.resolveGate({ ...answer, gateId: event.gate.id })
  })
  runtime.orchestrator.resolveGate(answer)
  assert.equal(approval?.status, 'approved')
  await setImmediate()
  assert.equal(runtime.store.getRun(runId).status, 'succeeded')
  assert.deepEqual(runtime.orchestrator.resolveGate({ ...answer, gateId: approval.id }), approval)
  assert.deepEqual(live, events())
})

test('a stale gate cannot answer for a different state, phase, run status or attempt', async (t) => {
  const { orchestrator, store, runId, answer, task, snapshot } = await fixture(t, 'after')
  const original = task()
  function stale() {
    const before = snapshot()
    assert.throws(() => orchestrator.resolveGate(answer), { code: 'CONFLICT' })
    assert.deepEqual(snapshot(), before)
  }
  store.updateRunStatus(runId, 'failed')
  stale()
  store.updateRunStatus(runId, 'running')
  store.updateTask(runId, 'a', { status: 'running' })
  stale()
  store.updateTask(runId, 'a', { status: 'awaiting_gate' })
  stale()
  store.updateTask(runId, 'a', { status: 'review_gate', attempts: original.attempts + 1 })
  stale()
  store.updateTask(runId, 'a', { attempts: original.attempts, currentDispatchId: 'other' })
  stale()
})

test('before revision, retry and review revision each preserve the previous answer', async (t) => {
  const { orchestrator, answer, current, starts, complete, snapshot, task, events, live } = await fixture(t)
  const revise = { ...answer, decision: 'revise', feedback: 'first' } as const
  const first = orchestrator.resolveGate(revise)
  assert.equal(first.status, 'revised')
  assert.equal(starts.length, 0)
  const approve = { ...answer, gateId: current().id }
  assert.notEqual(approve.gateId, revise.gateId)
  const approved = orchestrator.resolveGate(approve)
  await setImmediate()
  assert.deepEqual(starts[0]!.input, { keep: true, _revisionFeedback: 'first' })
  starts[0]!.emit({ type: 'failed', code: 'RETRY', message: 'retry', ts: Date.now() })
  await setImmediate()
  assert.equal(starts.length, 2)
  complete()
  const review = { ...revise, gateId: current().id, feedback: 'again' }
  const revised = orchestrator.resolveGate(review)
  await setImmediate()
  assert.equal(starts.length, 3)
  assert.deepEqual(starts[2]!.input, { keep: true, _revisionFeedback: 'again' })
  complete()
  const before = snapshot()
  assert.deepEqual(orchestrator.resolveGate(revise), first)
  assert.deepEqual(orchestrator.resolveGate(approve), approved)
  assert.deepEqual(orchestrator.resolveGate(review), revised)
  assert.throws(() => orchestrator.resolveGate({ ...approve, feedback: '' }), { code: 'CONFLICT' })
  assert.throws(() => orchestrator.resolveGate({ ...review, decision: 'approve' }), { code: 'CONFLICT' })
  assert.deepEqual(snapshot(), before)
  orchestrator.resolveGate({ ...answer, gateId: current().id })
  assert.equal(task().status, 'succeeded')
  assert.equal(task().attempts, 3)
  assert.deepEqual(live, events())
})

test('a listener can write after commit without overtaking the second resolution event', async (t) => {
  const { store, orchestrator, answer, runId, live, events } = await fixture(t, 'after')
  store.onEvent(({ event }) => {
    if (event.type !== 'gate.resolved') return
    assert.equal(events().at(-1)?.event.type, 'task.status')
    const message = store.sendMail({ runId, from: 'reviewer', to: 'operator' })
    store.appendEvent({ type: 'mailbox.message', message }, { runId, workspaceId: store.getRun(runId).workspaceId })
  })
  orchestrator.resolveGate(answer)
  assert.deepEqual(live, events())
})

for (const operation of ['UPDATE ON gates', 'UPDATE ON tasks', 'INSERT ON events']) {
  test(`roll back resolution on failure during ${operation}`, async (t) => {
    const { db, orchestrator, store, second, runId, answer, snapshot, live, events } = await fixture(t, 'after')
    const when = operation === 'INSERT ON events' ? "WHEN json_extract(NEW.payload_json, '$.type') = 'task.status'" : ''
    db.exec(`CREATE TRIGGER fail AFTER ${operation} ${when} BEGIN SELECT RAISE(ABORT, 'injected'); END`)
    const before = snapshot()
    assert.throws(() => orchestrator.resolveGate(answer), /injected/)
    assert.deepEqual(snapshot(), before)
    db.exec('DROP TRIGGER fail')
    const offset = live.length
    store.onEvent(({ event }) => {
      if (event.type !== 'gate.resolved') return
      assert.equal(second.store.getTask(runId, 'a').status, 'succeeded')
      assert.equal(second.store.getRun(runId).status, 'running')
      assert.deepEqual(events().slice(offset).map((e) => e.event.type), ['gate.resolved', 'task.status'])
      assert.deepEqual(second.orchestrator.resolveGate(answer), event.gate)
    })
    orchestrator.resolveGate(answer)
    assert.deepEqual(live, events())
    assert.equal(live.length, offset + 3)
  })
}
