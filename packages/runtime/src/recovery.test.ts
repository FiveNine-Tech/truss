import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { TrussStore } from '@truss/orchestrator'
import { TrussRuntime } from './index.js'

const task = (id: string, ...dependsOn: string[]) => ({
  id, dependsOn, executorKind: 'test', input: {}, maxRetries: 2
})

function fixture(t: TestContext) {
  const dataDir = mkdtempSync(join(tmpdir(), 'restart-'))
  const open = () => new TrussRuntime({ name: 'test', dataDir })
  const runtime = open()
  const path = join(dataDir, 'truss.sqlite')
  const db = new DatabaseSync(path)
  t.after(async () => {
    db.close()
    await runtime.close()
    rmSync(dataDir, { recursive: true, force: true })
  })
  const { id: workspaceId } = runtime.store.createWorkspace({
    name: 'test', domain: 'test', rootPath: dataDir, nodeId: runtime.identity.nodeId, metadata: {}
  })
  return { runtime, open, path, db, dataDir, base: { workspaceId, metadata: {} } }
}

test('restart fails interrupted attempts once and rolls back a failed recovery', async t => {
  const { runtime, open, path, db, base } = fixture(t)
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      emit({ type: 'question', questionId: 'q', prompt: 'Continue?', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  const { id: runId } = runtime.orchestrator.createAndStartRun({
    ...base, tasks: [task('a'), task('b', 'a'), task('c', 'b')]
  })
  await setImmediate()
  const raw = new TrussStore(path)
  const paused = raw.getTask(runId, 'a')
  assert.equal(paused.status, 'paused_question')
  const before = raw.listEvents({ runId })
  await runtime.close()
  db.exec(`CREATE TRIGGER fault BEFORE INSERT ON events
    WHEN json_extract(NEW.payload_json, '$.type') = 'run.status' BEGIN SELECT RAISE(IGNORE); END`)
  assert.throws(open, /Cannot record run.status/)
  assert.deepEqual(raw.getTask(runId, 'a'), paused)
  assert.deepEqual(raw.listEvents({ runId }), before)
  assert.equal(db.prepare('SELECT status FROM dispatches').get()?.status, 'running')
  db.exec('DROP TRIGGER fault')
  raw.close()
  await open().close()
  const next = open()
  const events = next.store.listEvents({ ...base, runId, afterSeq: before.at(-1)!.seq })
  assert.deepEqual(events.map(({ event }) => event.type === 'task.status'
    ? [event.taskId, event.status, event.dispatchId] : event), [
    ['a', 'failed', paused.currentDispatchId], ['b', 'cancelled', undefined],
    ['c', 'cancelled', undefined], { type: 'run.status', runId, status: 'failed' }
  ])
  assert.match(next.store.getTask(runId, 'a').error ?? '', /interrupt/i)
  assert.equal(db.prepare("SELECT id FROM dispatches WHERE status='failed' AND finished_at IS NOT NULL")
    .get()?.id, paused.currentDispatchId)
  await next.close()
})

test('SIGKILL leaves a claim that fails on restart without retry', async t => {
  const { runtime, open, base, dataDir } = fixture(t)
  await runtime.close()
  const child = spawnSync(process.execPath, ['--input-type=module', '-e', `
    import { TrussRuntime } from '${new URL('./index.js', import.meta.url).href}'
    const runtime = new TrussRuntime({ name: 'child', dataDir: ${JSON.stringify(dataDir)} })
    runtime.registerExecutor({ kind: 'test', start() { process.kill(process.pid, 'SIGKILL') } })
    runtime.orchestrator.createAndStartRun(${JSON.stringify({ ...base, tasks: [task('a')] })})
  `], { timeout: 10000 })
  assert.equal(child.signal, 'SIGKILL', child.stderr.toString())
  const next = open()
  const [run] = next.store.listRuns()
  assert.equal(run!.status, 'failed')
  assert.equal(run!.tasks[0]!.attempts, 1)
  await next.close()
})

test('restart preserves actionable gates and artifacts but fails stranded work', async t => {
  const { runtime, open, base } = fixture(t)
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      emit({ type: 'artifact', ts: Date.now(), artifact: {
        kind: 'text', mimeType: 'text/plain', uri: 'file:///draft', metadata: {}
      } })
      emit({ type: 'completed', summary: 'done', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  const { id: runId } = runtime.orchestrator.createAndStartRun({
    ...base, tasks: [{ ...task('before'), gateBefore: true }, { ...task('after'), gateAfter: true },
      task('child', 'after')]
  })
  await setImmediate()
  const artifacts = runtime.store.listArtifacts({ runId })
  assert.equal(artifacts.length, 1)
  const stranded = runtime.store.createRun({ ...base, tasks: [task('ready'), task('pending')] })
  runtime.store.updateTask(stranded.id, 'ready', { status: 'ready' })
  await runtime.close()
  const next = open()
  assert.deepEqual(next.store.getRun(stranded.id).tasks.map(task => task.status), ['failed', 'failed'])
  assert.deepEqual(next.store.listArtifacts({ runId }), artifacts)
  assert.equal(next.store.getTask(runId, 'child').status, 'pending')
  const gates = next.store.listGates({ runId, status: 'open' })
  assert.equal(gates.length, 2)
  next.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      emit({ type: 'completed', summary: 'ok', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  for (const gate of gates) {
    next.orchestrator.resolveGate({ gateId: gate.id, decision: 'approve', resolvedBy: 'operator' })
  }
  await setImmediate()
  assert.equal(next.store.getRun(runId).status, 'succeeded')
  await next.close()
})

test('restart retains a lost completion diagnostic and does not settle another attempt', async t => {
  const { runtime, open, db, base } = fixture(t)
  const other = runtime.store.createRun({ ...base, tasks: [task('other')] })
  db.exec(`CREATE TRIGGER fault BEFORE UPDATE ON dispatches WHEN NEW.status = 'succeeded'
    BEGIN SELECT RAISE(IGNORE); END`)
  runtime.registerExecutor({
    kind: 'test',
    async start({ dispatchId, emit }) {
      emit({ type: 'completed', summary: 'done', ts: Date.now() })
      return { dispatchId, async cancel() {} }
    }
  })
  const { id: runId } = runtime.orchestrator.createAndStartRun({
    ...base, tasks: [task('lost'), { ...task('gate'), gateBefore: true }]
  })
  await setImmediate()
  const lost = runtime.store.getTask(runId, 'lost')
  assert.equal(lost.status, 'running')
  assert.match(lost.error ?? '', /Cannot finish dispatch/)
  db.exec('DROP TRIGGER fault')
  runtime.store.updateTask(other.id, 'other', {
    status: 'paused_question', attempts: 1, currentDispatchId: lost.currentDispatchId
  })
  await runtime.close()
  const next = open()
  const recovered = next.store.getTask(runId, 'lost')
  assert.equal(recovered.status, 'failed')
  assert.ok(recovered.error?.includes(lost.error!))
  assert.equal(next.store.getRun(other.id).status, 'failed')
  const events = next.store.listEvents({ runId: other.id })
  const failure = events[0]?.event
  assert.ok(failure?.type === 'task.status')
  assert.equal(failure.dispatchId, undefined)
  assert.equal(next.store.getRun(runId).status, 'running')
  const [gate] = next.store.listGates({ runId })
  next.orchestrator.resolveGate({ gateId: gate!.id, decision: 'reject', resolvedBy: 'operator' })
  await setImmediate()
  assert.equal(next.store.getRun(runId).status, 'failed')
  await next.close()
})
