import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { TrussRuntime } from './index.js'

if (process.argv[2] === '--inject') {
  const [, , , fault, dataDir] = process.argv
  assert.ok(dataDir)
  const runtime = new TrussRuntime({ name: 'scheduler', dataDir })
  const { store, orchestrator } = runtime
  const db = new DatabaseSync(join(dataDir, 'truss.sqlite'))
  const condition = fault === 'ready'
    ? "json_extract(NEW.payload_json, '$.status') = 'ready'"
    : fault === 'gate'
      ? "json_extract(NEW.payload_json, '$.type') = 'gate.opened'"
      : "json_extract(NEW.payload_json, '$.taskId') = 'b' AND json_extract(NEW.payload_json, '$.status') = 'cancelled'"
  db.exec(`CREATE TRIGGER fault BEFORE INSERT ON events WHEN ${condition}
           BEGIN SELECT RAISE(IGNORE); END`)
  const workspace = store.createWorkspace({
    name: 'scheduler', domain: 'test', nodeId: runtime.identity.nodeId, rootPath: dataDir, metadata: {}
  })
  let starts = 0
  runtime.registerExecutor({
    kind: 'test',
    async start() {
      starts++
      throw new Error('start failed')
    }
  })
  const task = { executorKind: 'test', input: {}, maxRetries: 0 }
  const run = orchestrator.createAndStartRun({
    workspaceId: workspace.id,
    metadata: {},
    tasks: [
      { ...task, id: 'a', dependsOn: [], gateBefore: fault === 'gate' || fault === 'reject' },
      { ...task, id: 'b', dependsOn: ['a'] }
    ]
  })
  if (fault === 'reject') {
    const [gate] = store.listGates({ runId: run.id })
    orchestrator.resolveGate({ gateId: gate!.id, decision: 'reject', resolvedBy: 'test' })
  }
  await setImmediate()
  assert.equal(starts, fault === 'skip' ? 1 : 0)
  console.log(run.id)
  db.close()
  await runtime.close()
} else {
  for (const fault of ['ready', 'gate', 'skip', 'reject']) {
    test(`detached scheduling reports an ignored event without exiting (${fault})`, (t) => {
      const dir = mkdtempSync(join(tmpdir(), 'truss-scheduler-'))
      t.after(() => rmSync(dir, { recursive: true, force: true }))
      const child = spawnSync(process.execPath, [
        '--unhandled-rejections=strict', import.meta.filename, '--inject', fault, dir
      ], {
        encoding: 'utf8',
        env: { ...process.env, NODE_TEST_CONTEXT: undefined, NODE_NO_WARNINGS: undefined }
      })
      assert.equal(child.status, 0, child.stderr)
      const runId = child.stdout.trim()
      assert.match(runId, /^run_/)
      const event = fault === 'gate' ? 'gate.opened' : 'task.status'
      assert.ok(child.stderr.includes(`Cannot schedule run ${runId}: Error: Cannot record ${event}`), child.stderr)
    })
  }
}
