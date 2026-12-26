import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { TrussRuntime } from './index.js'

for (const action of ['IGNORE', "ABORT, 'event fault'"]) {
  for (const fault of ['ready', 'awaiting_gate', 'gate.opened', 'skip', 'reject']) {
    test(`rolls back pre-dispatch writes on ${fault} (${action})`, async (t) => {
      const dataDir = mkdtempSync(join(tmpdir(), 'truss-pre-dispatch-'))
      const runtime = new TrussRuntime({ name: 'scheduler', dataDir })
      const { store, orchestrator } = runtime
      const db = new DatabaseSync(join(dataDir, 'truss.sqlite'))
      t.after(async () => {
        db.close()
        await runtime.close()
        rmSync(dataDir, { recursive: true, force: true })
      })
      const workspace = store.createWorkspace({
        name: 'scheduler', domain: 'test', nodeId: runtime.identity.nodeId, rootPath: dataDir, metadata: {}
      })
      const scope = { workspaceId: workspace.id }
      const published: unknown[] = []
      store.onEvent((event) => published.push(event), scope)
      const starts: string[] = []
      runtime.registerExecutor({
        kind: 'test',
        async start({ taskId, dispatchId, emit }) {
          starts.push(taskId)
          if (taskId === 'a') throw new Error('start failed')
          emit({ type: 'completed', summary: 'done', ts: Date.now() })
          return { dispatchId, async cancel() {} }
        }
      })
      const blocked = fault === 'skip' || fault === 'reject'
      const condition = blocked
        ? "json_extract(NEW.payload_json, '$.taskId') = 'b' AND json_extract(NEW.payload_json, '$.status') = 'cancelled'"
        : fault === 'gate.opened'
          ? "json_extract(NEW.payload_json, '$.type') = 'gate.opened'"
          : `json_extract(NEW.payload_json, '$.status') = '${fault}'`
      db.exec(`CREATE TRIGGER fault BEFORE INSERT ON events WHEN ${condition}
               BEGIN SELECT RAISE(${action}); END`)
      const task = { executorKind: 'test', input: {}, maxRetries: 0, dependsOn: [] }
      const { id } = orchestrator.createAndStartRun({
        ...scope, metadata: {}, tasks: [
          { ...task, id: 'a', gateBefore: fault !== 'ready' && fault !== 'skip' },
          { ...task, id: 'b', dependsOn: ['a'] }
        ]
      })
      const gates = () => store.listGates({ runId: id })
      if (fault === 'reject') {
        orchestrator.resolveGate({ gateId: gates()[0]!.id, decision: 'reject', resolvedBy: 'test' })
      }
      await setImmediate()
      const run = store.getRun(id)
      assert.equal(run.status, 'running')
      const expected = fault === 'ready' ? 'pending' : fault === 'skip' ? 'failed'
        : fault === 'reject' ? 'cancelled' : 'ready'
      assert.deepEqual(run.tasks.map((task) => task.status), [expected, 'pending'])
      assert.equal(store.getTask(id, 'b').error, null)
      assert.deepEqual(gates().map((gate) => gate.status), fault === 'reject' ? ['rejected'] : [])
      const dispatches = () => db.prepare('SELECT status FROM dispatches WHERE run_id = ?')
        .all(id).map((row) => row.status)
      assert.deepEqual(dispatches(), fault === 'skip' ? ['failed'] : [])
      const events = store.listEvents({ runId: id })
      assert.deepEqual(published, events)
      assert.equal(events.some(({ event }) => event.type === 'gate.opened'), fault === 'reject')
      assert.equal(events.some(({ event }) => event.type === 'task.status' && event.status === 'awaiting_gate'), fault === 'reject')
      db.exec('DROP TRIGGER fault')
      const control = orchestrator.createAndStartRun({
        ...scope, metadata: {}, tasks: [{ ...task, id: 'control' }]
      })
      await setImmediate()
      assert.equal(store.getRun(control.id).status, 'succeeded')
      assert.deepEqual(store.listEvents({ runId: id }), events)
      assert.equal((await orchestrator.cancelRun(id)).status, 'cancelled')
      assert.deepEqual(dispatches(), fault === 'skip' ? ['failed'] : [])
      assert.deepEqual(starts, fault === 'skip' ? ['a', 'control'] : ['control'])
      assert.deepEqual(published, store.listEvents(scope))
    })
  }
}
