import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { TaskSpecSchema } from '@truss/protocol'
import { TrussRpcClient } from '@truss/transport'
import { validateTaskDag } from '@truss/orchestrator'
import { createMockWorkersPlugin } from '@truss/runtime'
import { createTrussClient } from '@truss/sdk'

const nodeId = process.argv[2]
assert(nodeId)
const smokeTask = TaskSpecSchema.parse({ id: 'smoke', executorKind: 'mock.worker' })
const exactTask = TaskSpecSchema.parse({
  id: 'exact-id',
  executorKind: 'mock.worker',
  target: { node: { id: nodeId } }
})
validateTaskDag([smokeTask])
validateTaskDag([exactTask])
assert(smokeTask.target === undefined)
assert.deepEqual(exactTask.target, { node: { id: nodeId } })
assert(createMockWorkersPlugin().executors?.some(worker => worker.kind === smokeTask.executorKind))

const { TRUSS_URL: endpoint, TRUSS_TOKEN: token } = process.env
assert(endpoint && token)
const client = await createTrussClient({ endpoint, token, defaultTimeoutMs: 3_000 })
const completed: string[] = []
try {
  assert(client.rpc instanceof TrussRpcClient)
  assert((await client.node.info()).nodeId === nodeId, 'SDK and daemon node IDs differ')
  const workspace = await client.workspaces.create({ name: 'smoke', rootPath: process.cwd() })
  const cases = [
    { task: smokeTask, target: undefined },
    { task: exactTask, target: { node: { id: nodeId } } }
  ] as const
  for (const { task, target } of cases) {
    let run = await client.runs.create({ workspaceId: workspace.id, tasks: [task] })
    const deadline = Date.now() + 8_000
    while (run.status === 'running' && Date.now() < deadline) {
      await delay(50)
      run = await client.runs.get(run.id)
    }
    assert.equal(run.status, 'succeeded')
    assert.equal(run.tasks.length, 1)
    const record = run.tasks[0]!
    assert.equal(record.taskId, task.id)
    assert.equal(record.status, 'succeeded')
    assert.equal(record.assignedNodeId, nodeId)
    assert.equal(record.attempts, 1)
    if (target === undefined) assert.equal(record.target, undefined)
    else assert.deepEqual(record.target, target)
    completed.push(`${record.taskId}:${record.status}:${record.assignedNodeId}:${record.attempts}`)
  }
  const submissionKey = `installed-${workspace.id}`
  const submitted = await client.runs.submit({
    submissionKey,
    workspaceId: workspace.id,
    tasks: [smokeTask]
  })
  const replayed = await client.runs.submit({
    submissionKey,
    workspaceId: workspace.id,
    tasks: [smokeTask]
  })
  assert.equal(replayed.id, submitted.id)
  let submittedRun = submitted
  const deadline = Date.now() + 8_000
  while (submittedRun.status === 'running' && Date.now() < deadline) {
    await delay(50)
    submittedRun = await client.runs.get(submitted.id)
  }
  assert.equal(submittedRun.status, 'succeeded')
  assert.equal(submittedRun.tasks[0]!.attempts, 1)
  assert.equal((await client.runs.submit({
    submissionKey,
    workspaceId: workspace.id,
    tasks: [smokeTask]
  })).id, submitted.id)
} finally {
  await client.close()
}
assert.deepEqual(completed, [
  `smoke:succeeded:${nodeId}:1`,
  `exact-id:succeeded:${nodeId}:1`
])
console.log('smoke completed')
