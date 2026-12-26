import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { TaskSpecSchema } from '@truss/protocol'
import { TrussRpcClient } from '@truss/transport'
import { validateTaskDag } from '@truss/orchestrator'
import { createMockWorkersPlugin } from '@truss/runtime'
import { createTrussClient } from '@truss/sdk'

const task = TaskSpecSchema.parse({
  id: 'smoke',
  executorKind: 'mock.worker',
  target: { node: { id: process.argv[2] } }
})
validateTaskDag([task])
assert(createMockWorkersPlugin().executors?.some(worker => worker.kind === task.executorKind))

const { TRUSS_URL: endpoint, TRUSS_TOKEN: token } = process.env
assert(endpoint && token)
const client = await createTrussClient({ endpoint, token, defaultTimeoutMs: 3_000 })
try {
  assert(client.rpc instanceof TrussRpcClient)
  assert((await client.node.info()).nodeId === process.argv[2], 'SDK and daemon node IDs differ')
  const workspace = await client.workspaces.create({ name: 'smoke', rootPath: process.cwd() })
  let run = await client.runs.create({ workspaceId: workspace.id, tasks: [task] })
  const deadline = Date.now() + 8_000
  while (run.status === 'running' && Date.now() < deadline) {
    await delay(50)
    run = await client.runs.get(run.id)
  }
  assert.equal(run.status, 'succeeded')
  assert.equal(run.tasks.length, 1)
  assert.equal(run.tasks[0].taskId, task.id)
  assert.equal(run.tasks[0].status, 'succeeded')
} finally {
  await client.close()
}
console.log('smoke completed')
