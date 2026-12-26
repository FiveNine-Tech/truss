import assert from 'node:assert/strict'
import test from 'node:test'
import { z } from 'zod'
import { TaskSpecSchema, TaskTargetSchema } from './index.js'

const legacyTaskSpecSchema = TaskSpecSchema.extend({
  target: z.object({
    node: z.string().min(1).optional(),
    requiredCapabilities: z.array(z.string()).optional()
  }).optional()
})

test('node ID selectors are explicit objects rejected by the legacy schema', () => {
  const target = { node: { id: 'worker-42' }, requiredCapabilities: ['gpu'] }
  assert.deepEqual(TaskTargetSchema.parse(target), target)
  const legacy = legacyTaskSpecSchema.safeParse({
    id: 'solve',
    executorKind: 'work',
    target: { node: { id: 'worker-42' } }
  })
  assert.equal(legacy.success, false)
  if (!legacy.success) {
    assert.deepEqual(legacy.error.issues[0]?.path, ['target', 'node'])
  }
  assert.equal(
    legacyTaskSpecSchema.safeParse({
      id: 'solve',
      executorKind: 'work',
      target: { node: 'worker-42' }
    }).success,
    true
  )
  for (const node of [{}, { nodeId: 'worker-42' }, { id: '' }, 42, null]) {
    assert.equal(TaskTargetSchema.safeParse({ node }).success, false)
  }
})
