import type { TaskSpec } from '@truss/protocol'
import { TrussRpcError } from '@truss/transport'

export function validateTaskDag(tasks: readonly TaskSpec[]): void {
  const byId = new Map<string, TaskSpec>()
  for (const task of tasks) {
    if (byId.has(task.id)) {
      throw new TrussRpcError('INVALID_PARAMS', `Duplicate task id in DAG: ${task.id}`)
    }
    byId.set(task.id, task)
  }

  for (const task of tasks) {
    for (const dep of task.dependsOn) {
      if (!byId.has(dep)) {
        throw new TrussRpcError(
          'INVALID_PARAMS',
          `Task "${task.id}" depends on unknown task "${dep}"`
        )
      }
      if (dep === task.id) {
        throw new TrussRpcError('INVALID_PARAMS', `Task "${task.id}" cannot depend on itself`)
      }
    }
  }

  const inDegree = new Map<string, number>()
  const dependents = new Map<string, string[]>()
  for (const task of tasks) {
    inDegree.set(task.id, task.dependsOn.length)
    for (const dep of task.dependsOn) {
      const list = dependents.get(dep) ?? []
      list.push(task.id)
      dependents.set(dep, list)
    }
  }

  const queue: string[] = []
  for (const [id, degree] of inDegree) {
    if (degree === 0) queue.push(id)
  }

  let visited = 0
  while (queue.length > 0) {
    const current = queue.shift()!
    visited += 1
    for (const next of dependents.get(current) ?? []) {
      const deg = (inDegree.get(next) ?? 1) - 1
      inDegree.set(next, deg)
      if (deg === 0) queue.push(next)
    }
  }

  if (visited !== tasks.length) {
    throw new TrussRpcError('INVALID_PARAMS', 'Task DAG contains a cycle')
  }
}
