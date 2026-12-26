import type { RunStatus, TaskRecord } from '@truss/protocol'

export function cancelBlockedTasks(
  byId: Map<string, TaskRecord>,
  cancel: (taskId: string, error: string) => TaskRecord | undefined
): void {
  const queue = [...byId.values()].filter((task) => task.status === 'failed' || task.status === 'cancelled')
  if (!queue.length) return

  const dependents = new Map<string, string[]>()
  for (const task of byId.values()) {
    if (task.status !== 'pending') continue
    for (const dep of task.dependsOn) {
      const list = dependents.get(dep) ?? []
      list.push(task.taskId)
      dependents.set(dep, list)
    }
  }

  const error = 'Skipped because an upstream dependency failed or was cancelled'
  // Iterate appended tasks too, so each cancellation reaches its dependents in this pass.
  for (const upstream of queue) {
    for (const taskId of dependents.get(upstream.taskId) ?? []) {
      if (byId.get(taskId)?.status !== 'pending') continue
      const updated = cancel(taskId, error)
      if (!updated) continue
      byId.set(taskId, updated)
      queue.push(updated)
    }
  }
}

export function terminalStatus(tasks: readonly TaskRecord[]): Exclude<RunStatus, 'running'> | undefined {
  const activeStatuses = new Set(['pending', 'ready', 'awaiting_gate', 'running', 'paused_question', 'review_gate'])
  const stillActive = tasks.some((t) => activeStatuses.has(t.status))
  if (stillActive) return

  const anyFailed = tasks.some((t) => t.status === 'failed')
  const allSucceeded = tasks.every((t) => t.status === 'succeeded')
  return allSucceeded ? 'succeeded' : anyFailed ? 'failed' : 'cancelled'
}
