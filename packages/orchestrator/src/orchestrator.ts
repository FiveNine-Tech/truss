import { randomUUID } from 'node:crypto'
import type {
  Artifact,
  GateDecision,
  GateRecord,
  RunRecord,
  TaskRecord,
  TaskSpec,
  WorkerEvent,
  WorkerHandle,
  WorkerInputMessage,
  Workspace
} from '@truss/protocol'
import { TrussRpcError } from '@truss/transport'
import { validateTaskDag } from './dag.js'
import type { TrussStore } from './store.js'

export interface DispatchStartParams {
  runId: string
  taskId: string
  dispatchId: string
  executorKind: string
  target?: TaskRecord['target']
  workspace: Workspace
  input: Record<string, unknown>
  upstreamArtifacts: readonly Artifact[]
}

export interface DispatchRunner {
  startDispatch(
    params: DispatchStartParams,
    onEvent: (event: WorkerEvent, nodeId: string) => void
  ): Promise<{ nodeId: string; handle: WorkerHandle }>
}

export interface OrchestratorHooks {
  onArtifactCreated?(artifact: Artifact): Promise<void> | void
}

export class TrussOrchestrator {
  private readonly store: TrussStore
  private readonly runner: DispatchRunner
  private readonly hooks: OrchestratorHooks
  private readonly activeHandles = new Map<string, WorkerHandle>()

  constructor(store: TrussStore, runner: DispatchRunner, hooks: OrchestratorHooks = {}) {
    this.store = store
    this.runner = runner
    this.hooks = hooks
  }

  createAndStartRun(input: {
    workspaceId: string
    title?: string
    metadata: Record<string, unknown>
    tasks: readonly TaskSpec[]
  }): RunRecord {
    validateTaskDag(input.tasks)
    const run = this.store.createRun(input)
    this.store.appendEvent(
      { type: 'run.created', runId: run.id, workspaceId: run.workspaceId },
      { runId: run.id, workspaceId: run.workspaceId }
    )
    void this.scheduleRun(run.id)
    return this.store.getRun(run.id)
  }

  async cancelRun(runId: string, reason = 'Cancelled by operator'): Promise<RunRecord> {
    const run = this.store.getRun(runId)
    if (run.status !== 'running') return run

    for (const task of run.tasks) {
      if (task.currentDispatchId) {
        const handle = this.activeHandles.get(task.currentDispatchId)
        if (handle) {
          this.activeHandles.delete(task.currentDispatchId)
          await handle.cancel(reason).catch(() => {})
          this.store.finishDispatch(task.currentDispatchId, 'cancelled')
        }
      }
      if (task.status !== 'succeeded' && task.status !== 'failed' && task.status !== 'cancelled') {
        this.store.updateTask(runId, task.taskId, { status: 'cancelled', error: reason })
        this.store.appendEvent(
          { type: 'task.status', runId, taskId: task.taskId, status: 'cancelled', error: reason },
          { runId, workspaceId: run.workspaceId }
        )
      }
    }

    this.store.updateRunStatus(runId, 'cancelled')
    this.store.appendEvent(
      { type: 'run.status', runId, status: 'cancelled' },
      { runId, workspaceId: run.workspaceId }
    )
    return this.store.getRun(runId)
  }

  async sendTaskInput(
    runId: string,
    taskId: string,
    message: WorkerInputMessage
  ): Promise<{ delivered: boolean }> {
    const run = this.store.getRun(runId)
    const task = this.store.getTask(runId, taskId)
    if (!task.currentDispatchId) {
      throw new TrussRpcError('CONFLICT', `Task ${taskId} has no active dispatch`)
    }
    const handle = this.activeHandles.get(task.currentDispatchId)
    if (!handle || !handle.sendInput) {
      throw new TrussRpcError('CONFLICT', `Active worker for task ${taskId} does not accept input`)
    }
    await handle.sendInput(message)
    if (task.status === 'paused_question') {
      this.store.updateTask(runId, taskId, { status: 'running' })
      this.store.appendEvent(
        {
          type: 'task.status',
          runId,
          taskId,
          status: 'running',
          nodeId: task.assignedNodeId,
          dispatchId: task.currentDispatchId
        },
        { runId, workspaceId: run.workspaceId }
      )
    }
    return { delivered: true }
  }

  resolveGate(input: {
    gateId: string
    decision: GateDecision
    feedback?: string
    resolvedBy: string
  }): GateRecord {
    const resolved = this.store.resolveGateRecord(input)
    const run = this.store.getRun(resolved.runId)
    this.store.appendEvent(
      { type: 'gate.resolved', gate: resolved },
      { runId: run.id, workspaceId: run.workspaceId }
    )

    const task = this.store.getTask(resolved.runId, resolved.taskId)

    if (resolved.phase === 'before') {
      if (input.decision === 'approve') {
        this.store.updateTask(run.id, task.taskId, { status: 'ready' })
      } else if (input.decision === 'revise') {
        const nextInput = {
          ...task.input,
          ...(input.feedback ? { _revisionFeedback: input.feedback } : {})
        }
        this.store.updateTask(run.id, task.taskId, { status: 'ready', input: nextInput })
      } else {
        const reason = input.feedback ?? 'Rejected at pre-execution gate'
        this.store.updateTask(run.id, task.taskId, { status: 'cancelled', error: reason })
        this.store.appendEvent(
          { type: 'task.status', runId: run.id, taskId: task.taskId, status: 'cancelled', error: reason },
          { runId: run.id, workspaceId: run.workspaceId }
        )
      }
    } else {
      if (input.decision === 'approve') {
        this.store.updateTask(run.id, task.taskId, { status: 'succeeded' })
        this.store.appendEvent(
          {
            type: 'task.status',
            runId: run.id,
            taskId: task.taskId,
            status: 'succeeded',
            nodeId: task.assignedNodeId,
            dispatchId: task.currentDispatchId,
            summary: task.summary
          },
          { runId: run.id, workspaceId: run.workspaceId }
        )
      } else if (input.decision === 'revise') {
        const nextInput = {
          ...task.input,
          ...(input.feedback ? { _revisionFeedback: input.feedback } : {})
        }
        this.store.updateTask(run.id, task.taskId, { status: 'ready', input: nextInput })
      } else {
        const reason = input.feedback ?? 'Rejected at review gate'
        this.store.updateTask(run.id, task.taskId, { status: 'failed', error: reason })
        this.store.appendEvent(
          { type: 'task.status', runId: run.id, taskId: task.taskId, status: 'failed', error: reason },
          { runId: run.id, workspaceId: run.workspaceId }
        )
      }
    }

    void this.scheduleRun(run.id)
    return resolved
  }

  async close(): Promise<void> {
    const handles = [...this.activeHandles.values()]
    this.activeHandles.clear()
    await Promise.allSettled(handles.map((h) => h.cancel('Runtime shutting down')))
  }

  private cancelBlockedTasks(run: RunRecord, byId: Map<string, TaskRecord>): void {
    const queue = run.tasks.filter((task) => task.status === 'failed' || task.status === 'cancelled')
    if (!queue.length) return

    const dependents = new Map<string, string[]>()
    for (const task of run.tasks) {
      if (task.status !== 'pending') continue
      for (const dep of task.dependsOn) {
        const list = dependents.get(dep) ?? []
        list.push(task.taskId)
        dependents.set(dep, list)
      }
    }

    const error = 'Skipped because an upstream dependency failed or was cancelled'
    const runId = run.id
    // Iterate appended tasks too, so each cancellation reaches its dependents in this pass.
    for (const upstream of queue) {
      for (const taskId of dependents.get(upstream.taskId) ?? []) {
        if (byId.get(taskId)?.status !== 'pending') continue
        const updated = this.store.transitionPendingTask(runId, taskId, 'cancelled', error)
        if (!updated) continue
        byId.set(taskId, updated)
        queue.push(updated)
        this.store.appendEvent(
          { type: 'task.status', runId, taskId, status: 'cancelled', error },
          { runId, workspaceId: run.workspaceId }
        )
      }
    }
  }

  private async scheduleRun(runId: string): Promise<void> {
    const run = this.store.getRun(runId)
    if (run.status !== 'running') return

    const byId = new Map(run.tasks.map((t) => [t.taskId, t]))

    // 1. Cancel blocked tasks and promote those whose dependencies all succeeded.
    this.cancelBlockedTasks(run, byId)
    for (const task of byId.values()) {
      if (task.status !== 'pending') continue
      if (!task.dependsOn.every((dep) => byId.get(dep)?.status === 'succeeded')) continue
      const updated = this.store.transitionPendingTask(runId, task.taskId, 'ready')
      if (!updated) continue
      byId.set(task.taskId, updated)
      this.store.appendEvent(
        { type: 'task.status', runId, taskId: task.taskId, status: 'ready' },
        { runId, workspaceId: run.workspaceId }
      )
    }

    // 2. Dispatch ready tasks (or open pre-execution gates).
    const workspace = this.store.getWorkspace(run.workspaceId)
    for (const task of [...byId.values()]) {
      if (task.status !== 'ready') continue
      const gateMeta = this.store.getTaskGateMeta(runId, task.taskId)
      if (gateMeta.gateBefore && !this.store.hasApprovedGate(runId, task.taskId, 'before')) {
        const prompt =
          typeof gateMeta.gateBefore === 'object' && gateMeta.gateBefore.prompt
            ? gateMeta.gateBefore.prompt
            : `Approve execution of task "${task.title ?? task.taskId}"`
        const gate = this.store.openBeforeGate(runId, task.taskId, task.attempts, prompt)
        if (!gate) continue
        this.store.appendEvent(
          { type: 'task.status', runId, taskId: task.taskId, status: 'awaiting_gate' },
          { runId, workspaceId: run.workspaceId }
        )
        this.store.appendEvent(
          { type: 'gate.opened', gate },
          { runId, workspaceId: run.workspaceId }
        )
        continue
      }

      await this.launchTask(run, workspace, task)
    }

    // 3. Check terminal run convergence.
    this.checkRunConvergence(runId)
  }

  private async launchTask(run: RunRecord, workspace: Workspace, candidate: TaskRecord): Promise<void> {
    const dispatchId = `dsp_${randomUUID().slice(0, 12)}`
    // A worker can reenter scheduling and start a retry before an earlier start returns.
    const task = this.store.claimReadyTask(run.id, candidate.taskId, candidate.attempts, dispatchId)
    if (!task) return

    try {
      const upstreamArtifacts = this.store.listArtifactsForTasks(run.id, task.dependsOn)
      const { nodeId, handle } = await this.runner.startDispatch(
        {
          runId: run.id,
          taskId: task.taskId,
          dispatchId,
          executorKind: task.executorKind,
          target: task.target,
          workspace,
          input: task.input,
          upstreamArtifacts
        },
        (event, eventNodeId) => {
          void this.handleWorkerEvent(
            run.id,
            run.workspaceId,
            task.taskId,
            dispatchId,
            eventNodeId,
            event
          )
        }
      )
      this.store.recordDispatch({
        dispatchId,
        runId: run.id,
        taskId: task.taskId,
        nodeId,
        attempt: task.attempts
      })
      const latest = this.store.getTask(run.id, task.taskId)
      if (
        latest.currentDispatchId === dispatchId &&
        (latest.status === 'running' || latest.status === 'paused_question')
      ) {
        this.activeHandles.set(dispatchId, handle)
      }
      this.store.updateTask(run.id, task.taskId, { assignedNodeId: nodeId })
      this.store.appendEvent(
        {
          type: 'task.status',
          runId: run.id,
          taskId: task.taskId,
          status: latest.status,
          nodeId,
          dispatchId
        },
        { runId: run.id, workspaceId: run.workspaceId }
      )
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      this.handleDispatchFailure(run.id, run.workspaceId, task.taskId, dispatchId, message, false)
    }
  }

  private async handleWorkerEvent(
    runId: string,
    workspaceId: string,
    taskId: string,
    dispatchId: string,
    nodeId: string,
    event: WorkerEvent
  ): Promise<void> {
    const task = this.store.getTask(runId, taskId)
    if (task.currentDispatchId !== dispatchId) return

    this.store.appendEvent(
      { type: 'worker.event', runId, taskId, dispatchId, nodeId, event },
      { runId, workspaceId }
    )

    if (event.type === 'artifact') {
      const artifact = this.store.createArtifact({
        workspaceId,
        runId,
        taskId,
        dispatchId,
        draft: event.artifact
      })
      this.store.appendEvent({ type: 'artifact.created', artifact }, { runId, workspaceId })
      await this.hooks.onArtifactCreated?.(artifact)
      return
    }

    if (event.type === 'question') {
      this.store.updateTask(runId, taskId, { status: 'paused_question' })
      this.store.appendEvent(
        {
          type: 'task.status',
          runId,
          taskId,
          status: 'paused_question',
          nodeId,
          dispatchId
        },
        { runId, workspaceId }
      )
      return
    }

    if (event.type === 'completed') {
      this.activeHandles.delete(dispatchId)
      this.store.finishDispatch(dispatchId, 'succeeded')
      const gateMeta = this.store.getTaskGateMeta(runId, taskId)

      if (gateMeta.gateAfter) {
        const prompt =
          typeof gateMeta.gateAfter === 'object' && gateMeta.gateAfter.prompt
            ? gateMeta.gateAfter.prompt
            : `Review output of task "${task.title ?? taskId}": ${event.summary}`
        this.store.updateTask(runId, taskId, {
          status: 'review_gate',
          summary: event.summary,
          output: event.output
        })
        const gate = this.store.createGate({ runId, taskId, phase: 'after', prompt })
        this.store.appendEvent(
          {
            type: 'task.status',
            runId,
            taskId,
            status: 'review_gate',
            nodeId,
            dispatchId,
            summary: event.summary
          },
          { runId, workspaceId }
        )
        this.store.appendEvent({ type: 'gate.opened', gate }, { runId, workspaceId })
        return
      }

      this.store.updateTask(runId, taskId, {
        status: 'succeeded',
        summary: event.summary,
        output: event.output
      })
      this.store.appendEvent(
        {
          type: 'task.status',
          runId,
          taskId,
          status: 'succeeded',
          nodeId,
          dispatchId,
          summary: event.summary
        },
        { runId, workspaceId }
      )
      await this.scheduleRun(runId)
      return
    }

    if (event.type === 'failed') {
      this.activeHandles.delete(dispatchId)
      this.store.finishDispatch(dispatchId, 'failed')
      this.handleDispatchFailure(
        runId,
        workspaceId,
        taskId,
        dispatchId,
        `${event.code}: ${event.message}`,
        event.retryable !== false
      )
    }
  }

  private handleDispatchFailure(
    runId: string,
    workspaceId: string,
    taskId: string,
    dispatchId: string,
    errorMessage: string,
    retryable: boolean
  ): void {
    const task = this.store.getTask(runId, taskId)
    if (retryable && task.attempts <= task.maxRetries) {
      this.store.updateTask(runId, taskId, {
        status: 'ready',
        error: errorMessage
      })
      this.store.appendEvent(
        {
          type: 'task.status',
          runId,
          taskId,
          status: 'ready',
          dispatchId,
          error: errorMessage
        },
        { runId, workspaceId }
      )
    } else {
      this.store.updateTask(runId, taskId, {
        status: 'failed',
        error: errorMessage
      })
      this.store.appendEvent(
        {
          type: 'task.status',
          runId,
          taskId,
          status: 'failed',
          dispatchId,
          error: errorMessage
        },
        { runId, workspaceId }
      )
    }
    void this.scheduleRun(runId)
  }

  private checkRunConvergence(runId: string): void {
    const run = this.store.getRun(runId)
    if (run.status !== 'running') return

    const activeStatuses = new Set(['pending', 'ready', 'awaiting_gate', 'running', 'paused_question', 'review_gate'])
    const stillActive = run.tasks.some((t) => activeStatuses.has(t.status))
    if (stillActive) return

    const anyFailed = run.tasks.some((t) => t.status === 'failed')
    const allSucceeded = run.tasks.every((t) => t.status === 'succeeded')
    const nextStatus = allSucceeded ? 'succeeded' : anyFailed ? 'failed' : 'cancelled'

    this.store.updateRunStatus(runId, nextStatus)
    this.store.appendEvent(
      { type: 'run.status', runId, status: nextStatus },
      { runId, workspaceId: run.workspaceId }
    )
  }
}
