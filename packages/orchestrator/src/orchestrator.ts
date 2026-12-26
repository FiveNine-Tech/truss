import { randomUUID } from 'node:crypto'
import { setImmediate, setTimeout } from 'node:timers/promises'
import type {
  Artifact,
  GateRecord,
  RpcParamsOutput,
  RunRecord,
  TaskRecord,
  TaskSpec,
  WorkerEvent,
  WorkerHandle,
  WorkerInputMessage,
  Workspace
} from '@truss/protocol'
import { TrussRpcError } from '@truss/transport'
import { cancelBlockedTasks, terminalStatus } from './run-state.js'
import { validateTaskDag } from './dag.js'
import type { DispatchSettlement, TrussStore } from './store.js'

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
    onEvent: (event: WorkerEvent, nodeId: string) => void,
    onAssigned?: (nodeId: string) => void
  ): Promise<{ nodeId: string; handle: WorkerHandle }>
}

export interface OrchestratorHooks {
  onArtifactCreated?(artifact: Artifact): Promise<void> | void
}

function isActiveDispatch(task: TaskRecord, dispatchId: string): boolean {
  return (
    task.currentDispatchId === dispatchId &&
    (task.status === 'running' || task.status === 'paused_question')
  )
}

interface DispatchQuestions {
  current?: { id: string }
}

export class TrussOrchestrator {
  private readonly store: TrussStore
  private readonly runner: DispatchRunner
  private readonly hooks: OrchestratorHooks
  private readonly activeHandles = new Map<string, { handle: WorkerHandle, questions: DispatchQuestions }>()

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
    this.scheduleRunInBackground(run.id)
    return this.store.getRun(run.id)
  }

  submitRun(input: RpcParamsOutput<'run.submit'>, callerScope: string): RunRecord {
    const { runId, created } = this.store.submitRun({
      callerScope,
      submissionKey: input.submissionKey,
      workspaceId: input.workspaceId,
      title: input.title,
      metadata: input.metadata,
      tasks: input.tasks,
      validate: () => validateTaskDag(input.tasks)
    })
    if (created) this.scheduleRunInBackground(runId)
    return this.store.getRun(runId)
  }

  async cancelRun(runId: string, reason = 'Cancelled by operator'): Promise<RunRecord> {
    const handles: WorkerHandle[] = []
    try {
      this.store.cancelRun(runId, reason, (dispatches) => {
        // Detach before listeners can emit a terminal callback and remove the handle.
        for (const dispatchId of dispatches) {
          const handle = this.activeHandles.get(dispatchId)?.handle
          this.activeHandles.delete(dispatchId)
          if (handle) handles.push(handle)
        }
      })
    } finally {
      await Promise.allSettled(handles.map(async (handle) => handle.cancel(reason)))
    }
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
    const active = this.activeHandles.get(task.currentDispatchId)
    const handle = active?.handle
    if (!active || !handle?.sendInput) {
      throw new TrussRpcError('CONFLICT', `Active worker for task ${taskId} does not accept input`)
    }
    const question = active.questions.current
    const replyTo = message.replyToQuestionId
    await handle.sendInput(message)
    if (
      task.status === 'paused_question' && question && active.questions.current === question &&
      (replyTo === undefined || replyTo === question.id)
    ) {
      this.store.resumeAfterInput(run.workspaceId, runId, taskId, task.currentDispatchId)
    }
    return { delivered: true }
  }

  resolveGate(input: RpcParamsOutput<'gate.resolve'>): GateRecord {
    return this.store.resolveGateRecord(input, (runId) => {
      this.scheduleRunInBackground(runId)
    })
  }

  async close(): Promise<void> {
    const handles = [...this.activeHandles.values()]
    this.activeHandles.clear()
    await Promise.allSettled(handles.map(({ handle }) => handle.cancel('Runtime shutting down')))
  }

  private scheduleRunInBackground(runId: string): void {
    void this.scheduleRun(runId).catch((error) => {
      process.emitWarning(`Cannot schedule run ${runId}: ${error}`)
    })
  }

  private async scheduleRun(runId: string): Promise<void> {
    const run = this.store.getRun(runId)
    if (run.status !== 'running') return

    const byId = new Map(run.tasks.map((t) => [t.taskId, t]))

    // 1. Cancel blocked tasks and promote those whose dependencies all succeeded.
    cancelBlockedTasks(byId, (taskId, error) =>
      this.store.transitionPendingTask(runId, taskId, 'cancelled', error)
    )
    for (const task of byId.values()) {
      if (task.status !== 'pending') continue
      if (!task.dependsOn.every((dep) => byId.get(dep)?.status === 'succeeded')) continue
      const updated = this.store.transitionPendingTask(runId, task.taskId, 'ready')
      if (!updated) continue
      byId.set(task.taskId, updated)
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
        this.store.openBeforeGate(runId, task.taskId, task.attempts, prompt)
        continue
      }

      await this.launchTask(run, workspace, task)
    }

    // 3. Check terminal run convergence.
    this.checkRunConvergence(runId)
  }

  private async launchTask(run: RunRecord, workspace: Workspace, candidate: TaskRecord): Promise<void> {
    // Nested launches must let running listeners cancel before starting external work.
    if (this.store.isPublishing) await Promise.resolve()
    const dispatchId = `dsp_${randomUUID().slice(0, 12)}`
    // A worker can reenter scheduling and start a retry before an earlier start returns.
    let task
    try {
      task = this.store.claimReadyTask(run.id, candidate.taskId, candidate.attempts, dispatchId)
    } catch (error) {
      // Retry only the diagnostic write. A competing writer may still hold the lock.
      const message = `Cannot claim ${run.id}/${candidate.taskId}: ${error}`
      let lastError: unknown
      for (const delay of [0, 25, 100]) {
        if (delay) await setTimeout(delay)
        else await setImmediate()
        try {
          if (!this.store.failReadyTask(run.workspaceId, candidate, message)) return
        } catch (failure) {
          lastError = failure
          continue
        }
        await this.scheduleRun(run.id)
        return
      }
      process.emitWarning(`${message}. Cannot persist failure: ${lastError}`)
      return
    }
    if (!task) return

    const questions: DispatchQuestions = {}
    // Older runners first report placement with an event or the returned handle.
    let awaitingPlacement = true
    let ended = false
    const active = () => {
      if (ended) return false
      const latest = this.store.getTask(run.id, task.taskId)
      return isActiveDispatch(latest, dispatchId) && latest.error === null
    }
    const place = (nodeId: string) => {
      if (!active()) return false
      if (!awaitingPlacement) return true
      this.store.assignDispatchNode(run.id, task.taskId, dispatchId, nodeId)
      awaitingPlacement = false
      this.store.appendEvent(
        { type: 'task.status', runId: run.id, taskId: task.taskId, status: 'running', nodeId, dispatchId },
        { runId: run.id, workspaceId: run.workspaceId }
      )
      // A running listener can synchronously cancel before the executor starts.
      return active()
    }
    const failStart = (error: unknown) => {
      const cause = error instanceof Error ? error.message : String(error)
      try {
        if (!active()) return
        ended = true
        this.handleDispatchFailure(run.id, run.workspaceId, task.taskId, dispatchId, cause, false)
      } catch (failure) {
        const detail = failure instanceof Error ? failure.message : String(failure)
        this.reportSettlementError(
          dispatchId,
          `Dispatch ${dispatchId} start failure (${cause}): ${detail}`
        )
      }
    }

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
          const terminal = event.type === 'completed' || event.type === 'failed'
          // Even a prior write fault that blocks placement cannot keep input open.
          if (terminal) this.activeHandles.delete(dispatchId)
          const detail = event.type === 'failed'
            ? ` (${event.code}: ${event.message})`
            : ` (${event.type})`
          try {
            if (!place(eventNodeId)) return
            ended = terminal
          } catch (error) {
            ended = terminal
            const reason = error instanceof Error ? error.message : String(error)
            const message = `Dispatch ${dispatchId} ${event.type} delivery failed${detail}: ${reason}`
            // Nonterminal notification faults must not poison later settlement.
            if (terminal) this.reportSettlementError(dispatchId, message)
            else process.emitWarning(message)
            return
          }
          void this.handleWorkerEvent(
            run.id, run.workspaceId, task.taskId, dispatchId, eventNodeId, event, questions
          ).catch((error) => {
            const message = `Dispatch ${dispatchId}: ${error}${detail}`
            if (terminal) this.reportSettlementError(dispatchId, message)
            else process.emitWarning(message)
          })
        },
        (nodeId) => {
          if (!place(nodeId)) throw new TrussRpcError('CONFLICT', 'Dispatch no longer active')
        }
      )
      if (ended) return
      if (place(nodeId)) {
        this.activeHandles.set(dispatchId, { handle, questions })
      } else {
        ended = true
        await handle.cancel('Dispatch cancelled during startup')
      }
    } catch (error) {
      failStart(error)
    }
  }

  private settle(workspaceId: string, result: DispatchSettlement): boolean {
    const { dispatchId } = result
    try {
      if (!this.store.settleDispatch(workspaceId, result)) return false
      this.activeHandles.delete(dispatchId)
      return true
    } catch (error) {
      const cause = 'error' in result ? ` (${result.error})` : ''
      const message = `Cannot settle ${dispatchId} as ${result.status}${cause}: ${error}`
      this.reportSettlementError(dispatchId, message)
      return false
    }
  }

  reportDispatchError(dispatchId: string, message: string): void {
    this.reportSettlementError(dispatchId, message)
  }

  private reportSettlementError(dispatchId: string, message: string): void {
    process.emitWarning(message)
    try {
      this.store.recordSettlementError(dispatchId, message)
    } catch (failure) {
      process.emitWarning(`Cannot record settlement error for ${dispatchId}: ${failure}`)
    }
  }

  private async handleWorkerEvent(
    runId: string,
    workspaceId: string,
    taskId: string,
    dispatchId: string,
    nodeId: string,
    event: WorkerEvent,
    questions: DispatchQuestions
  ): Promise<void> {
    // Listeners can reenter before appendEvent returns. IDs and timestamps may repeat.
    const question = event.type === 'question' ? { id: event.questionId } : undefined
    this.store.appendEvent(
      { type: 'worker.event', runId, taskId, dispatchId, nodeId, event },
      { runId, workspaceId },
      () => {
        if (question) questions.current = question
      }
    )

    // A worker.event listener may have cancelled the run.
    if (!isActiveDispatch(this.store.getTask(runId, taskId), dispatchId)) return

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

    if (question) {
      if (questions.current !== question) return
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
      const { gateAfter } = this.store.getTaskGateMeta(runId, taskId)
      const settled = this.settle(workspaceId, {
        runId, taskId, dispatchId, nodeId,
        status: gateAfter ? 'review_gate' : 'succeeded',
        prompt: typeof gateAfter === 'object' ? gateAfter.prompt : undefined,
        summary: event.summary,
        output: event.output
      })
      if (settled && !gateAfter) await this.scheduleRun(runId)
      return
    }

    if (event.type === 'failed') {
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
    if (!isActiveDispatch(task, dispatchId)) return
    const status = retryable && task.attempts <= task.maxRetries ? 'ready' : 'failed'
    if (this.settle(workspaceId, { runId, taskId, dispatchId, status, error: errorMessage })) {
      this.scheduleRunInBackground(runId)
    }
  }

  private checkRunConvergence(runId: string): void {
    const run = this.store.getRun(runId)
    if (run.status !== 'running') return

    const nextStatus = terminalStatus(run.tasks)
    if (!nextStatus) return
    this.finishRun(run, nextStatus)
  }

  private finishRun(run: RunRecord, status: Exclude<RunRecord['status'], 'running'>): void {
    try {
      this.store.finishRun(run, status)
    } catch (error) {
      process.emitWarning(`Cannot finish run ${run.id} as ${status}: ${error}`)
    }
  }
}
