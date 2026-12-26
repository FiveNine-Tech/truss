import { randomUUID } from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import type {
  Artifact,
  ArtifactAnchor,
  ArtifactAnnotation,
  ArtifactDraft,
  GateDecision,
  GateRecord,
  GateStatus,
  MailMessage,
  RpcParamsOutput,
  RunRecord,
  RunStatus,
  RuntimeEventEnvelope,
  RuntimeEventPayload,
  TaskRecord,
  TaskSpec,
  TaskStatus,
  Workspace
} from '@truss/protocol'
import { TrussRpcError } from '@truss/transport'
import { cancelBlockedTasks, terminalStatus } from './run-state.js'
import { runSubmissionFingerprint } from './submission.js'

// A losing gate claim can briefly overlap the winner's follow-up writes.
const WRITE_TIMEOUT_MS = 10

export interface InternalTaskMeta {
  gateBefore?: boolean | { prompt?: string }
  gateAfter?: boolean | { prompt?: string }
}

export type DispatchSettlement = {
  runId: string
  taskId: string
  dispatchId: string
} & (
  | { status: 'failed' | 'ready' | 'cancelled'; error: string }
  | { status: 'succeeded' | 'review_gate'; nodeId: string; summary: string; output?: unknown; prompt?: string }
)

type EventScope = Pick<RpcParamsOutput<'events.subscribe'>, 'runId' | 'workspaceId'>
type EventListener = (envelope: RuntimeEventEnvelope) => void

interface StoredEvent {
  envelope: RuntimeEventEnvelope
  runId: string | null
  workspaceId: string | null
}

export class TrussStore {
  private readonly db: DatabaseSync
  private readonly eventListeners = new Set<EventScope & { listener: EventListener }>()
  private pendingEvents?: StoredEvent[]
  private readonly pendingSchedules = new Map<string, (runId: string) => void>()

  constructor(dbPath: string) {
    this.db = new DatabaseSync(dbPath, { timeout: WRITE_TIMEOUT_MS })
    try {
      this.db.exec('PRAGMA foreign_keys = ON;')
      this.migrateSchema()
      if (dbPath !== ':memory:') {
        this.db.exec('PRAGMA journal_mode = WAL;')
      }
    } catch (error) {
      this.db.close()
      throw error
    }
  }

  close(): void {
    this.db.close()
  }

  onEvent(listener: EventListener, filter: EventScope = {}): () => void {
    const { runId, workspaceId } = filter
    for (const entry of this.eventListeners) {
      if (entry.listener === listener && entry.runId === runId && entry.workspaceId === workspaceId) {
        return () => this.eventListeners.delete(entry)
      }
    }
    const entry = { listener, runId, workspaceId }
    this.eventListeners.add(entry)
    return () => this.eventListeners.delete(entry)
  }

  appendEvent(
    event: RuntimeEventPayload,
    scope?: EventScope,
    onCommitted?: () => void
  ): RuntimeEventEnvelope {
    if (this.db.isTransaction) throw new Error('Cannot publish events before commit')
    const stored = this.insertEvent(event, scope)
    onCommitted?.()
    this.publish(stored)
    return stored.envelope
  }

  get isPublishing(): boolean {
    return this.pendingEvents !== undefined
  }

  private publish(...events: StoredEvent[]): void {
    // A listener can commit another batch before the current batch finishes.
    if (this.pendingEvents) {
      this.pendingEvents.push(...events)
      return
    }
    this.pendingEvents = events
    const errors: unknown[] = []
    try {
      for (const stored of events) {
        for (const entry of [...this.eventListeners]) {
          if (!this.eventListeners.has(entry)) continue
          const { listener, runId, workspaceId } = entry
          if (runId !== undefined && runId !== stored.runId) continue
          if (workspaceId !== undefined && workspaceId !== stored.workspaceId) continue
          try {
            listener(stored.envelope)
          } catch (error) {
            errors.push(error)
          }
        }
      }
    } finally {
      this.pendingEvents = undefined
    }
    // Scheduling can publish another batch. Finish cancellation listeners and detach this batch first.
    const schedules = [...this.pendingSchedules]
    this.pendingSchedules.clear()
    for (const [runId, schedule] of schedules) schedule(runId)
    if (errors.length) throw errors[0]
  }

  private insertEvent(event: RuntimeEventPayload, scope?: EventScope): StoredEvent {
    const ts = Date.now()
    const runId = scope?.runId ?? ('runId' in event ? event.runId : 'gate' in event ? event.gate.runId : 'artifact' in event ? event.artifact.runId : 'message' in event ? event.message.runId : null)
    const workspaceId =
      scope?.workspaceId ??
      ('workspaceId' in event
        ? event.workspaceId
        : 'artifact' in event
          ? event.artifact.workspaceId
          : null)

    const stmt = this.db.prepare(
      `INSERT INTO events (ts, run_id, workspace_id, payload_json) VALUES (?, ?, ?, ?)`
    )
    const res = stmt.run(ts, runId, workspaceId, JSON.stringify(event))
    if (!res.changes) throw new Error(`Cannot record ${event.type}`)
    return {
      envelope: { seq: Number(res.lastInsertRowid), ts, event },
      runId,
      workspaceId
    }
  }

  listEvents(filter: {
    afterSeq?: number
    runId?: string
    workspaceId?: string
  }): RuntimeEventEnvelope[] {
    const clauses: string[] = []
    const values: (string | number)[] = []
    if (filter.afterSeq !== undefined) {
      clauses.push('seq > ?')
      values.push(filter.afterSeq)
    }
    if (filter.runId !== undefined) {
      clauses.push('run_id = ?')
      values.push(filter.runId)
    }
    if (filter.workspaceId !== undefined) {
      clauses.push('workspace_id = ?')
      values.push(filter.workspaceId)
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : ''
    const rows = this.db
      .prepare(`SELECT seq, ts, payload_json FROM events ${where} ORDER BY seq ASC`)
      .all(...values) as { seq: number; ts: number; payload_json: string }[]

    return rows.map((row) => ({
      seq: Number(row.seq),
      ts: Number(row.ts),
      event: JSON.parse(row.payload_json) as RuntimeEventPayload
    }))
  }

  // --- Workspaces ---

  createWorkspace(input: {
    name: string
    domain: string
    nodeId: string
    rootPath: string
    metadata: Record<string, unknown>
  }): Workspace {
    const now = new Date().toISOString()
    const ws: Workspace = {
      id: `ws_${randomUUID().slice(0, 12)}`,
      name: input.name,
      domain: input.domain,
      nodeId: input.nodeId,
      rootPath: input.rootPath,
      metadata: input.metadata,
      createdAt: now,
      updatedAt: now
    }
    this.db
      .prepare(
        `INSERT INTO workspaces (id, name, domain, node_id, root_path, metadata_json, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        ws.id,
        ws.name,
        ws.domain,
        ws.nodeId,
        ws.rootPath,
        JSON.stringify(ws.metadata),
        ws.createdAt,
        ws.updatedAt
      )
    return ws
  }

  getWorkspace(workspaceId: string): Workspace {
    const row = this.db
      .prepare(`SELECT * FROM workspaces WHERE id = ?`)
      .get(workspaceId) as Record<string, unknown> | undefined
    if (!row) {
      throw new TrussRpcError('NOT_FOUND', `Workspace not found: ${workspaceId}`)
    }
    return this.mapWorkspace(row)
  }

  listWorkspaces(domain?: string): Workspace[] {
    const rows = (
      domain
        ? this.db
            .prepare(`SELECT * FROM workspaces WHERE domain = ? ORDER BY created_at DESC`)
            .all(domain)
        : this.db.prepare(`SELECT * FROM workspaces ORDER BY created_at DESC`).all()
    ) as Record<string, unknown>[]
    return rows.map((r) => this.mapWorkspace(r))
  }

  deleteWorkspace(workspaceId: string): boolean {
    const res = this.db.prepare(`DELETE FROM workspaces WHERE id = ?`).run(workspaceId)
    return Number(res.changes) > 0
  }

  // --- Runs & Tasks ---

  createRun(input: {
    workspaceId: string
    title?: string
    metadata: Record<string, unknown>
    tasks: readonly TaskSpec[]
  }): RunRecord {
    this.getWorkspace(input.workspaceId)
    const runId = this.transaction(() => this.insertRun(input).runId)
    return this.getRun(runId)
  }

  submitRun(input: {
    callerScope: string
    submissionKey: string
    workspaceId: string
    title?: string
    metadata: Record<string, unknown>
    tasks: readonly TaskSpec[]
    validate?: () => void
  }): { runId: string; created: boolean } {
    if (!input.callerScope) throw new Error('Caller scope is required for submission')
    const requestFingerprint = runSubmissionFingerprint(input)
    let result: { runId: string; created: boolean } | undefined
    let createdEvent: StoredEvent | undefined
    this.withClaimTimeout(() => {
      this.transaction(() => {
        const existing = this.db.prepare(
          `SELECT request_fingerprint, run_id FROM run_submissions
           WHERE caller_scope = ? AND submission_key = ?`
        ).get(input.callerScope, input.submissionKey) as
          | { request_fingerprint: string; run_id: string }
          | undefined
        if (existing) {
          if (existing.request_fingerprint !== requestFingerprint) {
            throw new TrussRpcError(
              'CONFLICT',
              `Submission key "${input.submissionKey}" was already used with different parameters`
            )
          }
          result = { runId: String(existing.run_id), created: false }
          return
        }
        input.validate?.()
        this.getWorkspace(input.workspaceId)
        const { runId, now } = this.insertRun(input)
        const mapping = this.db.prepare(
          `INSERT INTO run_submissions (
            caller_scope, submission_key, request_fingerprint, run_id, created_at
          ) VALUES (?, ?, ?, ?, ?)`
        ).run(input.callerScope, input.submissionKey, requestFingerprint, runId, now)
        if (!mapping.changes) throw new Error(`Cannot record submission ${input.submissionKey}`)
        createdEvent = this.insertEvent(
          { type: 'run.created', runId, workspaceId: input.workspaceId },
          { runId, workspaceId: input.workspaceId }
        )
        result = { runId, created: true }
      }, 'IMMEDIATE')
    })
    if (!result) throw new Error('Run submission did not settle')
    if (createdEvent) this.publish(createdEvent)
    return result
  }

  private insertRun(input: {
    workspaceId: string
    title?: string
    metadata: Record<string, unknown>
    tasks: readonly TaskSpec[]
  }): { runId: string; now: string } {
    const runId = `run_${randomUUID().slice(0, 12)}`
    const now = new Date().toISOString()
    const run = this.db
      .prepare(
        `INSERT INTO runs (id, workspace_id, title, status, metadata_json, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        runId,
        input.workspaceId,
        input.title ?? null,
        'running',
        JSON.stringify(input.metadata),
        now,
        now
      )
    if (!run.changes) throw new Error(`Cannot create run ${runId}`)

    const insertTask = this.db.prepare(
      `INSERT INTO tasks (
        run_id, task_id, title, executor_kind, depends_on_json, target_json,
        input_json, gate_meta_json, status, assigned_node_id, current_dispatch_id,
        attempts, max_retries, summary, output_json, error, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
    )
    for (const task of input.tasks) {
      const gateMeta: InternalTaskMeta = {
        gateBefore: task.gateBefore,
        gateAfter: task.gateAfter
      }
      const inserted = insertTask.run(
        runId,
        task.id,
        task.title ?? null,
        task.executorKind,
        JSON.stringify(task.dependsOn),
        task.target ? JSON.stringify(task.target) : null,
        JSON.stringify(task.input),
        JSON.stringify(gateMeta),
        'pending',
        null,
        null,
        0,
        task.maxRetries,
        null,
        null,
        null,
        now,
        now
      )
      if (!inserted.changes) throw new Error(`Cannot create task ${runId}/${task.id}`)
    }
    return { runId, now }
  }

  getRun(runId: string): RunRecord {
    const row = this.db
      .prepare(`SELECT * FROM runs WHERE id = ?`)
      .get(runId) as Record<string, unknown> | undefined
    if (!row) {
      throw new TrussRpcError('NOT_FOUND', `Run not found: ${runId}`)
    }
    const tasks = this.listTasksForRun(runId)
    return {
      id: String(row.id),
      workspaceId: String(row.workspace_id),
      ...(row.title !== null ? { title: String(row.title) } : {}),
      status: String(row.status) as RunStatus,
      metadata: JSON.parse(String(row.metadata_json)) as Record<string, unknown>,
      tasks,
      createdAt: String(row.created_at),
      updatedAt: String(row.updated_at)
    }
  }

  listRuns(workspaceId?: string): RunRecord[] {
    const rows = (
      workspaceId
        ? this.db
            .prepare(`SELECT id FROM runs WHERE workspace_id = ? ORDER BY created_at DESC`)
            .all(workspaceId)
        : this.db.prepare(`SELECT id FROM runs ORDER BY created_at DESC`).all()
    ) as { id: string }[]
    return rows.map((r) => this.getRun(r.id))
  }

  updateRunStatus(runId: string, status: RunStatus): void {
    const now = new Date().toISOString()
    this.db
      .prepare(`UPDATE runs SET status = ?, updated_at = ? WHERE id = ?`)
      .run(status, now, runId)
  }

  private markRunFinished(runId: string, status: Exclude<RunStatus, 'running'>): boolean {
    const result = this.db
      .prepare(`UPDATE runs SET status = ?, updated_at = ? WHERE id = ? AND status = 'running'`)
      .run(status, new Date().toISOString(), runId)
    if (result.changes) return true
    if (this.getRun(runId).status === 'running') throw new Error('Run update was ignored')
    return false
  }

  finishRun(run: RunRecord, status: Exclude<RunStatus, 'running'>): void {
    const { id: runId, workspaceId } = run
    const event = this.transaction(() => {
      if (!this.markRunFinished(runId, status)) return
      return this.insertEvent({ type: 'run.status', runId, status }, { runId, workspaceId })
    })
    if (event) this.publish(event)
  }

  // Only the runtime holding exclusive directory ownership can infer lost workers.
  recoverInterruptedRuns(): void {
    this.transaction(() => {
      for (const row of this.db.prepare("SELECT id FROM runs WHERE status = 'running'").all()) {
        this.recoverRun(this.getRun(String(row.id)))
      }
    }, 'IMMEDIATE')
  }

  private recoverRun(run: RunRecord): void {
    const { id: runId, workspaceId } = run
    const scope = { runId, workspaceId }
    const byId = new Map(run.tasks.map(task => [task.taskId, task]))
    const transition = (taskId: string, status: 'failed' | 'cancelled', error: string, dispatchId?: string) => {
      const updated = this.updateTask(runId, taskId, { status, error })
      if (updated.status !== status) throw new Error(`Cannot update task ${taskId}`)
      this.insertEvent({ type: 'task.status', runId, taskId, status, error, dispatchId }, scope)
      return updated
    }

    for (const task of run.tasks) {
      const { taskId, status, currentDispatchId } = task
      if (status === 'pending') {
        // Pending descendants of an actionable gate still have a path forward.
        if (!task.dependsOn.every(dep => byId.get(dep)?.status === 'succeeded')) continue
      } else if (status === 'awaiting_gate' || status === 'review_gate') {
        if (this.hasCurrentGate(task)) continue
      } else if (status !== 'ready' && status !== 'running' && status !== 'paused_question') {
        continue
      }

      let dispatchId: string | undefined
      if ((status === 'running' || status === 'paused_question') && currentDispatchId) {
        const match = this.db.prepare(
          `SELECT 1 FROM dispatches WHERE id = ? AND run_id = ? AND task_id = ?
             AND attempt = ? AND status = 'running'`
        ).get(currentDispatchId, runId, taskId, task.attempts)
        if (match) {
          dispatchId = currentDispatchId
          this.finishDispatch(dispatchId, 'failed')
        }
      }
      const reason = `Runtime interrupted while task was ${status}`
      const error = task.error ? `${reason}: ${task.error}` : reason
      byId.set(taskId, transition(taskId, 'failed', error, dispatchId))
    }

    cancelBlockedTasks(byId, (taskId, error) => transition(taskId, 'cancelled', error))
    const status = terminalStatus([...byId.values()])
    if (status && this.markRunFinished(runId, status)) {
      this.insertEvent({ type: 'run.status', runId, status }, scope)
    }
  }

  private hasCurrentGate(task: TaskRecord): boolean {
    const row = this.db.prepare(
      'SELECT * FROM gates WHERE run_id = ? AND task_id = ? ORDER BY rowid DESC LIMIT 1'
    ).get(task.runId, task.taskId)
    if (row?.status !== 'open') return false
    try {
      this.checkCurrentGate(this.mapGate(row), task)
      return true
    } catch (error) {
      if (error instanceof TrussRpcError && error.code === 'CONFLICT') return false
      throw error
    }
  }

  cancelRun(runId: string, reason: string, onCommitted: (dispatches: readonly string[]) => void): void {
    const events: StoredEvent[] = []
    const dispatches: string[] = []
    this.transaction(() => {
      if (!this.markRunFinished(runId, 'cancelled')) return
      const run = this.getRun(runId)
      const scope = { runId, workspaceId: run.workspaceId }
      for (const task of run.tasks) {
        const { taskId, status } = task
        if (status === 'succeeded' || status === 'failed' || status === 'cancelled') continue
        // Ready retries and review gates can still reference a finished attempt.
        const dispatchId = status === 'running' || status === 'paused_question'
          ? task.currentDispatchId ?? undefined : undefined
        if (dispatchId) {
          this.finishDispatch(dispatchId, 'cancelled')
          dispatches.push(dispatchId)
        }
        const updated = this.updateTask(runId, taskId, { status: 'cancelled', error: reason })
        if (updated.status !== 'cancelled') throw new Error(`Cannot update task ${taskId}`)
        events.push(this.insertEvent(
          { type: 'task.status', runId, taskId, ...(dispatchId ? { dispatchId } : {}), status: 'cancelled', error: reason }, scope
        ))
      }
      events.push(this.insertEvent({ type: 'run.status', runId, status: 'cancelled' }, scope))
    })
    if (!events.length) return
    onCommitted(dispatches)
    this.publish(...events)
  }

  getTask(runId: string, taskId: string): TaskRecord {
    const row = this.db
      .prepare(`SELECT * FROM tasks WHERE run_id = ? AND task_id = ?`)
      .get(runId, taskId) as Record<string, unknown> | undefined
    if (!row) {
      throw new TrussRpcError('NOT_FOUND', `Task not found: ${runId}/${taskId}`)
    }
    return this.mapTask(row)
  }

  getTaskGateMeta(runId: string, taskId: string): InternalTaskMeta {
    const row = this.db
      .prepare(`SELECT gate_meta_json FROM tasks WHERE run_id = ? AND task_id = ?`)
      .get(runId, taskId) as { gate_meta_json: string } | undefined
    if (!row) return {}
    return JSON.parse(row.gate_meta_json) as InternalTaskMeta
  }

  transitionPendingTask(
    runId: string,
    taskId: string,
    status: 'ready' | 'cancelled',
    error: string | null = null
  ): TaskRecord | undefined {
    // An event listener can reenter scheduling before this pass reaches the task.
    const result = this.transaction(() => {
      const row = this.db
        .prepare(
          `UPDATE tasks SET status = ?, error = ?, updated_at = ?
           WHERE run_id = ? AND task_id = ? AND status = 'pending'
             AND EXISTS (SELECT 1 FROM runs WHERE id = tasks.run_id AND status = 'running')
           RETURNING *, (SELECT workspace_id FROM runs WHERE id = tasks.run_id) AS workspace_id`
        )
        .get(status, error, new Date().toISOString(), runId, taskId)
      if (!row) return
      const event = this.insertEvent(
        { type: 'task.status', runId, taskId, status, ...(error !== null ? { error } : {}) },
        { runId, workspaceId: String(row.workspace_id) }
      )
      return { task: this.mapTask(row), event }
    })
    if (!result) return
    this.publish(result.event)
    return result.task
  }

  listTasksForRun(runId: string): TaskRecord[] {
    const rows = this.db
      .prepare(`SELECT * FROM tasks WHERE run_id = ? ORDER BY rowid ASC`)
      .all(runId) as Record<string, unknown>[]
    return rows.map((r) => this.mapTask(r))
  }

  private withClaimTimeout<T>(claim: () => T): T {
    // Limit the longer wait to competing claims and restore the default before callbacks.
    this.db.exec('PRAGMA busy_timeout = 250')
    try {
      return claim()
    } finally {
      this.db.exec(`PRAGMA busy_timeout = ${WRITE_TIMEOUT_MS}`)
    }
  }

  private isClaimable(runId: string, taskId: string, attempts: number): boolean {
    return !!this.db.prepare(
      `SELECT 1 FROM tasks JOIN runs ON runs.id = tasks.run_id
       WHERE run_id = ? AND task_id = ? AND attempts = ? AND tasks.status = 'ready'
         AND runs.status = 'running'`
    ).get(runId, taskId, attempts)
  }

  claimReadyTask(
    runId: string,
    taskId: string,
    expectedAttempts: number,
    dispatchId: string
  ): TaskRecord | undefined {
    return this.transaction(() => {
      const row = this.withClaimTimeout(() => this.db
        .prepare(
          `UPDATE tasks
           SET status = 'running', current_dispatch_id = ?, attempts = attempts + 1,
               assigned_node_id = NULL, error = NULL, updated_at = ?
           WHERE run_id = ? AND task_id = ? AND status = 'ready' AND attempts = ?
             AND EXISTS (SELECT 1 FROM runs WHERE id = tasks.run_id AND status = 'running')
           RETURNING *`
        )
        .get(dispatchId, new Date().toISOString(), runId, taskId, expectedAttempts))
      if (!row) {
        if (this.isClaimable(runId, taskId, expectedAttempts)) throw new Error('Task claim was ignored')
        return
      }
      const task = this.mapTask(row)
      // Placement follows plugin hooks. The existing NOT NULL column uses '' until then.
      this.recordDispatch({ runId, taskId, dispatchId, attempt: task.attempts, nodeId: '' })
      return task
    })
  }

  failReadyTask(workspaceId: string, task: TaskRecord, error: string): boolean {
    const { runId, taskId, attempts } = task
    const event = this.transaction(() => {
      const result = this.db.prepare(
        `UPDATE tasks SET status = 'failed', error = ?, updated_at = ?
         WHERE run_id = ? AND task_id = ? AND status = 'ready' AND attempts = ?
           AND EXISTS (SELECT 1 FROM runs WHERE id = tasks.run_id AND status = 'running')`
      ).run(error, new Date().toISOString(), runId, taskId, attempts)
      if (!result.changes) {
        if (this.isClaimable(runId, taskId, attempts)) throw new Error('Claim diagnostic was ignored')
        return
      }
      return this.insertEvent(
        { type: 'task.status', runId, taskId, status: 'failed', error },
        { runId, workspaceId }
      )
    })
    if (!event) return false
    this.publish(event)
    return true
  }

  private transaction<T>(write: () => T, mode: 'DEFERRED' | 'IMMEDIATE' = 'DEFERRED'): T {
    this.db.exec(`BEGIN ${mode}`)
    try {
      const result = write()
      this.db.exec('COMMIT')
      return result
    } catch (error) {
      if (this.db.isTransaction) this.db.exec('ROLLBACK')
      throw error
    }
  }

  assignDispatchNode(runId: string, taskId: string, dispatchId: string, nodeId: string): void {
    this.transaction(() => {
      const task = this.db
        .prepare(
          `UPDATE tasks SET assigned_node_id = ?, updated_at = ?
           WHERE run_id = ? AND task_id = ? AND current_dispatch_id = ? AND status = 'running'`
        )
        .run(nodeId, new Date().toISOString(), runId, taskId, dispatchId)
      const dispatch = this.db
        .prepare(`UPDATE dispatches SET node_id = ? WHERE id = ? AND status = 'running'`)
        .run(nodeId, dispatchId)
      if (!task.changes || !dispatch.changes) throw new Error(`Cannot assign dispatch ${dispatchId}`)
    })
  }

  resumeAfterInput(workspaceId: string, runId: string, taskId: string, dispatchId: string): void {
    // The worker may have settled or been replaced while accepting input.
    const event = this.transaction(() => {
      const row = this.db.prepare(
        `UPDATE tasks SET status = 'running', updated_at = ?
         WHERE run_id = ? AND task_id = ? AND current_dispatch_id = ?
           AND status = 'paused_question' AND error IS NULL
           AND EXISTS (SELECT 1 FROM runs WHERE id = tasks.run_id AND status = 'running')
           AND EXISTS (SELECT 1 FROM dispatches WHERE id = tasks.current_dispatch_id AND status = 'running')
         RETURNING *`
      ).get(new Date().toISOString(), runId, taskId, dispatchId)
      if (!row) return
      const { assignedNodeId: nodeId } = this.mapTask(row)
      return this.insertEvent(
        { type: 'task.status', runId, taskId, dispatchId, nodeId, status: 'running' },
        { runId, workspaceId }
      )
    })
    if (event) this.publish(event)
  }

  updateTask(
    runId: string,
    taskId: string,
    patch: {
      status?: TaskStatus
      assignedNodeId?: string | null
      currentDispatchId?: string | null
      attempts?: number
      input?: Record<string, unknown>
      summary?: string | null
      output?: unknown
      error?: string | null
    }
  ): TaskRecord {
    const current = this.getTask(runId, taskId)
    const now = new Date().toISOString()
    this.db
      .prepare(
        `UPDATE tasks
         SET status = ?,
             assigned_node_id = ?,
             current_dispatch_id = ?,
             attempts = ?,
             input_json = ?,
             summary = ?,
             output_json = ?,
             error = ?,
             updated_at = ?
         WHERE run_id = ? AND task_id = ?`
      )
      .run(
        patch.status ?? current.status,
        patch.assignedNodeId !== undefined ? patch.assignedNodeId : current.assignedNodeId,
        patch.currentDispatchId !== undefined ? patch.currentDispatchId : current.currentDispatchId,
        patch.attempts ?? current.attempts,
        JSON.stringify(patch.input ?? current.input),
        patch.summary !== undefined ? patch.summary : current.summary,
        patch.output !== undefined
          ? JSON.stringify(patch.output)
          : current.output !== undefined
            ? JSON.stringify(current.output)
            : null,
        patch.error !== undefined ? patch.error : current.error,
        now,
        runId,
        taskId
      )
    return this.getTask(runId, taskId)
  }

  recordDispatch(input: {
    dispatchId: string
    runId: string
    taskId: string
    nodeId: string
    attempt: number
  }): void {
    const now = new Date().toISOString()
    const result = this.db
      .prepare(
        `INSERT INTO dispatches (id, run_id, task_id, node_id, attempt, status, started_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`
      )
      .run(input.dispatchId, input.runId, input.taskId, input.nodeId, input.attempt, 'running', now)
    if (!result.changes) throw new Error(`Cannot record dispatch ${input.dispatchId}`)
  }

  finishDispatch(dispatchId: string, status: 'succeeded' | 'failed' | 'cancelled'): void {
    const now = new Date().toISOString()
    const result = this.db
      .prepare(`UPDATE dispatches SET status = ?, finished_at = ? WHERE id = ? AND status = 'running'`)
      .run(status, now, dispatchId)
    if (!result.changes) throw new Error(`Cannot finish dispatch ${dispatchId}`)
  }

  settleDispatch(workspaceId: string, result: DispatchSettlement): boolean {
    const { runId, taskId, dispatchId, status } = result
    const scope = { runId, workspaceId }
    const events = this.transaction(() => {
      const task = this.getTask(runId, taskId)
      if (task.currentDispatchId !== dispatchId) return
      if (task.status !== 'running' && task.status !== 'paused_question') return

      const outcome = status === 'ready' ? 'failed' : status === 'review_gate' ? 'succeeded' : status
      this.finishDispatch(dispatchId, outcome)
      const patch = 'error' in result
        ? { status, error: result.error }
        : { status, summary: result.summary, output: result.output }
      const updated = this.updateTask(runId, taskId, patch)
      if (updated.status !== status) throw new Error(`Cannot update task ${taskId}`)

      const details = 'error' in result
        ? { error: result.error }
        : { summary: result.summary, nodeId: result.nodeId }
      const events = [this.insertEvent(
        { type: 'task.status', runId, taskId, dispatchId, status, ...details }, scope
      )]
      if (result.status === 'review_gate') {
        const prompt = result.prompt || `Review output of task "${task.title ?? taskId}": ${result.summary}`
        const gate = this.createGate({ runId, taskId, phase: 'after', prompt })
        events.push(this.insertEvent({ type: 'gate.opened', gate }, scope))
      }
      return events
    })
    if (!events) return false
    this.publish(...events)
    return true
  }

  recordSettlementError(dispatchId: string, message: string): void {
    const active = "current_dispatch_id = ? AND status IN ('running', 'paused_question')"
    const result = this.db.prepare(`UPDATE tasks SET error = ?, updated_at = ? WHERE ${active}`)
      .run(message, new Date().toISOString(), dispatchId)
    if (!result.changes && this.db.prepare(`SELECT 1 FROM tasks WHERE ${active}`).get(dispatchId)) {
      throw new Error('Settlement diagnostic was ignored')
    }
  }

  // --- Decision Gates ---

  openBeforeGate(
    runId: string,
    taskId: string,
    expectedAttempts: number,
    prompt: string
  ): GateRecord | undefined {
    // A reentrant scheduler may already have gated or started this task.
    const result = this.transaction(() => {
      const row = this.db
        .prepare(
          `UPDATE tasks SET status = 'awaiting_gate', updated_at = ?
           WHERE run_id = ? AND task_id = ? AND status = 'ready' AND attempts = ?
             AND EXISTS (SELECT 1 FROM runs WHERE id = tasks.run_id AND status = 'running')
             AND NOT EXISTS (
               SELECT 1 FROM gates WHERE run_id = tasks.run_id AND task_id = tasks.task_id
                 AND phase = 'before' AND status IN ('open', 'approved')
             )
           RETURNING (SELECT workspace_id FROM runs WHERE id = tasks.run_id) AS workspace_id`
        )
        .get(new Date().toISOString(), runId, taskId, expectedAttempts)
      if (!row) return
      const gate = this.createGate({ runId, taskId, phase: 'before', prompt })
      const scope = { runId, workspaceId: String(row.workspace_id) }
      const status = this.insertEvent({ type: 'task.status', runId, taskId, status: 'awaiting_gate' }, scope)
      const opened = this.insertEvent({ type: 'gate.opened', gate }, scope)
      return { gate, status, opened }
    })
    if (!result) return
    this.publish(result.status, result.opened)
    return result.gate
  }

  createGate(input: {
    runId: string
    taskId: string
    phase: 'before' | 'after'
    prompt: string
  }): GateRecord {
    const now = new Date().toISOString()
    const gate: GateRecord = {
      id: `gate_${randomUUID().slice(0, 12)}`,
      runId: input.runId,
      taskId: input.taskId,
      phase: input.phase,
      prompt: input.prompt,
      status: 'open',
      feedback: null,
      resolvedBy: null,
      createdAt: now,
      resolvedAt: null
    }
    const result = this.db
      .prepare(
        `INSERT INTO gates (id, run_id, task_id, phase, prompt, status, feedback, resolved_by, created_at, resolved_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        gate.id,
        gate.runId,
        gate.taskId,
        gate.phase,
        gate.prompt,
        gate.status,
        null,
        null,
        gate.createdAt,
        null
      )
    if (!result.changes) throw new Error(`Cannot create gate for ${gate.taskId}`)
    return gate
  }

  getGate(gateId: string): GateRecord {
    const row = this.db
      .prepare(`SELECT * FROM gates WHERE id = ?`)
      .get(gateId) as Record<string, unknown> | undefined
    if (!row) {
      throw new TrussRpcError('NOT_FOUND', `Gate not found: ${gateId}`)
    }
    return this.mapGate(row)
  }

  hasApprovedGate(runId: string, taskId: string, phase: 'before' | 'after'): boolean {
    const row = this.db
      .prepare(
        `SELECT 1 FROM gates WHERE run_id = ? AND task_id = ? AND phase = ? AND status = 'approved' LIMIT 1`
      )
      .get(runId, taskId, phase)
    return row !== undefined
  }

  listGates(filter?: { runId?: string; status?: GateStatus }): GateRecord[] {
    const clauses: string[] = []
    const values: string[] = []
    if (filter?.runId) {
      clauses.push('run_id = ?')
      values.push(filter.runId)
    }
    if (filter?.status) {
      clauses.push('status = ?')
      values.push(filter.status)
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : ''
    const rows = this.db
      .prepare(`SELECT * FROM gates ${where} ORDER BY created_at ASC`)
      .all(...values) as Record<string, unknown>[]
    return rows.map((r) => this.mapGate(r))
  }

  resolveGateRecord(
    input: RpcParamsOutput<'gate.resolve'>,
    onApplied?: (runId: string) => void
  ): GateRecord {
    const statusMap: Record<GateDecision, GateStatus> = {
      approve: 'approved',
      reject: 'rejected',
      revise: 'revised'
    }
    const status = statusMap[input.decision]
    const feedback = input.feedback ?? null
    const replay = (gate: GateRecord) => {
      if (gate.status === status && gate.feedback === feedback && gate.resolvedBy === input.resolvedBy) {
        return gate
      }
      throw new TrussRpcError('CONFLICT', `Gate ${gate.id} is already ${gate.status}`)
    }

    // Replays need no writer lock. Only the conditional write can claim an open gate.
    const gate = this.getGate(input.gateId)
    if (gate.status !== 'open') return replay(gate)

    const events: StoredEvent[] = []
    let resolved: GateRecord
    this.db.exec('BEGIN')
    try {
      const claim = this.db.prepare(
        `UPDATE gates SET status = ?, feedback = ?, resolved_by = ?, resolved_at = ?
         WHERE id = ? AND status = 'open' RETURNING *`
      )
      const row = this.withClaimTimeout(() =>
        claim.get(status, feedback, input.resolvedBy, new Date().toISOString(), gate.id)
      )
      if (!row) {
        this.db.exec('ROLLBACK')
        return replay(this.getGate(gate.id))
      }

      resolved = this.mapGate(row)
      const { runId, taskId } = resolved
      const task = this.getTask(runId, taskId)
      const workspaceId = this.checkCurrentGate(resolved, task)
      const scope = { runId, workspaceId }
      const taskEvent = this.applyGateDecision(resolved, task)
      events.push(this.insertEvent({ type: 'gate.resolved', gate: resolved }, scope))
      if (taskEvent) events.push(this.insertEvent(taskEvent, scope))
      this.db.exec('COMMIT')
    } catch (error) {
      if (this.db.isTransaction) this.db.exec('ROLLBACK')
      throw error
    }

    if (onApplied) this.pendingSchedules.set(resolved.runId, onApplied)
    this.publish(...events)
    return resolved
  }

  private checkCurrentGate(gate: GateRecord, task: TaskRecord): string {
    const { runId, taskId, phase } = gate
    const meta = this.getTaskGateMeta(runId, taskId)
    const waiting =
      (phase === 'before' && meta.gateBefore && task.status === 'awaiting_gate') ||
      (phase === 'after' && meta.gateAfter && task.status === 'review_gate')
    // Include resolved gates when checking recency so an old duplicate never becomes current.
    const current = this.db.prepare(
      `SELECT r.workspace_id, g.id
       FROM gates g JOIN runs r ON r.id = g.run_id
       WHERE g.run_id = ? AND g.task_id = ? AND r.status = 'running'
       ORDER BY g.rowid DESC LIMIT 1`
    ).get(runId, taskId)
    if (!waiting || current?.id !== gate.id) {
      throw new TrussRpcError('CONFLICT', `Gate ${gate.id} is no longer current`)
    }
    if (!this.matchesGateAttempt(gate, task)) {
      throw new TrussRpcError('CONFLICT', `Gate ${gate.id} belongs to a different attempt`)
    }
    // An older open gate blocks reopening. An interrupted approval would bypass it.
    if (phase === 'before' && gate.status === 'revised') {
      const duplicate = this.db.prepare(
        `SELECT 1 FROM gates WHERE run_id = ? AND task_id = ? AND phase = 'before'
           AND status IN ('open', 'approved')`
      ).get(runId, taskId)
      if (duplicate) {
        throw new TrussRpcError('CONFLICT', 'Cannot reopen a before gate with an open or approved duplicate')
      }
    }
    return String(current.workspace_id)
  }

  private matchesGateAttempt(gate: GateRecord, task: TaskRecord): boolean {
    // Retries and review revisions reuse the original pre-execution approval.
    if (gate.phase === 'before') return task.attempts === 0 && task.currentDispatchId === null
    if (!task.currentDispatchId || task.attempts === 0) return false

    // A synchronous worker can open review before startDispatch returns to record the dispatch.
    const dispatch = this.db.prepare(
      `SELECT run_id, task_id, attempt FROM dispatches WHERE id = ?`
    ).get(task.currentDispatchId)
    if (dispatch && (
      dispatch.run_id !== gate.runId ||
      dispatch.task_id !== gate.taskId ||
      dispatch.attempt !== task.attempts
    )) return false

    // The review status preceding gate.opened carries the dispatch ID omitted from GateRecord.
    const review = this.db.prepare(
      `SELECT json_extract(payload_json, '$.dispatchId') AS dispatch_id FROM events
       WHERE run_id = ? AND json_extract(payload_json, '$.taskId') = ?
         AND json_extract(payload_json, '$.type') = 'task.status'
         AND json_extract(payload_json, '$.status') = 'review_gate'
         AND seq < (SELECT seq FROM events WHERE run_id = ?
                    AND json_extract(payload_json, '$.type') = 'gate.opened'
                    AND json_extract(payload_json, '$.gate.id') = ?
                    ORDER BY seq DESC LIMIT 1)
       ORDER BY seq DESC LIMIT 1`
    ).get(gate.runId, gate.taskId, gate.runId, gate.id)
    return review?.dispatch_id === task.currentDispatchId
  }

  private applyGateDecision(gate: GateRecord, task: TaskRecord): RuntimeEventPayload | undefined {
    const { runId, taskId, feedback } = gate
    const before = gate.phase === 'before'
    let status: TaskStatus = 'ready'
    let error: string | undefined
    let input: TaskRecord['input'] | undefined
    if (gate.status === 'rejected') {
      status = before ? 'cancelled' : 'failed'
      error = feedback ?? (before ? 'Rejected at pre-execution gate' : 'Rejected at review gate')
    } else if (gate.status === 'approved' && !before) {
      status = 'succeeded'
    } else if (gate.status === 'revised' && feedback) {
      input = { ...task.input, _revisionFeedback: feedback }
    }
    const updated = this.updateTask(runId, taskId, { status, error, input })
    if (updated.status !== status) throw new Error('Gate task was not updated')
    if (status === 'ready') return
    if (status === 'succeeded') {
      return {
        type: 'task.status', runId, taskId, status,
        nodeId: task.assignedNodeId, dispatchId: task.currentDispatchId, summary: task.summary
      }
    }
    return { type: 'task.status', runId, taskId, status, error }
  }

  // --- Artifacts & Annotations ---

  createArtifact(input: {
    workspaceId: string
    runId: string
    taskId: string
    dispatchId: string
    draft: ArtifactDraft
  }): Artifact {
    const now = new Date().toISOString()
    const artifact: Artifact = {
      id: `art_${randomUUID().slice(0, 12)}`,
      workspaceId: input.workspaceId,
      runId: input.runId,
      taskId: input.taskId,
      dispatchId: input.dispatchId,
      kind: input.draft.kind,
      mimeType: input.draft.mimeType,
      uri: input.draft.uri,
      ...(input.draft.sizeBytes !== undefined ? { sizeBytes: input.draft.sizeBytes } : {}),
      ...(input.draft.sha256 !== undefined ? { sha256: input.draft.sha256 } : {}),
      ...(input.draft.parentArtifactId !== undefined
        ? { parentArtifactId: input.draft.parentArtifactId }
        : {}),
      metadata: input.draft.metadata ?? {},
      createdAt: now
    }
    this.db
      .prepare(
        `INSERT INTO artifacts (
          id, workspace_id, run_id, task_id, dispatch_id, kind, mime_type,
          uri, size_bytes, sha256, parent_artifact_id, metadata_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        artifact.id,
        artifact.workspaceId,
        artifact.runId,
        artifact.taskId,
        artifact.dispatchId,
        artifact.kind,
        artifact.mimeType,
        artifact.uri,
        artifact.sizeBytes ?? null,
        artifact.sha256 ?? null,
        artifact.parentArtifactId ?? null,
        JSON.stringify(artifact.metadata),
        artifact.createdAt
      )
    return artifact
  }

  getArtifact(artifactId: string): { artifact: Artifact; annotations: ArtifactAnnotation[] } {
    const row = this.db
      .prepare(`SELECT * FROM artifacts WHERE id = ?`)
      .get(artifactId) as Record<string, unknown> | undefined
    if (!row) {
      throw new TrussRpcError('NOT_FOUND', `Artifact not found: ${artifactId}`)
    }
    const annotationRows = this.db
      .prepare(`SELECT * FROM artifact_annotations WHERE artifact_id = ? ORDER BY created_at ASC`)
      .all(artifactId) as Record<string, unknown>[]
    return {
      artifact: this.mapArtifact(row),
      annotations: annotationRows.map((r) => this.mapAnnotation(r))
    }
  }

  listArtifacts(filter?: {
    workspaceId?: string
    runId?: string
    taskId?: string
  }): Artifact[] {
    const clauses: string[] = []
    const values: string[] = []
    if (filter?.workspaceId) {
      clauses.push('workspace_id = ?')
      values.push(filter.workspaceId)
    }
    if (filter?.runId) {
      clauses.push('run_id = ?')
      values.push(filter.runId)
    }
    if (filter?.taskId) {
      clauses.push('task_id = ?')
      values.push(filter.taskId)
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : ''
    const rows = this.db
      .prepare(`SELECT * FROM artifacts ${where} ORDER BY created_at ASC`)
      .all(...values) as Record<string, unknown>[]
    return rows.map((r) => this.mapArtifact(r))
  }

  listArtifactsForTasks(runId: string, taskIds: readonly string[]): Artifact[] {
    if (taskIds.length === 0) return []
    const placeholders = taskIds.map(() => '?').join(', ')
    const rows = this.db
      .prepare(
        `SELECT a.* FROM artifacts a
         JOIN tasks t ON t.run_id = a.run_id AND t.task_id = a.task_id
           AND t.current_dispatch_id = a.dispatch_id
         WHERE a.run_id = ? AND a.task_id IN (${placeholders}) AND t.status = 'succeeded'
         ORDER BY a.created_at ASC, a.rowid ASC`
      )
      .all(runId, ...taskIds) as Record<string, unknown>[]
    return rows.map((r) => this.mapArtifact(r))
  }

  addAnnotation(input: {
    artifactId: string
    author: string
    anchor: ArtifactAnchor
    comment: string
  }): ArtifactAnnotation {
    this.getArtifact(input.artifactId)
    const now = new Date().toISOString()
    const annotation: ArtifactAnnotation = {
      id: `ann_${randomUUID().slice(0, 12)}`,
      artifactId: input.artifactId,
      author: input.author,
      anchor: input.anchor,
      comment: input.comment,
      createdAt: now
    }
    this.db
      .prepare(
        `INSERT INTO artifact_annotations (id, artifact_id, author, anchor_json, comment, created_at)
         VALUES (?, ?, ?, ?, ?, ?)`
      )
      .run(
        annotation.id,
        annotation.artifactId,
        annotation.author,
        JSON.stringify(annotation.anchor),
        annotation.comment,
        annotation.createdAt
      )
    return annotation
  }

  // --- Mailbox ---

  sendMail(input: {
    runId: string
    from: string
    to: string
    subject?: string
    body?: unknown
  }): MailMessage {
    this.getRun(input.runId)
    const now = new Date().toISOString()
    const message: MailMessage = {
      id: `mail_${randomUUID().slice(0, 12)}`,
      runId: input.runId,
      from: input.from,
      to: input.to,
      ...(input.subject !== undefined ? { subject: input.subject } : {}),
      body: input.body ?? null,
      createdAt: now
    }
    this.db
      .prepare(
        `INSERT INTO mailbox_messages (id, run_id, sender, recipient, subject, body_json, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        message.id,
        message.runId,
        message.from,
        message.to,
        message.subject ?? null,
        JSON.stringify(message.body),
        message.createdAt
      )
    return message
  }

  listMail(runId: string, to?: string): MailMessage[] {
    const rows = (
      to
        ? this.db
            .prepare(
              `SELECT * FROM mailbox_messages WHERE run_id = ? AND recipient = ? ORDER BY created_at ASC`
            )
            .all(runId, to)
        : this.db
            .prepare(`SELECT * FROM mailbox_messages WHERE run_id = ? ORDER BY created_at ASC`)
            .all(runId)
    ) as Record<string, unknown>[]
    return rows.map((row) => ({
      id: String(row.id),
      runId: String(row.run_id),
      from: String(row.sender),
      to: String(row.recipient),
      ...(row.subject !== null ? { subject: String(row.subject) } : {}),
      body: JSON.parse(String(row.body_json)),
      createdAt: String(row.created_at)
    }))
  }

  // --- Private Helpers ---

  private migrateSchema(): void {
    const migrations = [() => this.createSchemaV1(), () => this.createSchemaV2()]
    const readVersion = () => {
      const version = this.db.prepare('PRAGMA user_version').get()?.user_version
      if (typeof version !== 'number' || version < 0) {
        throw new Error(`Invalid Truss schema version ${version}`)
      }
      if (version > migrations.length) {
        throw new Error(`Truss schema version ${version} is newer than supported version ${migrations.length}`)
      }
      return version
    }
    if (readVersion() === migrations.length) return

    // Another direct opener may finish migrating while we wait for the writer lock.
    this.db.exec('PRAGMA busy_timeout = 1000')
    this.transaction(() => {
      const version = readVersion()
      for (const [index, migrate] of migrations.entries()) {
        if (index < version) continue
        migrate()
        this.db.exec(`PRAGMA user_version = ${index + 1}`)
      }
    }, 'IMMEDIATE')
    this.db.exec(`PRAGMA busy_timeout = ${WRITE_TIMEOUT_MS}`)
  }

  // Both empty databases and unversioned 0.1.0 stores start at version zero.
  private createSchemaV1(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS workspaces (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        domain TEXT NOT NULL,
        node_id TEXT NOT NULL,
        root_path TEXT NOT NULL,
        metadata_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS runs (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
        title TEXT,
        status TEXT NOT NULL,
        metadata_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS tasks (
        run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
        task_id TEXT NOT NULL,
        title TEXT,
        executor_kind TEXT NOT NULL,
        depends_on_json TEXT NOT NULL,
        target_json TEXT,
        input_json TEXT NOT NULL,
        gate_meta_json TEXT NOT NULL,
        status TEXT NOT NULL,
        assigned_node_id TEXT,
        current_dispatch_id TEXT,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 0,
        summary TEXT,
        output_json TEXT,
        error TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (run_id, task_id)
      );

      CREATE TABLE IF NOT EXISTS dispatches (
        id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL,
        task_id TEXT NOT NULL,
        node_id TEXT NOT NULL,
        attempt INTEGER NOT NULL,
        status TEXT NOT NULL,
        started_at TEXT NOT NULL,
        finished_at TEXT
      );

      CREATE TABLE IF NOT EXISTS gates (
        id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
        task_id TEXT NOT NULL,
        phase TEXT NOT NULL,
        prompt TEXT NOT NULL,
        status TEXT NOT NULL,
        feedback TEXT,
        resolved_by TEXT,
        created_at TEXT NOT NULL,
        resolved_at TEXT
      );

      CREATE TABLE IF NOT EXISTS artifacts (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        task_id TEXT NOT NULL,
        dispatch_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        mime_type TEXT NOT NULL,
        uri TEXT NOT NULL,
        size_bytes INTEGER,
        sha256 TEXT,
        parent_artifact_id TEXT,
        metadata_json TEXT NOT NULL,
        created_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS artifact_annotations (
        id TEXT PRIMARY KEY,
        artifact_id TEXT NOT NULL REFERENCES artifacts(id) ON DELETE CASCADE,
        author TEXT NOT NULL,
        anchor_json TEXT NOT NULL,
        comment TEXT NOT NULL,
        created_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS mailbox_messages (
        id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
        sender TEXT NOT NULL,
        recipient TEXT NOT NULL,
        subject TEXT,
        body_json TEXT NOT NULL,
        created_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER NOT NULL,
        run_id TEXT,
        workspace_id TEXT,
        payload_json TEXT NOT NULL
      );
    `)
  }

  private createSchemaV2(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS run_submissions (
        caller_scope TEXT NOT NULL,
        submission_key TEXT NOT NULL,
        request_fingerprint TEXT NOT NULL,
        run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
        created_at TEXT NOT NULL,
        PRIMARY KEY (caller_scope, submission_key)
      );
      CREATE UNIQUE INDEX IF NOT EXISTS run_submissions_run_id ON run_submissions(run_id);
    `)
  }

  private mapWorkspace(row: Record<string, unknown>): Workspace {
    return {
      id: String(row.id),
      name: String(row.name),
      domain: String(row.domain),
      nodeId: String(row.node_id),
      rootPath: String(row.root_path),
      metadata: JSON.parse(String(row.metadata_json)) as Record<string, unknown>,
      createdAt: String(row.created_at),
      updatedAt: String(row.updated_at)
    }
  }

  private mapTask(row: Record<string, unknown>): TaskRecord {
    return {
      runId: String(row.run_id),
      taskId: String(row.task_id),
      ...(row.title !== null ? { title: String(row.title) } : {}),
      executorKind: String(row.executor_kind),
      dependsOn: JSON.parse(String(row.depends_on_json)) as string[],
      ...(row.target_json !== null
        ? { target: JSON.parse(String(row.target_json)) as TaskRecord['target'] }
        : {}),
      input: JSON.parse(String(row.input_json)) as Record<string, unknown>,
      status: String(row.status) as TaskStatus,
      assignedNodeId: row.assigned_node_id !== null ? String(row.assigned_node_id) : null,
      currentDispatchId: row.current_dispatch_id !== null ? String(row.current_dispatch_id) : null,
      attempts: Number(row.attempts),
      maxRetries: Number(row.max_retries),
      summary: row.summary !== null ? String(row.summary) : null,
      ...(row.output_json !== null ? { output: JSON.parse(String(row.output_json)) } : {}),
      error: row.error !== null ? String(row.error) : null,
      createdAt: String(row.created_at),
      updatedAt: String(row.updated_at)
    }
  }

  private mapGate(row: Record<string, unknown>): GateRecord {
    return {
      id: String(row.id),
      runId: String(row.run_id),
      taskId: String(row.task_id),
      phase: String(row.phase) as 'before' | 'after',
      prompt: String(row.prompt),
      status: String(row.status) as GateStatus,
      feedback: row.feedback !== null ? String(row.feedback) : null,
      resolvedBy: row.resolved_by !== null ? String(row.resolved_by) : null,
      createdAt: String(row.created_at),
      resolvedAt: row.resolved_at !== null ? String(row.resolved_at) : null
    }
  }

  private mapArtifact(row: Record<string, unknown>): Artifact {
    return {
      id: String(row.id),
      workspaceId: String(row.workspace_id),
      runId: String(row.run_id),
      taskId: String(row.task_id),
      dispatchId: String(row.dispatch_id),
      kind: String(row.kind),
      mimeType: String(row.mime_type),
      uri: String(row.uri),
      ...(row.size_bytes !== null ? { sizeBytes: Number(row.size_bytes) } : {}),
      ...(row.sha256 !== null ? { sha256: String(row.sha256) } : {}),
      ...(row.parent_artifact_id !== null
        ? { parentArtifactId: String(row.parent_artifact_id) }
        : {}),
      metadata: JSON.parse(String(row.metadata_json)) as Record<string, unknown>,
      createdAt: String(row.created_at)
    }
  }

  private mapAnnotation(row: Record<string, unknown>): ArtifactAnnotation {
    return {
      id: String(row.id),
      artifactId: String(row.artifact_id),
      author: String(row.author),
      anchor: JSON.parse(String(row.anchor_json)) as ArtifactAnchor,
      comment: String(row.comment),
      createdAt: String(row.created_at)
    }
  }
}
