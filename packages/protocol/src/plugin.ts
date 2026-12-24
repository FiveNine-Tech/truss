import type { Artifact, TaskSpec, WorkerEvent, Workspace } from './primitives.js'

export interface WorkerInputMessage {
  text?: string
  data?: unknown
  replyToQuestionId?: string
}

export interface WorkerLaunchContext {
  readonly runId: string
  readonly taskId: string
  readonly dispatchId: string
  readonly nodeId: string
  readonly workspace: Workspace
  readonly input: Record<string, unknown>
  readonly upstreamArtifacts: readonly Artifact[]
  readonly signal: AbortSignal
  emit(event: WorkerEvent): void
}

export interface WorkerHandle {
  readonly dispatchId: string
  sendInput?(message: WorkerInputMessage): Promise<void>
  cancel(reason?: string): Promise<void>
}

export interface WorkerExecutor {
  /** Unique executor kind, e.g. "mock.worker", "stage.storyboard", "beam.cad-solver", "cue.blender". */
  readonly kind: string
  /** Optional node capabilities required to schedule this executor (e.g. ["gpu:cuda", "blender:4"]). */
  readonly requiredCapabilities?: readonly string[]
  start(ctx: WorkerLaunchContext): Promise<WorkerHandle>
}

export interface WorkflowTemplate {
  readonly id: string
  readonly domain: string
  readonly description: string
  buildTasks(params: Record<string, unknown>): TaskSpec[]
}

export interface TrussPluginHooks {
  beforeDispatch?(ctx: {
    runId: string
    taskId: string
    dispatchId: string
    executorKind: string
    input: Record<string, unknown>
  }): Promise<void> | void
  afterArtifact?(artifact: Artifact): Promise<void> | void
}

export interface TrussPlugin {
  readonly id: string
  readonly version: string
  readonly executors?: readonly WorkerExecutor[]
  readonly workflowTemplates?: readonly WorkflowTemplate[]
  readonly hooks?: TrussPluginHooks
}
