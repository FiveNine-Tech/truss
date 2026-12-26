import { createTrussClient, type TrussClient } from '@truss/sdk'
import {
  TaskSpecSchema,
  type Artifact,
  type ArtifactAnnotation,
  type GateRecord,
  type NodeInfo,
  type RunRecord,
  type RuntimeEventEnvelope,
  type TaskRecord,
  type TaskSpec,
  type Workspace
} from '@truss/protocol'
import { STAGE_EXPORT_EXECUTOR, STAGE_NORMALIZE_EXECUTOR } from './domain.js'

export interface StageClientOptions {
  endpoint: string
  token: string
  defaultTimeoutMs?: number
}

export class StageClient {
  private constructor(private readonly truss: TrussClient) {}

  static async connect(options: StageClientOptions): Promise<StageClient> {
    const truss = await createTrussClient({
      endpoint: options.endpoint,
      token: options.token,
      defaultTimeoutMs: options.defaultTimeoutMs ?? 5_000
    })
    return new StageClient(truss)
  }

  async close(): Promise<void> {
    await this.truss.close()
  }

  nodeInfo(): Promise<NodeInfo> {
    return this.truss.node.info()
  }

  createWorkspace(rootPath: string): Promise<Workspace> {
    return this.truss.workspaces.create({
      name: 'stage-shot-review',
      domain: 'stage',
      rootPath,
      metadata: { example: 'stage-shot-review' }
    })
  }

  submitShotList(workspaceId: string, csvPath: string): Promise<RunRecord> {
    const tasks: TaskSpec[] = TaskSpecSchema.array().parse([
      {
        id: 'normalize',
        title: 'Normalize shot-list CSV',
        executorKind: STAGE_NORMALIZE_EXECUTOR,
        dependsOn: [],
        maxRetries: 0,
        input: { csvPath },
        gateAfter: { prompt: 'Review the normalized shot list before export' }
      },
      {
        id: 'export',
        title: 'Export the approved shot list',
        executorKind: STAGE_EXPORT_EXECUTOR,
        dependsOn: ['normalize'],
        maxRetries: 0,
        input: {}
      }
    ])
    return this.truss.runs.create({
      workspaceId,
      title: 'Stage shot-list review',
      metadata: { example: 'stage-shot-review' },
      tasks
    })
  }

  run(runId: string): Promise<RunRecord> {
    return this.truss.runs.get(runId)
  }

  task(runId: string, taskId: string): Promise<TaskRecord> {
    return this.truss.tasks.get(runId, taskId)
  }

  cancelRun(runId: string, reason: string): Promise<RunRecord> {
    return this.truss.runs.cancel(runId, reason)
  }

  openGates(runId: string): Promise<GateRecord[]> {
    return this.truss.gates
      .list({ runId, status: 'open' })
      .then(({ gates }) => gates)
  }

  reviseGate(gateId: string, feedback: string): Promise<GateRecord> {
    return this.truss.gates.resolve({
      gateId,
      decision: 'revise',
      feedback,
      resolvedBy: 'reviewer'
    })
  }

  approveGate(gateId: string, feedback: string): Promise<GateRecord> {
    return this.truss.gates.resolve({
      gateId,
      decision: 'approve',
      feedback,
      resolvedBy: 'reviewer'
    })
  }

  rejectGate(gateId: string, feedback: string): Promise<GateRecord> {
    return this.truss.gates.resolve({
      gateId,
      decision: 'reject',
      feedback,
      resolvedBy: 'reviewer'
    })
  }

  listArtifacts(runId: string, taskId?: string): Promise<Artifact[]> {
    return this.truss.artifacts
      .list({ runId, ...(taskId ? { taskId } : {}) })
      .then(({ artifacts }) => artifacts)
  }

  getArtifact(artifactId: string): Promise<{ artifact: Artifact; annotations: ArtifactAnnotation[] }> {
    return this.truss.artifacts.get(artifactId)
  }

  annotateRow(artifactId: string, row: number, comment: string): Promise<ArtifactAnnotation> {
    return this.truss.artifacts.annotate({
      artifactId,
      author: 'reviewer',
      anchor: { type: 'custom', payload: { row, shot: row } },
      comment
    })
  }

  events(
    runId: string,
    afterSeq: number,
    signal: AbortSignal
  ): AsyncIterable<RuntimeEventEnvelope> {
    return this.truss.events.subscribe({ runId, afterSeq }, { signal })
  }
}
