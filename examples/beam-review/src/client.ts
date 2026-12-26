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
import { BEAM_EXPORT_EXECUTOR, BEAM_VALIDATE_EXECUTOR } from './domain.js'

export interface BeamClientOptions {
  endpoint: string
  token: string
  defaultTimeoutMs?: number
}

export class BeamClient {
  private constructor(private readonly truss: TrussClient) {}

  static async connect(options: BeamClientOptions): Promise<BeamClient> {
    const truss = await createTrussClient({
      endpoint: options.endpoint,
      token: options.token,
      defaultTimeoutMs: options.defaultTimeoutMs ?? 5_000
    })
    return new BeamClient(truss)
  }

  async close(): Promise<void> {
    await this.truss.close()
  }

  nodeInfo(): Promise<NodeInfo> {
    return this.truss.node.info()
  }

  createWorkspace(rootPath: string): Promise<Workspace> {
    return this.truss.workspaces.create({
      name: 'beam-parts-review',
      domain: 'beam',
      rootPath,
      metadata: { example: 'beam-parts-review' }
    })
  }

  submitPartsList(workspaceId: string, csvPath: string): Promise<RunRecord> {
    const tasks: TaskSpec[] = TaskSpecSchema.array().parse([
      {
        id: 'validate',
        title: 'Validate parts-list CSV',
        executorKind: BEAM_VALIDATE_EXECUTOR,
        dependsOn: [],
        maxRetries: 0,
        input: { csvPath },
        gateAfter: { prompt: 'Review the validated parts list before export' }
      },
      {
        id: 'export',
        title: 'Export the approved parts list',
        executorKind: BEAM_EXPORT_EXECUTOR,
        dependsOn: ['validate'],
        maxRetries: 0,
        input: {}
      }
    ])
    return this.truss.runs.create({
      workspaceId,
      title: 'Beam parts-list review',
      metadata: { example: 'beam-parts-review' },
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

  annotatePart(artifactId: string, part: string, comment: string): Promise<ArtifactAnnotation> {
    return this.truss.artifacts.annotate({
      artifactId,
      author: 'reviewer',
      anchor: { type: 'custom', payload: { part } },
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
