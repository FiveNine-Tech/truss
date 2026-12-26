import { z } from 'zod'

export const RPC_PROTOCOL_VERSION = 1

export const NodeInfoSchema = z.object({
  nodeId: z.string().min(1),
  name: z.string().min(1),
  fingerprint: z.string().min(1),
  protocolVersion: z.number().int().positive(),
  capabilities: z.array(z.string()),
  executors: z.array(z.string()),
  startedAt: z.string()
})
export type NodeInfo = z.infer<typeof NodeInfoSchema>

export const PeerNodeSchema = z.object({
  nodeId: z.string().min(1),
  name: z.string().min(1),
  url: z.string().min(1),
  fingerprint: z.string().min(1),
  capabilities: z.array(z.string()),
  executors: z.array(z.string()),
  status: z.enum(['connected', 'disconnected']),
  connectedAt: z.string()
})
export type PeerNode = z.infer<typeof PeerNodeSchema>

export const WorkspaceSchema = z.object({
  id: z.string().min(1),
  name: z.string().min(1),
  domain: z.string().min(1),
  nodeId: z.string().min(1),
  rootPath: z.string().min(1),
  metadata: z.record(z.unknown()),
  createdAt: z.string(),
  updatedAt: z.string()
})
export type Workspace = z.infer<typeof WorkspaceSchema>

export const ArtifactDraftSchema = z.object({
  kind: z.string().min(1),
  mimeType: z.string().min(1),
  uri: z.string().min(1),
  sizeBytes: z.number().int().nonnegative().optional(),
  sha256: z.string().optional(),
  parentArtifactId: z.string().optional(),
  metadata: z.record(z.unknown()).default({})
})
export type ArtifactDraft = z.infer<typeof ArtifactDraftSchema>

export const ArtifactSchema = ArtifactDraftSchema.extend({
  id: z.string().min(1),
  workspaceId: z.string().min(1),
  runId: z.string().min(1),
  taskId: z.string().min(1),
  dispatchId: z.string().min(1),
  createdAt: z.string()
})
export type Artifact = z.infer<typeof ArtifactSchema>

export const ArtifactAnchorSchema = z.discriminatedUnion('type', [
  z.object({ type: z.literal('text-range'), startLine: z.number().int(), endLine: z.number().int() }),
  z.object({ type: z.literal('timecode'), startMs: z.number().nonnegative(), endMs: z.number().nonnegative() }),
  z.object({
    type: z.literal('frame'),
    frameIndex: z.number().int().nonnegative(),
    region: z
      .object({ x: z.number(), y: z.number(), w: z.number(), h: z.number() })
      .optional()
  }),
  z.object({
    type: z.literal('spatial-3d'),
    partId: z.string().optional(),
    point: z.tuple([z.number(), z.number(), z.number()]).optional()
  }),
  z.object({ type: z.literal('custom'), payload: z.record(z.unknown()) })
])
export type ArtifactAnchor = z.infer<typeof ArtifactAnchorSchema>

export const ArtifactAnnotationSchema = z.object({
  id: z.string().min(1),
  artifactId: z.string().min(1),
  author: z.string().min(1),
  anchor: ArtifactAnchorSchema,
  comment: z.string().min(1),
  createdAt: z.string()
})
export type ArtifactAnnotation = z.infer<typeof ArtifactAnnotationSchema>

export const WorkerEventSchema = z.discriminatedUnion('type', [
  z.object({
    type: z.literal('log'),
    level: z.enum(['info', 'warn', 'error']),
    message: z.string(),
    ts: z.number()
  }),
  z.object({
    type: z.literal('progress'),
    percent: z.number().min(0).max(100),
    stage: z.string().optional(),
    detail: z.string().optional(),
    ts: z.number()
  }),
  z.object({
    type: z.literal('message'),
    role: z.enum(['agent', 'system']),
    content: z.string(),
    data: z.unknown().optional(),
    ts: z.number()
  }),
  z.object({
    type: z.literal('artifact'),
    artifact: ArtifactDraftSchema,
    ts: z.number()
  }),
  z.object({
    type: z.literal('question'),
    questionId: z.string().min(1),
    prompt: z.string().min(1),
    choices: z.array(z.string()).optional(),
    ts: z.number()
  }),
  z.object({
    type: z.literal('completed'),
    summary: z.string(),
    output: z.unknown().optional(),
    ts: z.number()
  }),
  z.object({
    type: z.literal('failed'),
    code: z.string(),
    message: z.string(),
    retryable: z.boolean().optional(),
    ts: z.number()
  })
])
export type WorkerEvent = z.infer<typeof WorkerEventSchema>

export const TaskTargetSchema = z.object({
  node: z
    .union([
      z.string().min(1),
      z.object({ id: z.string().min(1) })
    ])
    .optional(),
  requiredCapabilities: z.array(z.string()).optional()
})
export type TaskTarget = z.infer<typeof TaskTargetSchema>

export const TaskSpecSchema = z.object({
  id: z.string().min(1),
  title: z.string().optional(),
  executorKind: z.string().min(1),
  dependsOn: z.array(z.string()).default([]),
  target: TaskTargetSchema.optional(),
  input: z.record(z.unknown()).default({}),
  maxRetries: z.number().int().min(0).max(10).default(0),
  gateBefore: z
    .union([
      z.boolean(),
      z.object({ prompt: z.string().optional() })
    ])
    .optional(),
  gateAfter: z
    .union([
      z.boolean(),
      z.object({ prompt: z.string().optional() })
    ])
    .optional()
})
export type TaskSpec = z.infer<typeof TaskSpecSchema>

export const TaskStatusSchema = z.enum([
  'pending',
  'ready',
  'awaiting_gate',
  'running',
  'paused_question',
  'review_gate',
  'succeeded',
  'failed',
  'cancelled'
])
export type TaskStatus = z.infer<typeof TaskStatusSchema>

export const RunStatusSchema = z.enum(['running', 'succeeded', 'failed', 'cancelled'])
export type RunStatus = z.infer<typeof RunStatusSchema>

export const TaskRecordSchema = z.object({
  runId: z.string().min(1),
  taskId: z.string().min(1),
  title: z.string().optional(),
  executorKind: z.string().min(1),
  dependsOn: z.array(z.string()),
  target: TaskTargetSchema.optional(),
  input: z.record(z.unknown()),
  status: TaskStatusSchema,
  assignedNodeId: z.string().nullable(),
  currentDispatchId: z.string().nullable(),
  attempts: z.number().int().nonnegative(),
  maxRetries: z.number().int().nonnegative(),
  summary: z.string().nullable(),
  output: z.unknown().optional(),
  error: z.string().nullable(),
  createdAt: z.string(),
  updatedAt: z.string()
})
export type TaskRecord = z.infer<typeof TaskRecordSchema>

export const RunRecordSchema = z.object({
  id: z.string().min(1),
  workspaceId: z.string().min(1),
  title: z.string().optional(),
  status: RunStatusSchema,
  metadata: z.record(z.unknown()),
  tasks: z.array(TaskRecordSchema),
  createdAt: z.string(),
  updatedAt: z.string()
})
export type RunRecord = z.infer<typeof RunRecordSchema>

export const GateStatusSchema = z.enum(['open', 'approved', 'rejected', 'revised'])
export type GateStatus = z.infer<typeof GateStatusSchema>

export const GateDecisionSchema = z.enum(['approve', 'reject', 'revise'])
export type GateDecision = z.infer<typeof GateDecisionSchema>

export const GateRecordSchema = z.object({
  id: z.string().min(1),
  runId: z.string().min(1),
  taskId: z.string().min(1),
  phase: z.enum(['before', 'after']),
  prompt: z.string(),
  status: GateStatusSchema,
  feedback: z.string().nullable(),
  resolvedBy: z.string().nullable(),
  createdAt: z.string(),
  resolvedAt: z.string().nullable()
})
export type GateRecord = z.infer<typeof GateRecordSchema>

export const MailMessageSchema = z.object({
  id: z.string().min(1),
  runId: z.string().min(1),
  from: z.string().min(1),
  to: z.string().min(1),
  subject: z.string().optional(),
  body: z.unknown(),
  createdAt: z.string()
})
export type MailMessage = z.infer<typeof MailMessageSchema>

export const RuntimeEventPayloadSchema = z.discriminatedUnion('type', [
  z.object({ type: z.literal('run.created'), runId: z.string(), workspaceId: z.string() }),
  z.object({ type: z.literal('run.status'), runId: z.string(), status: RunStatusSchema }),
  z.object({
    type: z.literal('task.status'),
    runId: z.string(),
    taskId: z.string(),
    status: TaskStatusSchema,
    nodeId: z.string().nullable().optional(),
    dispatchId: z.string().nullable().optional(),
    summary: z.string().nullable().optional(),
    error: z.string().nullable().optional()
  }),
  z.object({
    type: z.literal('worker.event'),
    runId: z.string(),
    taskId: z.string(),
    dispatchId: z.string(),
    nodeId: z.string(),
    event: WorkerEventSchema
  }),
  z.object({ type: z.literal('gate.opened'), gate: GateRecordSchema }),
  z.object({ type: z.literal('gate.resolved'), gate: GateRecordSchema }),
  z.object({ type: z.literal('artifact.created'), artifact: ArtifactSchema }),
  z.object({ type: z.literal('artifact.annotated'), annotation: ArtifactAnnotationSchema }),
  z.object({ type: z.literal('mailbox.message'), message: MailMessageSchema }),
  z.object({ type: z.literal('peer.connected'), peer: PeerNodeSchema }),
  z.object({ type: z.literal('peer.disconnected'), nodeId: z.string() })
])
export type RuntimeEventPayload = z.infer<typeof RuntimeEventPayloadSchema>

export const RuntimeEventEnvelopeSchema = z.object({
  seq: z.number().int().positive(),
  ts: z.number(),
  event: RuntimeEventPayloadSchema
})
export type RuntimeEventEnvelope = z.infer<typeof RuntimeEventEnvelopeSchema>
