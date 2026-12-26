import { z } from 'zod'
import {
  ArtifactAnchorSchema,
  ArtifactAnnotationSchema,
  ArtifactSchema,
  GateDecisionSchema,
  GateRecordSchema,
  MailMessageSchema,
  NodeInfoSchema,
  PeerNodeSchema,
  RunRecordSchema,
  RuntimeEventEnvelopeSchema,
  TaskRecordSchema,
  TaskSpecSchema,
  TaskTargetSchema,
  WorkerEventSchema,
  WorkspaceSchema
} from './primitives.js'

export const RpcErrorCodeSchema = z.enum([
  'UNAUTHORIZED',
  'INVALID_PARAMS',
  'INVALID_RESPONSE',
  'METHOD_NOT_FOUND',
  'NOT_FOUND',
  'CONFLICT',
  'PEER_UNAVAILABLE',
  'EXECUTION_FAILED',
  'CANCELLED',
  'INTERNAL_ERROR'
])
export type RpcErrorCode = z.infer<typeof RpcErrorCodeSchema>

export const RpcErrorBodySchema = z.object({
  code: RpcErrorCodeSchema,
  message: z.string(),
  data: z.unknown().optional()
})
export type RpcErrorBody = z.infer<typeof RpcErrorBodySchema>

export const RpcRequestFrameSchema = z.object({
  kind: z.literal('request'),
  id: z.string().min(1),
  token: z.string().optional(),
  method: z.string().min(1),
  params: z.unknown().optional(),
  stream: z.boolean().optional()
})
export type RpcRequestFrame = z.infer<typeof RpcRequestFrameSchema>

export const RpcCancelFrameSchema = z.object({
  kind: z.literal('cancel'),
  id: z.string().min(1)
})
export type RpcCancelFrame = z.infer<typeof RpcCancelFrameSchema>

export const RpcResponseFrameSchema = z.union([
  z.object({
    kind: z.literal('response'),
    id: z.string().min(1),
    ok: z.literal(true),
    result: z.unknown()
  }),
  z.object({
    kind: z.literal('response'),
    id: z.string().min(1),
    ok: z.literal(false),
    error: RpcErrorBodySchema
  })
])
export type RpcResponseFrame = z.infer<typeof RpcResponseFrameSchema>

export const RpcStreamChunkFrameSchema = z.object({
  kind: z.literal('stream_chunk'),
  id: z.string().min(1),
  chunk: z.unknown()
})
export type RpcStreamChunkFrame = z.infer<typeof RpcStreamChunkFrameSchema>

export const RpcStreamEndFrameSchema = z.object({
  kind: z.literal('stream_end'),
  id: z.string().min(1),
  error: RpcErrorBodySchema.optional()
})
export type RpcStreamEndFrame = z.infer<typeof RpcStreamEndFrameSchema>

export const ClientWireFrameSchema = z.discriminatedUnion('kind', [
  RpcRequestFrameSchema,
  RpcCancelFrameSchema
])
export type ClientWireFrame = z.infer<typeof ClientWireFrameSchema>

export const ServerWireFrameSchema = z.union([
  RpcResponseFrameSchema,
  RpcStreamChunkFrameSchema,
  RpcStreamEndFrameSchema
])
export type ServerWireFrame = z.infer<typeof ServerWireFrameSchema>

const EmptyObjectSchema = z.object({}).default({})

export const RPC_METHODS = {
  'node.info': {
    params: EmptyObjectSchema,
    result: NodeInfoSchema
  },
  'node.peers.connect': {
    params: z.object({
      name: z.string().min(1).optional(),
      url: z.string().min(1),
      token: z.string().min(1),
      expectedFingerprint: z.string().min(1).optional()
    }),
    result: PeerNodeSchema
  },
  'node.peers.disconnect': {
    params: z.object({ nodeId: z.string().min(1) }),
    result: z.object({ disconnected: z.boolean() })
  },
  'node.peers.list': {
    params: EmptyObjectSchema,
    result: z.object({ peers: z.array(PeerNodeSchema) })
  },
  'workspace.create': {
    params: z.object({
      name: z.string().min(1),
      domain: z.string().min(1).default('generic'),
      rootPath: z.string().min(1),
      metadata: z.record(z.unknown()).default({})
    }),
    result: WorkspaceSchema
  },
  'workspace.get': {
    params: z.object({ workspaceId: z.string().min(1) }),
    result: WorkspaceSchema
  },
  'workspace.list': {
    params: z.object({ domain: z.string().optional() }).default({}),
    result: z.object({ workspaces: z.array(WorkspaceSchema) })
  },
  'workspace.delete': {
    params: z.object({ workspaceId: z.string().min(1) }),
    result: z.object({ deleted: z.boolean() })
  },
  'run.create': {
    params: z.object({
      workspaceId: z.string().min(1),
      title: z.string().optional(),
      metadata: z.record(z.unknown()).default({}),
      tasks: z.array(TaskSpecSchema).min(1)
    }),
    result: RunRecordSchema
  },
  'run.submit': {
    params: z.object({
      submissionKey: z.string().min(1),
      workspaceId: z.string().min(1),
      title: z.string().optional(),
      metadata: z.record(z.unknown()).default({}),
      tasks: z.array(TaskSpecSchema).min(1)
    }),
    result: RunRecordSchema
  },
  'run.get': {
    params: z.object({ runId: z.string().min(1) }),
    result: RunRecordSchema
  },
  'run.list': {
    params: z.object({ workspaceId: z.string().optional() }).default({}),
    result: z.object({ runs: z.array(RunRecordSchema) })
  },
  'run.cancel': {
    params: z.object({ runId: z.string().min(1), reason: z.string().optional() }),
    result: RunRecordSchema
  },
  'task.get': {
    params: z.object({ runId: z.string().min(1), taskId: z.string().min(1) }),
    result: TaskRecordSchema
  },
  'task.sendInput': {
    params: z.object({
      runId: z.string().min(1),
      taskId: z.string().min(1),
      text: z.string().optional(),
      data: z.unknown().optional(),
      replyToQuestionId: z.string().optional()
    }),
    result: z.object({ delivered: z.boolean() })
  },
  'gate.list': {
    params: z
      .object({
        runId: z.string().optional(),
        status: z.enum(['open', 'approved', 'rejected', 'revised']).optional()
      })
      .default({}),
    result: z.object({ gates: z.array(GateRecordSchema) })
  },
  'gate.resolve': {
    params: z.object({
      gateId: z.string().min(1),
      decision: GateDecisionSchema,
      feedback: z.string().optional(),
      resolvedBy: z.string().default('operator')
    }),
    result: GateRecordSchema
  },
  'artifact.list': {
    params: z
      .object({
        workspaceId: z.string().optional(),
        runId: z.string().optional(),
        taskId: z.string().optional()
      })
      .default({}),
    result: z.object({ artifacts: z.array(ArtifactSchema) })
  },
  'artifact.get': {
    params: z.object({ artifactId: z.string().min(1) }),
    result: z.object({
      artifact: ArtifactSchema,
      annotations: z.array(ArtifactAnnotationSchema)
    })
  },
  'artifact.annotate': {
    params: z.object({
      artifactId: z.string().min(1),
      author: z.string().default('operator'),
      anchor: ArtifactAnchorSchema,
      comment: z.string().min(1)
    }),
    result: ArtifactAnnotationSchema
  },
  'mailbox.send': {
    params: z.object({
      runId: z.string().min(1),
      from: z.string().min(1),
      to: z.string().min(1),
      subject: z.string().optional(),
      body: z.unknown()
    }),
    result: MailMessageSchema
  },
  'mailbox.list': {
    params: z.object({
      runId: z.string().min(1),
      to: z.string().optional()
    }),
    result: z.object({ messages: z.array(MailMessageSchema) })
  },
  'events.subscribe': {
    streaming: true as const,
    params: z
      .object({
        runId: z.string().optional(),
        workspaceId: z.string().optional(),
        afterSeq: z.number().int().nonnegative().optional()
      })
      .default({}),
    chunk: RuntimeEventEnvelopeSchema
  },
  'federation.dispatch': {
    streaming: true as const,
    params: z.object({
      runId: z.string().min(1),
      taskId: z.string().min(1),
      dispatchId: z.string().min(1),
      executorKind: z.string().min(1),
      workspace: WorkspaceSchema,
      input: z.record(z.unknown()),
      requiredCapabilities: TaskTargetSchema.shape.requiredCapabilities,
      upstreamArtifacts: z.array(ArtifactSchema)
    }),
    chunk: WorkerEventSchema
  },
  'federation.sendInput': {
    params: z.object({
      dispatchId: z.string().min(1),
      text: z.string().optional(),
      data: z.unknown().optional(),
      replyToQuestionId: z.string().optional()
    }),
    result: z.object({ delivered: z.boolean() })
  },
  'federation.cancel': {
    params: z.object({
      dispatchId: z.string().min(1),
      reason: z.string().optional()
    }),
    result: z.object({ cancelled: z.boolean() })
  }
} as const

export type RpcMethodCatalog = typeof RPC_METHODS
export type RpcMethodName = keyof RpcMethodCatalog

export type UnaryRpcMethodName = {
  [K in RpcMethodName]: RpcMethodCatalog[K] extends { streaming: true } ? never : K
}[RpcMethodName]

export type StreamingRpcMethodName = {
  [K in RpcMethodName]: RpcMethodCatalog[K] extends { streaming: true } ? K : never
}[RpcMethodName]

export type RpcParamsInput<M extends RpcMethodName> = z.input<RpcMethodCatalog[M]['params']>
export type RpcParamsOutput<M extends RpcMethodName> = z.output<RpcMethodCatalog[M]['params']>

export type RpcResult<M extends UnaryRpcMethodName> = z.output<
  Extract<RpcMethodCatalog[M], { result: z.ZodTypeAny }>['result']
>

export type RpcStreamChunk<M extends StreamingRpcMethodName> = z.output<
  Extract<RpcMethodCatalog[M], { chunk: z.ZodTypeAny }>['chunk']
>
