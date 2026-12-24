import type { TrussPlugin, WorkerExecutor, WorkerHandle, WorkerLaunchContext } from '@truss/protocol'

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(new Error('Aborted'))
      return
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    const onAbort = (): void => {
      clearTimeout(timer)
      reject(new Error('Aborted'))
    }
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

export function createMockWorkersPlugin(): TrussPlugin {
  const failedOnceKeys = new Set<string>()

  const planner: WorkerExecutor = {
    kind: 'mock.planner',
    async start(ctx: WorkerLaunchContext): Promise<WorkerHandle> {
      const controller = new AbortController()
      const signal = AbortSignal.any([ctx.signal, controller.signal])
      const delayMs = typeof ctx.input.delayMs === 'number' ? ctx.input.delayMs : 40

      void (async () => {
        try {
          ctx.emit({
            type: 'progress',
            percent: 25,
            stage: 'analyzing',
            detail: `Planning "${String(ctx.input.brief ?? ctx.taskId)}" on ${ctx.nodeId}`,
            ts: Date.now()
          })
          await sleep(delayMs, signal)

          ctx.emit({
            type: 'artifact',
            artifact: {
              kind: 'mock.plan',
              mimeType: 'application/json',
              uri: `truss://${ctx.workspace.id}/${ctx.runId}/${ctx.taskId}/plan.json`,
              metadata: {
                brief: ctx.input.brief ?? null,
                producedByNode: ctx.nodeId
              }
            },
            ts: Date.now()
          })

          ctx.emit({
            type: 'progress',
            percent: 100,
            stage: 'done',
            ts: Date.now()
          })
          ctx.emit({
            type: 'completed',
            summary: `Plan generated on ${ctx.nodeId}`,
            output: { planned: true, nodeId: ctx.nodeId },
            ts: Date.now()
          })
        } catch {
          // Cancelled externally.
        }
      })()

      return {
        dispatchId: ctx.dispatchId,
        async cancel() {
          controller.abort()
        }
      }
    }
  }

  const worker: WorkerExecutor = {
    kind: 'mock.worker',
    async start(ctx: WorkerLaunchContext): Promise<WorkerHandle> {
      const controller = new AbortController()
      const signal = AbortSignal.any([ctx.signal, controller.signal])
      const delayMs = typeof ctx.input.delayMs === 'number' ? ctx.input.delayMs : 50
      let resolveQuestion: ((answer: string) => void) | null = null

      void (async () => {
        try {
          ctx.emit({
            type: 'log',
            level: 'info',
            message: `Worker started on ${ctx.nodeId} with ${ctx.upstreamArtifacts.length} upstream artifact(s)`,
            ts: Date.now()
          })
          ctx.emit({
            type: 'progress',
            percent: 30,
            stage: 'executing',
            detail: `Running ${ctx.taskId} on ${ctx.nodeId}`,
            ts: Date.now()
          })
          await sleep(delayMs, signal)

          const failOnceKey = `${ctx.runId}:${ctx.taskId}`
          if (ctx.input.failOnce === true && !failedOnceKeys.has(failOnceKey)) {
            failedOnceKeys.add(failOnceKey)
            ctx.emit({
              type: 'failed',
              code: 'MOCK_TRANSIENT_FAILURE',
              message: 'Simulated transient error to verify retry recovery',
              retryable: true,
              ts: Date.now()
            })
            return
          }

          let operatorReply: string | undefined
          if (typeof ctx.input.askQuestion === 'string') {
            ctx.emit({
              type: 'question',
              questionId: `q_${ctx.taskId}`,
              prompt: ctx.input.askQuestion,
              choices: ['proceed', 'high-quality'],
              ts: Date.now()
            })
            operatorReply = await new Promise<string>((resolve, reject) => {
              resolveQuestion = resolve
              signal.addEventListener('abort', () => reject(new Error('Aborted')), { once: true })
            })
          }

          ctx.emit({
            type: 'progress',
            percent: 80,
            stage: 'publishing',
            ts: Date.now()
          })
          await sleep(delayMs, signal)

          const artifactKind =
            typeof ctx.input.artifactKind === 'string' ? ctx.input.artifactKind : 'mock.asset'

          ctx.emit({
            type: 'artifact',
            artifact: {
              kind: artifactKind,
              mimeType: 'application/octet-stream',
              uri: `truss://${ctx.workspace.id}/${ctx.runId}/${ctx.taskId}/output.bin`,
              sizeBytes: 1024,
              parentArtifactId: ctx.upstreamArtifacts[0]?.id,
              metadata: {
                nodeId: ctx.nodeId,
                upstreamCount: ctx.upstreamArtifacts.length,
                ...(operatorReply ? { operatorReply } : {}),
                ...(ctx.input._revisionFeedback
                  ? { revisionFeedback: ctx.input._revisionFeedback }
                  : {})
              }
            },
            ts: Date.now()
          })

          ctx.emit({
            type: 'completed',
            summary: `Task ${ctx.taskId} produced ${artifactKind} on ${ctx.nodeId}`,
            output: {
              nodeId: ctx.nodeId,
              upstreamCount: ctx.upstreamArtifacts.length,
              ...(operatorReply ? { operatorReply } : {})
            },
            ts: Date.now()
          })
        } catch {
          // Cancelled externally.
        }
      })()

      return {
        dispatchId: ctx.dispatchId,
        async sendInput(message) {
          if (resolveQuestion) {
            const fn = resolveQuestion
            resolveQuestion = null
            fn(message.text ?? JSON.stringify(message.data ?? ''))
          }
        },
        async cancel() {
          controller.abort()
        }
      }
    }
  }

  const assembler: WorkerExecutor = {
    kind: 'mock.assembler',
    async start(ctx: WorkerLaunchContext): Promise<WorkerHandle> {
      const controller = new AbortController()
      const signal = AbortSignal.any([ctx.signal, controller.signal])
      const delayMs = typeof ctx.input.delayMs === 'number' ? ctx.input.delayMs : 40

      void (async () => {
        try {
          ctx.emit({
            type: 'progress',
            percent: 50,
            stage: 'assembling',
            detail: `Assembling ${ctx.upstreamArtifacts.length} upstream artifacts on ${ctx.nodeId}`,
            ts: Date.now()
          })
          await sleep(delayMs, signal)

          ctx.emit({
            type: 'artifact',
            artifact: {
              kind: 'mock.bundle',
              mimeType: 'application/json',
              uri: `truss://${ctx.workspace.id}/${ctx.runId}/${ctx.taskId}/bundle.json`,
              metadata: {
                assembledFrom: ctx.upstreamArtifacts.map((a) => ({
                  id: a.id,
                  taskId: a.taskId,
                  kind: a.kind
                })),
                nodeId: ctx.nodeId
              }
            },
            ts: Date.now()
          })

          ctx.emit({
            type: 'completed',
            summary: `Assembled ${ctx.upstreamArtifacts.length} artifacts on ${ctx.nodeId}`,
            output: {
              assembledCount: ctx.upstreamArtifacts.length,
              artifactIds: ctx.upstreamArtifacts.map((a) => a.id)
            },
            ts: Date.now()
          })
        } catch {
          // Cancelled externally.
        }
      })()

      return {
        dispatchId: ctx.dispatchId,
        async cancel() {
          controller.abort()
        }
      }
    }
  }

  return {
    id: 'truss.mock-workers',
    version: '0.1.0',
    executors: [planner, worker, assembler]
  }
}
