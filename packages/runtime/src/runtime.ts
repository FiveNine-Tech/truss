import { join } from 'node:path'
import {
  RPC_PROTOCOL_VERSION,
  type Artifact,
  type NodeInfo,
  type RuntimeEventEnvelope,
  type TrussPlugin,
  type WorkerEvent,
  type WorkerExecutor,
  type WorkerHandle
} from '@truss/protocol'
import {
  TrussRpcError,
  TrussRpcServer,
  type RpcHandlerMap,
  type TrussRpcServerOptions
} from '@truss/transport'
import {
  TrussOrchestrator,
  TrussStore,
  type DispatchRunner,
  type DispatchStartParams
} from '@truss/orchestrator'
import { formatErrorMessage, safeError } from './error-format.js'
import { FederationManager } from './federation.js'
import { loadOrCreateNodeIdentity, type NodeIdentity } from './identity.js'
import { acquireOwnership } from './ownership.js'

export interface TrussRuntimeOptions {
  name: string
  /** Directory for identity.json and truss.sqlite. Omit or pass ':memory:' for ephemeral mode. */
  dataDir?: string
  capabilities?: readonly string[]
  plugins?: readonly TrussPlugin[]
}

export class TrussRuntime {
  readonly identity: NodeIdentity
  readonly name: string
  readonly capabilities: readonly string[]
  readonly store: TrussStore
  readonly orchestrator: TrussOrchestrator
  readonly federation: FederationManager

  private readonly startedAt = new Date().toISOString()
  private readonly executors = new Map<string, WorkerExecutor>()
  private readonly plugins: TrussPlugin[] = []
  private readonly hostedDispatches = new Map<string, WorkerHandle>()
  private readonly releaseOwnership?: () => void
  private starting?: Promise<void>
  private closing?: Promise<void>
  private server: TrussRpcServer | null = null

  constructor(options: TrussRuntimeOptions) {
    this.name = options.name
    this.capabilities = [...(options.capabilities ?? [])]
    const dataDir = options.dataDir && options.dataDir !== ':memory:' ? options.dataDir : undefined
    if (dataDir) this.releaseOwnership = acquireOwnership(dataDir)
    let store: TrussStore | undefined
    try {
      this.identity = loadOrCreateNodeIdentity(dataDir)
      store = new TrussStore(dataDir ? join(dataDir, 'truss.sqlite') : ':memory:')
      this.store = store
      if (dataDir) store.recoverInterruptedRuns()

      this.federation = new FederationManager({
        onPeerConnected: (peer) => {
          this.store.appendEvent({ type: 'peer.connected', peer })
        },
        onPeerDisconnected: (nodeId) => {
          this.store.appendEvent({ type: 'peer.disconnected', nodeId })
        },
        onDispatchCallbackError: (error, context) => {
          const cause = context.event.type === 'failed'
            ? ` (${context.event.code}: ${context.event.message})`
            : ''
          const detail = formatErrorMessage(error)
          const message =
            `Dispatch ${context.dispatchId} ${context.event.type} delivery failed${cause}: ${detail}`
          if (context.event.type === 'completed' || context.event.type === 'failed') {
            this.orchestrator.reportDispatchError(context.dispatchId, message)
          } else {
            process.emitWarning(message)
          }
        }
      })

      const runner: DispatchRunner = {
        startDispatch: (params, onEvent, onAssigned) => this.dispatchTask(params, onEvent, onAssigned)
      }

      this.orchestrator = new TrussOrchestrator(this.store, runner, {
        onArtifactCreated: async (artifact: Artifact) => {
          for (const plugin of this.plugins) {
            await plugin.hooks?.afterArtifact?.(artifact)
          }
        }
      })

      for (const plugin of options.plugins ?? []) {
        this.registerPlugin(plugin)
      }
    } catch (error) {
      store?.close()
      this.releaseOwnership?.()
      throw error
    }
  }

  registerExecutor(executor: WorkerExecutor): void {
    this.executors.set(executor.kind, executor)
  }

  registerPlugin(plugin: TrussPlugin): void {
    this.plugins.push(plugin)
    for (const executor of plugin.executors ?? []) {
      this.registerExecutor(executor)
    }
  }

  getNodeInfo(): NodeInfo {
    return {
      nodeId: this.identity.nodeId,
      name: this.name,
      fingerprint: this.identity.fingerprint,
      protocolVersion: RPC_PROTOCOL_VERSION,
      capabilities: [...this.capabilities],
      executors: [...this.executors.keys()].sort(),
      startedAt: this.startedAt
    }
  }

  createRpcHandlers(): RpcHandlerMap {
    return {
      'node.info': () => this.getNodeInfo(),
      'node.peers.connect': (params) => this.federation.connectPeer(params),
      'node.peers.disconnect': async (params) => ({
        disconnected: await this.federation.disconnectPeer(params.nodeId)
      }),
      'node.peers.list': () => ({ peers: this.federation.listPeers() }),

      'workspace.create': (params) =>
        this.store.createWorkspace({
          name: params.name,
          domain: params.domain,
          nodeId: this.identity.nodeId,
          rootPath: params.rootPath,
          metadata: params.metadata
        }),
      'workspace.get': (params) => this.store.getWorkspace(params.workspaceId),
      'workspace.list': (params) => ({ workspaces: this.store.listWorkspaces(params.domain) }),
      'workspace.delete': (params) => ({ deleted: this.store.deleteWorkspace(params.workspaceId) }),

      'run.create': (params) => this.orchestrator.createAndStartRun(params),
      'run.submit': (params, ctx) => {
        if (!ctx.callerScope) {
          throw new TrussRpcError('UNAUTHORIZED', 'Authenticated caller scope is required')
        }
        return this.orchestrator.submitRun(params, ctx.callerScope)
      },
      'run.get': (params) => this.store.getRun(params.runId),
      'run.list': (params) => ({ runs: this.store.listRuns(params.workspaceId) }),
      'run.cancel': (params) => this.orchestrator.cancelRun(params.runId, params.reason),

      'task.get': (params) => this.store.getTask(params.runId, params.taskId),
      'task.sendInput': (params) =>
        this.orchestrator.sendTaskInput(params.runId, params.taskId, {
          text: params.text,
          data: params.data,
          replyToQuestionId: params.replyToQuestionId
        }),

      'gate.list': (params) => ({ gates: this.store.listGates(params) }),
      'gate.resolve': (params) => this.orchestrator.resolveGate(params),

      'artifact.list': (params) => ({ artifacts: this.store.listArtifacts(params) }),
      'artifact.get': (params) => this.store.getArtifact(params.artifactId),
      'artifact.annotate': (params) => {
        const annotation = this.store.addAnnotation(params)
        const { artifact } = this.store.getArtifact(params.artifactId)
        this.store.appendEvent(
          { type: 'artifact.annotated', annotation },
          { runId: artifact.runId, workspaceId: artifact.workspaceId }
        )
        return annotation
      },

      'mailbox.send': (params) => {
        const message = this.store.sendMail(params)
        const run = this.store.getRun(params.runId)
        this.store.appendEvent(
          { type: 'mailbox.message', message },
          { runId: run.id, workspaceId: run.workspaceId }
        )
        return message
      },
      'mailbox.list': (params) => ({ messages: this.store.listMail(params.runId, params.to) }),

      'events.subscribe': async (params, emit, ctx) => {
        if (ctx.signal.aborted) return
        let lastSentSeq = params.afterSeq ?? 0
        let replay = params.afterSeq === undefined ? undefined : this.store.listEvents(params)
        await new Promise<void>((resolve, reject) => {
          const unsubscribe = this.store.onEvent((envelope) => {
            // A synchronous emit can produce new events before the snapshot is exhausted.
            if (replay) replay.push(envelope)
            else send(envelope)
          }, params)
          const abort = () => {
            unsubscribe()
            resolve()
          }
          ctx.signal.addEventListener('abort', abort, { once: true })

          function send(envelope: RuntimeEventEnvelope): boolean {
            if (ctx.signal.aborted) return false
            if (envelope.seq <= lastSentSeq) return true
            lastSentSeq = envelope.seq
            try {
              emit(envelope)
              return true
            } catch (error) {
              // Detach before the store drains writes queued by this emit.
              unsubscribe()
              ctx.signal.removeEventListener('abort', abort)
              reject(error)
              return false
            }
          }

          if (replay) {
            for (const past of replay) {
              if (!send(past)) break
            }
            replay = undefined
          }
        })
      },

      'federation.dispatch': async (params, emit, ctx) => {
        const executor = this.executors.get(params.executorKind)
        if (!executor) {
          throw new TrussRpcError(
            'NOT_FOUND',
            `Executor "${params.executorKind}" is not registered on node "${this.name}"`
          )
        }

        const missing = this.missingCapabilities(params.requiredCapabilities, executor)
        if (missing.length) {
          throw new TrussRpcError(
            'PEER_UNAVAILABLE',
            `Node "${this.name}" lacks capabilities [${missing.join(', ')}]`
          )
        }

        await new Promise<void>((resolve, reject) => {
          let settled = false
          const finish = (err?: Error): void => {
            if (settled) return
            settled = true
            this.hostedDispatches.delete(params.dispatchId)
            if (err) reject(err)
            else resolve()
          }

          void executor
            .start({
              runId: params.runId,
              taskId: params.taskId,
              dispatchId: params.dispatchId,
              nodeId: this.identity.nodeId,
              workspace: params.workspace,
              input: params.input,
              upstreamArtifacts: params.upstreamArtifacts,
              signal: ctx.signal,
              emit: (workerEvent) => {
                emit(workerEvent)
                if (workerEvent.type === 'completed' || workerEvent.type === 'failed') {
                  finish()
                }
              }
            })
            .then(async (handle) => {
              if (settled || ctx.signal.aborted) {
                finish()
                await handle.cancel('Dispatch already finished')
                return
              }
              this.hostedDispatches.set(params.dispatchId, handle)
              ctx.signal.addEventListener(
                'abort',
                () => {
                  // Stream cancellation and federation.cancel can arrive back to back.
                  const owned = this.hostedDispatches.get(params.dispatchId) === handle
                  finish()
                  if (owned) {
                    void Promise.resolve().then(() => handle.cancel('Remote caller disconnected')).catch(() => {})
                  }
                },
                { once: true }
              )
            })
            .catch((err) => finish(safeError(err)))
        })
      },

      'federation.sendInput': async (params) => {
        const handle = this.hostedDispatches.get(params.dispatchId)
        if (!handle || !handle.sendInput) {
          throw new TrussRpcError(
            'NOT_FOUND',
            `Hosted dispatch not found or does not accept input: ${params.dispatchId}`
          )
        }
        await handle.sendInput({
          text: params.text,
          data: params.data,
          replyToQuestionId: params.replyToQuestionId
        })
        return { delivered: true }
      },

      'federation.cancel': async (params) => {
        const handle = this.hostedDispatches.get(params.dispatchId)
        if (!handle) return { cancelled: false }
        this.hostedDispatches.delete(params.dispatchId)
        await handle.cancel(params.reason)
        return { cancelled: true }
      }
    }
  }

  async listen(options: Omit<TrussRpcServerOptions, 'handlers'>): Promise<TrussRpcServer> {
    if (this.closing) throw new TrussRpcError('CONFLICT', 'Runtime is closing or closed')
    if (this.server) {
      throw new TrussRpcError('CONFLICT', 'Runtime RPC server is already listening')
    }
    let server: TrussRpcServer
    try {
      server = new TrussRpcServer({
        ...options,
        handlers: this.createRpcHandlers()
      })
    } catch (error) {
      await this.close()
      throw error
    }
    this.server = server
    try {
      this.starting = server.start()
      await this.starting
      return server
    } catch (error) {
      await this.close()
      throw error
    }
  }

  close(): Promise<void> {
    return this.closing ??= this.shutdown()
  }

  private async shutdown(): Promise<void> {
    await this.starting?.catch(() => {})
    await this.orchestrator.close()
    const hosted = [...this.hostedDispatches.values()]
    this.hostedDispatches.clear()
    await Promise.allSettled(hosted.map((h) => h.cancel('Runtime shutting down')))
    await this.federation.closeAll()
    if (this.server) {
      const server = this.server
      this.server = null
      await server.stop()
    }
    this.store.close()
    this.releaseOwnership?.()
  }

  private missingCapabilities(required: readonly string[] = [], executor?: WorkerExecutor): string[] {
    const capabilities = new Set([...required, ...(executor?.requiredCapabilities ?? [])])
    return [...capabilities].filter((cap) => !this.capabilities.includes(cap))
  }

  private async dispatchTask(
    params: DispatchStartParams,
    onEvent: (event: WorkerEvent, nodeId: string) => void,
    onAssigned?: (nodeId: string) => void
  ): Promise<{ nodeId: string; handle: WorkerHandle }> {
    for (const plugin of this.plugins) {
      await plugin.hooks?.beforeDispatch?.({
        runId: params.runId,
        taskId: params.taskId,
        dispatchId: params.dispatchId,
        executorKind: params.executorKind,
        input: params.input
      })
    }

    const explicitTarget = params.target?.node
    const localTarget = typeof explicitTarget === 'string'
      ? explicitTarget === 'local' || explicitTarget === this.identity.nodeId
      : explicitTarget?.id === this.identity.nodeId
    if (explicitTarget && !localTarget) {
      const peer = this.federation.resolvePeer(params.executorKind, params.target, this.name)
      if (peer) {
        onAssigned?.(peer.record.nodeId)
        return await this.federation.dispatchOnPeer(peer, params, onEvent)
      }
    }

    // Check if local node satisfies executor + required capabilities.
    const localExecutor = this.executors.get(params.executorKind)
    const required = params.target?.requiredCapabilities ?? []
    const missing = this.missingCapabilities(required, localExecutor)

    if (localExecutor && !missing.length) {
      onAssigned?.(this.identity.nodeId)
      const controller = new AbortController()
      const handle = await localExecutor.start({
        runId: params.runId,
        taskId: params.taskId,
        dispatchId: params.dispatchId,
        nodeId: this.identity.nodeId,
        workspace: params.workspace,
        input: params.input,
        upstreamArtifacts: params.upstreamArtifacts,
        signal: controller.signal,
        emit: (event) => onEvent(event, this.identity.nodeId)
      })
      return {
        nodeId: this.identity.nodeId,
        handle: {
          dispatchId: handle.dispatchId,
          sendInput: handle.sendInput,
          cancel: async (reason) => {
            controller.abort()
            await handle.cancel(reason)
          }
        }
      }
    }

    // Only automatic placement can fall back to another node.
    if (!explicitTarget) {
      const peer = this.federation.resolvePeer(params.executorKind, params.target)
      if (peer) {
        onAssigned?.(peer.record.nodeId)
        return await this.federation.dispatchOnPeer(peer, params, onEvent)
      }
    }

    throw new TrussRpcError(
      'PEER_UNAVAILABLE',
      localExecutor
        ? `Node "${this.name}" lacks capabilities [${missing.join(', ')}]`
        : `No matching node for executor "${params.executorKind}" with capabilities [${required.join(', ')}]`
    )
  }
}
