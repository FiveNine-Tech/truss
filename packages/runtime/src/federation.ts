import type {
  NodeInfo,
  PeerNode,
  TaskTarget,
  WorkerEvent,
  WorkerHandle,
  WorkerInputMessage
} from '@truss/protocol'
import { TrussRpcClient, TrussRpcError } from '@truss/transport'
import type { DispatchStartParams } from '@truss/orchestrator'
import { formatErrorMessage } from './error-format.js'
import { isNodeId } from './identity.js'

interface ConnectedPeer {
  record: PeerNode
  client: TrussRpcClient
}

export interface DispatchCallbackErrorContext {
  dispatchId: string
  event: WorkerEvent
  nodeId: string
}

export interface FederationCallbacks {
  onPeerConnected?(peer: PeerNode): void
  onPeerDisconnected?(nodeId: string): void
  onDispatchCallbackError?(error: unknown, context: DispatchCallbackErrorContext): void
}

export class FederationManager {
  private readonly pending = new Map<string, TrussRpcClient>()
  private readonly peers = new Map<string, ConnectedPeer>()
  // Session-known IDs stay reserved after disconnect or closeAll.
  private readonly knownNodeIds = new Set<string>()
  private readonly callbacks: FederationCallbacks

  constructor(callbacks: FederationCallbacks = {}) {
    this.callbacks = callbacks
  }

  async connectPeer(params: {
    name?: string
    url: string
    token: string
    expectedFingerprint?: string
  }): Promise<PeerNode> {
    const { url, token } = params
    const client = new TrussRpcClient({ endpoint: url, token }, 'peer')
    const previous = this.pending.get(url)
    this.pending.set(url, client)
    const checkCurrent = (): void => {
      if (this.pending.get(url) !== client) {
        throw new TrussRpcError('CANCELLED', 'Peer connection superseded')
      }
    }

    try {
      const retiring = [...this.peers.values()].filter(({ record }) => record.url === url)
      await Promise.all([previous?.close(), ...retiring.map(({ record }) => this.disconnectPeer(record.nodeId))])
      checkCurrent()
      await client.connect()
      checkCurrent()
      const info = client.nodeInfo!
      if (params.expectedFingerprint && info.fingerprint !== params.expectedFingerprint) {
        throw new TrussRpcError(
          'UNAUTHORIZED',
          `Peer fingerprint mismatch: expected ${params.expectedFingerprint}, got ${info.fingerprint}`
        )
      }

      const existing = this.peers.get(info.nodeId)
      if (existing) {
        await existing.client.close().catch(() => {})
        checkCurrent()
      }
      if (!client.isConnected) throw new TrussRpcError('PEER_UNAVAILABLE', 'Peer disconnected')
      return this.registerPeer(client, info, url, params.name)
    } catch (error) {
      await client.close()
      throw error
    } finally {
      if (this.pending.get(url) === client) this.pending.delete(url)
    }
  }

  private registerPeer(client: TrussRpcClient, info: NodeInfo, url: string, name?: string): PeerNode {
    const record: PeerNode = {
      nodeId: info.nodeId,
      name: name ?? info.name,
      url,
      fingerprint: info.fingerprint,
      capabilities: info.capabilities,
      executors: info.executors,
      status: 'connected',
      connectedAt: new Date().toISOString()
    }

    client.onClose(() => {
      const current = this.peers.get(record.nodeId)
      if (current && current.client === client) {
        current.record = { ...current.record, status: 'disconnected' }
        this.callbacks.onPeerDisconnected?.(record.nodeId)
      }
    })

    this.knownNodeIds.add(record.nodeId)
    this.peers.set(record.nodeId, { record, client })
    this.callbacks.onPeerConnected?.(record)
    return record
  }

  async disconnectPeer(nodeId: string): Promise<boolean> {
    const peer = this.peers.get(nodeId)
    if (!peer) return false
    this.peers.delete(nodeId)
    await peer.client.close().catch(() => {})
    if (!this.peers.has(nodeId)) this.callbacks.onPeerDisconnected?.(nodeId)
    return true
  }

  listPeers(): PeerNode[] {
    return [...this.peers.values()].map((p) => p.record)
  }

  resolvePeer(executorKind: string, target?: TaskTarget, localName?: string): ConnectedPeer | null {
    const connected = [...this.peers.values()].filter((p) => p.record.status === 'connected')

    const requiredCaps = target?.requiredCapabilities ?? []
    if (target?.node) {
      const node = typeof target.node === 'string' ? target.node : target.node.id
      let exact = this.peers.get(node)
      if (typeof target.node === 'string' && !exact && !this.knownNodeIds.has(node) && !isNodeId(node)) {
        const aliases = connected.filter((peer) => peer.record.name === node)
        if (aliases.length > 1 || (aliases.length && node === localName)) {
          throw new TrussRpcError('PEER_UNAVAILABLE', `Ambiguous node name "${node}". Use a node ID.`)
        }
        if (node === localName) return null
        exact = aliases[0]
      }
      if (exact?.record.status !== 'connected') {
        throw new TrussRpcError('PEER_UNAVAILABLE', `Requested peer node not connected: ${node}`)
      }
      if (!exact.record.executors.includes(executorKind)) {
        throw new TrussRpcError(
          'PEER_UNAVAILABLE',
          `Peer "${exact.record.name}" does not support executor "${executorKind}"`
        )
      }
      const missing = requiredCaps.filter((cap) => !exact.record.capabilities.includes(cap))
      if (missing.length) {
        throw new TrussRpcError(
          'PEER_UNAVAILABLE',
          `Peer "${exact.record.name}" lacks capabilities [${missing.join(', ')}]`
        )
      }
      return exact
    }

    const match = connected.find(
      (p) =>
        p.record.executors.includes(executorKind) &&
        requiredCaps.every((cap) => p.record.capabilities.includes(cap))
    )
    return match ?? null
  }

  async dispatchOnPeer(
    peer: ConnectedPeer,
    params: DispatchStartParams,
    onEvent: (event: WorkerEvent, nodeId: string) => void
  ): Promise<{ nodeId: string; handle: WorkerHandle }> {
    const controller = new AbortController()
    const stream = peer.client.subscribe(
      'federation.dispatch',
      {
        runId: params.runId,
        taskId: params.taskId,
        dispatchId: params.dispatchId,
        executorKind: params.executorKind,
        workspace: params.workspace,
        input: params.input,
        requiredCapabilities: params.target?.requiredCapabilities,
        upstreamArtifacts: [...params.upstreamArtifacts]
      },
      { signal: controller.signal }
    )

    const nodeId = peer.record.nodeId
    let receivedTerminal = false
    let unknownReported = false
    const deliver = (event: WorkerEvent): void => {
      const context = { dispatchId: params.dispatchId, event, nodeId }
      try {
        const result: unknown = onEvent(event, nodeId)
        if (result && typeof (result as PromiseLike<unknown>).then === 'function') {
          Promise.resolve(result).catch((error: unknown) => this.reportCallbackError(error, context))
        }
      } catch (error) {
        this.reportCallbackError(error, context)
      }
    }
    const failUnknown = (detail: string): void => {
      // Without a terminal event, remote work may already have executed.
      if (controller.signal.aborted || receivedTerminal || unknownReported) return
      unknownReported = true
      deliver({
        type: 'failed',
        code: 'PEER_STREAM_ERROR',
        message: `Remote outcome unknown; verify external effects before resubmitting: ${detail}`,
        retryable: false,
        ts: Date.now()
      })
    }
    void (async () => {
      const iterator = stream[Symbol.asyncIterator]()
      while (true) {
        let next: IteratorResult<WorkerEvent>
        try {
          next = await iterator.next()
        } catch (error) {
          failUnknown(formatErrorMessage(error))
          return
        }
        if (next.done) {
          failUnknown('dispatch stream ended without a terminal event')
          return
        }
        if (receivedTerminal) continue
        const workerEvent = next.value
        if (workerEvent.type === 'completed' || workerEvent.type === 'failed') {
          receivedTerminal = true
        }
        deliver(workerEvent)
      }
    })()

    const handle: WorkerHandle = {
      dispatchId: params.dispatchId,
      sendInput: async (message: WorkerInputMessage) => {
        await peer.client.call('federation.sendInput', {
          dispatchId: params.dispatchId,
          ...message
        })
      },
      cancel: async (reason?: string) => {
        controller.abort()
        await peer.client
          .call('federation.cancel', { dispatchId: params.dispatchId, reason })
          .catch(() => {})
      }
    }

    return { nodeId: peer.record.nodeId, handle }
  }

  private reportCallbackError(error: unknown, context: DispatchCallbackErrorContext): void {
    const callbacks = this.callbacks
    const hook = callbacks.onDispatchCallbackError
    if (hook) {
      try {
        // Preserve the callbacks receiver for stateful hooks.
        const result: unknown = Reflect.apply(hook, callbacks, [error, context])
        if (result && typeof (result as PromiseLike<unknown>).then === 'function') {
          Promise.resolve(result).catch((hookError: unknown) => {
            this.warnCallbackFailure(error, context, hookError)
          })
        }
        return
      } catch (hookError) {
        this.warnCallbackFailure(error, context, hookError)
        return
      }
    }
    this.warnCallbackFailure(error, context)
  }

  private warnCallbackFailure(
    error: unknown,
    context: DispatchCallbackErrorContext,
    hookError?: unknown
  ): void {
    if (hookError !== undefined) {
      process.emitWarning(
        `Dispatch ${context.dispatchId} callback error handler failed: ${formatErrorMessage(hookError)}`
      )
    }
    const cause = context.event.type === 'failed'
      ? ` (${context.event.code}: ${context.event.message})`
      : ''
    process.emitWarning(
      `Dispatch ${context.dispatchId} ${context.event.type} delivery failed${cause}: ${formatErrorMessage(error)}`
    )
  }

  async closeAll(): Promise<void> {
    const all = [...this.pending.values(), ...[...this.peers.values()].map((p) => p.client)]
    this.pending.clear()
    this.peers.clear()
    await Promise.allSettled(all.map((client) => client.close()))
  }
}
