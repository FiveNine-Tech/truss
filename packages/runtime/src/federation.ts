import type {
  PeerNode,
  TaskTarget,
  WorkerEvent,
  WorkerHandle,
  WorkerInputMessage
} from '@truss/protocol'
import { TrussRpcClient, TrussRpcError } from '@truss/transport'
import type { DispatchStartParams } from '@truss/orchestrator'
import { isNodeId } from './identity.js'

interface ConnectedPeer {
  record: PeerNode
  client: TrussRpcClient
}

export interface FederationCallbacks {
  onPeerConnected?(peer: PeerNode): void
  onPeerDisconnected?(nodeId: string): void
}

export class FederationManager {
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
    const client = new TrussRpcClient({ endpoint: params.url, token: params.token })
    await client.connect()

    const info = await client.call('node.info', {})
    if (params.expectedFingerprint && info.fingerprint !== params.expectedFingerprint) {
      await client.close()
      throw new TrussRpcError(
        'UNAUTHORIZED',
        `Peer fingerprint mismatch: expected ${params.expectedFingerprint}, got ${info.fingerprint}`
      )
    }

    const existing = this.peers.get(info.nodeId)
    if (existing) {
      await existing.client.close().catch(() => {})
    }

    const record: PeerNode = {
      nodeId: info.nodeId,
      name: params.name ?? info.name,
      url: params.url,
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
    this.callbacks.onPeerDisconnected?.(nodeId)
    return true
  }

  listPeers(): PeerNode[] {
    return [...this.peers.values()].map((p) => p.record)
  }

  resolvePeer(executorKind: string, target?: TaskTarget, localName?: string): ConnectedPeer | null {
    const connected = [...this.peers.values()].filter((p) => p.record.status === 'connected')

    const requiredCaps = target?.requiredCapabilities ?? []
    if (target?.node) {
      const node = target.node
      let exact = this.peers.get(node)
      if (!exact && !this.knownNodeIds.has(node) && !isNodeId(node)) {
        const aliases = connected.filter((peer) => peer.record.name === node)
        if (aliases.length > 1 || (aliases.length && node === localName)) {
          throw new TrussRpcError('PEER_UNAVAILABLE', `Ambiguous node name "${node}". Use a node ID.`)
        }
        if (node === localName) return null
        exact = aliases[0]
      }
      if (exact?.record.status !== 'connected') {
        throw new TrussRpcError('PEER_UNAVAILABLE', `Requested peer node not connected: ${target.node}`)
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

    void (async () => {
      try {
        for await (const workerEvent of stream) {
          onEvent(workerEvent, peer.record.nodeId)
        }
      } catch (error) {
        if (!controller.signal.aborted) {
          const message = error instanceof Error ? error.message : String(error)
          onEvent(
            {
              type: 'failed',
              code: 'PEER_STREAM_ERROR',
              message,
              retryable: true,
              ts: Date.now()
            },
            peer.record.nodeId
          )
        }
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

  async closeAll(): Promise<void> {
    const all = [...this.peers.values()]
    this.peers.clear()
    await Promise.allSettled(all.map((p) => p.client.close()))
  }
}
