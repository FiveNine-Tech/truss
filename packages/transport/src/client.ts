import { randomUUID } from 'node:crypto'
import { createConnection, type Socket } from 'node:net'
import WebSocket from 'ws'
import {
  NodeInfoSchema,
  RPC_PROTOCOL_VERSION,
  ServerWireFrameSchema,
  type NodeInfo,
  type ClientWireFrame,
  type RpcParamsInput,
  type RpcResult,
  type RpcStreamChunk,
  type ServerWireFrame,
  type StreamingRpcMethodName,
  type UnaryRpcMethodName
} from '@truss/protocol'
import { TrussRpcError } from './error.js'

export interface TrussRpcClientOptions {
  /** Endpoint URL: "ws://host:port", "wss://host:port", "unix:///path/to.sock", or "pipe://name". */
  endpoint: string
  token: string
  defaultTimeoutMs?: number
}

interface PendingUnary {
  resolve: (value: unknown) => void
  reject: (error: Error) => void
  timer?: NodeJS.Timeout
}

interface PendingStream {
  push: (chunk: unknown) => void
  end: (error?: Error) => void
}

interface RpcBudget {
  timeoutMs: number
  deadline?: number
}

export class TrussRpcClient {
  private readonly options: TrussRpcClientOptions
  private ws: WebSocket | null = null
  private pendingWs: WebSocket | null = null
  private socket: Socket | null = null
  private readonly pendingUnary = new Map<string, PendingUnary>()
  private readonly pendingStreams = new Map<string, PendingStream>()
  private readonly closeListeners = new Set<() => void>()
  private connected = false
  private closing = false
  private closingResources?: Promise<void>
  private connecting?: Promise<void>
  private info?: NodeInfo

  constructor(options: TrussRpcClientOptions, private readonly mode?: 'sdk' | 'peer') {
    this.options = options
  }

  get nodeInfo(): NodeInfo | undefined {
    return this.connected ? this.info : undefined
  }

  get isConnected(): boolean {
    return this.connected
  }

  onClose(listener: () => void): () => void {
    this.closeListeners.add(listener)
    return () => this.closeListeners.delete(listener)
  }

  async connect(): Promise<void> {
    if (this.connected) return
    if (this.mode === 'peer' && this.info) {
      // A dispatch handle belongs to one authenticated peer connection.
      throw new TrussRpcError('PEER_UNAVAILABLE', 'Peer connection closed')
    }
    if (this.connecting) return this.connecting
    let attempt!: Promise<void>
    attempt = this.open().finally(() => {
      if (this.connecting === attempt) this.connecting = undefined
    })
    this.connecting = attempt
    return attempt
  }

  private async open(): Promise<void> {
    this.closing = false
    const { endpoint } = this.options
    if (endpoint.startsWith('ws://') || endpoint.startsWith('wss://')) {
      await this.connectWs(endpoint)
    } else if (endpoint.startsWith('unix://') || endpoint.startsWith('pipe://')) {
      const path = endpoint.startsWith('unix://')
        ? endpoint.slice('unix://'.length)
        : `\\\\.\\pipe\\${endpoint.slice('pipe://'.length)}`
      await this.connectUnix(path)
    } else {
      throw new TrussRpcError('INVALID_PARAMS', `Unsupported endpoint scheme: ${endpoint}`)
    }

    try {
      if (this.closing) throw new TrussRpcError('CANCELLED', 'Connection closed')
      if (this.mode) {
        const result = NodeInfoSchema.safeParse(await this.request('node.info', {}))
        if (!result.success) {
          throw new TrussRpcError('PEER_UNAVAILABLE', 'Invalid node.info RPC handshake')
        }
        const info = result.data
        if (info.protocolVersion !== RPC_PROTOCOL_VERSION) {
          throw new TrussRpcError(
            'PEER_UNAVAILABLE',
            `Incompatible RPC protocol version: expected ${RPC_PROTOCOL_VERSION}, got ${info.protocolVersion}`
          )
        }
        this.info = info
      }
      if (!this.ws && !this.socket) throw new TrussRpcError('CANCELLED', 'Connection closed')
      this.connected = true
    } catch (error) {
      await this.closeResources()
      throw error
    }
  }

  async close(): Promise<void> {
    const pending = this.connecting?.catch(() => {})
    await this.closeResources()
    await pending
  }

  private closeResources(): Promise<void> {
    if (this.closingResources) return this.closingResources
    let closing!: Promise<void>
    closing = this.doCloseResources().finally(() => {
      if (this.closingResources === closing) this.closingResources = undefined
    })
    this.closingResources = closing
    return closing
  }

  private async doCloseResources(): Promise<void> {
    this.closing = true
    this.connected = false
    const pendingWs = this.pendingWs
    this.pendingWs = null
    const pendingClosed = pendingWs ? this.abortPendingWs(pendingWs) : undefined
    if (this.ws) {
      const ws = this.ws
      this.ws = null
      await new Promise<void>((resolve) => {
        if (ws.readyState === ws.CLOSED) return resolve()
        ws.once('close', () => resolve())
        ws.close()
      })
    }
    if (this.socket) {
      const socket = this.socket
      this.socket = null
      socket.destroy()
    }
    this.failAllPending(new TrussRpcError('CANCELLED', 'Client connection closed'))
    if (pendingClosed) await pendingClosed
  }

  private createBudget(options?: { timeoutMs?: number }): RpcBudget {
    const timeoutMs = options?.timeoutMs ?? this.options.defaultTimeoutMs ?? 30_000
    return { timeoutMs, deadline: timeoutMs > 0 ? performance.now() + timeoutMs : undefined }
  }

  private abortError(method: string): TrussRpcError {
    return new TrussRpcError('CANCELLED', `RPC call ${method} aborted`)
  }

  private timeoutError(method: string, timeoutMs: number): TrussRpcError {
    return new TrussRpcError('CANCELLED', `RPC call ${method} timed out after ${timeoutMs}ms`)
  }

  private assertActive(method: string, signal: AbortSignal | undefined, budget: RpcBudget): void {
    if (signal?.aborted) throw this.abortError(method)
    if (budget.deadline !== undefined && performance.now() >= budget.deadline) {
      throw this.timeoutError(method, budget.timeoutMs)
    }
  }

  // Each caller can stop waiting without cancelling the shared handshake.
  private async waitForConnection(
    method: string,
    signal: AbortSignal | undefined,
    budget: RpcBudget
  ): Promise<void> {
    this.assertActive(method, signal, budget)
    const { deadline } = budget
    let timer: NodeJS.Timeout | undefined
    let onAbort: (() => void) | undefined
    try {
      await new Promise<void>((resolve, reject) => {
        onAbort = () => reject(this.abortError(method))
        signal?.addEventListener('abort', onAbort, { once: true })
        if (deadline !== undefined) {
          const remaining = deadline - performance.now()
          timer = setTimeout(() => reject(this.timeoutError(method, budget.timeoutMs)), Math.max(0, remaining))
        }
        this.connect().then(resolve, reject)
      })
      this.assertActive(method, signal, budget)
      if (!this.connected) throw new TrussRpcError('PEER_UNAVAILABLE', 'Connection closed')
    } finally {
      if (timer) clearTimeout(timer)
      if (onAbort) signal?.removeEventListener('abort', onAbort)
    }
  }

  async call<M extends UnaryRpcMethodName>(
    method: M,
    params?: RpcParamsInput<M>,
    options?: { signal?: AbortSignal; timeoutMs?: number }
  ): Promise<RpcResult<M>> {
    const budget = this.createBudget(options)
    if (!this.connected) {
      await this.waitForConnection(method, options?.signal, budget)
    }
    return this.request(method, params, options, budget)
  }

  private async request<M extends UnaryRpcMethodName>(
    method: M,
    params?: RpcParamsInput<M>,
    options?: { signal?: AbortSignal; timeoutMs?: number },
    budget = this.createBudget(options)
  ): Promise<RpcResult<M>> {
    const signal = options?.signal
    const id = randomUUID()
    this.assertActive(method, signal, budget)
    const payload = JSON.stringify({
      kind: 'request',
      id,
      token: this.options.token,
      method,
      params: params ?? {}
    })
    // Synchronous serialization can outlast the deadline or trigger an abort.
    this.assertActive(method, signal, budget)

    return await new Promise<RpcResult<M>>((resolve, reject) => {
      let settled = false
      let sent = false
      let timer: NodeJS.Timeout | undefined

      const cleanup = (): void => {
        if (timer) {
          clearTimeout(timer)
          timer = undefined
        }
        signal?.removeEventListener('abort', onAbort)
        this.pendingUnary.delete(id)
      }
      const finish = (error: Error | undefined, value?: unknown): void => {
        if (settled) return
        settled = true
        cleanup()
        if (error) reject(error)
        else resolve(value as RpcResult<M>)
      }
      const onAbort = (): void => {
        if (settled) return
        try {
          if (sent) this.sendWireFrame({ kind: 'cancel', id })
        } finally {
          finish(this.abortError(method))
        }
      }

      if (budget.deadline !== undefined) {
        const remaining = budget.deadline - performance.now()
        if (remaining <= 0) {
          finish(this.timeoutError(method, budget.timeoutMs))
          return
        }
        timer = setTimeout(() => {
          try {
            if (sent) this.sendWireFrame({ kind: 'cancel', id })
          } finally {
            finish(this.timeoutError(method, budget.timeoutMs))
          }
        }, remaining)
      }

      signal?.addEventListener('abort', onAbort, { once: true })
      this.pendingUnary.set(id, {
        resolve: (value) => finish(undefined, value),
        reject: (error) => finish(error),
        timer
      })

      try {
        this.assertActive(method, signal, budget)
        this.transmitWireFrame(payload)
        sent = true
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)))
      }
    })
  }

  subscribe<M extends StreamingRpcMethodName>(
    method: M,
    params?: RpcParamsInput<M>,
    options?: { signal?: AbortSignal; timeoutMs?: number }
  ): AsyncIterable<RpcStreamChunk<M>> {
    const client = this
    return {
      async *[Symbol.asyncIterator](): AsyncIterator<RpcStreamChunk<M>> {
        const signal = options?.signal
        const budget = client.createBudget(options)
        const assertStreamActive = (): boolean => {
          try {
            client.assertActive(method, signal, budget)
            return true
          } catch (error) {
            if (signal?.aborted) return false
            throw error
          }
        }

        if (!client.connected) {
          try {
            await client.waitForConnection(method, signal, budget)
          } catch (error) {
            if (signal?.aborted) return
            throw error
          }
        }
        if (!assertStreamActive()) return

        const id = randomUUID()
        const payload = JSON.stringify({
          kind: 'request',
          id,
          token: client.options.token,
          method,
          params: params ?? {},
          stream: true
        })
        if (!assertStreamActive()) return

        const queue: RpcStreamChunk<M>[] = []
        let finished = false
        let sent = false
        let terminalError: Error | undefined
        let notify: (() => void) | null = null

        const wake = (): void => {
          if (notify) {
            const fn = notify
            notify = null
            fn()
          }
        }

        const onAbort = (): void => {
          if (!finished) {
            finished = true
            client.pendingStreams.delete(id)
            if (sent) client.sendWireFrame({ kind: 'cancel', id })
            wake()
          }
        }

        signal?.addEventListener('abort', onAbort, { once: true })
        client.pendingStreams.set(id, {
          push: (chunk) => {
            queue.push(chunk as RpcStreamChunk<M>)
            wake()
          },
          end: (error) => {
            finished = true
            terminalError = error
            client.pendingStreams.delete(id)
            signal?.removeEventListener('abort', onAbort)
            wake()
          }
        })

        try {
          if (!assertStreamActive()) return
          client.transmitWireFrame(payload)
          sent = true

          while (true) {
            if (queue.length > 0) {
              yield queue.shift()!
              continue
            }
            if (finished) {
              if (terminalError) throw terminalError
              return
            }
            await new Promise<void>((resolve) => {
              notify = resolve
            })
          }
        } finally {
          signal?.removeEventListener('abort', onAbort)
          if (!finished) {
            finished = true
            client.pendingStreams.delete(id)
            if (sent) client.sendWireFrame({ kind: 'cancel', id })
          }
        }
      }
    }
  }

  private async connectWs(url: string): Promise<void> {
    const ws = new WebSocket(url)
    // Late transport errors after an aborted upgrade must not go unhandled.
    ws.on('error', () => {})
    this.pendingWs = ws
    await new Promise<void>((resolve, reject) => {
      let settled = false
      const cleanup = (): void => {
        ws.off('open', onOpen)
        ws.off('error', onError)
        ws.off('close', onClose)
      }
      const finish = (error?: Error): void => {
        if (settled) return
        settled = true
        cleanup()
        if (error) reject(error)
        else resolve()
      }
      const onOpen = (): void => {
        if (settled) return
        if (this.pendingWs !== ws || this.closing) {
          finish(new TrussRpcError('CANCELLED', 'Connection closed'))
          ws.terminate()
          return
        }
        finish()
      }
      const onError = (err: Error): void => {
        const abandoned = this.pendingWs !== ws || this.closing
        if (this.pendingWs === ws) this.pendingWs = null
        finish(abandoned ? new TrussRpcError('CANCELLED', 'Connection closed') : err)
      }
      const onClose = (): void => {
        const abandoned = this.pendingWs !== ws || this.closing
        if (this.pendingWs === ws) this.pendingWs = null
        finish(
          abandoned
            ? new TrussRpcError('CANCELLED', 'Connection closed')
            : new TrussRpcError('PEER_UNAVAILABLE', `Disconnected from ${url}`)
        )
      }
      ws.once('open', onOpen)
      ws.once('error', onError)
      ws.once('close', onClose)
    })
    if (this.pendingWs !== ws || this.closing) {
      if (this.pendingWs === ws) this.pendingWs = null
      ws.terminate()
      throw new TrussRpcError('CANCELLED', 'Connection closed')
    }
    this.pendingWs = null
    this.ws = ws
    ws.on('message', (raw) => this.handleRawMessage(raw.toString('utf8')))
    ws.on('close', () => {
      if (this.ws && this.ws !== ws) return
      this.connected = false
      this.ws = null
      this.failAllPending(new TrussRpcError('PEER_UNAVAILABLE', `Disconnected from ${url}`))
      for (const listener of this.closeListeners) listener()
    })
  }

  private async abortPendingWs(ws: WebSocket): Promise<void> {
    if (ws.readyState === ws.CLOSED) return
    await new Promise<void>((resolve) => {
      ws.once('close', () => resolve())
      ws.terminate()
    })
  }

  private async connectUnix(path: string): Promise<void> {
    const socket = createConnection(path)
    await new Promise<void>((resolve, reject) => {
      socket.once('connect', () => resolve())
      socket.once('error', (err) => reject(err))
    })
    this.socket = socket
    let buffer = ''
    socket.setEncoding('utf8')
    socket.on('data', (chunk: string) => {
      buffer += chunk
      let idx = buffer.indexOf('\n')
      while (idx !== -1) {
        const line = buffer.slice(0, idx).trim()
        buffer = buffer.slice(idx + 1)
        if (line.length > 0) {
          this.handleRawMessage(line)
        }
        idx = buffer.indexOf('\n')
      }
    })
    socket.on('close', () => {
      if (this.socket && this.socket !== socket) return
      this.connected = false
      this.socket = null
      this.failAllPending(new TrussRpcError('PEER_UNAVAILABLE', `Disconnected from ${path}`))
      for (const listener of this.closeListeners) listener()
    })
  }

  private transmitWireFrame(payload: string): void {
    if (this.ws && this.ws.readyState === this.ws.OPEN) {
      this.ws.send(payload)
    } else if (this.socket && !this.socket.destroyed && this.socket.writable) {
      this.socket.write(`${payload}\n`)
    }
  }

  private sendWireFrame(frame: ClientWireFrame): void {
    this.transmitWireFrame(JSON.stringify(frame))
  }

  private handleRawMessage(raw: string): void {
    let json: unknown
    try {
      json = JSON.parse(raw)
    } catch {
      return
    }
    const parsed = ServerWireFrameSchema.safeParse(json)
    if (!parsed.success) return
    this.dispatchFrame(parsed.data)
  }

  private dispatchFrame(frame: ServerWireFrame): void {
    if (frame.kind === 'response') {
      const pending = this.pendingUnary.get(frame.id)
      if (!pending) return
      this.pendingUnary.delete(frame.id)
      if (frame.ok) {
        pending.resolve(frame.result)
      } else {
        pending.reject(new TrussRpcError(frame.error.code, frame.error.message, frame.error.data))
      }
      return
    }

    if (frame.kind === 'stream_chunk') {
      const stream = this.pendingStreams.get(frame.id)
      stream?.push(frame.chunk)
      return
    }

    if (frame.kind === 'stream_end') {
      const stream = this.pendingStreams.get(frame.id)
      if (!stream) return
      if (frame.error) {
        stream.end(new TrussRpcError(frame.error.code, frame.error.message, frame.error.data))
      } else {
        stream.end()
      }
    }
  }

  private failAllPending(error: Error): void {
    for (const pending of this.pendingUnary.values()) {
      if (pending.timer) clearTimeout(pending.timer)
      pending.reject(error)
    }
    this.pendingUnary.clear()
    for (const stream of this.pendingStreams.values()) {
      stream.end(error)
    }
    this.pendingStreams.clear()
  }
}
