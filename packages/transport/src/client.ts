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

export class TrussRpcClient {
  private readonly options: TrussRpcClientOptions
  private ws: WebSocket | null = null
  private socket: Socket | null = null
  private readonly pendingUnary = new Map<string, PendingUnary>()
  private readonly pendingStreams = new Map<string, PendingStream>()
  private readonly closeListeners = new Set<() => void>()
  private connected = false
  private closing = false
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
    this.connecting ??= this.open().finally(() => {
      this.connecting = undefined
    })
    return this.connecting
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
      await this.close()
      throw error
    }
  }

  async close(): Promise<void> {
    this.closing = true
    this.connected = false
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
  }

  // Each caller can stop waiting without cancelling the shared handshake.
  private async waitForConnection(
    method: string,
    signal: AbortSignal | undefined,
    timeoutMs: number
  ): Promise<number> {
    if (signal?.aborted) throw new TrussRpcError('CANCELLED', `RPC call ${method} aborted`)
    const deadline = performance.now() + timeoutMs
    const expired = () => new TrussRpcError('CANCELLED', `RPC call ${method} timed out after ${timeoutMs}ms`)
    let timer: NodeJS.Timeout | undefined
    let onAbort: (() => void) | undefined
    try {
      await new Promise<void>((resolve, reject) => {
        onAbort = () => reject(new TrussRpcError('CANCELLED', `RPC call ${method} aborted`))
        signal?.addEventListener('abort', onAbort, { once: true })
        if (timeoutMs > 0) timer = setTimeout(() => reject(expired()), timeoutMs)
        this.connect().then(resolve, reject)
      })
      if (!this.connected) throw new TrussRpcError('PEER_UNAVAILABLE', 'Connection closed')
      if (timeoutMs <= 0) return timeoutMs
      const remaining = deadline - performance.now()
      if (remaining <= 0) throw expired()
      return remaining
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
    if (!this.connected) {
      const timeoutMs = await this.waitForConnection(
        method, options?.signal, options?.timeoutMs ?? this.options.defaultTimeoutMs ?? 30_000
      )
      return this.request(method, params, { ...options, timeoutMs })
    }
    return this.request(method, params, options)
  }

  private async request<M extends UnaryRpcMethodName>(
    method: M,
    params?: RpcParamsInput<M>,
    options?: { signal?: AbortSignal; timeoutMs?: number }
  ): Promise<RpcResult<M>> {
    const id = randomUUID()
    const timeoutMs = options?.timeoutMs ?? this.options.defaultTimeoutMs ?? 30_000

    return await new Promise<RpcResult<M>>((resolve, reject) => {
      const onAbort = (): void => {
        const pending = this.pendingUnary.get(id)
        if (pending?.timer) clearTimeout(pending.timer)
        this.pendingUnary.delete(id)
        if (pending) this.sendWireFrame({ kind: 'cancel', id })
        reject(new TrussRpcError('CANCELLED', `RPC call ${method} aborted`))
      }

      if (options?.signal?.aborted) {
        onAbort()
        return
      }
      options?.signal?.addEventListener('abort', onAbort, { once: true })

      const timer =
        timeoutMs > 0
          ? setTimeout(() => {
              this.pendingUnary.delete(id)
              options?.signal?.removeEventListener('abort', onAbort)
              this.sendWireFrame({ kind: 'cancel', id })
              reject(new TrussRpcError('CANCELLED', `RPC call ${method} timed out after ${timeoutMs}ms`))
            }, timeoutMs)
          : undefined

      this.pendingUnary.set(id, {
        resolve: (value) => {
          if (timer) clearTimeout(timer)
          options?.signal?.removeEventListener('abort', onAbort)
          resolve(value as RpcResult<M>)
        },
        reject: (err) => {
          if (timer) clearTimeout(timer)
          options?.signal?.removeEventListener('abort', onAbort)
          reject(err)
        },
        timer
      })

      this.sendWireFrame({
        kind: 'request',
        id,
        token: this.options.token,
        method,
        params: params ?? {}
      })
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
        if (!client.connected) {
          try {
            await client.waitForConnection(
              method, options?.signal, options?.timeoutMs ?? client.options.defaultTimeoutMs ?? 30_000
            )
          } catch (error) {
            if (options?.signal?.aborted) return
            throw error
          }
        }
        const id = randomUUID()
        const queue: RpcStreamChunk<M>[] = []
        let finished = false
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
            client.sendWireFrame({ kind: 'cancel', id })
            wake()
          }
        }

        if (options?.signal?.aborted) {
          return
        }
        options?.signal?.addEventListener('abort', onAbort, { once: true })

        client.pendingStreams.set(id, {
          push: (chunk) => {
            queue.push(chunk as RpcStreamChunk<M>)
            wake()
          },
          end: (error) => {
            finished = true
            terminalError = error
            client.pendingStreams.delete(id)
            options?.signal?.removeEventListener('abort', onAbort)
            wake()
          }
        })

        client.sendWireFrame({
          kind: 'request',
          id,
          token: client.options.token,
          method,
          params: params ?? {},
          stream: true
        })

        try {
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
          options?.signal?.removeEventListener('abort', onAbort)
          if (!finished) {
            finished = true
            client.pendingStreams.delete(id)
            client.sendWireFrame({ kind: 'cancel', id })
          }
        }
      }
    }
  }

  private async connectWs(url: string): Promise<void> {
    const ws = new WebSocket(url)
    await new Promise<void>((resolve, reject) => {
      ws.once('open', () => resolve())
      ws.once('error', (err) => reject(err))
    })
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

  private sendWireFrame(frame: ClientWireFrame): void {
    const payload = JSON.stringify(frame)
    if (this.ws && this.ws.readyState === this.ws.OPEN) {
      this.ws.send(payload)
    } else if (this.socket && !this.socket.destroyed && this.socket.writable) {
      this.socket.write(`${payload}\n`)
    }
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
