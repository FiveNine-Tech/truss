import { randomUUID } from 'node:crypto'
import { createConnection, type Socket } from 'node:net'
import WebSocket from 'ws'
import {
  RPC_METHODS,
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
import {
  assertPlaintextWebSocketTarget,
  toTransportConnectionError
} from './transport-security.js'

export interface TrussRpcClientOptions {
  /** Endpoint URL: "ws://host:port" (loopback only), "wss://host:port", "unix:///path/to.sock", or "pipe://name". */
  endpoint: string
  token: string
  defaultTimeoutMs?: number
}

interface PendingUnary {
  method: UnaryRpcMethodName
  resolve: (value: unknown) => void
  reject: (error: Error) => void
  timer?: NodeJS.Timeout
  connection: RpcConnection
}

interface PendingStream {
  method: StreamingRpcMethodName
  push: (chunk: unknown) => void
  end: (error?: Error) => void
  connection: RpcConnection
}

interface RpcConnection {
  id: number
  target: string
  abort: AbortController
  pendingWs?: WebSocket | null
  ws: WebSocket | null
  socket: Socket | null
  ready: boolean
  closing: boolean
  closed: boolean
  info?: NodeInfo
  closePromise?: Promise<void>
}

interface RpcBudget {
  timeoutMs: number
  deadline?: number
}

type RpcValueParse = { ok: true; value: unknown } | { ok: false }

interface RpcValueSchema {
  safeParse(input: unknown): { success: true; data: unknown } | { success: false }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

// Add only missing schema-declared defaults; raw values and extensions stay authoritative.
function applySchemaDefaults(raw: unknown, parsed: unknown): unknown {
  if (raw === parsed) return raw
  if (Array.isArray(raw) && Array.isArray(parsed)) {
    if (raw.length !== parsed.length) return raw
    return raw.map((value, index) => applySchemaDefaults(value, parsed[index]))
  }
  if (!isRecord(raw) || !isRecord(parsed)) return raw
  const result: Record<string, unknown> = { ...raw }
  for (const [key, parsedValue] of Object.entries(parsed)) {
    result[key] = Object.hasOwn(raw, key) ? applySchemaDefaults(raw[key], parsedValue) : parsedValue
  }
  return result
}

export class TrussRpcClient {
  private readonly options: TrussRpcClientOptions
  private active: RpcConnection | null = null
  private readonly pendingUnary = new Map<string, PendingUnary>()
  private readonly pendingStreams = new Map<string, PendingStream>()
  private readonly closeListeners = new Set<() => void>()
  private connecting?: { connection: RpcConnection; promise: Promise<void> }
  private nextConnectionId = 0
  private latestConnectionId = 0
  private info?: NodeInfo

  constructor(options: TrussRpcClientOptions, private readonly mode?: 'sdk' | 'peer') {
    this.options = options
  }

  get nodeInfo(): NodeInfo | undefined {
    return this.isConnected ? this.active?.info : undefined
  }

  get isConnected(): boolean {
    return this.active?.ready === true && !this.active.closing && !this.active.closed
  }

  onClose(listener: () => void): () => void {
    this.closeListeners.add(listener)
    return () => this.closeListeners.delete(listener)
  }

  async connect(): Promise<void> {
    if (this.isConnected) return
    if (this.mode === 'peer' && this.info) {
      // A dispatch handle belongs to one authenticated peer connection.
      throw new TrussRpcError('PEER_UNAVAILABLE', 'Peer connection closed')
    }
    if (this.connecting) return this.connecting.promise
    const connection = this.createConnection()
    const promise = this.open(connection).finally(() => {
      if (this.connecting?.connection === connection) this.connecting = undefined
    })
    this.connecting = { connection, promise }
    return promise
  }

  private createConnection(): RpcConnection {
    const connection: RpcConnection = {
      id: ++this.nextConnectionId,
      target: this.options.endpoint,
      abort: new AbortController(),
      ws: null,
      socket: null,
      ready: false,
      closing: false,
      closed: false
    }
    this.latestConnectionId = connection.id
    this.active = connection
    return connection
  }

  private async open(connection: RpcConnection): Promise<void> {
    const { endpoint } = this.options
    try {
      if (endpoint.startsWith('ws://') || endpoint.startsWith('wss://')) {
        await this.connectWs(connection, endpoint)
      } else if (endpoint.startsWith('unix://') || endpoint.startsWith('pipe://')) {
        const path = endpoint.startsWith('unix://')
          ? endpoint.slice('unix://'.length)
          : `\\\\.\\pipe\\${endpoint.slice('pipe://'.length)}`
        await this.connectUnix(connection, path)
      } else {
        throw new TrussRpcError('INVALID_PARAMS', `Unsupported endpoint scheme: ${endpoint}`)
      }

      this.assertCurrent(connection)
      if (this.mode) {
        const info = await this.requestOn(connection, 'node.info', {})
        this.assertCurrent(connection)
        if (info.protocolVersion !== RPC_PROTOCOL_VERSION) {
          throw new TrussRpcError(
            'PEER_UNAVAILABLE',
            `Incompatible RPC protocol version: expected ${RPC_PROTOCOL_VERSION}, got ${info.protocolVersion}`
          )
        }
        connection.info = info
        this.info = info
      }
      if (!connection.ws && !connection.socket) {
        throw new TrussRpcError('CANCELLED', 'Connection closed')
      }
      connection.ready = true
    } catch (error) {
      await this.closeConnection(connection, false)
      throw error
    }
  }

  private assertCurrent(connection: RpcConnection): void {
    if (connection.closing || connection.closed || this.active !== connection) {
      throw new TrussRpcError('CANCELLED', 'Connection closed')
    }
  }

  async close(): Promise<void> {
    const connection = this.active
    if (!connection) return
    const pending = this.connecting?.promise.catch(() => {})
    await this.closeConnection(connection, true)
    await pending
  }

  private closeConnection(connection: RpcConnection, explicit: boolean): Promise<void> {
    if (connection.closePromise) return connection.closePromise
    if (connection.closed) return Promise.resolve()
    connection.closing = true
    connection.ready = false
    // Cancel preflight resolution and address lookup for this connection only.
    connection.abort.abort()
    if (this.active === connection) this.active = null
    if (this.connecting?.connection === connection) this.connecting = undefined
    const error = explicit ? this.closeError(connection) : this.disconnectedError(connection)
    this.failConnectionPending(connection, error)
    const ws = connection.ws
    const socket = connection.socket
    const pendingWs = connection.pendingWs
    connection.pendingWs = null
    if (pendingWs) {
      connection.closePromise = this.abortPendingWs(pendingWs)
      return connection.closePromise
    }
    if (!ws && !socket) {
      connection.closed = true
      return Promise.resolve()
    }
    const promise = (async () => {
      if (ws) {
        if (ws.readyState === ws.CLOSED) {
          this.finishConnection(connection, this.disconnectedError(connection))
        } else {
          await new Promise<void>((resolve) => {
            ws.once('close', () => resolve())
            try {
              ws.close()
            } catch {
              ws.terminate()
            }
          })
        }
      }
      if (socket) {
        if (socket.destroyed) {
          this.finishConnection(connection, this.disconnectedError(connection))
        } else {
          await new Promise<void>((resolve) => {
            socket.once('close', () => resolve())
            socket.destroy()
          })
        }
      }
    })()
    connection.closePromise = promise
    return promise
  }

  private closeError(connection: RpcConnection): TrussRpcError {
    if (connection.ws) {
      return new TrussRpcError('PEER_UNAVAILABLE', `Disconnected from ${connection.target}`)
    }
    return new TrussRpcError('CANCELLED', 'Client connection closed')
  }

  private disconnectedError(connection: RpcConnection): TrussRpcError {
    return new TrussRpcError('PEER_UNAVAILABLE', `Disconnected from ${connection.target}`)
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
  ): Promise<RpcConnection> {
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
      const connection = this.active
      if (!connection || !this.isConnected) {
        throw new TrussRpcError('PEER_UNAVAILABLE', 'Connection closed')
      }
      return connection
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
    let connection = this.active
    if (!connection?.ready || connection.closing || connection.closed) {
      connection = await this.waitForConnection(method, options?.signal, budget)
    }
    if (!connection.ready || connection.closing || connection.closed || this.active !== connection) {
      throw new TrussRpcError('PEER_UNAVAILABLE', 'Connection closed')
    }
    return this.requestOn(connection, method, params, options, budget)
  }

  private async requestOn<M extends UnaryRpcMethodName>(
    connection: RpcConnection,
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
        if (this.pendingUnary.get(id)?.connection === connection) this.pendingUnary.delete(id)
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
          if (sent) this.sendWireFrame(connection, { kind: 'cancel', id })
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
            if (sent) this.sendWireFrame(connection, { kind: 'cancel', id })
          } finally {
            finish(this.timeoutError(method, budget.timeoutMs))
          }
        }, remaining)
      }

      signal?.addEventListener('abort', onAbort, { once: true })
      this.pendingUnary.set(id, {
        method,
        connection,
        resolve: (value) => finish(undefined, value),
        reject: (error) => finish(error),
        timer
      })

      try {
        this.assertActive(method, signal, budget)
        if (connection.closing || connection.closed) {
          throw new TrussRpcError('PEER_UNAVAILABLE', 'Connection closed')
        }
        this.transmitWireFrame(connection, payload)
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

        let connection = client.active
        if (!connection?.ready || connection.closing || connection.closed) {
          try {
            connection = await client.waitForConnection(method, signal, budget)
          } catch (error) {
            if (signal?.aborted) return
            throw error
          }
        }
        if (!assertStreamActive()) return
        if (!connection.ready || connection.closing || connection.closed || client.active !== connection) {
          throw new TrussRpcError('PEER_UNAVAILABLE', 'Connection closed')
        }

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
        if (connection.closing || connection.closed || client.active !== connection) {
          throw new TrussRpcError('PEER_UNAVAILABLE', 'Connection closed')
        }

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
            if (sent) client.sendWireFrame(connection, { kind: 'cancel', id })
            wake()
          }
        }

        signal?.addEventListener('abort', onAbort, { once: true })
        client.pendingStreams.set(id, {
          method,
          connection,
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
          client.transmitWireFrame(connection, payload)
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
            if (sent) client.sendWireFrame(connection, { kind: 'cancel', id })
          }
        }
      }
    }
  }

  private async connectWs(connection: RpcConnection, url: string): Promise<void> {
    connection.target = url
    const parsed = new URL(url)
    if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
      throw new TrussRpcError('INVALID_PARAMS', `Unsupported endpoint scheme: ${url}`)
    }
    if (!parsed.hostname) {
      throw new TrussRpcError('INVALID_PARAMS', 'WebSocket endpoint requires a host')
    }
    let target: Awaited<ReturnType<typeof assertPlaintextWebSocketTarget>>
    try {
      target = await assertPlaintextWebSocketTarget(parsed, connection.abort.signal)
    } catch (error) {
      if (connection.abort.signal.aborted || connection.closing || connection.closed) {
        throw new TrussRpcError('CANCELLED', 'Connection closed')
      }
      throw error
    }
    if (connection.abort.signal.aborted || connection.closing || connection.closed) {
      throw new TrussRpcError('CANCELLED', 'Connection closed')
    }
    const ws = new WebSocket(url, {
      followRedirects: false,
      rejectUnauthorized: true,
      ...target
    })
    // Late transport errors after an aborted upgrade must not go unhandled.
    ws.on('error', () => {})
    connection.pendingWs = ws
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
        if (connection.pendingWs !== ws || connection.closing) {
          finish(new TrussRpcError('CANCELLED', 'Connection closed'))
          ws.terminate()
          return
        }
        finish()
      }
      const onError = (err: Error): void => {
        const abandoned = connection.pendingWs !== ws || connection.closing
        if (connection.pendingWs === ws) connection.pendingWs = null
        finish(
          abandoned
            ? new TrussRpcError('CANCELLED', 'Connection closed')
            : toTransportConnectionError(err)
        )
      }
      const onClose = (): void => {
        const abandoned = connection.pendingWs !== ws || connection.closing
        if (connection.pendingWs === ws) connection.pendingWs = null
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
    if (connection.pendingWs !== ws || connection.closing) {
      if (connection.pendingWs === ws) connection.pendingWs = null
      ws.terminate()
      throw new TrussRpcError('CANCELLED', 'Connection closed')
    }
    connection.pendingWs = null
    connection.ws = ws
    ws.on('message', (raw) => this.handleRawMessage(raw.toString('utf8'), connection))
    ws.on('close', () => this.handleConnectionClosed(connection))
  }

  private async abortPendingWs(ws: WebSocket): Promise<void> {
    if (ws.readyState === ws.CLOSED) return
    await new Promise<void>((resolve) => {
      ws.once('close', () => resolve())
      ws.terminate()
    })
  }

  private async connectUnix(connection: RpcConnection, path: string): Promise<void> {
    connection.target = path
    const socket = createConnection(path)
    await new Promise<void>((resolve, reject) => {
      socket.once('connect', () => resolve())
      socket.once('error', (err) => reject(err))
    })
    if (connection.closing || connection.closed) {
      socket.destroy()
      throw new TrussRpcError('CANCELLED', 'Connection closed')
    }
    connection.socket = socket
    let buffer = ''
    socket.setEncoding('utf8')
    socket.on('data', (chunk: string) => {
      buffer += chunk
      let idx = buffer.indexOf('\n')
      while (idx !== -1) {
        const line = buffer.slice(0, idx).trim()
        buffer = buffer.slice(idx + 1)
        if (line.length > 0) {
          this.handleRawMessage(line, connection)
        }
        idx = buffer.indexOf('\n')
      }
    })
    socket.on('close', () => this.handleConnectionClosed(connection))
  }

  private transmitWireFrame(connection: RpcConnection, payload: string): void {
    if (connection.closing || connection.closed) return
    if (connection.ws && connection.ws.readyState === connection.ws.OPEN) {
      connection.ws.send(payload)
    } else if (connection.socket && !connection.socket.destroyed && connection.socket.writable) {
      connection.socket.write(`${payload}\n`)
    }
  }

  private sendWireFrame(connection: RpcConnection, frame: ClientWireFrame): void {
    this.transmitWireFrame(connection, JSON.stringify(frame))
  }

  private handleRawMessage(raw: string, connection: RpcConnection): void {
    let json: unknown
    try {
      json = JSON.parse(raw)
    } catch {
      return
    }
    const parsed = ServerWireFrameSchema.safeParse(json)
    if (!parsed.success) return
    this.dispatchFrame(parsed.data, connection)
  }

  private invalidResponseError(method: string, kind: 'response' | 'stream chunk'): TrussRpcError {
    return new TrussRpcError('INVALID_RESPONSE', `Invalid ${method} RPC ${kind}`)
  }

  private parseResult(method: UnaryRpcMethodName, value: unknown): RpcValueParse {
    const spec = RPC_METHODS[method] as { result?: RpcValueSchema } | undefined
    const parsed = spec?.result?.safeParse(value)
    if (!parsed || !parsed.success) return { ok: false }
    return { ok: true, value: applySchemaDefaults(value, parsed.data) }
  }

  private parseChunk(method: StreamingRpcMethodName, value: unknown): RpcValueParse {
    const spec = RPC_METHODS[method] as { chunk?: RpcValueSchema } | undefined
    const parsed = spec?.chunk?.safeParse(value)
    if (!parsed || !parsed.success) return { ok: false }
    return { ok: true, value: applySchemaDefaults(value, parsed.data) }
  }

  private dispatchFrame(frame: ServerWireFrame, connection: RpcConnection): void {
    if (frame.kind === 'response') {
      const pending = this.pendingUnary.get(frame.id)
      if (!pending || pending.connection !== connection) return
      this.pendingUnary.delete(frame.id)
      if (!frame.ok) {
        pending.reject(new TrussRpcError(frame.error.code, frame.error.message, frame.error.data))
        return
      }
      const result = this.parseResult(pending.method, frame.result)
      if (!result.ok) {
        pending.reject(this.invalidResponseError(pending.method, 'response'))
        return
      }
      pending.resolve(result.value)
      return
    }

    if (frame.kind === 'stream_chunk') {
      const stream = this.pendingStreams.get(frame.id)
      if (!stream || stream.connection !== connection) return
      const chunk = this.parseChunk(stream.method, frame.chunk)
      if (!chunk.ok) {
        stream.end(this.invalidResponseError(stream.method, 'stream chunk'))
        try {
          this.sendWireFrame(connection, { kind: 'cancel', id: frame.id })
        } catch {
          // The stream is already ended locally; a late cancel failure is harmless.
        }
        return
      }
      stream.push(chunk.value)
      return
    }

    if (frame.kind === 'stream_end') {
      const stream = this.pendingStreams.get(frame.id)
      if (!stream || stream.connection !== connection) return
      if (frame.error) {
        stream.end(new TrussRpcError(frame.error.code, frame.error.message, frame.error.data))
      } else {
        stream.end()
      }
    }
  }

  private handleConnectionClosed(connection: RpcConnection): void {
    this.finishConnection(connection, this.disconnectedError(connection))
  }

  private finishConnection(connection: RpcConnection, error: Error): void {
    if (connection.closed) return
    connection.closed = true
    connection.ready = false
    connection.abort.abort()
    connection.ws = null
    connection.socket = null
    if (this.active === connection) this.active = null
    this.failConnectionPending(connection, error)
    if (connection.id === this.latestConnectionId) {
      for (const listener of this.closeListeners) listener()
    }
  }

  private failConnectionPending(connection: RpcConnection, error: Error): void {
    for (const [id, pending] of [...this.pendingUnary]) {
      if (pending.connection !== connection) continue
      this.pendingUnary.delete(id)
      if (pending.timer) clearTimeout(pending.timer)
      pending.reject(error)
    }
    for (const [id, stream] of [...this.pendingStreams]) {
      if (stream.connection !== connection) continue
      this.pendingStreams.delete(id)
      stream.end(error)
    }
  }
}
