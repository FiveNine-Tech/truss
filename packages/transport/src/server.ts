import { createHash, timingSafeEqual } from 'node:crypto'
import { unlinkSync } from 'node:fs'
import { createServer as createNetServer, type Server as NetServer, type Socket } from 'node:net'
import { WebSocketServer, type WebSocket } from 'ws'
import {
  ClientWireFrameSchema,
  RPC_METHODS,
  type RpcErrorBody,
  type RpcMethodName,
  type RpcParamsOutput,
  type RpcResult,
  type RpcStreamChunk,
  type ServerWireFrame,
  type StreamingRpcMethodName,
  type UnaryRpcMethodName
} from '@truss/protocol'
import { TrussRpcError, toRpcErrorBody } from './error.js'

export interface RpcHandlerContext {
  signal: AbortSignal
  connectionId: string
  /** Stable caller scope derived from the authenticated credential, never the raw token. */
  callerScope?: string
}

export type UnaryRpcHandler<M extends UnaryRpcMethodName> = (
  params: RpcParamsOutput<M>,
  ctx: RpcHandlerContext
) => Promise<RpcResult<M>> | RpcResult<M>

export type StreamingRpcHandler<M extends StreamingRpcMethodName> = (
  params: RpcParamsOutput<M>,
  emit: (chunk: RpcStreamChunk<M>) => void,
  ctx: RpcHandlerContext
) => Promise<void>

export type RpcHandlerMap = {
  [M in UnaryRpcMethodName]?: UnaryRpcHandler<M>
} & {
  [M in StreamingRpcMethodName]?: StreamingRpcHandler<M>
}

export type RpcTokenScope = 'operator' | 'peer'

/** Compute peer tokens may call only these methods; every other name fails closed. */
export const PEER_RPC_METHODS = [
  'node.info',
  'federation.dispatch',
  'federation.sendInput',
  'federation.cancel'
] as const satisfies readonly RpcMethodName[]
export type PeerRpcMethodName = (typeof PEER_RPC_METHODS)[number]
const PEER_RPC_METHOD_SET: ReadonlySet<string> = new Set(PEER_RPC_METHODS)

export interface TrussRpcServerOptions {
  token: string
  /** Additional accepted bearer tokens. Each token is a distinct caller scope with full operator access. */
  additionalTokens?: readonly string[]
  /** Optional compute credentials limited to PEER_RPC_METHODS. Independent of operator tokens. */
  peerTokens?: readonly string[]
  handlers: RpcHandlerMap
  /** Plaintext WebSocket listener; keep it on loopback or behind trusted TLS termination. */
  ws?: { host?: string; port: number }
  socketPath?: string
}

interface AuthenticatedCredential {
  token: string
  scope: RpcTokenScope
}

function invalidTokenConfiguration(detail: string): never {
  throw new Error(`Invalid RPC token configuration: ${detail}`)
}

function normalizeTokenList(value: unknown, field: string): string[] {
  if (value === undefined) return []
  if (!Array.isArray(value)) invalidTokenConfiguration(`${field} must be an array of strings`)
  return value.map((token) => {
    if (typeof token !== 'string') invalidTokenConfiguration(`${field} entries must be strings`)
    return token
  })
}

function validateCredentials(options: TrussRpcServerOptions): AuthenticatedCredential[] {
  if (typeof options.token !== 'string') invalidTokenConfiguration('token must be a string')
  const operatorTokens = [options.token, ...normalizeTokenList(options.additionalTokens, 'additionalTokens')]
  const peerTokens = normalizeTokenList(options.peerTokens, 'peerTokens')
  const seen = new Set<string>()
  const credentials: AuthenticatedCredential[] = []
  for (const [scope, tokens] of [
    ['operator', operatorTokens],
    ['peer', peerTokens]
  ] as const) {
    for (const token of tokens) {
      if (token.length === 0) invalidTokenConfiguration('token values must not be empty')
      if (seen.has(token)) {
        invalidTokenConfiguration('duplicate token values are not allowed within or across roles')
      }
      seen.add(token)
      credentials.push({ token, scope })
    }
  }
  return credentials
}

function constantTimeTokenEquals(actual: string | undefined, expected: string): boolean {
  if (!actual) return false
  const a = Buffer.from(actual)
  const b = Buffer.from(expected)
  if (a.length !== b.length) return false
  return timingSafeEqual(a, b)
}

function credentialScope(token: string): string {
  return createHash('sha256').update('truss-caller-scope-v1\0').update(token).digest('hex')
}

export class TrussRpcServer {
  private readonly credentials: readonly AuthenticatedCredential[]
  private readonly handlers: RpcHandlerMap
  private readonly options: TrussRpcServerOptions
  private wss: WebSocketServer | null = null
  private netServer: NetServer | null = null
  private readonly netSockets = new Set<Socket>()
  private activeSocketPath: string | null = null
  private boundPort: number | null = null
  private connectionCounter = 0

  constructor(options: TrussRpcServerOptions) {
    this.options = options
    this.credentials = validateCredentials(options)
    this.handlers = options.handlers
  }

  private authenticate(token: string | undefined): AuthenticatedCredential | undefined {
    if (!token) return undefined
    let matched: AuthenticatedCredential | undefined
    for (const credential of this.credentials) {
      if (constantTimeTokenEquals(token, credential.token)) matched = credential
    }
    return matched
  }

  get wsPort(): number | null {
    return this.boundPort
  }

  get socketPath(): string | null {
    return this.activeSocketPath
  }

  async start(): Promise<void> {
    if (this.options.ws) {
      const host = this.options.ws.host ?? '127.0.0.1'
      const wss = new WebSocketServer({ host, port: this.options.ws.port })
      await new Promise<void>((resolve, reject) => {
        wss.once('listening', resolve)
        wss.once('error', reject)
      })
      const addr = wss.address()
      this.boundPort = typeof addr === 'object' && addr ? addr.port : this.options.ws.port
      this.wss = wss
      wss.on('connection', (ws) => this.handleWsConnection(ws))
    }

    if (this.options.socketPath) {
      const socketPath = this.options.socketPath
      if (process.platform !== 'win32') {
        try {
          unlinkSync(socketPath)
        } catch {
          // Socket file does not exist yet.
        }
      }
      const netServer = createNetServer((socket) => this.handleSocketConnection(socket))
      await new Promise<void>((resolve, reject) => {
        netServer.once('listening', resolve)
        netServer.once('error', reject)
        netServer.listen(socketPath)
      })
      this.netServer = netServer
      this.activeSocketPath = socketPath
    }
  }

  async stop(): Promise<void> {
    if (this.wss) {
      const wss = this.wss
      this.wss = null
      for (const client of wss.clients) {
        client.terminate()
      }
      await new Promise<void>((resolve) => wss.close(() => resolve()))
    }
    if (this.netServer) {
      const netServer = this.netServer
      this.netServer = null
      for (const socket of this.netSockets) {
        socket.destroy()
      }
      this.netSockets.clear()
      await new Promise<void>((resolve) => netServer.close(() => resolve()))
      if (this.activeSocketPath && process.platform !== 'win32') {
        try {
          unlinkSync(this.activeSocketPath)
        } catch {
          // Ignore cleanup race.
        }
      }
      this.activeSocketPath = null
    }
    this.boundPort = null
  }

  private handleWsConnection(ws: WebSocket): void {
    const connectionId = `ws-${++this.connectionCounter}`
    const controllers = new Map<string, AbortController>()

    const sendFrame = (frame: ServerWireFrame): void => {
      if (ws.readyState === ws.OPEN) {
        ws.send(JSON.stringify(frame))
      }
    }

    ws.on('message', (raw) => {
      void this.processRawFrame(raw.toString('utf8'), connectionId, controllers, sendFrame, () => ws.terminate())
    })

    ws.on('close', () => {
      for (const controller of controllers.values()) {
        controller.abort()
      }
      controllers.clear()
    })
  }

  private handleSocketConnection(socket: Socket): void {
    const connectionId = `sock-${++this.connectionCounter}`
    const controllers = new Map<string, AbortController>()
    this.netSockets.add(socket)
    let buffer = ''

    const sendFrame = (frame: ServerWireFrame): void => {
      if (!socket.destroyed && socket.writable) {
        socket.write(`${JSON.stringify(frame)}\n`)
      }
    }

    socket.setEncoding('utf8')
    socket.on('data', (chunk: string) => {
      buffer += chunk
      let idx = buffer.indexOf('\n')
      while (idx !== -1) {
        const line = buffer.slice(0, idx).trim()
        buffer = buffer.slice(idx + 1)
        if (line.length > 0) {
          void this.processRawFrame(line, connectionId, controllers, sendFrame, () => socket.destroy())
        }
        idx = buffer.indexOf('\n')
      }
    })

    socket.on('error', () => {
      // Abrupt client disconnects can reset the socket; close handles cleanup.
    })

    socket.on('close', () => {
      this.netSockets.delete(socket)
      for (const controller of controllers.values()) {
        controller.abort()
      }
      controllers.clear()
    })
  }

  private async processRawFrame(
    raw: string,
    connectionId: string,
    controllers: Map<string, AbortController>,
    sendFrame: (frame: ServerWireFrame) => void,
    disconnect: () => void
  ): Promise<void> {
    let parsedJson: unknown
    try {
      parsedJson = JSON.parse(raw)
    } catch {
      return
    }

    const parsedFrame = ClientWireFrameSchema.safeParse(parsedJson)
    if (!parsedFrame.success) {
      return
    }

    const frame = parsedFrame.data
    if (frame.kind === 'cancel') {
      const controller = controllers.get(frame.id)
      if (controller) {
        controller.abort()
        controllers.delete(frame.id)
      }
      return
    }

    const sendStreamError = (error: RpcErrorBody): void => {
      try {
        sendFrame({ kind: 'stream_end', id: frame.id, error })
      } catch {
        // Only a disconnect can wake the subscriber if the error frame also fails.
        disconnect()
      }
    }

    const credential = this.authenticate(frame.token)
    if (!credential) {
      const err = new TrussRpcError('UNAUTHORIZED', 'Invalid or missing auth token').toBody()
      if (frame.stream) {
        sendStreamError(err)
      } else {
        sendFrame({ kind: 'response', id: frame.id, ok: false, error: err })
      }
      return
    }
    if (credential.scope !== 'operator' && !PEER_RPC_METHOD_SET.has(frame.method)) {
      const err = new TrussRpcError('UNAUTHORIZED', 'Credential is not authorized for this RPC method').toBody()
      if (frame.stream) {
        sendStreamError(err)
      } else {
        sendFrame({ kind: 'response', id: frame.id, ok: false, error: err })
      }
      return
    }
    const callerScope = credentialScope(credential.token)

    if (!(frame.method in RPC_METHODS)) {
      const err = new TrussRpcError('METHOD_NOT_FOUND', `Unknown RPC method: ${frame.method}`).toBody()
      if (frame.stream) {
        sendStreamError(err)
      } else {
        sendFrame({ kind: 'response', id: frame.id, ok: false, error: err })
      }
      return
    }

    const methodName = frame.method as RpcMethodName
    const spec = RPC_METHODS[methodName]
    const handler = this.handlers[methodName]
    if (!handler) {
      const err = new TrussRpcError('METHOD_NOT_FOUND', `Method not implemented: ${methodName}`).toBody()
      if ('streaming' in spec && spec.streaming) {
        sendStreamError(err)
      } else {
        sendFrame({ kind: 'response', id: frame.id, ok: false, error: err })
      }
      return
    }

    const validatedParams = spec.params.safeParse(frame.params ?? {})
    if (!validatedParams.success) {
      const err = new TrussRpcError('INVALID_PARAMS', `Invalid parameters for ${methodName}`, {
        issues: validatedParams.error.issues
      }).toBody()
      if ('streaming' in spec && spec.streaming) {
        sendStreamError(err)
      } else {
        sendFrame({ kind: 'response', id: frame.id, ok: false, error: err })
      }
      return
    }

    const controller = new AbortController()
    controllers.set(frame.id, controller)

    try {
      if ('streaming' in spec && spec.streaming) {
        const streamHandler = handler as StreamingRpcHandler<StreamingRpcMethodName>
        await streamHandler(
          validatedParams.data as never,
          (chunk) => {
            if (!controller.signal.aborted) {
              sendFrame({ kind: 'stream_chunk', id: frame.id, chunk })
            }
          },
          { signal: controller.signal, connectionId, callerScope }
        )
        sendFrame({ kind: 'stream_end', id: frame.id })
      } else {
        const unaryHandler = handler as UnaryRpcHandler<UnaryRpcMethodName>
        const result = await unaryHandler(validatedParams.data as never, {
          signal: controller.signal,
          connectionId,
          callerScope
        })
        sendFrame({ kind: 'response', id: frame.id, ok: true, result })
      }
    } catch (error) {
      const errBody = toRpcErrorBody(error)
      if ('streaming' in spec && spec.streaming) {
        sendStreamError(errBody)
      } else {
        sendFrame({ kind: 'response', id: frame.id, ok: false, error: errBody })
      }
    } finally {
      controllers.delete(frame.id)
    }
  }
}
