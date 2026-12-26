import assert from 'node:assert/strict'
import test from 'node:test'
import WebSocket from 'ws'
import { RPC_METHODS, type RpcMethodName } from '@truss/protocol'
import {
  PEER_RPC_METHODS,
  TrussRpcClient,
  TrussRpcError,
  TrussRpcServer,
  type RpcHandlerMap
} from './index.js'

const OPERATOR_TOKEN = 'synthetic-operator-token'
const ADDITIONAL_TOKEN = 'synthetic-additional-token'
const PEER_TOKEN = 'synthetic-peer-token'
const PEER_SET = new Set<string>(PEER_RPC_METHODS)

const sampleParams: Record<RpcMethodName, unknown> = {
  'node.info': {},
  'node.peers.connect': { url: 'ws://127.0.0.1:1', token: 'synthetic-remote-token' },
  'node.peers.disconnect': { nodeId: 'node' },
  'node.peers.list': {},
  'workspace.create': { name: 'workspace', rootPath: '/tmp/workspace' },
  'workspace.get': { workspaceId: 'workspace' },
  'workspace.list': {},
  'workspace.delete': { workspaceId: 'workspace' },
  'run.create': {
    workspaceId: 'workspace',
    tasks: [{ id: 'task', executorKind: 'test.executor' }]
  },
  'run.submit': {
    submissionKey: 'key',
    workspaceId: 'workspace',
    tasks: [{ id: 'task', executorKind: 'test.executor' }]
  },
  'run.get': { runId: 'run' },
  'run.list': {},
  'run.cancel': { runId: 'run' },
  'task.get': { runId: 'run', taskId: 'task' },
  'task.sendInput': { runId: 'run', taskId: 'task', text: 'input' },
  'gate.list': {},
  'gate.resolve': { gateId: 'gate', decision: 'approve' },
  'artifact.list': {},
  'artifact.get': { artifactId: 'artifact' },
  'artifact.annotate': {
    artifactId: 'artifact',
    anchor: { type: 'custom', payload: {} },
    comment: 'comment'
  },
  'mailbox.send': { runId: 'run', from: 'a', to: 'b', body: {} },
  'mailbox.list': { runId: 'run' },
  'events.subscribe': {},
  'federation.dispatch': {
    runId: 'run',
    taskId: 'task',
    dispatchId: 'dispatch',
    executorKind: 'test.executor',
    workspace: {
      id: 'workspace',
      name: 'workspace',
      domain: 'test',
      nodeId: 'node',
      rootPath: '/tmp/workspace',
      metadata: {},
      createdAt: '',
      updatedAt: ''
    },
    input: {},
    upstreamArtifacts: []
  },
  'federation.sendInput': { dispatchId: 'dispatch', text: 'input' },
  'federation.cancel': { dispatchId: 'dispatch' }
}

const nodeInfo = {
  nodeId: 'node',
  name: 'node',
  fingerprint: 'fingerprint',
  protocolVersion: 1,
  capabilities: [],
  executors: [],
  startedAt: ''
}

interface RawFrame {
  kind: string
  id?: string
  ok?: boolean
  result?: unknown
  error?: { code: string; message: string }
  chunk?: unknown
}

class RawConnection {
  private readonly ws: WebSocket
  private readonly pending = new Map<string, (frame: RawFrame) => void>()
  private nextId = 0

  constructor(endpoint: string) {
    this.ws = new WebSocket(endpoint)
    this.ws.on('message', (data) => {
      const frame = JSON.parse(data.toString()) as RawFrame
      if ((frame.kind === 'response' || frame.kind === 'stream_end') && frame.id) {
        const resolve = this.pending.get(frame.id)
        if (resolve) {
          this.pending.delete(frame.id)
          resolve(frame)
        }
      }
    })
  }

  async open(): Promise<void> {
    if (this.ws.readyState === WebSocket.OPEN) return
    await new Promise<void>((resolve, reject) => {
      this.ws.once('open', resolve)
      this.ws.once('error', reject)
    })
  }

  request(frame: {
    token?: string
    method: string
    params?: unknown
    stream?: boolean
  }): Promise<RawFrame> {
    const id = `request-${++this.nextId}`
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id)
        reject(new Error(`Timed out waiting for ${frame.method}`))
      }, 1500)
      this.pending.set(id, (response) => {
        clearTimeout(timer)
        resolve(response)
      })
      this.ws.send(JSON.stringify({ kind: 'request', id, ...frame }))
    })
  }

  close(): void {
    this.ws.terminate()
  }
}

function makeHandlers(calls: string[]): RpcHandlerMap {
  const handlers: Record<string, unknown> = {}
  for (const method of Object.keys(RPC_METHODS) as RpcMethodName[]) {
    if (method === 'node.info') {
      handlers[method] = () => {
        calls.push(method)
        return nodeInfo
      }
    } else if (method === 'events.subscribe' || method === 'federation.dispatch') {
      handlers[method] = async () => {
        calls.push(method)
      }
    } else {
      handlers[method] = () => {
        calls.push(method)
        return {}
      }
    }
  }
  return handlers as RpcHandlerMap
}

test('peer tokens are limited to the four federation compute methods across the RPC catalog', async (t) => {
  const calls: string[] = []
  const server = new TrussRpcServer({
    token: OPERATOR_TOKEN,
    additionalTokens: [ADDITIONAL_TOKEN],
    peerTokens: [PEER_TOKEN],
    ws: { host: '127.0.0.1', port: 0 },
    handlers: makeHandlers(calls)
  })
  await server.start()
  const connection = new RawConnection(`ws://127.0.0.1:${server.wsPort}`)
  t.after(async () => {
    connection.close()
    await server.stop()
  })
  await connection.open()

  const roles = [
    { name: 'operator', token: OPERATOR_TOKEN, full: true },
    { name: 'additional', token: ADDITIONAL_TOKEN, full: true },
    { name: 'peer', token: PEER_TOKEN, full: false }
  ]
  for (const role of roles) {
    for (const method of Object.keys(RPC_METHODS) as RpcMethodName[]) {
      const streaming = 'streaming' in RPC_METHODS[method] && RPC_METHODS[method].streaming
      calls.length = 0
      const response = await connection.request({
        token: role.token,
        method,
        params: sampleParams[method],
        ...(streaming ? { stream: true } : {})
      })
      const allowed = role.full || PEER_SET.has(method)
      if (allowed) {
        assert.equal(response.error, undefined, `${role.name} must be allowed to call ${method}`)
        assert.deepEqual(calls, [method], `${role.name} call to ${method} must reach its handler`)
      } else {
        assert.equal(response.error?.code, 'UNAUTHORIZED', `${role.name} must be denied ${method}`)
        assert.equal(
          response.kind,
          streaming ? 'stream_end' : 'response',
          `Denied ${method} must use the client's expected terminal frame`
        )
        assert.deepEqual(calls, [], `Denied ${method} must not reach its handler`)
        assert.equal(JSON.stringify(response).includes(role.token), false, 'Denials must not echo credentials')
      }
    }
  }
})

test('authorization runs before params, unknown methods and subscriptions on every request', async (t) => {
  const calls: string[] = []
  const server = new TrussRpcServer({
    token: OPERATOR_TOKEN,
    peerTokens: [PEER_TOKEN],
    ws: { host: '127.0.0.1', port: 0 },
    handlers: makeHandlers(calls)
  })
  await server.start()
  const connection = new RawConnection(`ws://127.0.0.1:${server.wsPort}`)
  t.after(async () => {
    connection.close()
    await server.stop()
  })
  await connection.open()

  calls.length = 0
  const invalidBlocked = await connection.request({
    token: PEER_TOKEN,
    method: 'workspace.delete',
    params: {}
  })
  assert.equal(invalidBlocked.error?.code, 'UNAUTHORIZED')

  calls.length = 0
  const unknownBlocked = await connection.request({
    token: PEER_TOKEN,
    method: 'future.admin',
    params: {}
  })
  assert.equal(unknownBlocked.error?.code, 'UNAUTHORIZED')
  assert.deepEqual(calls, [])

  const unknownStream = await connection.request({
    token: PEER_TOKEN,
    method: 'future.stream',
    stream: true
  })
  assert.equal(unknownStream.kind, 'stream_end')
  assert.equal(unknownStream.error?.code, 'UNAUTHORIZED')

  const operatorUnknown = await connection.request({
    token: OPERATOR_TOKEN,
    method: 'future.admin',
    params: {}
  })
  assert.equal(operatorUnknown.error?.code, 'METHOD_NOT_FOUND')

  const allowedInvalidParams = await connection.request({
    token: PEER_TOKEN,
    method: 'federation.dispatch',
    params: {},
    stream: true
  })
  assert.equal(allowedInvalidParams.error?.code, 'INVALID_PARAMS')
  assert.deepEqual(calls, [])

  calls.length = 0
  const allowedStream = await connection.request({
    token: PEER_TOKEN,
    method: 'federation.dispatch',
    params: sampleParams['federation.dispatch'],
    stream: true
  })
  assert.equal(allowedStream.kind, 'stream_end')
  assert.equal(allowedStream.error, undefined)
  assert.deepEqual(calls, ['federation.dispatch'])

  calls.length = 0
  const operatorFrame = await connection.request({ token: OPERATOR_TOKEN, method: 'node.info', params: {} })
  assert.equal(operatorFrame.error, undefined)
  const peerDenied = await connection.request({ token: PEER_TOKEN, method: 'workspace.list', params: {} })
  assert.equal(peerDenied.error?.code, 'UNAUTHORIZED')
  const peerAllowed = await connection.request({ token: PEER_TOKEN, method: 'node.info', params: {} })
  assert.equal(peerAllowed.error, undefined)
  const missingToken = await connection.request({ method: 'node.info', params: {} })
  assert.equal(missingToken.error?.code, 'UNAUTHORIZED')
  const operatorAgain = await connection.request({ token: OPERATOR_TOKEN, method: 'node.info', params: {} })
  assert.equal(operatorAgain.error, undefined)
  assert.deepEqual(calls, ['node.info', 'node.info', 'node.info'])
})

test('existing clients receive prompt v1 UNAUTHORIZED errors for unary and streaming denials', { timeout: 5000 }, async (t) => {
  const calls: string[] = []
  const server = new TrussRpcServer({
    token: OPERATOR_TOKEN,
    peerTokens: [PEER_TOKEN],
    ws: { host: '127.0.0.1', port: 0 },
    handlers: makeHandlers(calls)
  })
  await server.start()
  const endpoint = `ws://127.0.0.1:${server.wsPort}`
  const client = new TrussRpcClient({ endpoint, token: PEER_TOKEN, defaultTimeoutMs: 2000 }, 'sdk')
  t.after(async () => {
    await client.close()
    await server.stop()
  })
  await client.connect()
  assert.equal(client.nodeInfo?.nodeId, 'node')

  const isUnauthorized = (error: unknown): boolean => {
    assert.ok(error instanceof TrussRpcError)
    assert.equal(error.code, 'UNAUTHORIZED')
    assert.equal(error.message.includes(PEER_TOKEN), false)
    return true
  }
  const unaryStarted = performance.now()
  await assert.rejects(client.call('workspace.list', {}), isUnauthorized)
  assert.ok(performance.now() - unaryStarted < 1000, 'Unary denial must not wait for a timeout')

  const streamStarted = performance.now()
  await assert.rejects(
    async () => {
      for await (const _ of client.subscribe('events.subscribe', {})) {
        // Denied subscriptions must not yield chunks.
      }
    },
    isUnauthorized
  )
  assert.ok(performance.now() - streamStarted < 1000, 'Stream denial must not wait for a timeout')
  assert.equal((await client.call('node.info')).nodeId, 'node')
  assert.deepEqual(calls, ['node.info', 'node.info'])
})

test('invalid or conflicting token configuration fails closed without echoing credentials', () => {
  const secret = 'synthetic-config-secret'
  const invalid: TrussRpcServerOptionsCase[] = [
    { options: { token: '' }, pattern: /must not be empty/ },
    { options: { token: 7 as unknown as string }, pattern: /must be a string/ },
    { options: { token: secret, additionalTokens: [''] }, pattern: /must not be empty/ },
    { options: { token: secret, peerTokens: [''] }, pattern: /must not be empty/ },
    { options: { token: secret, additionalTokens: [secret] }, pattern: /duplicate/ },
    { options: { token: secret, additionalTokens: ['same', 'same'] }, pattern: /duplicate/ },
    { options: { token: secret, peerTokens: [secret] }, pattern: /duplicate/ },
    { options: { token: secret, peerTokens: ['same', 'same'] }, pattern: /duplicate/ },
    { options: { token: secret, additionalTokens: ['shared'], peerTokens: ['shared'] }, pattern: /duplicate/ },
    { options: { token: secret, peerTokens: 'not-an-array' as unknown as string[] }, pattern: /array/ },
    { options: { token: secret, peerTokens: null as unknown as string[] }, pattern: /array/ },
    { options: { token: secret, peerTokens: [1 as unknown as string] }, pattern: /strings/ },
    { options: { token: secret, additionalTokens: [null as unknown as string] }, pattern: /strings/ }
  ]
  for (const entry of invalid) {
    assert.throws(
      () => new TrussRpcServer({ ...entry.options, handlers: {} }),
      (error: unknown) => {
        assert.ok(error instanceof Error)
        assert.match(error.message, entry.pattern)
        assert.equal(error.message.includes(secret), false, 'Configuration errors must not echo credentials')
        assert.equal(error.message.includes('same'), false, 'Configuration errors must not echo credentials')
        return true
      }
    )
  }
  assert.doesNotThrow(() => new TrussRpcServer({ token: secret, peerTokens: [], handlers: {} }))
})

interface TrussRpcServerOptionsCase {
  options: Pick<ConstructorParameters<typeof TrussRpcServer>[0], 'token'>
    & Partial<Pick<ConstructorParameters<typeof TrussRpcServer>[0], 'additionalTokens' | 'peerTokens'>>
  pattern: RegExp
}
