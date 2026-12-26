import assert from 'node:assert/strict'
import { getEventListeners, once } from 'node:events'
import type { AddressInfo } from 'node:net'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { WebSocketServer } from 'ws'
import { TrussRpcClient, TrussRpcError, TrussRpcServer } from './index.js'

function pendingCounts(client: TrussRpcClient) {
  const state = client as unknown as {
    pendingUnary: Map<string, unknown>
    pendingStreams: Map<string, unknown>
  }
  return { unary: state.pendingUnary.size, streams: state.pendingStreams.size }
}

async function until(check: () => boolean, label: string, timeoutMs = 1000): Promise<void> {
  const deadline = performance.now() + timeoutMs
  while (!check()) {
    if (performance.now() >= deadline) throw new Error(`Timed out waiting for ${label}`)
    await delay(5)
  }
}

const isInvalidResponse = (method: string) => (error: unknown): boolean => {
  assert.ok(error instanceof TrussRpcError)
  assert.equal(error.code, 'INVALID_RESPONSE')
  assert.match(error.message, new RegExp(`Invalid ${method.replaceAll('.', '\\.')} RPC`))
  return true
}

test('rejects malformed unary results and preserves valid replies', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const info = {
    nodeId: 'node', name: 'node', fingerprint: 'fp', startedAt: '',
    capabilities: [], executors: [], protocolVersion: 1
  }
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => info,
      'workspace.delete': ({ workspaceId }) => {
        if (workspaceId === 'bad') {
          return { deleted: 'yes', secret: 'raw-result-secret' } as never
        }
        if (workspaceId === 'error') {
          throw new TrussRpcError('CONFLICT', 'Gate already resolved', { gateId: 'g1' })
        }
        return { deleted: true, extension: { kept: 'value' } } as never
      },
      'workspace.list': async ({ domain }) => {
        if (domain === 'slow') await delay(60)
        return { workspaces: [], extension: { domain: domain ?? 'all' } } as never
      }
    }
  })
  await server.start()
  const client = new TrussRpcClient({ token, endpoint: `ws://127.0.0.1:${server.wsPort}` })
  t.after(async () => {
    await client.close()
    await server.stop()
  })
  await client.connect()

  const abort = new AbortController()
  const bad = client.call('workspace.delete', { workspaceId: 'bad' }, {
    signal: abort.signal,
    timeoutMs: 1000
  })
  const good = client.call('workspace.delete', { workspaceId: 'good' })
  const list = client.call('workspace.list', { domain: 'slow' })
  await assert.rejects(bad, isInvalidResponse('workspace.delete'))
  await assert.rejects(
    client.call('workspace.delete', { workspaceId: 'error' }),
    (error: unknown) =>
      error instanceof TrussRpcError &&
      error.code === 'CONFLICT' &&
      error.message === 'Gate already resolved' &&
      (error.data as { gateId?: string }).gateId === 'g1'
  )
  assert.equal(getEventListeners(abort.signal, 'abort').length, 0)
  assert.deepEqual(await good, { deleted: true, extension: { kept: 'value' } })
  assert.deepEqual(await list, { workspaces: [], extension: { domain: 'slow' } })
  assert.equal(client.isConnected, true)
  assert.deepEqual(pendingCounts(client), { unary: 0, streams: 0 })
})

test('ignores late duplicate frames after rejecting a malformed reply', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const wss = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await once(wss, 'listening')
  const port = (wss.address() as AddressInfo).port
  const sent: string[] = []
  wss.on('connection', (ws) => {
    ws.on('message', (raw) => {
      const frame = JSON.parse(raw.toString()) as { id: string; method: string; params: { workspaceId?: string } }
      sent.push(frame.method)
      if (frame.method === 'workspace.delete' && frame.params.workspaceId === 'late') {
        ws.send(JSON.stringify({
          kind: 'response', id: frame.id, ok: true,
          result: { deleted: 'invalid', secret: 'raw-late-secret' }
        }))
        ws.send(JSON.stringify({
          kind: 'response', id: frame.id, ok: true,
          result: { deleted: true }
        }))
        return
      }
      ws.send(JSON.stringify({
        kind: 'response', id: frame.id, ok: true,
        result: { deleted: true, extension: 'kept' }
      }))
    })
  })
  const client = new TrussRpcClient({ token, endpoint: `ws://127.0.0.1:${port}` })
  t.after(async () => {
    await client.close()
    await new Promise<void>((resolve) => wss.close(() => resolve()))
  })
  await client.connect()

  await assert.rejects(client.call('workspace.delete', { workspaceId: 'late' }), (error: unknown) => {
    isInvalidResponse('workspace.delete')(error)
    assert.doesNotMatch((error as Error).message, /raw-late-secret|invalid/)
    return true
  })
  await delay(20)
  assert.deepEqual(pendingCounts(client), { unary: 0, streams: 0 })
  assert.deepEqual(await client.call('workspace.delete', { workspaceId: 'good' }), {
    deleted: true,
    extension: 'kept'
  })
  assert.deepEqual(sent, ['workspace.delete', 'workspace.delete'])
})

test('stops only the stream with malformed first or middle chunks', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const abortCount = { first: 0, middle: 0 }
  const envelope = (seq: number) => ({
    seq,
    ts: seq,
    event: { type: 'peer.disconnected' as const, nodeId: `peer-${seq}` },
    extension: { kept: seq }
  })
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'node', name: 'node', fingerprint: 'fp', startedAt: '',
        capabilities: [], executors: [], protocolVersion: 1
      }),
      'workspace.list': () => ({ workspaces: [], extension: 'kept' }) as never,
      'events.subscribe': async ({ runId }, emit, { signal }) => {
        if (runId === 'first') {
          emit({ seq: 0, ts: 0, event: { type: 'peer.disconnected', nodeId: 'raw-first-secret' } } as never)
          emit(envelope(1))
          await once(signal, 'abort')
          abortCount.first++
        } else if (runId === 'middle') {
          emit(envelope(1))
          emit({
            seq: 2,
            ts: 2,
            event: { type: 'worker.event', status: 'raw-middle-secret' }
          } as never)
          emit(envelope(3))
          await once(signal, 'abort')
          abortCount.middle++
        } else {
          emit(envelope(9))
        }
      }
    }
  })
  await server.start()
  const client = new TrussRpcClient({ token, endpoint: `ws://127.0.0.1:${server.wsPort}` })
  t.after(async () => {
    await client.close()
    await server.stop()
  })
  await client.connect()

  const firstAbort = new AbortController()
  const first = client.subscribe('events.subscribe', { runId: 'first' }, {
    signal: firstAbort.signal,
    timeoutMs: 1000
  })[Symbol.asyncIterator]()
  const healthyCall = client.call('workspace.list', {})
  const healthyStream = (async () => {
    const chunks: unknown[] = []
    for await (const chunk of client.subscribe('events.subscribe', { runId: 'healthy' })) chunks.push(chunk)
    return chunks
  })()

  await assert.rejects(first.next(), (error: unknown) => {
    isInvalidResponse('events.subscribe')(error)
    assert.doesNotMatch((error as Error).message, /raw-first-secret/)
    return true
  })
  assert.equal(getEventListeners(firstAbort.signal, 'abort').length, 0)
  await until(() => abortCount.first === 1, 'first subscription abort')
  assert.deepEqual(await healthyCall, { workspaces: [], extension: 'kept' })
  assert.deepEqual(await healthyStream, [envelope(9)])

  const middleAbort = new AbortController()
  const middle = client.subscribe('events.subscribe', { runId: 'middle' }, {
    signal: middleAbort.signal,
    timeoutMs: 1000
  })[Symbol.asyncIterator]()
  assert.deepEqual((await middle.next()).value, envelope(1))
  await assert.rejects(middle.next(), (error: unknown) => {
    isInvalidResponse('events.subscribe')(error)
    assert.doesNotMatch((error as Error).message, /raw-middle-secret/)
    return true
  })
  assert.equal(getEventListeners(middleAbort.signal, 'abort').length, 0)
  await until(() => abortCount.middle === 1, 'middle subscription abort')
  assert.deepEqual(pendingCounts(client), { unary: 0, streams: 0 })
  assert.equal(client.isConnected, true)
})
