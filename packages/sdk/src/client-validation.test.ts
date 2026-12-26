import assert from 'node:assert/strict'
import { once } from 'node:events'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TrussRpcError, TrussRpcServer } from '@truss/transport'
import { createTrussClient, TrussClient } from './client.js'

test('rejects malformed handshake and SDK replies, then reconnects', { timeout: 5000 }, async (t) => {
  const token = 'test'
  let badHandshake = true
  const deliveries = new AbortController()
  let streamAborted = false
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => {
        if (badHandshake) {
          return {
            nodeId: 'peer', name: 'peer', fingerprint: 'raw-handshake-secret',
            protocolVersion: 'one', capabilities: [], executors: [], startedAt: ''
          } as never
        }
        return {
          nodeId: 'peer', name: 'peer', fingerprint: 'fp',
          protocolVersion: 1, capabilities: [], executors: [], startedAt: '',
          extension: { kept: true }
        } as never
      },
      'workspace.list': ({ domain }) => {
        if (domain === 'bad') return { workspaces: 'raw-reply-secret' } as never
        return { workspaces: [], extension: { domain } } as never
      },
      'events.subscribe': async (_params, emit, { signal }) => {
        emit({ seq: 1, ts: 1, event: { type: 'peer.disconnected', nodeId: 'peer' } })
        emit({ seq: 2, ts: 2, event: { type: 'run.status', runId: 'raw-stream-secret', status: 'unknown' } } as never)
        await once(signal, 'abort')
        streamAborted = true
      }
    }
  })
  await server.start()
  const options = { endpoint: `ws://127.0.0.1:${server.wsPort}`, token }
  const client = new TrussClient(options)
  t.after(async () => {
    deliveries.abort()
    await client.close()
    await server.stop()
  })

  await assert.rejects(client.connect(), (error: unknown) => {
    assert.ok(error instanceof TrussRpcError)
    assert.equal(error.code, 'INVALID_RESPONSE')
    assert.match(error.message, /invalid node\.info/i)
    assert.doesNotMatch(error.message, /raw-handshake-secret/)
    return true
  })
  assert.equal(client.rpc.isConnected, false)

  badHandshake = false
  await client.connect()
  assert.equal(client.rpc.isConnected, true)
  const info = await client.node.info()
  assert.deepEqual((info as unknown as { extension?: unknown }).extension, { kept: true })
  assert.deepEqual(
    (client.rpc.nodeInfo as unknown as { extension?: unknown } | undefined)?.extension,
    { kept: true }
  )

  await assert.rejects(client.workspaces.list('bad'), (error: unknown) => {
    assert.ok(error instanceof TrussRpcError)
    assert.equal(error.code, 'INVALID_RESPONSE')
    assert.doesNotMatch(error.message, /raw-reply-secret/)
    return true
  })
  assert.deepEqual(await client.workspaces.list('ok'), {
    workspaces: [],
    extension: { domain: 'ok' }
  })
  assert.equal(client.rpc.isConnected, true)

  const stream = client.events.subscribe({}, { signal: deliveries.signal })[Symbol.asyncIterator]()
  assert.equal((await stream.next()).value.seq, 1)
  await assert.rejects(stream.next(), (error: unknown) => {
    assert.ok(error instanceof TrussRpcError)
    assert.equal(error.code, 'INVALID_RESPONSE')
    assert.doesNotMatch(error.message, /raw-stream-secret/)
    return true
  })
  const deadline = performance.now() + 1000
  while (!streamAborted) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for stream cancel')
    await delay(5)
  }
  assert.equal(client.rpc.isConnected, true)

  await client.close()
  const reconnected = await createTrussClient(options)
  t.after(async () => { await reconnected.close() })
  assert.deepEqual(await reconnected.workspaces.list('again'), {
    workspaces: [],
    extension: { domain: 'again' }
  })
})
