import assert from 'node:assert/strict'
import test from 'node:test'
import { TrussRpcClient, TrussRpcError, TrussRpcServer } from './index.js'

test('server translates propagated response validation errors for v1 clients', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'node', name: 'node', fingerprint: 'fp', startedAt: '',
        capabilities: [], executors: [], protocolVersion: 1
      }),
      'workspace.list': ({ domain }) => {
        if (domain === 'invalid') {
          throw new TrussRpcError('INVALID_RESPONSE', 'Invalid workspace.list RPC response', {
            payload: 'raw-unary-secret'
          })
        }
        if (domain === 'conflict') {
          throw new TrussRpcError('CONFLICT', 'Original conflict', { keep: 'unary' })
        }
        return { workspaces: [] }
      },
      'events.subscribe': async ({ runId }) => {
        if (runId === 'invalid') {
          throw new TrussRpcError('INVALID_RESPONSE', 'Invalid events.subscribe RPC stream chunk', {
            payload: 'raw-stream-secret'
          })
        }
        if (runId === 'conflict') {
          throw new TrussRpcError('CONFLICT', 'Original stream conflict', { keep: 'stream' })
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

  await assert.rejects(client.call('workspace.list', { domain: 'invalid' }), (error: unknown) => {
    assert.ok(error instanceof TrussRpcError)
    assert.equal(error.code, 'PEER_UNAVAILABLE')
    assert.equal(error.message, 'Invalid workspace.list RPC response')
    assert.doesNotMatch(error.message, /secret|payload/)
    assert.equal(error.data, undefined)
    return true
  })
  await assert.rejects(
    client.subscribe('events.subscribe', { runId: 'invalid' })[Symbol.asyncIterator]().next(),
    (error: unknown) => {
      assert.ok(error instanceof TrussRpcError)
      assert.equal(error.code, 'PEER_UNAVAILABLE')
      assert.equal(error.message, 'Invalid events.subscribe RPC stream chunk')
      assert.doesNotMatch(error.message, /secret|payload/)
      assert.equal(error.data, undefined)
      return true
    }
  )
  await assert.rejects(client.call('workspace.list', { domain: 'conflict' }), (error: unknown) => {
    assert.ok(error instanceof TrussRpcError)
    assert.equal(error.code, 'CONFLICT')
    assert.equal(error.message, 'Original conflict')
    assert.deepEqual(error.data, { keep: 'unary' })
    return true
  })
  await assert.rejects(
    client.subscribe('events.subscribe', { runId: 'conflict' })[Symbol.asyncIterator]().next(),
    (error: unknown) => {
      assert.ok(error instanceof TrussRpcError)
      assert.equal(error.code, 'CONFLICT')
      assert.equal(error.message, 'Original stream conflict')
      assert.deepEqual(error.data, { keep: 'stream' })
      return true
    }
  )
  assert.deepEqual(await client.call('workspace.list', {}), { workspaces: [] })
  assert.equal((await client.subscribe('events.subscribe', { runId: 'ok' })[Symbol.asyncIterator]().next()).done, true)
  assert.equal(client.isConnected, true)
})
