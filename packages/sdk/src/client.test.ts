import assert from 'node:assert/strict'
import test from 'node:test'
import { TrussRpcServer } from '@truss/transport'
import { createTrussClient, TrussClient } from './client.js'

test('SDK gates concurrent calls and streams on each connection', { timeout: 5000 }, async (t) => {
  const token = 'test'
  let protocolVersion = 2
  let probes = 0
  let writes = 0
  let streams = 0
  const ws = { port: 0 }
  let markStarted!: () => void
  const started = new Promise<void>((resolve) => { markStarted = resolve })
  const server = new TrussRpcServer({
    token,
    ws,
    handlers: {
      'node.info': () => {
        probes++
        return {
          nodeId: 'peer', name: 'peer', fingerprint: 'key', startedAt: '',
          capabilities: [], executors: [], protocolVersion, version: '99.0.0'
        }
      },
      'workspace.delete': async ({ workspaceId }, { signal }) => {
        writes++
        if (workspaceId === 'pending') {
          markStarted()
          await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve()))
        }
        return { deleted: true }
      },
      'events.subscribe': async () => { streams++ }
    }
  })
  await server.start()
  const options = { endpoint: `ws://127.0.0.1:${server.wsPort}`, token }
  const client = new TrussClient(options)
  t.after(async () => {
    await client.close()
    await server.stop()
  })

  const mismatch = /RPC protocol version.*1.*2/i
  await Promise.all([
    assert.rejects(client.workspaces.delete('one'), mismatch),
    assert.rejects(client.events.subscribe()[Symbol.asyncIterator]().next(), mismatch),
    assert.rejects(client.connect(), mismatch)
  ])
  assert.equal(client.rpc.isConnected, false)
  assert.deepEqual([probes, writes, streams], [1, 0, 0])

  protocolVersion = 1
  await Promise.all([client.workspaces.delete('two'), client.workspaces.delete('three')])
  assert.deepEqual([probes, writes, streams], [2, 2, 0])
  ws.port = server.wsPort!
  const pending = assert.rejects(client.workspaces.delete('pending'), { code: 'PEER_UNAVAILABLE' })
  await started
  await server.stop()
  await pending
  protocolVersion = 2
  await server.start()
  await assert.rejects(client.workspaces.delete('four'), mismatch)
  assert.deepEqual([probes, writes], [3, 3])
  protocolVersion = 1
  await client.workspaces.delete('five')
  assert.deepEqual([probes, writes], [4, 4])
  await client.close()

  protocolVersion = NaN
  await assert.rejects(createTrussClient(options), /invalid node.info/i)
  await assert.rejects(createTrussClient({ ...options, token: 'wrong' }), { code: 'UNAUTHORIZED' })
})
