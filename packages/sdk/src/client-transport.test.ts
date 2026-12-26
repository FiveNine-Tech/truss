import assert from 'node:assert/strict'
import { getCACertificates, setDefaultCACertificates } from 'node:tls'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TrussRpcError, TrussRpcServer } from '@truss/transport'
import { createTrussClient, TrussClient } from './client.js'

interface TlsFixture {
  ca: string
  server: { cert: string; key: string }
  cleanup(): void
}

const tlsHelpersUrl = new URL('../../../scripts/test-tls-fixture.mjs', import.meta.url).href

async function loadTlsHelpers(): Promise<{
  createTlsFixture(): TlsFixture
  startTlsTerminator(options: {
    cert: string
    key: string
    targetPort: number
  }): Promise<{ endpoint: string; upstreamConnections(): number; close(): Promise<void> }>
}> {
  return (await import(tlsHelpersUrl)) as never
}

const info = {
  nodeId: 'node',
  name: 'node',
  fingerprint: 'fp',
  startedAt: '',
  capabilities: [],
  executors: [],
  protocolVersion: 1
}

test('SDK reconnects over trusted TLS termination', { timeout: 15000 }, async (t) => {
  const helpers = await loadTlsHelpers()
  const fixture = helpers.createTlsFixture()
  t.after(() => fixture.cleanup())
  const originalCa = getCACertificates('default')
  setDefaultCACertificates([...originalCa, fixture.ca])
  t.after(() => setDefaultCACertificates(originalCa))

  const token = 'synthetic-sdk-tls-token'
  const server = new TrussRpcServer({
    token,
    ws: { host: '127.0.0.1', port: 0 },
    handlers: { 'node.info': () => info }
  })
  await server.start()
  const terminator = await helpers.startTlsTerminator({
    ...fixture.server,
    targetPort: server.wsPort!
  })
  const client = new TrussClient({ endpoint: terminator.endpoint, token, defaultTimeoutMs: 3_000 })
  t.after(async () => {
    await client.close()
    await terminator.close()
    await server.stop()
  })

  await client.connect()
  assert.equal((await client.node.info()).nodeId, 'node')
  await client.close()
  await client.connect()
  assert.equal((await client.node.info()).nodeId, 'node')
  assert.equal(terminator.upstreamConnections(), 2)
})

test('SDK refuses plaintext non-loopback endpoints without sending credentials', { timeout: 10000 }, async (t) => {
  const token = 'synthetic-sdk-plaintext-token'
  let infoCalls = 0
  const server = new TrussRpcServer({
    token,
    ws: { host: '127.0.0.1', port: 0 },
    handlers: {
      'node.info': () => {
        infoCalls++
        return info
      }
    }
  })
  await server.start()
  t.after(() => server.stop())

  await assert.rejects(
    createTrussClient({
      endpoint: `ws://0.0.0.0:${server.wsPort}`,
      token,
      defaultTimeoutMs: 3_000
    }),
    (error: unknown) => {
      assert.ok(error instanceof TrussRpcError)
      assert.equal(error.code, 'INVALID_PARAMS')
      assert.equal(error.message.includes(token), false)
      return true
    }
  )
  await delay(30)
  assert.equal(infoCalls, 0)
})
