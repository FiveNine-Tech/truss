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

type Outcome<T> =
  | { status: 'fulfilled'; value: T }
  | { status: 'rejected'; error: unknown }

function outcomeOf<T>(promise: Promise<T>): Promise<Outcome<T>> {
  return promise.then(
    (value) => ({ status: 'fulfilled', value }),
    (error: unknown) => ({ status: 'rejected', error })
  )
}

async function within<T>(promise: Promise<T>, ms = 400): Promise<T> {
  let timer: NodeJS.Timeout | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`Timed out after ${ms}ms`)), ms)
      })
    ])
  } finally {
    if (timer) clearTimeout(timer)
  }
}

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

test('SDK close cancels pending preflight and late resolution cannot disturb a new connection', {
  timeout: 20000
}, async (t) => {
  const dnsHelpersUrl = new URL('../../../scripts/test-dns-fixture.mjs', import.meta.url).href
  const { installSyntheticDns } = (await import(dnsHelpersUrl)) as {
    installSyntheticDns(options: {
      preflight?: (context: {
        hostname: string
        options: { all?: boolean }
        call: number
      }) => unknown
      dial?: (context: {
        hostname: string
        options: { all?: boolean }
        callback: (...args: any[]) => void
        call: number
      }) => void
    }): { restore(): void }
  }

  for (const outcome of ['resolve', 'reject'] as const) {
    const token = `synthetic-sdk-preflight-${outcome}`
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
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    process.on('unhandledRejection', onUnhandled)
    let release!: () => void
    const held = new Promise<Array<{ address: string; family: number }>>((resolve, reject) => {
      release = () => {
        if (outcome === 'resolve') resolve([{ address: '127.0.0.1', family: 4 }])
        else reject(new Error('synthetic late SDK DNS failure'))
      }
    })
    let markCalled!: () => void
    const called = new Promise<void>((resolve) => { markCalled = resolve })
    const synthetic = installSyntheticDns({
      preflight: ({ call }) => {
        if (call === 1) {
          markCalled()
          return held
        }
        return [{ address: '127.0.0.1', family: 4 }]
      },
      dial: ({ options, callback }) => {
        if (options.all) callback(null, [{ address: '127.0.0.1', family: 4 }])
        else callback(null, '127.0.0.1', 4)
      }
    })
    try {
      const client = new TrussClient({
        endpoint: `ws://sdk-preflight-held.test:${server.wsPort}`,
        token,
        defaultTimeoutMs: 3_000
      })
      const oldConnect = outcomeOf(client.connect())
      await called
      const closing = outcomeOf(client.close())
      const replacement = client.connect()
      assert.equal((await within(closing, 400)).status, 'fulfilled')
      const oldResult = await within(oldConnect, 400)
      assert.equal(oldResult.status, 'rejected')
      assert.equal((oldResult.error as TrussRpcError).code, 'CANCELLED')
      assert.equal((oldResult.error as Error).message.includes(token), false)
      assert.equal(infoCalls, 0)

      await within(replacement, 800)
      assert.equal(infoCalls, 1)
      assert.equal(client.rpc.isConnected, true)

      release()
      await delay(30)
      assert.equal(infoCalls, 1)
      assert.equal(client.rpc.isConnected, true)
      assert.deepEqual(unhandled, [])
      await client.close()
    } finally {
      synthetic.restore()
      process.off('unhandledRejection', onUnhandled)
      await server.stop()
    }
  }
})
