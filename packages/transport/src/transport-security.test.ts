import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer as createHttpServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { getCACertificates, setDefaultCACertificates } from 'node:tls'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import WebSocket, { WebSocketServer } from 'ws'
import { TrussRpcClient, TrussRpcError, TrussRpcServer } from './index.js'
import { assertPlaintextWebSocketTarget, isLoopbackAddress } from './transport-security.js'

interface TlsFixture {
  caFile: string
  ca: string
  server: { cert: string; key: string }
  mismatched: { cert: string; key: string }
  untrusted: { cert: string; key: string }
  cleanup(): void
}

interface TlsTerminator {
  port: number
  endpoint: string
  upstreamConnections(): number
  close(): Promise<void>
}

interface TlsHelpers {
  createTlsFixture(): TlsFixture
  startTlsTerminator(options: {
    cert: string
    key: string
    targetPort: number
  }): Promise<TlsTerminator>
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

function failLookup(callback: (...args: any[]) => void, error: Error): void {
  callback(error)
}

function completeLoopbackLookup(
  options: { all?: boolean },
  callback: (...args: any[]) => void
): void {
  if (options.all) callback(null, [{ address: '127.0.0.1', family: 4 }])
  else callback(null, '127.0.0.1', 4)
}

async function loadTlsHelpers(): Promise<TlsHelpers> {
  return (await import(tlsHelpersUrl)) as TlsHelpers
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

async function startCountingWsServer() {
  const wss = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await once(wss, 'listening')
  const frames: Array<{ token?: string }> = []
  let connections = 0
  wss.on('connection', (ws) => {
    connections++
    ws.on('message', (raw) => {
      const frame = JSON.parse(raw.toString()) as { id?: string; token?: string }
      frames.push(frame)
      if (frame.id) {
        ws.send(JSON.stringify({ kind: 'response', id: frame.id, ok: true, result: info }))
      }
    })
  })
  return {
    port: (wss.address() as AddressInfo).port,
    connections: () => connections,
    frames,
    stop: async () => {
      for (const client of wss.clients) client.terminate()
      await new Promise<void>((resolve) => wss.close(() => resolve()))
    }
  }
}

test('classifies loopback targets by address and never by similar names', async () => {
  for (const address of [
    '127.0.0.1',
    '127.255.255.254',
    '::1',
    '0:0:0:0:0:0:0:1',
    '::ffff:127.0.0.1',
    '::ffff:7f00:1'
  ]) {
    assert.equal(isLoopbackAddress(address), true, address)
  }
  for (const address of [
    '0.0.0.0',
    '128.0.0.1',
    '192.0.2.1',
    '::',
    '::2',
    '::ffff:8.8.8.8',
    'localhost',
    '127.0.0.1.example'
  ]) {
    assert.equal(isLoopbackAddress(address), false, address)
  }

  for (const url of [
    'ws://127.0.0.1:1',
    'ws://127.1:1',
    'ws://2130706433:1',
    'ws://[::1]:1',
    'ws://[0:0:0:0:0:0:0:1]:1',
    'ws://[::ffff:127.0.0.1]:1'
  ]) {
    assert.deepEqual(await assertPlaintextWebSocketTarget(new URL(url)), {})
  }
  assert.equal(typeof (await assertPlaintextWebSocketTarget(new URL('ws://localhost:1'))).lookup, 'function')

  for (const url of [
    'ws://0.0.0.0:1',
    'ws://128.0.0.1:1',
    'ws://[::]:1',
    'ws://[2001:db8::1]:1',
    'ws://[::ffff:8.8.8.8]:1'
  ]) {
    await assert.rejects(
      assertPlaintextWebSocketTarget(new URL(url)),
      (error: unknown) => error instanceof TrussRpcError && error.code === 'INVALID_PARAMS'
    )
  }
})

test('rejects plaintext non-loopback endpoints before connecting or sending credentials', async (t) => {
  const server = await startCountingWsServer()
  t.after(() => server.stop())
  const token = 'synthetic-plaintext-token'
  const client = new TrussRpcClient({ endpoint: `ws://0.0.0.0:${server.port}`, token }, 'sdk')
  t.after(() => client.close())

  await assert.rejects(client.connect(), (error: unknown) => {
    assert.ok(error instanceof TrussRpcError)
    assert.equal(error.code, 'INVALID_PARAMS')
    assert.match(error.message, /loopback/i)
    assert.equal(error.message.includes(token), false)
    return true
  })
  await delay(50)
  assert.equal(server.connections(), 0)
  assert.equal(server.frames.length, 0)
})

test('does not follow redirects to other WebSocket targets', async (t) => {
  const target = await startCountingWsServer()
  const redirectServer = createHttpServer()
  let upgrades = 0
  redirectServer.on('upgrade', (request, socket) => {
    upgrades++
    assert.equal(request.headers.authorization, undefined)
    socket.write(
      `HTTP/1.1 302 Found\r\nLocation: ws://0.0.0.0:${target.port}\r\nConnection: close\r\n\r\n`
    )
    socket.end()
  })
  await new Promise<void>((resolve) => redirectServer.listen(0, '127.0.0.1', resolve))
  const redirectPort = (redirectServer.address() as AddressInfo).port
  t.after(async () => {
    await new Promise<void>((resolve) => redirectServer.close(() => resolve()))
    await target.stop()
  })
  const token = 'synthetic-redirect-token'
  const client = new TrussRpcClient({ endpoint: `ws://127.0.0.1:${redirectPort}`, token }, 'sdk')
  t.after(() => client.close())

  await assert.rejects(client.connect(), (error: unknown) => {
    assert.ok(error instanceof Error)
    assert.match(error.message, /302/)
    assert.equal(error.message.includes(token), false)
    return true
  })
  await delay(50)
  assert.equal(upgrades, 1)
  assert.equal(target.connections(), 0)
  assert.equal(target.frames.length, 0)
})

test('closing cancels pending plaintext preflight and ignores late resolver completion', {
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
    const server = await startCountingWsServer()
    const token = `synthetic-preflight-${outcome}`
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    process.on('unhandledRejection', onUnhandled)
    let release!: () => void
    const held = new Promise<Array<{ address: string; family: number }>>((resolve, reject) => {
      release = () => {
        if (outcome === 'resolve') resolve([{ address: '127.0.0.1', family: 4 }])
        else reject(new Error('synthetic late DNS failure'))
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
      dial: ({ options, callback }) => completeLoopbackLookup(options, callback)
    })
    try {
      const client = new TrussRpcClient({
        endpoint: `ws://preflight-held.test:${server.port}`,
        token
      }, 'sdk')
      const connecting = outcomeOf(client.connect())
      const call = outcomeOf(client.call('node.info'))
      await called
      const closing = outcomeOf(client.close())
      assert.equal((await within(closing, 400)).status, 'fulfilled')
      for (const result of [await within(connecting, 400), await within(call, 400)]) {
        assert.equal(result.status, 'rejected')
        assert.equal((result.error as TrussRpcError).code, 'CANCELLED')
        assert.match((result.error as Error).message, /Connection closed/)
        assert.equal((result.error as Error).message.includes(token), false)
      }
      assert.equal(server.connections(), 0)
      assert.equal(server.frames.length, 0)

      release()
      await delay(30)
      assert.equal(server.connections(), 0)
      assert.equal(server.frames.length, 0)
      assert.deepEqual(unhandled, [])

      const reconnect = new TrussRpcClient({
        endpoint: `ws://preflight-held.test:${server.port}`,
        token
      }, 'sdk')
      try {
        await reconnect.connect()
        assert.equal(server.connections(), 1)
        assert.equal(server.frames.filter((frame) => frame.token === token).length, 1)
      } finally {
        await reconnect.close()
      }
      await delay(20)
      assert.deepEqual(unhandled, [])
    } finally {
      synthetic.restore()
      process.off('unhandledRejection', onUnhandled)
      await server.stop()
    }
  }
})

test('closing cancels pending dial lookup and ignores a late lookup result', {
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
    const server = await startCountingWsServer()
    const token = `synthetic-dial-${outcome}`
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    process.on('unhandledRejection', onUnhandled)
    let releaseDial!: () => void
    let markDialCalled!: () => void
    const dialCalled = new Promise<void>((resolve) => { markDialCalled = resolve })
    const synthetic = installSyntheticDns({
      preflight: () => [{ address: '127.0.0.1', family: 4 }],
      dial: ({ options, callback, call }) => {
        if (call === 1) {
          releaseDial = () => {
            if (outcome === 'resolve') completeLoopbackLookup(options, callback)
            else failLookup(callback, new Error('synthetic late dial lookup failure'))
          }
          markDialCalled()
          return
        }
        completeLoopbackLookup(options, callback)
      }
    })
    try {
      const client = new TrussRpcClient({
        endpoint: `ws://dial-held.test:${server.port}`,
        token
      }, 'sdk')
      const connecting = outcomeOf(client.connect())
      await dialCalled
      const closing = outcomeOf(client.close())
      assert.equal((await within(closing, 400)).status, 'fulfilled')
      const result = await within(connecting, 400)
      assert.equal(result.status, 'rejected')
      assert.equal((result.error as TrussRpcError).code, 'CANCELLED')
      assert.equal(server.connections(), 0)
      assert.equal(server.frames.length, 0)

      releaseDial()
      await delay(30)
      assert.equal(server.connections(), 0)
      assert.equal(server.frames.length, 0)
      assert.deepEqual(unhandled, [])

      const reconnect = new TrussRpcClient({
        endpoint: `ws://dial-held.test:${server.port}`,
        token
      }, 'sdk')
      try {
        await reconnect.connect()
        assert.equal(server.connections(), 1)
        assert.equal(server.frames.filter((frame) => frame.token === token).length, 1)
      } finally {
        await reconnect.close()
      }
      await delay(20)
      assert.deepEqual(unhandled, [])
    } finally {
      synthetic.restore()
      process.off('unhandledRejection', onUnhandled)
      await server.stop()
    }
  }
})

test('rejects untrusted certificates and hostname mismatches without sending credentials', { timeout: 20000 }, async (t) => {
  const helpers = await loadTlsHelpers()
  const fixture = helpers.createTlsFixture()
  t.after(() => fixture.cleanup())
  const originalCa = getCACertificates('default')
  setDefaultCACertificates([...originalCa, fixture.ca])
  t.after(() => setDefaultCACertificates(originalCa))

  const token = 'synthetic-tls-token'
  const cases = [
    { label: 'untrusted', pair: fixture.untrusted, pattern: /self-signed|certificate/i },
    { label: 'mismatched', pair: fixture.mismatched, pattern: /altnames|Hostname|IP:/i }
  ]
  for (const { label, pair, pattern } of cases) {
    const backend = await startCountingWsServer()
    const terminator = await helpers.startTlsTerminator({ ...pair, targetPort: backend.port })
    const client = new TrussRpcClient({ endpoint: terminator.endpoint, token }, 'sdk')
    try {
      await assert.rejects(client.connect(), (error: unknown) => {
        assert.ok(error instanceof Error)
        assert.match(error.message, pattern)
        assert.equal(error.message.includes(token), false)
        return true
      })
      await delay(30)
      assert.equal(terminator.upstreamConnections(), 0, `${label} reached the backend`)
      assert.equal(backend.connections(), 0, `${label} backend accepted a connection`)
      assert.equal(backend.frames.length, 0, `${label} backend received credentials`)
    } finally {
      await client.close()
      await terminator.close()
      await backend.stop()
    }
  }
})

test('connects over trusted TLS termination with certificate and hostname verification', { timeout: 15000 }, async (t) => {
  const helpers = await loadTlsHelpers()
  const fixture = helpers.createTlsFixture()
  t.after(() => fixture.cleanup())
  const originalCa = getCACertificates('default')
  setDefaultCACertificates([...originalCa, fixture.ca])
  t.after(() => setDefaultCACertificates(originalCa))

  const token = 'synthetic-trusted-token'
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
  const client = new TrussRpcClient({ endpoint: terminator.endpoint, token }, 'sdk')
  t.after(async () => {
    await client.close()
    await terminator.close()
    await server.stop()
  })

  await client.connect()
  assert.equal((await client.call('node.info')).nodeId, 'node')
  assert.equal(terminator.upstreamConnections(), 1)
})

test('preserves IPv4, IPv6, localhost and local socket connections', { timeout: 15000 }, async (t) => {
  const root = mkdtempSync(join(tmpdir(), 'truss-local-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const token = 'synthetic-local-token'
  const server = new TrussRpcServer({
    token,
    ws: { host: '127.0.0.1', port: 0 },
    socketPath: join(root, 'rpc.sock'),
    handlers: { 'node.info': () => info }
  })
  await server.start()
  t.after(() => server.stop())

  for (const endpoint of [
    `ws://127.0.0.1:${server.wsPort}`,
    `ws://localhost:${server.wsPort}`,
    `unix://${server.socketPath}`
  ]) {
    const client = new TrussRpcClient({ endpoint, token }, 'sdk')
    try {
      await client.connect()
      assert.equal((await client.call('node.info')).nodeId, 'node', endpoint)
    } finally {
      await client.close()
    }
  }

  const ipv6Server = new TrussRpcServer({
    token,
    ws: { host: '::1', port: 0 },
    handlers: { 'node.info': () => info }
  })
  try {
    await ipv6Server.start()
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code
    if (code === 'EADDRNOTAVAIL' || code === 'EAFNOSUPPORT' || code === 'EPROTONOSUPPORT') {
      t.skip('IPv6 loopback is unavailable')
      return
    }
    throw error
  }
  t.after(() => ipv6Server.stop())
  const ipv6Client = new TrussRpcClient({
    endpoint: `ws://[::1]:${ipv6Server.wsPort}`,
    token
  }, 'sdk')
  t.after(() => ipv6Client.close())
  await ipv6Client.connect()
  assert.equal((await ipv6Client.call('node.info')).nodeId, 'node')
})
