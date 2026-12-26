import assert from 'node:assert/strict'
import { getCACertificates, setDefaultCACertificates } from 'node:tls'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TrussRpcClient, TrussRpcError, TrussRpcServer } from '@truss/transport'
import { FederationManager, TrussRuntime } from './index.js'

interface TlsFixture {
  ca: string
  server: { cert: string; key: string }
  mismatched: { cert: string; key: string }
  untrusted: { cert: string; key: string }
  cleanup(): void
}

interface TlsTerminator {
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

async function loadTlsHelpers(): Promise<TlsHelpers> {
  return (await import(tlsHelpersUrl)) as TlsHelpers
}

test('federated peers connect and reconnect over trusted TLS termination', { timeout: 15000 }, async (t) => {
  const helpers = await loadTlsHelpers()
  const fixture = helpers.createTlsFixture()
  t.after(() => fixture.cleanup())
  const originalCa = getCACertificates('default')
  setDefaultCACertificates([...originalCa, fixture.ca])
  t.after(() => setDefaultCACertificates(originalCa))

  const coordinatorToken = 'synthetic-coordinator-token'
  const remoteToken = 'synthetic-remote-token'
  const coordinator = new TrussRuntime({ name: 'coordinator' })
  const remote = new TrussRuntime({ name: 'remote', capabilities: ['gpu'] })
  const coordinatorServer = await coordinator.listen({
    token: coordinatorToken,
    ws: { host: '127.0.0.1', port: 0 }
  })
  const remoteServer = await remote.listen({
    token: remoteToken,
    ws: { host: '127.0.0.1', port: 0 }
  })
  const terminator = await helpers.startTlsTerminator({
    ...fixture.server,
    targetPort: remoteServer.wsPort!
  })
  const client = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${coordinatorServer.wsPort}`,
    token: coordinatorToken
  }, 'sdk')
  t.after(async () => {
    await client.close()
    await terminator.close()
    await coordinator.close()
    await remote.close()
  })
  await client.connect()

  const params = {
    name: 'remote',
    url: terminator.endpoint,
    token: remoteToken,
    expectedFingerprint: remote.getNodeInfo().fingerprint
  }
  const first = await client.call('node.peers.connect', params)
  assert.equal(first.nodeId, remote.identity.nodeId)
  assert.equal((await client.call('node.peers.list')).peers.length, 1)
  await client.call('node.peers.disconnect', { nodeId: first.nodeId })
  const second = await client.call('node.peers.connect', params)
  assert.equal(second.nodeId, first.nodeId)
  assert.equal(terminator.upstreamConnections(), 2)
})

test('federation refuses plaintext non-loopback peers and untrusted TLS without credentials', {
  timeout: 20000
}, async (t) => {
  const helpers = await loadTlsHelpers()
  const fixture = helpers.createTlsFixture()
  t.after(() => fixture.cleanup())
  const originalCa = getCACertificates('default')
  setDefaultCACertificates([...originalCa, fixture.ca])
  t.after(() => setDefaultCACertificates(originalCa))

  const token = 'synthetic-peer-token'
  let infoCalls = 0
  const peerServer = new TrussRpcServer({
    token,
    ws: { host: '127.0.0.1', port: 0 },
    handlers: {
      'node.info': () => {
        infoCalls++
        return {
          nodeId: 'peer',
          name: 'peer',
          fingerprint: 'fp',
          startedAt: '',
          capabilities: [],
          executors: [],
          protocolVersion: 1
        }
      }
    }
  })
  await peerServer.start()
  t.after(() => peerServer.stop())
  const federation = new FederationManager()
  t.after(() => federation.closeAll())

  await assert.rejects(
    federation.connectPeer({
      url: `ws://0.0.0.0:${peerServer.wsPort}`,
      token
    }),
    (error: unknown) => {
      assert.ok(error instanceof TrussRpcError)
      assert.equal(error.code, 'INVALID_PARAMS')
      assert.match(error.message, /loopback/i)
      assert.equal(error.message.includes(token), false)
      return true
    }
  )
  await delay(30)
  assert.equal(infoCalls, 0)
  assert.deepEqual(federation.listPeers(), [])

  for (const [label, pair, pattern] of [
    ['mismatched', fixture.mismatched, /altname|Hostname|IP:/i],
    ['untrusted', fixture.untrusted, /self-signed|certificate/i]
  ] as const) {
    const terminator = await helpers.startTlsTerminator({
      ...pair,
      targetPort: peerServer.wsPort!
    })
    try {
      await assert.rejects(
        federation.connectPeer({ url: terminator.endpoint, token }),
        (error: unknown) => {
          assert.ok(error instanceof Error)
          assert.match(error.message, pattern)
          assert.equal(error.message.includes(token), false)
          return true
        }
      )
      await delay(30)
      assert.equal(terminator.upstreamConnections(), 0, `${label} reached the peer`)
      assert.equal(infoCalls, 0, `${label} peer received credentials`)
      assert.deepEqual(federation.listPeers(), [])
    } finally {
      await terminator.close()
    }
  }
})

test('FederationManager.closeAll cancels pending plaintext preflight promptly', {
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
    const token = `synthetic-fed-close-${outcome}`
    let infoCalls = 0
    const peerServer = new TrussRpcServer({
      token,
      ws: { host: '127.0.0.1', port: 0 },
      handlers: {
        'node.info': () => {
          infoCalls++
          return {
            nodeId: 'peer',
            name: 'peer',
            fingerprint: 'fp',
            startedAt: '',
            capabilities: [],
            executors: [],
            protocolVersion: 1
          }
        }
      }
    })
    await peerServer.start()
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    process.on('unhandledRejection', onUnhandled)
    let release!: () => void
    const held = new Promise<Array<{ address: string; family: number }>>((resolve, reject) => {
      release = () => {
        if (outcome === 'resolve') resolve([{ address: '127.0.0.1', family: 4 }])
        else reject(new Error('synthetic late federation close DNS failure'))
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
    const federation = new FederationManager()
    try {
      const connecting = outcomeOf(federation.connectPeer({
        url: `ws://fed-close-held.test:${peerServer.wsPort}`,
        token
      }))
      await called
      assert.equal((await within(outcomeOf(federation.closeAll()), 400)).status, 'fulfilled')
      const result = await within(connecting, 400)
      assert.equal(result.status, 'rejected')
      assert.equal((result.error as TrussRpcError).code, 'CANCELLED')
      assert.equal((result.error as Error).message.includes(token), false)
      assert.equal(infoCalls, 0)
      assert.deepEqual(federation.listPeers(), [])

      release()
      await delay(30)
      assert.equal(infoCalls, 0)
      assert.deepEqual(federation.listPeers(), [])
      assert.deepEqual(unhandled, [])
    } finally {
      synthetic.restore()
      process.off('unhandledRejection', onUnhandled)
      await federation.closeAll()
      await peerServer.stop()
    }
  }
})

test('FederationManager same-URL replacement cancels old preflight before new handshake', {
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
    const oldToken = `synthetic-fed-old-${outcome}`
    const newToken = `synthetic-fed-new-${outcome}`
    let infoCalls = 0
    const peerServer = new TrussRpcServer({
      token: newToken,
      additionalTokens: [oldToken],
      ws: { host: '127.0.0.1', port: 0 },
      handlers: {
        'node.info': () => {
          infoCalls++
          return {
            nodeId: 'peer',
            name: 'peer',
            fingerprint: 'fp',
            startedAt: '',
            capabilities: [],
            executors: [],
            protocolVersion: 1
          }
        }
      }
    })
    await peerServer.start()
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    process.on('unhandledRejection', onUnhandled)
    let release!: () => void
    const held = new Promise<Array<{ address: string; family: number }>>((resolve, reject) => {
      release = () => {
        if (outcome === 'resolve') resolve([{ address: '127.0.0.1', family: 4 }])
        else reject(new Error('synthetic late replacement DNS failure'))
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
    const federation = new FederationManager()
    try {
      const url = `ws://fed-replace-held.test:${peerServer.wsPort}`
      const oldConnect = outcomeOf(federation.connectPeer({ url, token: oldToken }))
      await called
      const replaced = await within(federation.connectPeer({ url, token: newToken }), 800)
      assert.equal(replaced.nodeId, 'peer')
      assert.equal(infoCalls, 1)
      assert.equal(federation.listPeers().length, 1)
      const oldResult = await within(oldConnect, 400)
      assert.equal(oldResult.status, 'rejected')
      assert.equal((oldResult.error as TrussRpcError).code, 'CANCELLED')
      assert.equal((oldResult.error as Error).message.includes(oldToken), false)

      release()
      await delay(30)
      assert.equal(infoCalls, 1)
      assert.equal(federation.listPeers().length, 1)
      assert.deepEqual(unhandled, [])
    } finally {
      synthetic.restore()
      process.off('unhandledRejection', onUnhandled)
      await federation.closeAll()
      await peerServer.stop()
    }
  }
})
