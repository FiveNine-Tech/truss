import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { createServer, type IncomingMessage } from 'node:http'
import type { AddressInfo } from 'node:net'
import type { Duplex } from 'node:stream'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { WebSocketServer } from 'ws'
import { TrussRpcClient } from './client.js'

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'

interface Upgrade {
  req: IncomingMessage
  socket: Duplex
  head: Buffer
  ended: Promise<void>
}

interface TestServer {
  endpoint: string
  upgrades: Upgrade[]
  requests: string[]
  connections(): number
  setHang(value: boolean): void
  lateUpgrade(upgrade: Upgrade): void
  stop(): Promise<void>
}

type Outcome<T> =
  | { status: 'fulfilled'; value: T }
  | { status: 'rejected'; error: unknown }

function outcome<T>(promise: Promise<T>): Promise<Outcome<T>> {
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

async function waitForUpgrades(server: TestServer, count: number): Promise<void> {
  const deadline = performance.now() + 1000
  while (server.upgrades.length < count) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for HTTP upgrade')
    await delay(1)
  }
}

async function startServer(): Promise<TestServer> {
  const httpServer = createServer()
  const wss = new WebSocketServer({ noServer: true })
  const upgrades: Upgrade[] = []
  const requests: string[] = []
  const sockets = new Set<Duplex>()
  let hang = false
  let connectionCount = 0

  httpServer.on('upgrade', (req, socket, head) => {
    sockets.add(socket)
    socket.on('error', () => {})
    socket.on('close', () => sockets.delete(socket))
    const ended = new Promise<void>((resolve) => {
      if (socket.destroyed || socket.readableEnded) return resolve()
      const finish = (): void => {
        socket.off('end', finish)
        socket.off('close', finish)
        resolve()
      }
      socket.once('end', finish)
      socket.once('close', finish)
    })
    upgrades.push({ req, socket, head, ended })
    if (hang) return
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req))
  })

  wss.on('connection', (ws) => {
    const connectionId = ++connectionCount
    ws.on('message', (raw) => {
      const frame = JSON.parse(raw.toString()) as {
        kind?: string
        id?: string
        method?: string
      }
      if (frame.kind !== 'request' || !frame.id) return
      requests.push(`${connectionId}:${frame.method}`)
      const reply = (result: unknown, stream = false): void => {
        if (ws.readyState !== ws.OPEN) return
        ws.send(JSON.stringify(
          stream
            ? { kind: 'stream_end', id: frame.id }
            : { kind: 'response', id: frame.id, ok: true, result }
        ))
      }
      if (frame.method === 'node.info') {
        reply({
          nodeId: 'peer',
          name: 'peer',
          fingerprint: 'key',
          startedAt: '',
          capabilities: [],
          executors: [],
          protocolVersion: 1
        })
      } else if (frame.method === 'workspace.list') {
        reply({ workspaces: [] })
      } else if (frame.method === 'events.subscribe') {
        reply(undefined, true)
      }
    })
  })

  httpServer.listen(0, '127.0.0.1')
  await once(httpServer, 'listening')
  const port = (httpServer.address() as AddressInfo).port

  return {
    endpoint: `ws://127.0.0.1:${port}`,
    upgrades,
    requests,
    connections: () => connectionCount,
    setHang(value) {
      hang = value
    },
    lateUpgrade({ req, socket }) {
      const key = req.headers['sec-websocket-key']
      if (typeof key !== 'string' || socket.destroyed) return
      const accept = createHash('sha1').update(`${key}${WS_GUID}`).digest('base64')
      try {
        socket.write(
          'HTTP/1.1 101 Switching Protocols\r\n' +
          'Upgrade: websocket\r\n' +
          'Connection: Upgrade\r\n' +
          `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
        )
      } catch {
        // The client already released the socket.
      }
    },
    async stop() {
      for (const socket of sockets) socket.destroy()
      for (const client of wss.clients) client.terminate()
      await new Promise<void>((resolve) => httpServer.close(() => resolve()))
    }
  }
}

test('close aborts a stalled WebSocket upgrade and releases waiters', { timeout: 5000 }, async (t) => {
  const server = await startServer()
  server.setHang(true)
  t.after(() => server.stop())
  const client = new TrussRpcClient({ endpoint: server.endpoint, token: 'test' }, 'sdk')
  t.after(() => client.close())

  const connecting = outcome(client.connect())
  const call = outcome(client.call('workspace.list'))
  const stream = outcome(client.subscribe('events.subscribe')[Symbol.asyncIterator]().next())
  await waitForUpgrades(server, 1)
  const upgrade = server.upgrades[0]!
  assert.equal(upgrade.socket.destroyed, false)

  const started = performance.now()
  await within(client.close())
  assert.ok(performance.now() - started < 300, 'close waited for the server upgrade')

  assert.equal(client.isConnected, false)
  await within(upgrade.ended)
  assert.equal(upgrade.socket.readableEnded, true)

  const explicit = await within(connecting)
  assert.equal(explicit.status, 'rejected')
  assert.equal((explicit.error as { code?: string }).code, 'CANCELLED')
  assert.match((explicit.error as Error).message, /Connection closed/)

  for (const result of [await within(call), await within(stream)]) {
    assert.equal(result.status, 'rejected')
    assert.equal((result.error as { code?: string }).code, 'CANCELLED')
    assert.match((result.error as Error).message, /Connection closed/)
  }
})

test('repeated close during a stalled upgrade is idempotent', { timeout: 5000 }, async (t) => {
  const server = await startServer()
  server.setHang(true)
  t.after(() => server.stop())
  const client = new TrussRpcClient(
    { endpoint: server.endpoint, token: 'test', defaultTimeoutMs: 0 },
    'sdk'
  )
  t.after(() => client.close())

  const idle = outcome(client.close())
  const connecting = outcome(client.connect())
  const call = outcome(client.call('workspace.list'))
  const stream = outcome(client.subscribe('events.subscribe')[Symbol.asyncIterator]().next())
  const second = outcome(client.close())

  assert.equal((await within(idle)).status, 'fulfilled')
  assert.equal((await within(second)).status, 'fulfilled')
  for (const result of [await within(connecting), await within(call), await within(stream)]) {
    assert.equal(result.status, 'rejected')
    assert.equal((result.error as { code?: string }).code, 'CANCELLED')
    assert.match((result.error as Error).message, /Connection closed/)
  }
  await delay(20)
  for (const upgrade of server.upgrades) {
    await within(upgrade.ended)
    assert.equal(upgrade.socket.readableEnded, true)
  }

  const pending = outcome(client.connect())
  await waitForUpgrades(server, server.upgrades.length + 1)
  const upgrade = server.upgrades.at(-1)!
  await within(Promise.all([client.close(), client.close()]))
  await within(client.close())
  await within(upgrade.ended)
  assert.equal(upgrade.socket.readableEnded, true)
  const result = await within(pending)
  assert.equal(result.status, 'rejected')
  assert.equal((result.error as { code?: string }).code, 'CANCELLED')
})

test('a late upgrade after close does not take over or throw', { timeout: 5000 }, async (t) => {
  const server = await startServer()
  server.setHang(true)
  t.after(() => server.stop())
  const client = new TrussRpcClient({ endpoint: server.endpoint, token: 'test' }, 'sdk')
  t.after(() => client.close())

  const uncaught: unknown[] = []
  const onUncaught = (error: unknown): void => {
    uncaught.push(error)
  }
  process.on('uncaughtException', onUncaught)
  t.after(() => process.off('uncaughtException', onUncaught))

  const connecting = outcome(client.connect())
  await waitForUpgrades(server, 1)
  const upgrade = server.upgrades[0]!
  await within(client.close())
  await within(upgrade.ended)
  server.lateUpgrade(upgrade)
  await delay(30)

  assert.equal(client.isConnected, false)
  const result = await within(connecting)
  assert.equal(result.status, 'rejected')
  assert.equal((result.error as { code?: string }).code, 'CANCELLED')
  assert.deepEqual(uncaught, [])
})

test('normal connections close and reconnect sequentially', { timeout: 5000 }, async (t) => {
  const server = await startServer()
  t.after(() => server.stop())
  const client = new TrussRpcClient({ endpoint: server.endpoint, token: 'test' }, 'sdk')
  t.after(() => client.close())

  for (let i = 0; i < 2; i++) {
    await within(client.connect())
    assert.deepEqual(await within(client.call('workspace.list')), { workspaces: [] })
    await within(client.close())
    assert.equal(client.isConnected, false)
  }
})

test('reconnect without waiting for close keeps the replacement connection', { timeout: 5000 }, async (t) => {
  const server = await startServer()
  server.setHang(true)
  t.after(() => server.stop())
  const client = new TrussRpcClient({ endpoint: server.endpoint, token: 'test' }, 'sdk')
  t.after(() => client.close())

  const old = [
    outcome(client.connect()),
    outcome(client.call('workspace.list')),
    outcome(client.subscribe('events.subscribe')[Symbol.asyncIterator]().next())
  ]
  await waitForUpgrades(server, 1)
  const first = server.upgrades[0]!
  server.setHang(false)

  const closing = outcome(client.close())
  const replacement = outcome(client.connect())
  const newCall = outcome(client.call('workspace.list'))
  const newStream = outcome(client.subscribe('events.subscribe')[Symbol.asyncIterator]().next())

  for (const result of await within(Promise.all(old))) {
    assert.equal(result.status, 'rejected')
    assert.equal((result.error as { code?: string }).code, 'CANCELLED')
    assert.match((result.error as Error).message, /Connection closed/)
  }
  assert.equal((await within(closing)).status, 'fulfilled')
  assert.equal((await within(replacement)).status, 'fulfilled')
  const callResult = await within(newCall)
  assert.equal(callResult.status, 'fulfilled')
  assert.deepEqual(callResult.value, { workspaces: [] })
  const streamResult = await within(newStream)
  assert.equal(streamResult.status, 'fulfilled')
  assert.equal((streamResult.value as { done?: boolean }).done, true)

  await within(first.ended)
  assert.equal(first.socket.readableEnded, true)
  assert.equal(server.upgrades.length, 2)
  assert.equal(server.connections(), 1)
  assert.deepEqual([...server.requests].sort(), [
    '1:events.subscribe',
    '1:node.info',
    '1:workspace.list'
  ])

  // A late upgrade and stale callbacks on the old socket must not disrupt the replacement.
  server.lateUpgrade(first)
  await delay(30)
  assert.equal(client.isConnected, true)
  assert.deepEqual(await within(client.call('workspace.list')), { workspaces: [] })
  assert.equal(server.connections(), 1)
})

test('sequential reconnect succeeds after closing a stalled upgrade', { timeout: 5000 }, async (t) => {
  const server = await startServer()
  server.setHang(true)
  t.after(() => server.stop())
  const client = new TrussRpcClient({ endpoint: server.endpoint, token: 'test' }, 'sdk')
  t.after(() => client.close())

  const stalled = outcome(client.connect())
  await waitForUpgrades(server, 1)
  await within(client.close())
  const aborted = await within(stalled)
  assert.equal(aborted.status, 'rejected')
  assert.equal((aborted.error as { code?: string }).code, 'CANCELLED')
  await within(server.upgrades[0]!.ended)

  server.setHang(false)
  for (let i = 0; i < 2; i++) {
    await within(client.connect())
    assert.deepEqual(await within(client.call('workspace.list')), { workspaces: [] })
    await within(client.close())
  }
})
