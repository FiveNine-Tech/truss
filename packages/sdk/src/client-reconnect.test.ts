import assert from 'node:assert/strict'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TrussRpcServer, type RpcHandlerContext } from '@truss/transport'
import { TrussClient } from './client.js'

interface ServerSocket {
  pause(): void
  resume(): void
  terminate(): void
  readyState: number
}

interface InspectableServer {
  wss: { clients: Set<ServerSocket> } | null
}

function deferred() {
  let resolve!: () => void
  const promise = new Promise<void>((done) => { resolve = done })
  return { promise, resolve }
}

async function until(check: () => boolean, label: string, timeoutMs = 1000): Promise<void> {
  const deadline = performance.now() + timeoutMs
  while (!check()) {
    if (performance.now() >= deadline) throw new Error(`Timed out waiting for ${label}`)
    await delay(5)
  }
}

const result = <T>(promise: Promise<T>) =>
  promise.then(
    (value) => ({ ok: true as const, value }),
    (error: { code?: string; message?: string }) => ({
      ok: false as const, code: error.code, message: error.message
    })
  )

function socketList(server: TrussRpcServer): ServerSocket[] {
  const wss = (server as unknown as InspectableServer).wss
  return wss ? [...wss.clients] : []
}

async function createFixture(options: {
  onDelete?: (workspaceId: string, ctx: RpcHandlerContext) => Promise<void> | void
  onSubscribe?: (ctx: RpcHandlerContext) => Promise<void> | void
} = {}) {
  const token = 'test'
  const infoCalls: string[] = []
  const deletes: Array<{ workspaceId: string; connectionId: string }> = []
  const streams: string[] = []
  const heldInfos: Array<{ connectionId: string; release: () => void }> = []
  let holdInfo = false
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': async (_params, ctx) => {
        infoCalls.push(ctx.connectionId)
        if (holdInfo) {
          await new Promise<void>((resolve) => {
            heldInfos.push({ connectionId: ctx.connectionId, release: resolve })
          })
        }
        return {
          nodeId: 'node', name: 'node', fingerprint: 'fp', startedAt: '',
          capabilities: [], executors: [], protocolVersion: 1, version: '1.0.0'
        }
      },
      'workspace.delete': async ({ workspaceId }, ctx) => {
        deletes.push({ workspaceId, connectionId: ctx.connectionId })
        await options.onDelete?.(workspaceId, ctx)
        return { deleted: true }
      },
      'workspace.list': () => ({ workspaces: [] }),
      'events.subscribe': async (_params, _emit, ctx) => {
        streams.push(ctx.connectionId)
        await options.onSubscribe?.(ctx)
      }
    }
  })
  await server.start()
  return {
    server,
    token,
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    infoCalls,
    deletes,
    streams,
    heldInfos,
    setHoldInfo(value: boolean) { holdInfo = value },
    sockets: () => socketList(server)
  }
}

test('old close during reconnect preserves the new handshake, call and stream', { timeout: 5000 }, async (t) => {
  const oldDelete = deferred()
  const stream = deferred()
  const fixture = await createFixture({
    onDelete: async (workspaceId) => {
      if (workspaceId === 'old') await oldDelete.promise
    },
    onSubscribe: async () => { await stream.promise }
  })
  const client = new TrussClient({ endpoint: fixture.endpoint, token: fixture.token })
  const paused: ServerSocket[] = []
  const releases: Array<() => void> = [oldDelete.resolve, stream.resolve]
  t.after(async () => {
    for (const release of releases) release()
    for (const socket of paused) socket.resume()
    await Promise.allSettled([client.close(), fixture.server.stop()])
  })

  await client.connect()
  const oldSocket = fixture.sockets()[0]!
  const oldCallResult = result(client.workspaces.delete('old'))
  await until(() => fixture.deletes.length === 1, 'old call')
  const oldConnection = fixture.deletes[0]!.connectionId
  oldSocket.pause()
  paused.push(oldSocket)

  const closing = client.close()
  fixture.setHoldInfo(true)
  const reconnectResult = result(client.connect())
  await until(() => fixture.heldInfos.length === 1, 'new node.info')
  const held = fixture.heldInfos.shift()!
  releases.push(held.release)
  const newConnection = held.connectionId
  assert.notEqual(newConnection, oldConnection)

  const newCallResult = result(client.workspaces.delete('new'))
  const newStreamResult = result(client.events.subscribe()[Symbol.asyncIterator]().next())

  const oldCall = await Promise.race([oldCallResult, delay(150, 'pending')])
  assert.ok(typeof oldCall !== 'string', 'old call waited for the close handshake')
  assert.ok(!oldCall.ok)
  assert.equal(oldCall.code, 'PEER_UNAVAILABLE')
  assert.match(oldCall.message ?? '', /Disconnected from ws:/)
  assert.deepEqual(fixture.deletes.map(({ workspaceId }) => workspaceId), ['old'])
  assert.equal(fixture.streams.length, 0)

  oldSocket.resume()
  await closing
  assert.equal(await Promise.race([reconnectResult, delay(10, 'pending')]), 'pending')
  held.release()
  assert.equal((await reconnectResult).ok, true)

  const newCall = await newCallResult
  assert.equal(newCall.ok, true)
  await until(() => fixture.streams.length === 1, 'new stream')
  assert.equal(fixture.streams[0], newConnection)
  assert.equal(await Promise.race([newStreamResult, delay(20, 'pending')]), 'pending')
  stream.resolve()
  const newStream = await newStreamResult
  assert.equal(newStream.ok, true)
  assert.equal(newStream.value.done, true)

  await delay(20)
  assert.deepEqual(fixture.infoCalls, [oldConnection, newConnection])
  assert.deepEqual(fixture.deletes, [
    { workspaceId: 'old', connectionId: oldConnection },
    { workspaceId: 'new', connectionId: newConnection }
  ])
  assert.deepEqual(fixture.streams, [newConnection])
  const pending = client.rpc as unknown as {
    pendingUnary: Map<string, unknown>
    pendingStreams: Map<string, unknown>
  }
  assert.equal(pending.pendingUnary.size, 0)
  assert.equal(pending.pendingStreams.size, 0)
})

test('old close completing after new work starts leaves calls and streams intact', { timeout: 5000 }, async (t) => {
  const newDelete = deferred()
  const stream = deferred()
  const fixture = await createFixture({
    onDelete: async (workspaceId) => {
      if (workspaceId === 'new') await newDelete.promise
    },
    onSubscribe: async () => { await stream.promise }
  })
  const client = new TrussClient({ endpoint: fixture.endpoint, token: fixture.token })
  const paused: ServerSocket[] = []
  const releases: Array<() => void> = [newDelete.resolve, stream.resolve]
  t.after(async () => {
    for (const release of releases) release()
    for (const socket of paused) socket.resume()
    await Promise.allSettled([client.close(), fixture.server.stop()])
  })

  await client.connect()
  const oldConnection = fixture.infoCalls[0]!
  const oldSocket = fixture.sockets()[0]!
  oldSocket.pause()
  paused.push(oldSocket)
  const closing = client.close()
  const reconnect = await result(client.connect())
  assert.equal(reconnect.ok, true)
  assert.equal(fixture.infoCalls.length, 2)
  const newConnection = fixture.infoCalls[1]!
  assert.notEqual(newConnection, oldConnection)

  const newCallResult = result(client.workspaces.delete('new'))
  const newStreamResult = result(client.events.subscribe()[Symbol.asyncIterator]().next())
  await until(() => fixture.deletes.length === 1 && fixture.streams.length === 1, 'new work')
  assert.deepEqual(fixture.deletes, [{ workspaceId: 'new', connectionId: newConnection }])
  assert.deepEqual(fixture.streams, [newConnection])

  oldSocket.resume()
  await closing
  assert.equal(await Promise.race([newCallResult, delay(30, 'pending')]), 'pending')
  assert.equal(await Promise.race([newStreamResult, delay(30, 'pending')]), 'pending')

  newDelete.resolve()
  assert.equal((await newCallResult).ok, true)
  stream.resolve()
  const newStream = await newStreamResult
  assert.equal(newStream.ok, true)
  assert.equal(newStream.value.done, true)

  await delay(20)
  assert.deepEqual(fixture.deletes, [{ workspaceId: 'new', connectionId: newConnection }])
  assert.deepEqual(fixture.streams, [newConnection])
  const pending = client.rpc as unknown as {
    pendingUnary: Map<string, unknown>
    pendingStreams: Map<string, unknown>
  }
  assert.equal(pending.pendingUnary.size, 0)
  assert.equal(pending.pendingStreams.size, 0)
})

test('overlapping closes and consecutive reconnects isolate each connection', { timeout: 5000 }, async (t) => {
  const fixture = await createFixture()
  const client = new TrussClient({ endpoint: fixture.endpoint, token: fixture.token })
  const paused: ServerSocket[] = []
  const releases: Array<() => void> = []
  t.after(async () => {
    for (const release of releases) release()
    for (const socket of paused) socket.resume()
    await Promise.allSettled([client.close(), fixture.server.stop()])
  })

  await client.connect()
  const firstConnection = fixture.infoCalls[0]!
  const firstSocket = fixture.sockets()[0]!
  firstSocket.pause()
  paused.push(firstSocket)
  const firstClose = client.close()

  fixture.setHoldInfo(true)
  const secondReconnect = result(client.connect())
  await until(() => fixture.heldInfos.length === 1, 'second node.info')
  const secondInfo = fixture.heldInfos.shift()!
  releases.push(secondInfo.release)
  const secondConnection = secondInfo.connectionId
  assert.notEqual(secondConnection, firstConnection)

  const secondClose = client.close()
  const cancelledReconnect = await secondReconnect
  assert.ok(!cancelledReconnect.ok)
  assert.equal(cancelledReconnect.code, 'PEER_UNAVAILABLE')
  await secondClose
  secondInfo.release()

  const thirdReconnect = result(client.connect())
  await until(() => fixture.heldInfos.length === 1, 'third node.info')
  const thirdInfo = fixture.heldInfos.shift()!
  releases.push(thirdInfo.release)
  const thirdConnection = thirdInfo.connectionId
  assert.notEqual(thirdConnection, secondConnection)

  firstSocket.resume()
  await firstClose
  assert.equal(await Promise.race([thirdReconnect, delay(10, 'pending')]), 'pending')
  thirdInfo.release()
  assert.equal((await thirdReconnect).ok, true)

  assert.equal((await result(client.workspaces.delete('final'))).ok, true)
  await delay(20)
  assert.deepEqual(fixture.infoCalls, [firstConnection, secondConnection, thirdConnection])
  assert.deepEqual(fixture.deletes, [{ workspaceId: 'final', connectionId: thirdConnection }])
  assert.equal(fixture.streams.length, 0)

  const closeAgain = client.close()
  const closeOverlap = client.close()
  await Promise.all([closeAgain, closeOverlap])
  assert.equal(client.rpc.isConnected, false)
  const pending = client.rpc as unknown as {
    pendingUnary: Map<string, unknown>
    pendingStreams: Map<string, unknown>
  }
  assert.equal(pending.pendingUnary.size, 0)
  assert.equal(pending.pendingStreams.size, 0)
})

test('cancelled waiters during reconnect send no frames and preserve the shared handshake', { timeout: 5000 }, async (t) => {
  const fixture = await createFixture()
  const client = new TrussClient({ endpoint: fixture.endpoint, token: fixture.token })
  const paused: ServerSocket[] = []
  const releases: Array<() => void> = []
  t.after(async () => {
    for (const release of releases) release()
    for (const socket of paused) socket.resume()
    await Promise.allSettled([client.close(), fixture.server.stop()])
  })

  await client.connect()
  const oldSocket = fixture.sockets()[0]!
  oldSocket.pause()
  paused.push(oldSocket)
  const closing = client.close()

  fixture.setHoldInfo(true)
  const reconnectResult = result(client.connect())
  await until(() => fixture.heldInfos.length === 1, 'new node.info')
  const held = fixture.heldInfos.shift()!
  releases.push(held.release)
  const newConnection = held.connectionId

  const abort = new AbortController()
  const abortedCall = result(
    client.rpc.call('workspace.delete', { workspaceId: 'aborted' }, { signal: abort.signal })
  )
  const abortedStream = result(
    client.events.subscribe({}, { signal: abort.signal })[Symbol.asyncIterator]().next()
  )
  const timedCall = result(
    client.rpc.call('workspace.delete', { workspaceId: 'late' }, { timeoutMs: 40 })
  )
  const timedStream = result(
    client.events.subscribe({}, { timeoutMs: 40 })[Symbol.asyncIterator]().next()
  )
  const survivor = result(client.workspaces.delete('survivor'))
  await delay(10)
  abort.abort()

  const abortedCallResult = await abortedCall
  assert.ok(!abortedCallResult.ok)
  assert.match(abortedCallResult.message ?? '', /aborted/)
  const abortedStreamResult = await abortedStream
  assert.equal(abortedStreamResult.ok, true)
  assert.equal((abortedStreamResult as { value: { done: boolean } }).value.done, true)
  const timedCallResult = await timedCall
  assert.ok(!timedCallResult.ok)
  assert.match(timedCallResult.message ?? '', /timed out/)
  const timedStreamResult = await timedStream
  assert.ok(!timedStreamResult.ok)
  assert.match(timedStreamResult.message ?? '', /timed out/)
  assert.deepEqual(fixture.deletes, [])

  oldSocket.resume()
  await closing
  held.release()
  assert.equal((await reconnectResult).ok, true)
  assert.equal((await survivor).ok, true)

  await delay(20)
  assert.deepEqual(fixture.infoCalls.length, 2)
  assert.deepEqual(fixture.deletes, [{ workspaceId: 'survivor', connectionId: newConnection }])
  assert.equal(fixture.streams.length, 0)
  const pending = client.rpc as unknown as {
    pendingUnary: Map<string, unknown>
    pendingStreams: Map<string, unknown>
  }
  assert.equal(pending.pendingUnary.size, 0)
  assert.equal(pending.pendingStreams.size, 0)
})

test('unexpected disconnect still fails its pending work and allows reconnect', { timeout: 5000 }, async (t) => {
  const lostDelete = deferred()
  const stream = deferred()
  const fixture = await createFixture({
    onDelete: async (workspaceId) => {
      if (workspaceId === 'lost') await lostDelete.promise
    },
    onSubscribe: async () => { await stream.promise }
  })
  const client = new TrussClient({ endpoint: fixture.endpoint, token: fixture.token })
  const releases: Array<() => void> = [lostDelete.resolve, stream.resolve]
  let closeCalls = 0
  client.rpc.onClose(() => { closeCalls++ })
  t.after(async () => {
    for (const release of releases) release()
    await Promise.allSettled([client.close(), fixture.server.stop()])
  })

  await client.connect()
  const oldConnection = fixture.infoCalls[0]!
  const lostCall = result(client.workspaces.delete('lost'))
  const lostStream = result(client.events.subscribe()[Symbol.asyncIterator]().next())
  await until(() => fixture.deletes.length === 1 && fixture.streams.length === 1, 'pending work')

  const oldSocket = fixture.sockets()[0]!
  oldSocket.terminate()
  const lostCallResult = await lostCall
  assert.ok(!lostCallResult.ok)
  assert.equal(lostCallResult.code, 'PEER_UNAVAILABLE')
  assert.match(lostCallResult.message ?? '', /Disconnected from ws:/)
  const lostStreamResult = await lostStream
  assert.ok(!lostStreamResult.ok)
  assert.equal(lostStreamResult.code, 'PEER_UNAVAILABLE')
  assert.equal(closeCalls, 1)
  assert.equal(client.rpc.isConnected, false)

  await client.connect()
  const newConnection = fixture.infoCalls[1]!
  assert.notEqual(newConnection, oldConnection)
  assert.equal((await result(client.workspaces.delete('after'))).ok, true)
  await delay(20)
  assert.deepEqual(fixture.deletes, [
    { workspaceId: 'lost', connectionId: oldConnection },
    { workspaceId: 'after', connectionId: newConnection }
  ])
  const pending = client.rpc as unknown as {
    pendingUnary: Map<string, unknown>
    pendingStreams: Map<string, unknown>
  }
  assert.equal(pending.pendingUnary.size, 0)
  assert.equal(pending.pendingStreams.size, 0)
})
