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

test('fills artifact metadata defaults in delivered results and chunks without stripping extensions', {
  timeout: 5000
}, async (t) => {
  const token = 'test'
  let invalidEventsAborted = false
  let invalidDispatchAborted = false
  const info = {
    nodeId: 'node', name: 'node', fingerprint: 'fp', startedAt: '',
    capabilities: [], executors: ['test'], protocolVersion: 1
  }
  const workspace = {
    id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
    rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
  }
  const makeDraft = (uri: string, metadata?: unknown, extension = { artifact: 'keep' }) => ({
    kind: 'k', mimeType: 'm', uri,
    ...(metadata !== undefined ? { metadata } : {}),
    extension
  })
  const makeArtifact = (id: string, metadata?: unknown, extension = { artifact: 'keep' }) => ({
    ...makeDraft(`file:///${id}`, metadata, extension),
    id, workspaceId: 'w', runId: 'r', taskId: 't', dispatchId: 'd', createdAt: ''
  })
  const annotation = {
    id: 'a1', artifactId: 'default', author: 'tester',
    anchor: { type: 'custom', payload: { tag: 'keep' }, extension: { anchor: 'keep' } },
    comment: 'note', createdAt: '', extension: { annotation: 'keep' }
  }
  const dispatchParams = {
    runId: 'r', taskId: 't', dispatchId: 'dispatch', executorKind: 'test',
    workspace, input: {}, requiredCapabilities: [], upstreamArtifacts: []
  }
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => info,
      'artifact.get': ({ artifactId }) => {
        if (artifactId === 'invalid') {
          return { artifact: makeArtifact('invalid', ['bad']), annotations: [], extension: { top: 'keep' } } as never
        }
        if (artifactId === 'existing') {
          return {
            artifact: makeArtifact('existing', { source: 'worker', nested: { keep: true } }),
            annotations: [],
            extension: { top: 'keep' }
          } as never
        }
        return { artifact: makeArtifact('default'), annotations: [annotation], extension: { top: { keep: 'value' } } } as never
      },
      'artifact.list': ({ workspaceId }) => {
        if (workspaceId === 'invalid') {
          return { artifacts: [makeArtifact('bad', 'bad')], extension: { top: 'keep' } } as never
        }
        if (workspaceId === 'mixed') {
          return {
            artifacts: [
              makeArtifact('new-a'),
              makeArtifact('new-b'),
              makeArtifact('existing', { kept: { deep: true } })
            ],
            extension: { top: 'list' }
          } as never
        }
        return { artifacts: [], extension: { top: 'empty' } }
      },
      'events.subscribe': async ({ runId }, emit, { signal }) => {
        if (runId === 'invalid') {
          emit({
            seq: 1,
            ts: 1,
            event: { type: 'artifact.created', artifact: makeArtifact('bad', null) },
            extension: { chunk: 'invalid' }
          } as never)
          await once(signal, 'abort')
          invalidEventsAborted = true
          return
        }
        emit({
          seq: 1,
          ts: 1,
          event: {
            type: 'artifact.created',
            artifact: makeArtifact('event-default'),
            extension: { event: 'keep' }
          },
          extension: { chunk: 1 }
        } as never)
        emit({
          seq: 2,
          ts: 2,
          event: {
            type: 'worker.event',
            runId: 'r',
            taskId: 't',
            dispatchId: 'd',
            nodeId: 'n',
            event: {
              type: 'artifact',
              artifact: makeDraft('file:///worker-artifact'),
              ts: 2,
              extension: { worker: 'keep' }
            },
            extension: { event: 'nested' }
          },
          extension: { chunk: 2 }
        } as never)
        emit({
          seq: 3,
          ts: 3,
          event: {
            type: 'artifact.created',
            artifact: makeArtifact('event-existing', { existing: 'keep' })
          },
          extension: { chunk: 3 }
        } as never)
      },
      'federation.dispatch': async (params, emit, { signal }) => {
        if (params.dispatchId === 'invalid') {
          emit({ type: 'artifact', artifact: makeDraft('file:///bad', 42), ts: 1 } as never)
          await once(signal, 'abort')
          invalidDispatchAborted = true
          return
        }
        emit({
          type: 'artifact',
          artifact: makeDraft('file:///dispatch-default'),
          ts: 1,
          extension: { chunk: 'dispatch' }
        } as never)
        emit({ type: 'log', level: 'info', message: 'ok', ts: 2, extension: { chunk: 'log' } } as never)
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

  type ArtifactPayload = { metadata: Record<string, unknown>; extension?: unknown }
  type GetResult = {
    artifact: ArtifactPayload
    annotations: Array<{ extension?: unknown; anchor?: { extension?: unknown } }>
    extension?: unknown
  }
  type ListResult = { artifacts: ArtifactPayload[]; extension?: unknown }
  type EventChunk = {
    extension?: unknown
    event: {
      extension?: unknown
      artifact?: ArtifactPayload
      event?: { extension?: unknown; artifact?: ArtifactPayload }
    }
  }
  type DispatchChunk = { type: string; extension?: unknown; artifact?: ArtifactPayload }

  const firstGet = await client.call('artifact.get', { artifactId: 'default' }) as unknown as GetResult
  assert.deepEqual(firstGet.artifact.metadata, {})
  assert.deepEqual(firstGet.extension, { top: { keep: 'value' } })
  assert.deepEqual(firstGet.artifact.extension, { artifact: 'keep' })
  assert.deepEqual(firstGet.annotations[0]?.extension, { annotation: 'keep' })
  assert.deepEqual(firstGet.annotations[0]?.anchor?.extension, { anchor: 'keep' })
  firstGet.artifact.metadata.mutated = true
  const secondGet = await client.call('artifact.get', { artifactId: 'default' }) as unknown as GetResult
  assert.deepEqual(secondGet.artifact.metadata, {})
  assert.notEqual(firstGet.artifact.metadata, secondGet.artifact.metadata)
  const existingGet = await client.call('artifact.get', { artifactId: 'existing' }) as unknown as GetResult
  assert.deepEqual(existingGet.artifact.metadata, { source: 'worker', nested: { keep: true } })

  const list = await client.call('artifact.list', { workspaceId: 'mixed' }) as unknown as ListResult
  assert.equal(list.artifacts.length, 3)
  assert.deepEqual(list.extension, { top: 'list' })
  assert.deepEqual(list.artifacts[0]!.metadata, {})
  assert.deepEqual(list.artifacts[1]!.metadata, {})
  assert.notEqual(list.artifacts[0]!.metadata, list.artifacts[1]!.metadata)
  list.artifacts[0]!.metadata.changed = true
  assert.deepEqual(list.artifacts[1]!.metadata, {})
  assert.deepEqual(list.artifacts[2]!.metadata, { kept: { deep: true } })
  assert.deepEqual(list.artifacts[2]!.extension, { artifact: 'keep' })

  const events: EventChunk[] = []
  for await (const chunk of client.subscribe('events.subscribe', { runId: 'valid' })) {
    events.push(chunk as unknown as EventChunk)
  }
  assert.equal(events.length, 3)
  const created = events[0]!
  assert.deepEqual(created.extension, { chunk: 1 })
  assert.deepEqual(created.event.extension, { event: 'keep' })
  assert.deepEqual(created.event.artifact?.metadata, {})
  assert.deepEqual(created.event.artifact?.extension, { artifact: 'keep' })
  const nested = events[1]!
  assert.deepEqual(nested.event.extension, { event: 'nested' })
  assert.deepEqual(nested.event.event?.extension, { worker: 'keep' })
  assert.deepEqual(nested.event.event?.artifact?.metadata, {})
  assert.deepEqual(nested.event.event?.artifact?.extension, { artifact: 'keep' })
  assert.notEqual(created.event.artifact?.metadata, nested.event.event?.artifact?.metadata)
  created.event.artifact!.metadata.touched = true
  assert.deepEqual(nested.event.event!.artifact!.metadata, {})
  assert.deepEqual(events[2]!.event.artifact?.metadata, { existing: 'keep' })

  const dispatchChunks: DispatchChunk[] = []
  for await (const chunk of client.subscribe('federation.dispatch', dispatchParams)) {
    dispatchChunks.push(chunk as unknown as DispatchChunk)
  }
  assert.equal(dispatchChunks.length, 2)
  assert.deepEqual(dispatchChunks[0]!.extension, { chunk: 'dispatch' })
  assert.deepEqual(dispatchChunks[0]!.artifact?.metadata, {})
  assert.deepEqual(dispatchChunks[0]!.artifact?.extension, { artifact: 'keep' })
  assert.equal(dispatchChunks[1]!.type, 'log')
  assert.deepEqual(dispatchChunks[1]!.extension, { chunk: 'log' })

  const getAbort = new AbortController()
  const healthyGet = client.call('artifact.get', { artifactId: 'default' })
  await assert.rejects(
    client.call('artifact.get', { artifactId: 'invalid' }, { signal: getAbort.signal }),
    isInvalidResponse('artifact.get')
  )
  assert.equal(getEventListeners(getAbort.signal, 'abort').length, 0)
  assert.deepEqual((await healthyGet as unknown as GetResult).artifact.metadata, {})

  const listAbort = new AbortController()
  const healthyList = client.call('artifact.list', { workspaceId: 'mixed' })
  await assert.rejects(
    client.call('artifact.list', { workspaceId: 'invalid' }, { signal: listAbort.signal }),
    isInvalidResponse('artifact.list')
  )
  assert.equal(getEventListeners(listAbort.signal, 'abort').length, 0)
  assert.equal((await healthyList as unknown as ListResult).artifacts.length, 3)

  const eventsAbort = new AbortController()
  const invalidEvents = client.subscribe('events.subscribe', { runId: 'invalid' }, {
    signal: eventsAbort.signal
  })[Symbol.asyncIterator]()
  const healthyEvents: EventChunk[] = []
  const healthyEventsDone = (async () => {
    for await (const chunk of client.subscribe('events.subscribe', { runId: 'valid' })) {
      healthyEvents.push(chunk as unknown as EventChunk)
    }
  })()
  await assert.rejects(invalidEvents.next(), isInvalidResponse('events.subscribe'))
  assert.equal(getEventListeners(eventsAbort.signal, 'abort').length, 0)
  await until(() => invalidEventsAborted, 'invalid events abort')
  await healthyEventsDone
  assert.equal(healthyEvents.length, 3)

  const dispatchAbort = new AbortController()
  const invalidDispatch = client.subscribe(
    'federation.dispatch',
    { ...dispatchParams, dispatchId: 'invalid' },
    { signal: dispatchAbort.signal }
  )[Symbol.asyncIterator]()
  const healthyDispatch: DispatchChunk[] = []
  const healthyDispatchDone = (async () => {
    for await (const chunk of client.subscribe('federation.dispatch', dispatchParams)) {
      healthyDispatch.push(chunk as unknown as DispatchChunk)
    }
  })()
  await assert.rejects(invalidDispatch.next(), isInvalidResponse('federation.dispatch'))
  assert.equal(getEventListeners(dispatchAbort.signal, 'abort').length, 0)
  await until(() => invalidDispatchAborted, 'invalid dispatch abort')
  await healthyDispatchDone
  assert.equal(healthyDispatch.length, 2)

  assert.deepEqual(pendingCounts(client), { unary: 0, streams: 0 })
  assert.equal(client.isConnected, true)
})
