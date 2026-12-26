import assert from 'node:assert/strict'
import { once } from 'node:events'
import test, { type TestContext } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { formatErrorMessage, safeError } from './error-format.js'
import { FederationManager, type DispatchCallbackErrorContext } from './federation.js'
import { TrussRpcClient, TrussRpcError, TrussRpcServer } from '@truss/transport'
import type { WorkerEvent } from '@truss/protocol'

function opaqueErrors(): [string, () => unknown][] {
  return [
    ['toString-zero', () => ({ toString: 0 })],
    ['null-prototype', () => Object.create(null)],
    ['throwing-message', () => {
      const error = new Error('original')
      Object.defineProperty(error, 'message', {
        get() { throw new Error('message getter failed') }
      })
      return error
    }],
    ['revoked-proxy', () => {
      const { proxy, revoke } = Proxy.revocable({}, {})
      revoke()
      return proxy
    }]
  ]
}

function watchProcess(t: TestContext): { unhandled: unknown[]; warnings: string[] } {
  const unhandled: unknown[] = []
  const warnings: string[] = []
  const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
  const onWarning = (warning: Error): void => { warnings.push(warning.message) }
  process.on('unhandledRejection', onUnhandled)
  process.on('warning', onWarning)
  t.after(() => {
    process.off('unhandledRejection', onUnhandled)
    process.off('warning', onWarning)
  })
  return { unhandled, warnings }
}

test('peer dispatch stops on malformed stream chunks and keeps the peer usable', { timeout: 5000 }, async (t) => {
  const token = 'test'
  let dispatchAborted = false
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
        capabilities: [], executors: ['test'], startedAt: ''
      }),
      'federation.dispatch': async (_params, emit, { signal }) => {
        emit({ type: 'log', level: 'info', message: 'started', ts: 1 })
        emit({ type: 'progress', percent: 200, detail: 'raw-chunk-secret', ts: 2 } as never)
        emit({ type: 'log', level: 'info', message: 'late', ts: 3 })
        await once(signal, 'abort')
        dispatchAborted = true
      },
      'federation.sendInput': () => ({ delivered: 'yes', secret: 'raw-input-secret' }) as never,
      'federation.cancel': () => ({ cancelled: true }) as never
    }
  })
  await server.start()
  const federation = new FederationManager()
  t.after(async () => {
    await federation.closeAll()
    await server.stop()
  })

  await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
  const peer = federation.resolvePeer('test')
  assert.ok(peer)
  const events: WorkerEvent[] = []
  const { nodeId, handle } = await federation.dispatchOnPeer(peer, {
    runId: 'run',
    taskId: 'task',
    dispatchId: 'dispatch',
    executorKind: 'test',
    workspace: {
      id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
      rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
    },
    input: {},
    upstreamArtifacts: []
  }, (event) => events.push(event))
  assert.equal(nodeId, 'remote')
  assert.equal(handle.dispatchId, 'dispatch')

  const deadline = performance.now() + 1000
  while (!events.some((event) => event.type === 'failed')) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for peer stream failure')
    await delay(5)
  }
  assert.deepEqual(events.map((event) => event.type), ['log', 'failed'])
  const failure = events[1]!
  assert.equal(failure.type, 'failed')
  if (failure.type === 'failed') {
    assert.equal(failure.code, 'PEER_STREAM_ERROR')
    assert.equal(failure.retryable, false)
    assert.match(failure.message, /outcome unknown/i)
    assert.match(failure.message, /verify external effects before resubmitting/i)
    assert.match(failure.message, /invalid federation\.dispatch/i)
    assert.doesNotMatch(failure.message, /raw-chunk-secret/)
  }
  while (!dispatchAborted) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for dispatch cancel')
    await delay(5)
  }

  await assert.rejects(
    peer.client.call('federation.sendInput', {
      dispatchId: 'dispatch',
      text: 'hello'
    }),
    (error: unknown) => {
      assert.ok(error instanceof TrussRpcError)
      assert.equal(error.code, 'INVALID_RESPONSE')
      assert.doesNotMatch(error.message, /raw-input-secret/)
      return true
    }
  )
  await handle.cancel()
  assert.equal(peer.client.isConnected, true)
})

test('peer dispatch reports unknown outcome when stream closes without a terminal event', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
        capabilities: [], executors: ['test'], startedAt: ''
      }),
      'federation.dispatch': async (_params, emit) => {
        emit({ type: 'progress', percent: 50, detail: 'before close', ts: 1 })
      },
      'federation.cancel': () => ({ cancelled: true })
    }
  })
  await server.start()
  const federation = new FederationManager()
  t.after(async () => {
    await federation.closeAll()
    await server.stop()
  })

  await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
  const peer = federation.resolvePeer('test')
  assert.ok(peer)
  const events: WorkerEvent[] = []
  const { handle } = await federation.dispatchOnPeer(peer, {
    runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
    workspace: {
      id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
      rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
    },
    input: {}, upstreamArtifacts: []
  }, (event) => events.push(event))

  const deadline = performance.now() + 1000
  while (!events.some((event) => event.type === 'failed')) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for unknown-outcome failure')
    await delay(5)
  }
  assert.deepEqual(events.map((event) => event.type), ['progress', 'failed'])
  const failure = events[1]!
  assert.equal(failure.type, 'failed')
  if (failure.type === 'failed') {
    assert.equal(failure.code, 'PEER_STREAM_ERROR')
    assert.equal(failure.retryable, false)
    assert.match(failure.message, /outcome unknown/i)
    assert.match(failure.message, /verify external effects before resubmitting/i)
    assert.match(failure.message, /without a terminal event/i)
  }
  assert.equal(peer.client.isConnected, true)
  await handle.cancel()
})

test('a terminal peer event suppresses a later stream failure', { timeout: 5000 }, async (t) => {
  const token = 'test'
  let handlerDone = false
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
        capabilities: [], executors: ['test'], startedAt: ''
      }),
      'federation.dispatch': async (_params, emit) => {
        emit({ type: 'completed', summary: 'done', ts: 1 })
        emit({ type: 'progress', percent: 90, stage: 'late', ts: 2 })
        emit({ type: 'failed', code: 'LATE', message: 'late failure', retryable: true, ts: 3 })
        handlerDone = true
        throw new Error('late stream fault')
      },
      'federation.cancel': () => ({ cancelled: true })
    }
  })
  await server.start()
  const federation = new FederationManager()
  t.after(async () => {
    await federation.closeAll()
    await server.stop()
  })

  await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
  const peer = federation.resolvePeer('test')
  assert.ok(peer)
  const events: WorkerEvent[] = []
  const { handle } = await federation.dispatchOnPeer(peer, {
    runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
    workspace: {
      id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
      rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
    },
    input: {}, upstreamArtifacts: []
  }, (event) => events.push(event))

  const deadline = performance.now() + 1000
  while (!handlerDone || events.length < 1) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for terminal peer event')
    await delay(5)
  }
  await delay(50)
  assert.deepEqual(events.map((event) => event.type), ['completed'])
  assert.equal(peer.client.isConnected, true)
  await handle.cancel()
})

test('callback failure on an empty stream reports once with the original cause', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
        capabilities: [], executors: ['test'], startedAt: ''
      }),
      'federation.dispatch': async () => {},
      'federation.cancel': () => ({ cancelled: true })
    }
  })
  await server.start()
  const errors: { error: unknown; context: DispatchCallbackErrorContext }[] = []
  const attempted: WorkerEvent[] = []
  const unhandled: unknown[] = []
  const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
  process.on('unhandledRejection', onUnhandled)
  const federation = new FederationManager({
    onDispatchCallbackError: (error, context) => errors.push({ error, context })
  })
  t.after(async () => {
    process.off('unhandledRejection', onUnhandled)
    await federation.closeAll()
    await server.stop()
  })

  await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
  const peer = federation.resolvePeer('test')
  assert.ok(peer)
  const { handle } = await federation.dispatchOnPeer(peer, {
    runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
    workspace: {
      id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
      rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
    },
    input: {}, upstreamArtifacts: []
  }, (event) => {
    attempted.push(event)
    throw new Error('observer')
  })

  const deadline = performance.now() + 1000
  while (errors.length < 1) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for callback error')
    await delay(5)
  }
  await delay(30)
  assert.equal(attempted.length, 1)
  const failure = attempted[0]!
  assert.equal(failure.type, 'failed')
  if (failure.type === 'failed') {
    assert.equal(failure.code, 'PEER_STREAM_ERROR')
    assert.equal(failure.retryable, false)
    assert.match(failure.message, /outcome unknown/i)
    assert.match(failure.message, /without a terminal event/i)
  }
  assert.equal(errors.length, 1)
  assert.ok(errors[0]!.error instanceof Error)
  assert.equal((errors[0]!.error as Error).message, 'observer')
  assert.equal(errors[0]!.context.dispatchId, 'dispatch')
  assert.equal(errors[0]!.context.nodeId, 'remote')
  assert.equal(errors[0]!.context.event, failure)
  assert.deepEqual(unhandled, [])
  assert.equal(peer.client.isConnected, true)
  await handle.cancel()
})

for (const terminal of ['completed', 'failed'] as const) {
  test(`callback failure on a received ${terminal} terminal reports once without an unknown failure`, { timeout: 5000 }, async (t) => {
    const token = 'test'
    const server = new TrussRpcServer({
      token,
      ws: { port: 0 },
      handlers: {
        'node.info': () => ({
          nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
          capabilities: [], executors: ['test'], startedAt: ''
        }),
        'federation.dispatch': async (_params, emit) => {
          if (terminal === 'completed') {
            emit({ type: 'completed', summary: 'done', ts: 1 })
          } else {
            emit({
              type: 'failed', code: 'EXPLICIT', message: 'remote failure',
              retryable: true, ts: 1
            })
          }
        },
        'federation.cancel': () => ({ cancelled: true })
      }
    })
    await server.start()
    const errors: { error: unknown; context: DispatchCallbackErrorContext }[] = []
    const attempted: WorkerEvent[] = []
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    process.on('unhandledRejection', onUnhandled)
    const federation = new FederationManager({
      onDispatchCallbackError: (error, context) => errors.push({ error, context })
    })
    t.after(async () => {
      process.off('unhandledRejection', onUnhandled)
      await federation.closeAll()
      await server.stop()
    })

    await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
    const peer = federation.resolvePeer('test')
    assert.ok(peer)
    const { handle } = await federation.dispatchOnPeer(peer, {
      runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
      workspace: {
        id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
        rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
      },
      input: {}, upstreamArtifacts: []
    }, (event) => {
      attempted.push(event)
      throw new Error('observer')
    })

    const deadline = performance.now() + 1000
    while (errors.length < 1) {
      if (performance.now() >= deadline) throw new Error('Timed out waiting for callback error')
      await delay(5)
    }
    await delay(40)
    assert.deepEqual(attempted.map((event) => event.type), [terminal])
    assert.equal(attempted[0]!.type, terminal)
    assert.equal(errors.length, 1)
    assert.equal(errors[0]!.context.event, attempted[0])
    if (terminal === 'failed' && errors[0]!.context.event.type === 'failed') {
      assert.equal(errors[0]!.context.event.code, 'EXPLICIT')
      assert.equal(errors[0]!.context.event.message, 'remote failure')
    }
    assert.deepEqual(unhandled, [])
    assert.equal(peer.client.isConnected, true)
    await handle.cancel()
  })
}

test('callback failure on a stream error reports the remote cause once', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
        capabilities: [], executors: ['test'], startedAt: ''
      }),
      'federation.dispatch': async () => {
        throw new Error('remote stream fault')
      },
      'federation.cancel': () => ({ cancelled: true })
    }
  })
  await server.start()
  const errors: { error: unknown; context: DispatchCallbackErrorContext }[] = []
  const attempted: WorkerEvent[] = []
  const unhandled: unknown[] = []
  const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
  process.on('unhandledRejection', onUnhandled)
  const federation = new FederationManager({
    onDispatchCallbackError: (error, context) => errors.push({ error, context })
  })
  t.after(async () => {
    process.off('unhandledRejection', onUnhandled)
    await federation.closeAll()
    await server.stop()
  })

  await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
  const peer = federation.resolvePeer('test')
  assert.ok(peer)
  const { handle } = await federation.dispatchOnPeer(peer, {
    runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
    workspace: {
      id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
      rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
    },
    input: {}, upstreamArtifacts: []
  }, (event) => {
    attempted.push(event)
    throw new Error('observer')
  })

  const deadline = performance.now() + 1000
  while (errors.length < 1) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for callback error')
    await delay(5)
  }
  await delay(30)
  assert.equal(attempted.length, 1)
  const failure = attempted[0]!
  assert.equal(failure.type, 'failed')
  if (failure.type === 'failed') {
    assert.equal(failure.code, 'PEER_STREAM_ERROR')
    assert.equal(failure.retryable, false)
    assert.match(failure.message, /outcome unknown/i)
    assert.match(failure.message, /remote stream fault/)
  }
  assert.equal(errors.length, 1)
  assert.equal(errors[0]!.context.event, failure)
  assert.deepEqual(unhandled, [])
  assert.equal(peer.client.isConnected, true)
  await handle.cancel()
})

for (const hookMode of ['sync', 'async'] as const) {
  test(`throwing ${hookMode} callback error hook preserves the initial diagnostic`, { timeout: 5000 }, async (t) => {
    const token = 'test'
    const server = new TrussRpcServer({
      token,
      ws: { port: 0 },
      handlers: {
        'node.info': () => ({
          nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
          capabilities: [], executors: ['test'], startedAt: ''
        }),
        'federation.dispatch': async (_params, emit) => {
          emit({ type: 'completed', summary: 'done', ts: 1 })
        },
        'federation.cancel': () => ({ cancelled: true })
      }
    })
    await server.start()
    const attempted: WorkerEvent[] = []
    const unhandled: unknown[] = []
    const warnings: string[] = []
    let hookCalls = 0
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
    const onWarning = (warning: Error): void => { warnings.push(warning.message) }
    process.on('unhandledRejection', onUnhandled)
    process.on('warning', onWarning)
    const federation = new FederationManager({
      onDispatchCallbackError: () => {
        hookCalls++
        if (hookMode === 'sync') throw new Error('sync hook')
        return Promise.reject(new Error('async hook'))
      }
    })
    t.after(async () => {
      process.off('unhandledRejection', onUnhandled)
      process.off('warning', onWarning)
      await federation.closeAll()
      await server.stop()
    })

    await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
    const peer = federation.resolvePeer('test')
    assert.ok(peer)
    const { handle } = await federation.dispatchOnPeer(peer, {
      runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
      workspace: {
        id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
        rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
      },
      input: {}, upstreamArtifacts: []
    }, (event) => {
      attempted.push(event)
      throw new Error('observer')
    })

    const deadline = performance.now() + 1000
    while (!(
      warnings.some((message) => message.includes('completed delivery failed') &&
        message.includes('observer')) &&
      warnings.some((message) => message.includes('callback error handler failed') &&
        message.includes(`${hookMode} hook`))
    )) {
      if (performance.now() >= deadline) throw new Error('Timed out waiting for hook warnings')
      await delay(5)
    }
    await delay(30)
    assert.equal(hookCalls, 1)
    assert.deepEqual(attempted.map((event) => event.type), ['completed'])
    assert.deepEqual(unhandled, [])
    assert.equal(peer.client.isConnected, true)
    await handle.cancel()
  })
}

test('async onEvent rejection is isolated and reported once', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
        capabilities: [], executors: ['test'], startedAt: ''
      }),
      'federation.dispatch': async (_params, emit) => {
        emit({ type: 'completed', summary: 'done', ts: 1 })
      },
      'federation.cancel': () => ({ cancelled: true })
    }
  })
  await server.start()
  const attempted: WorkerEvent[] = []
  const errors: { error: unknown; context: DispatchCallbackErrorContext }[] = []
  const unhandled: unknown[] = []
  const onUnhandled = (reason: unknown): void => { unhandled.push(reason) }
  process.on('unhandledRejection', onUnhandled)
  const federation = new FederationManager({
    onDispatchCallbackError: (error, context) => errors.push({ error, context })
  })
  t.after(async () => {
    process.off('unhandledRejection', onUnhandled)
    await federation.closeAll()
    await server.stop()
  })

  await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
  const peer = federation.resolvePeer('test')
  assert.ok(peer)
  const { handle } = await federation.dispatchOnPeer(peer, {
    runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
    workspace: {
      id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
      rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
    },
    input: {}, upstreamArtifacts: []
  }, async (event) => {
    attempted.push(event)
    throw new Error('async observer')
  })

  const deadline = performance.now() + 1000
  while (errors.length < 1) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for async callback error')
    await delay(5)
  }
  await delay(30)
  assert.deepEqual(attempted.map((event) => event.type), ['completed'])
  assert.equal(errors.length, 1)
  assert.ok(errors[0]!.error instanceof Error)
  assert.equal((errors[0]!.error as Error).message, 'async observer')
  assert.equal(errors[0]!.context.event, attempted[0])
  assert.deepEqual(unhandled, [])
  assert.equal(peer.client.isConnected, true)
  await handle.cancel()
})

test('error formatter isolates revoked proxies and preserves normal Error messages', () => {
  const { proxy, revoke } = Proxy.revocable({}, {})
  revoke()
  assert.equal(formatErrorMessage(proxy), 'Unknown error')
  const wrapped = safeError(proxy)
  assert.equal(wrapped.message, 'Unknown error')
  const normal = new Error('normal message')
  assert.equal(formatErrorMessage(normal), 'normal message')
  assert.equal(safeError(normal), normal)
})

for (const [valueName, makeValue] of opaqueErrors()) {
  for (const delivery of ['throw', 'reject'] as const) {
    test(`${valueName} onEvent ${delivery} is formatted safely without unhandled rejection`, { timeout: 5000 }, async (t) => {
      const token = 'test'
      const server = new TrussRpcServer({
        token,
        ws: { port: 0 },
        handlers: {
          'node.info': () => ({
            nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
            capabilities: [], executors: ['test'], startedAt: ''
          }),
          'federation.dispatch': async (_params, emit) => {
            emit({ type: 'completed', summary: 'done', ts: 1 })
          },
          'federation.cancel': () => ({ cancelled: true })
        }
      })
      await server.start()
      const { unhandled, warnings } = watchProcess(t)
      const attempted: WorkerEvent[] = []
      const federation = new FederationManager()
      t.after(async () => {
        await federation.closeAll()
        await server.stop()
      })

      await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
      const peer = federation.resolvePeer('test')
      assert.ok(peer)
      const { handle } = await federation.dispatchOnPeer(peer, {
        runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
        workspace: {
          id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
          rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
        },
        input: {}, upstreamArtifacts: []
      }, (event) => {
        attempted.push(event)
        if (delivery === 'throw') throw makeValue()
        return Promise.reject(makeValue())
      })

      const deadline = performance.now() + 1000
      while (!warnings.some((message) =>
        message.includes('completed delivery failed: Unknown error'))) {
        if (performance.now() >= deadline) throw new Error('Timed out waiting for safe warning')
        await delay(5)
      }
      await delay(30)
      assert.deepEqual(attempted.map((event) => event.type), ['completed'])
      assert.equal(warnings.some((message) =>
        message.includes('[object Object]') || message.includes('message getter failed')), false)
      assert.deepEqual(unhandled, [])
      assert.equal(peer.client.isConnected, true)
      await handle.cancel()
    })
  }

  for (const hookMode of ['throw', 'reject'] as const) {
    test(`${valueName} onDispatchCallbackError ${hookMode} preserves the initial diagnostic`, { timeout: 5000 }, async (t) => {
      const token = 'test'
      const server = new TrussRpcServer({
        token,
        ws: { port: 0 },
        handlers: {
          'node.info': () => ({
            nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
            capabilities: [], executors: ['test'], startedAt: ''
          }),
          'federation.dispatch': async (_params, emit) => {
            emit({ type: 'completed', summary: 'done', ts: 1 })
          },
          'federation.cancel': () => ({ cancelled: true })
        }
      })
      await server.start()
      const { unhandled, warnings } = watchProcess(t)
      const attempted: WorkerEvent[] = []
      let hookCalls = 0
      const federation = new FederationManager({
        onDispatchCallbackError: () => {
          hookCalls++
          if (hookMode === 'throw') throw makeValue()
          return Promise.reject(makeValue())
        }
      })
      t.after(async () => {
        await federation.closeAll()
        await server.stop()
      })

      await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
      const peer = federation.resolvePeer('test')
      assert.ok(peer)
      const { handle } = await federation.dispatchOnPeer(peer, {
        runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
        workspace: {
          id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
          rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
        },
        input: {}, upstreamArtifacts: []
      }, (event) => {
        attempted.push(event)
        throw new Error('observer')
      })

      const deadline = performance.now() + 1000
      while (!(
        warnings.some((message) =>
          message.includes('callback error handler failed: Unknown error')) &&
        warnings.some((message) =>
          message.includes('completed delivery failed: observer'))
      )) {
        if (performance.now() >= deadline) throw new Error('Timed out waiting for hook warnings')
        await delay(5)
      }
      await delay(30)
      assert.equal(hookCalls, 1)
      assert.deepEqual(attempted.map((event) => event.type), ['completed'])
      assert.equal(warnings.some((message) =>
        message.includes('[object Object]') || message.includes('message getter failed')), false)
      assert.deepEqual(unhandled, [])
      assert.equal(peer.client.isConnected, true)
      await handle.cancel()
    })
  }
}

for (const hookStyle of ['sync', 'async'] as const) {
  test(`onDispatchCallbackError keeps the callbacks receiver (${hookStyle})`, { timeout: 5000 }, async (t) => {
    const token = 'test'
    const server = new TrussRpcServer({
      token,
      ws: { port: 0 },
      handlers: {
        'node.info': () => ({
          nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
          capabilities: [], executors: ['test'], startedAt: ''
        }),
        'federation.dispatch': async (_params, emit) => {
          emit({ type: 'completed', summary: 'done', ts: 1 })
        },
        'federation.cancel': () => ({ cancelled: true })
      }
    })
    await server.start()
    class StatefulCallbacks {
      calls = 0
      observedThis: unknown[] = []
      contexts: DispatchCallbackErrorContext[] = []
      onDispatchCallbackError(_error: unknown, context: DispatchCallbackErrorContext): void | Promise<void> {
        this.calls++
        this.observedThis.push(this)
        this.contexts.push(context)
        if (hookStyle === 'async') {
          return Promise.resolve().then(() => { this.observedThis.push(this) })
        }
      }
    }
    const callbacks = new StatefulCallbacks()
    const { unhandled } = watchProcess(t)
    const attempted: WorkerEvent[] = []
    const federation = new FederationManager(callbacks)
    t.after(async () => {
      await federation.closeAll()
      await server.stop()
    })

    await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
    const peer = federation.resolvePeer('test')
    assert.ok(peer)
    const { handle } = await federation.dispatchOnPeer(peer, {
      runId: 'run', taskId: 'task', dispatchId: 'dispatch', executorKind: 'test',
      workspace: {
        id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
        rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
      },
      input: {}, upstreamArtifacts: []
    }, (event) => {
      attempted.push(event)
      throw new Error('observer')
    })

    const deadline = performance.now() + 1000
    while (callbacks.calls < 1) {
      if (performance.now() >= deadline) throw new Error('Timed out waiting for stateful hook')
      await delay(5)
    }
    await delay(30)
    assert.equal(callbacks.calls, 1)
    assert.equal(callbacks.contexts[0]!.dispatchId, 'dispatch')
    assert.equal(callbacks.contexts[0]!.event, attempted[0])
    assert.equal(callbacks.observedThis.length, hookStyle === 'async' ? 2 : 1)
    assert.equal(callbacks.observedThis.every((value) => value === callbacks), true)
    assert.deepEqual(attempted.map((event) => event.type), ['completed'])
    assert.deepEqual(unhandled, [])
    assert.equal(peer.client.isConnected, true)
    await handle.cancel()
  })
}

test('hub maps malformed peer handshakes to legacy peer errors without registering', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const peerServer = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({ fingerprint: 'raw-peer-secret' }) as never
    }
  })
  await peerServer.start()
  const federation = new FederationManager()
  const hub = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'hub', name: 'hub', fingerprint: 'hub-fp', protocolVersion: 1,
        capabilities: [], executors: [], startedAt: ''
      }),
      'node.peers.connect': (params) => federation.connectPeer(params),
      'workspace.list': () => ({ workspaces: [] })
    }
  })
  await hub.start()
  const client = new TrussRpcClient({ token, endpoint: `ws://127.0.0.1:${hub.wsPort}` })
  t.after(async () => {
    await client.close()
    await federation.closeAll()
    await hub.stop()
    await peerServer.stop()
  })
  await client.connect()

  const start = performance.now()
  await assert.rejects(
    client.call('node.peers.connect', {
      url: `ws://127.0.0.1:${peerServer.wsPort}`,
      token
    }, { timeoutMs: 500 }),
    (error: unknown) => {
      assert.ok(error instanceof TrussRpcError)
      assert.equal(error.code, 'PEER_UNAVAILABLE')
      assert.match(error.message, /invalid node\.info/i)
      assert.doesNotMatch(error.message, /raw-peer-secret/)
      assert.equal(error.data, undefined)
      return true
    }
  )
  assert.ok(performance.now() - start < 500)
  assert.deepEqual(federation.listPeers(), [])
  assert.equal(federation.resolvePeer('test'), null)
  assert.deepEqual(await client.call('workspace.list', {}), { workspaces: [] })
  assert.equal(client.isConnected, true)
})

test('peer dispatch fills artifact metadata defaults and preserves extensions', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'node.info': () => ({
        nodeId: 'remote', name: 'remote', fingerprint: 'fp', protocolVersion: 1,
        capabilities: [], executors: ['test'], startedAt: ''
      }),
      'federation.dispatch': async (_params, emit) => {
        emit({
          type: 'artifact',
          artifact: {
            kind: 'k', mimeType: 'm', uri: 'file:///default',
            extension: { artifact: 'keep' }
          },
          ts: 1,
          extension: { chunk: 'keep' }
        } as never)
        emit({
          type: 'artifact',
          artifact: {
            kind: 'k', mimeType: 'm', uri: 'file:///existing',
            metadata: { source: 'worker' },
            extension: { artifact: 'existing' }
          },
          ts: 2
        } as never)
      },
      'federation.cancel': () => ({ cancelled: true })
    }
  })
  await server.start()
  const federation = new FederationManager()
  t.after(async () => {
    await federation.closeAll()
    await server.stop()
  })

  await federation.connectPeer({ url: `ws://127.0.0.1:${server.wsPort}`, token })
  const peer = federation.resolvePeer('test')
  assert.ok(peer)
  const events: WorkerEvent[] = []
  const { handle } = await federation.dispatchOnPeer(peer, {
    runId: 'run',
    taskId: 'task',
    dispatchId: 'dispatch',
    executorKind: 'test',
    workspace: {
      id: 'ws', name: 'ws', domain: 'test', nodeId: 'local',
      rootPath: '/tmp/truss-validation', metadata: {}, createdAt: '', updatedAt: ''
    },
    input: {},
    upstreamArtifacts: []
  }, (event) => events.push(event))

  const deadline = performance.now() + 1000
  while (events.length < 2) {
    if (performance.now() >= deadline) throw new Error('Timed out waiting for peer dispatch artifacts')
    await delay(5)
  }
  type ArtifactEvent = {
    type: string
    extension?: unknown
    artifact?: { metadata: Record<string, unknown>; extension?: unknown }
  }
  const [missing, existing] = events as unknown as [ArtifactEvent, ArtifactEvent]
  assert.equal(missing.type, 'artifact')
  assert.deepEqual(missing.extension, { chunk: 'keep' })
  assert.deepEqual(missing.artifact?.metadata, {})
  assert.deepEqual(missing.artifact?.extension, { artifact: 'keep' })
  assert.equal(existing.type, 'artifact')
  assert.deepEqual(existing.artifact?.metadata, { source: 'worker' })
  assert.deepEqual(existing.artifact?.extension, { artifact: 'existing' })
  assert.notEqual(missing.artifact?.metadata, existing.artifact?.metadata)
  missing.artifact!.metadata.changed = true
  assert.deepEqual(existing.artifact?.metadata, { source: 'worker' })
  await handle.cancel()
})
