import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { createConnection, type Socket } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TrussRpcClient, TrussRpcError, TrussRpcServer, type RpcHandlerMap } from '@truss/transport'
import { TrussRuntime } from './index.js'

function task(id = 'a') {
  return { id, executorKind: 'test.worker', dependsOn: [], input: {}, maxRetries: 0 }
}

function registerCounter(runtime: TrussRuntime, starts: string[]): void {
  runtime.registerExecutor({
    kind: 'test.worker',
    async start({ dispatchId, runId }) {
      starts.push(runId)
      return { dispatchId, async cancel() {} }
    }
  })
}

function workspace(runtime: TrussRuntime, rootPath: string) {
  return runtime.store.createWorkspace({
    name: 'submission', domain: 'test', nodeId: runtime.identity.nodeId, rootPath, metadata: {}
  })
}

async function waitFor(check: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('Timed out waiting for condition')
    await delay(5)
  }
}

function tempDir(t: TestContext, prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  return dir
}

async function sendWithoutReading(socketPath: string, frame: unknown): Promise<Socket> {
  return await new Promise((resolve, reject) => {
    const socket = createConnection(socketPath)
    socket.once('error', reject)
    socket.once('connect', () => {
      socket.write(`${JSON.stringify(frame)}\n`, (error) => {
        if (error) reject(error)
        else resolve(socket)
      })
    })
  })
}

function createdEvents(runtime: TrussRuntime, runId: string): number {
  return runtime.store.listEvents({ runId }).filter(({ event }) => event.type === 'run.created').length
}

test('run.submit replays after a lost response across reconnects', { timeout: 5000 }, async (t) => {
  const dataDir = tempDir(t, 'truss-lost-')
  const runtime = new TrussRuntime({ name: 'lost', dataDir })
  t.after(() => runtime.close())
  const starts: string[] = []
  registerCounter(runtime, starts)
  const socketPath = join(dataDir, 'rpc.sock')
  await runtime.listen({ token: 'token-a', socketPath })
  const ws = workspace(runtime, dataDir)
  const params = {
    submissionKey: 'lost-key',
    workspaceId: ws.id,
    title: 'Lost response',
    metadata: { nested: { b: 2, a: 1 } },
    tasks: [task()]
  }

  const socket = await sendWithoutReading(socketPath, {
    kind: 'request', id: 'lost', token: 'token-a', method: 'run.submit', params
  })
  await waitFor(() => runtime.store.listRuns().length === 1 && starts.length === 1)
  const original = runtime.store.listRuns()[0]!
  const closed = once(socket, 'close')
  socket.destroy()
  await closed

  const endpoint = `unix://${socketPath}`
  const client = new TrussRpcClient({ endpoint, token: 'token-a' })
  const replayed = await client.call('run.submit', params)
  assert.equal(replayed.id, original.id)
  await client.close()

  const reconnected = new TrussRpcClient({ endpoint, token: 'token-a' })
  const replayedAgain = await reconnected.call('run.submit', params)
  assert.equal(replayedAgain.id, original.id)
  await reconnected.close()

  assert.equal(runtime.store.listRuns().length, 1)
  assert.equal(starts.length, 1)
  assert.equal(createdEvents(runtime, original.id), 1)
})

test('restart replay keeps the original run ID without restarting uncertain work', { timeout: 8000 }, async (t) => {
  const dataDir = tempDir(t, 'truss-restart-')
  const socketPath = join(dataDir, 'rpc.sock')
  const starts: string[] = []
  const open = () => {
    const runtime = new TrussRuntime({ name: 'restart', dataDir })
    registerCounter(runtime, starts)
    return runtime
  }
  let runtime = open()
  t.after(() => runtime.close())
  await runtime.listen({ token: 'restart-token', socketPath })
  const ws = workspace(runtime, dataDir)
  const params = {
    submissionKey: 'restart-key',
    workspaceId: ws.id,
    metadata: {},
    tasks: [task()]
  }

  const socket = await sendWithoutReading(socketPath, {
    kind: 'request', id: 'restart', token: 'restart-token', method: 'run.submit', params
  })
  await waitFor(() => runtime.store.listRuns().length === 1 && starts.length === 1)
  const original = runtime.store.listRuns()[0]!
  await runtime.close()
  socket.destroy()

  runtime = open()
  await runtime.listen({ token: 'restart-token', socketPath })
  const client = new TrussRpcClient({ endpoint: `unix://${socketPath}`, token: 'restart-token' })
  try {
    const replayed = await client.call('run.submit', params)
    assert.equal(replayed.id, original.id)
    assert.equal(replayed.status, 'failed')
    assert.equal(starts.length, 1)
    assert.equal(runtime.store.listRuns().length, 1)
    assert.equal(createdEvents(runtime, original.id), 1)
  } finally {
    await client.close()
  }
})

test('concurrent same-key submissions return one run with one start and creation event', { timeout: 5000 }, async (t) => {
  const runtime = new TrussRuntime({ name: 'concurrent' })
  const starts: string[] = []
  registerCounter(runtime, starts)
  const server = await runtime.listen({ token: 'token-a', ws: { host: '127.0.0.1', port: 0 } })
  const ws = workspace(runtime, tmpdir())
  const params = {
    submissionKey: 'concurrent-key',
    workspaceId: ws.id,
    metadata: {},
    tasks: [task()]
  }
  const endpoint = `ws://127.0.0.1:${server.wsPort}`
  const clients = Array.from({ length: 4 }, () => new TrussRpcClient({ endpoint, token: 'token-a' }))
  t.after(async () => {
    await Promise.all(clients.map((client) => client.close()))
    await runtime.close()
  })

  const results = await Promise.all(clients.map((client) => client.call('run.submit', params)))
  assert.equal(new Set(results.map((run) => run.id)).size, 1)
  assert.equal(results[0]!.id, results[3]!.id)
  await waitFor(() => starts.length === 1)
  assert.equal(runtime.store.listRuns().length, 1)
  assert.equal(createdEvents(runtime, results[0]!.id), 1)
})

test('changed parameters conflict while equivalent canonical params replay', { timeout: 5000 }, async (t) => {
  const runtime = new TrussRuntime({ name: 'conflict' })
  t.after(() => runtime.close())
  const starts: string[] = []
  registerCounter(runtime, starts)
  const server = await runtime.listen({ token: 'token-a', ws: { host: '127.0.0.1', port: 0 } })
  const ws = workspace(runtime, tmpdir())
  const params = {
    submissionKey: 'conflict-key',
    workspaceId: ws.id,
    title: 'Same request',
    metadata: { a: 1, nested: { x: 1, y: 2 } },
    tasks: [task()]
  }
  const endpoint = `ws://127.0.0.1:${server.wsPort}`
  const client = new TrussRpcClient({ endpoint, token: 'token-a' })
  try {
    const original = await client.call('run.submit', params)
    const reordered = await client.call('run.submit', {
      ...params, metadata: { nested: { y: 2, x: 1 }, a: 1 }
    })
    assert.equal(reordered.id, original.id)
    await assert.rejects(
      client.call('run.submit', { ...params, title: 'Changed request' }),
      (error: unknown) => error instanceof TrussRpcError && error.code === 'CONFLICT'
    )
    await assert.rejects(
      client.call('run.submit', { ...params, tasks: [{ ...task(), input: { changed: true } }] }),
      (error: unknown) => error instanceof TrussRpcError && error.code === 'CONFLICT'
    )
    assert.equal(runtime.store.listRuns().length, 1)
    assert.equal(starts.length, 1)
    assert.equal(createdEvents(runtime, original.id), 1)
  } finally {
    await client.close()
  }
})

test('nested __proto__ own keys conflict on change or removal and replay on reorder', { timeout: 5000 }, async (t) => {
  const runtime = new TrussRuntime({ name: 'proto-conflict' })
  t.after(() => runtime.close())
  const starts: string[] = []
  registerCounter(runtime, starts)
  const server = await runtime.listen({ token: 'token-a', ws: { host: '127.0.0.1', port: 0 } })
  const ws = workspace(runtime, tmpdir())
  const input = JSON.parse('{"obj":{"keep":true,"__proto__":{"x":1}}}') as Record<string, unknown>
  const base = {
    submissionKey: 'proto-key',
    workspaceId: ws.id,
    metadata: {},
    tasks: [{ ...task(), input }]
  }
  const endpoint = `ws://127.0.0.1:${server.wsPort}`
  const client = new TrussRpcClient({ endpoint, token: 'token-a' })
  try {
    const original = await client.call('run.submit', base)
    const reorderedInput = JSON.parse('{"obj":{"__proto__":{"x":1},"keep":true}}') as Record<string, unknown>
    const replayed = await client.call('run.submit', {
      ...base,
      tasks: [{ ...task(), input: reorderedInput }]
    })
    assert.equal(replayed.id, original.id)
    const changedInput = JSON.parse('{"obj":{"keep":true,"__proto__":{"x":2}}}') as Record<string, unknown>
    await assert.rejects(
      client.call('run.submit', { ...base, tasks: [{ ...task(), input: changedInput }] }),
      (error: unknown) => error instanceof TrussRpcError && error.code === 'CONFLICT'
    )
    const removedInput = JSON.parse('{"obj":{"keep":true}}') as Record<string, unknown>
    await assert.rejects(
      client.call('run.submit', { ...base, tasks: [{ ...task(), input: removedInput }] }),
      (error: unknown) => error instanceof TrussRpcError && error.code === 'CONFLICT'
    )
    assert.equal(runtime.store.listRuns().length, 1)
    assert.equal(starts.length, 1)
    assert.equal(createdEvents(runtime, original.id), 1)
  } finally {
    await client.close()
  }
})

test('caller scopes isolate keys and persist only credential digests', { timeout: 5000 }, async (t) => {
  const dataDir = tempDir(t, 'truss-scope-')
  const runtime = new TrussRuntime({ name: 'scope', dataDir })
  t.after(() => runtime.close())
  const starts: string[] = []
  registerCounter(runtime, starts)
  const server = await runtime.listen({
    token: 'token-a',
    additionalTokens: ['token-b'],
    ws: { host: '127.0.0.1', port: 0 }
  })
  const ws = workspace(runtime, dataDir)
  const params = {
    submissionKey: 'shared-key',
    workspaceId: ws.id,
    metadata: {},
    tasks: [task()]
  }
  const endpoint = `ws://127.0.0.1:${server.wsPort}`
  const clientA = new TrussRpcClient({ endpoint, token: 'token-a' })
  const clientB = new TrussRpcClient({ endpoint, token: 'token-b' })
  try {
    const [runA, runB] = await Promise.all([
      clientA.call('run.submit', params),
      clientB.call('run.submit', params)
    ])
    assert.notEqual(runA.id, runB.id)
    assert.equal((await clientA.call('run.submit', params)).id, runA.id)
    assert.equal((await clientB.call('run.submit', params)).id, runB.id)
    await waitFor(() => starts.length === 2)
    assert.equal(runtime.store.listRuns().length, 2)
    assert.equal(createdEvents(runtime, runA.id), 1)
    assert.equal(createdEvents(runtime, runB.id), 1)
  } finally {
    await clientA.close()
    await clientB.close()
  }

  const db = new DatabaseSync(join(dataDir, 'truss.sqlite'))
  try {
    const rows = db.prepare(
      'SELECT caller_scope, submission_key, request_fingerprint FROM run_submissions ORDER BY caller_scope'
    ).all() as { caller_scope: string; submission_key: string; request_fingerprint: string }[]
    assert.equal(rows.length, 2)
    for (const row of rows) {
      assert.match(row.caller_scope, /^[0-9a-f]{64}$/)
      assert.match(row.request_fingerprint, /^[0-9a-f]{64}$/)
      assert.equal(row.submission_key, 'shared-key')
      assert(!row.caller_scope.includes('token-'))
    }
    assert.notEqual(rows[0]!.caller_scope, rows[1]!.caller_scope)
  } finally {
    db.close()
  }
})

test('ignored or aborted creation writes roll back everything and retry starts once', { timeout: 15000 }, async (t) => {
  const dataDir = tempDir(t, 'truss-rollback-')
  const runtime = new TrussRuntime({ name: 'rollback', dataDir })
  t.after(() => runtime.close())
  const starts: string[] = []
  registerCounter(runtime, starts)
  const server = await runtime.listen({ token: 'token-a', ws: { host: '127.0.0.1', port: 0 } })
  const ws = workspace(runtime, dataDir)
  const db = new DatabaseSync(join(dataDir, 'truss.sqlite'))
  t.after(() => db.close())
  let published = 0
  const unsubscribe = runtime.store.onEvent(() => {
    published++
  })
  t.after(() => unsubscribe())
  const client = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    token: 'token-a'
  })
  t.after(() => client.close())
  const count = (table: string) =>
    Number((db.prepare(`SELECT COUNT(*) AS count FROM ${table}`).get() as { count: number }).count)
  const snapshot = () => [count('runs'), count('tasks'), count('run_submissions'), count('events')]

  const targets = [
    { name: 'run', table: 'runs', when: '' },
    { name: 'task', table: 'tasks', when: "WHEN NEW.task_id = 'a' " },
    { name: 'submission', table: 'run_submissions', when: '' },
    { name: 'event', table: 'events', when: "WHEN json_extract(NEW.payload_json, '$.type') = 'run.created' " }
  ] as const
  for (const target of targets) {
    for (const mode of ['IGNORE', 'ABORT'] as const) {
      const failure = `${target.name} ${mode}`
      const params = {
        submissionKey: `rollback-${target.name}-${mode.toLowerCase()}`,
        workspaceId: ws.id,
        metadata: {},
        tasks: [task()]
      }
      const action = mode === 'IGNORE' ? 'SELECT RAISE(IGNORE)' : `SELECT RAISE(ABORT, 'injected ${target.name}')`
      db.exec(
        `CREATE TRIGGER fail_write BEFORE INSERT ON ${target.table} ${target.when}BEGIN ${action}; END`
      )
      const rowsBefore = snapshot()
      const startsBefore = starts.length
      const publishedBefore = published
      try {
        await assert.rejects(
          client.call('run.submit', params),
          (error: unknown) => error instanceof TrussRpcError && error.code === 'INTERNAL_ERROR',
          `${failure} must fail`
        )
        assert.deepEqual(snapshot(), rowsBefore, `${failure} must roll back all writes`)
        assert.equal(starts.length, startsBefore, `${failure} must not start work`)
        assert.equal(published, publishedBefore, `${failure} must not publish`)
      } finally {
        db.exec('DROP TRIGGER IF EXISTS fail_write')
      }
      const created = await client.call('run.submit', params)
      await waitFor(() => starts.length === startsBefore + 1)
      const replayed = await client.call('run.submit', params)
      assert.equal(replayed.id, created.id, `${failure} retry must replay`)
      assert.equal(starts.length, startsBefore + 1, `${failure} must start once`)
      assert.equal(createdEvents(runtime, created.id), 1, `${failure} must record one creation`)
    }
  }
})

test('version 1 stores migrate and keep legacy runs plus keyless run.create', { timeout: 5000 }, async (t) => {
  const dataDir = tempDir(t, 'truss-legacy-')
  const path = join(dataDir, 'truss.sqlite')
  const old = new DatabaseSync(path)
  old.exec(readFileSync(new URL('../fixtures/0.1.0.sql', import.meta.url), 'utf8'))
  old.exec('PRAGMA user_version = 1')
  old.close()

  const runtime = new TrussRuntime({ name: 'legacy', dataDir })
  t.after(() => runtime.close())
  assert.equal(runtime.store.getRun('r').status, 'succeeded')
  const migrated = new DatabaseSync(path)
  try {
    assert.equal(migrated.prepare('PRAGMA user_version').get()?.user_version, 2)
    assert.ok(migrated.prepare(
      "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'run_submissions'"
    ).get())
  } finally {
    migrated.close()
  }

  const starts: string[] = []
  registerCounter(runtime, starts)
  const server = await runtime.listen({ token: 'legacy-token', ws: { host: '127.0.0.1', port: 0 } })
  const ws = workspace(runtime, dataDir)
  const params = {
    workspaceId: ws.id,
    title: 'Keyless',
    metadata: {},
    tasks: [task()]
  }
  const client = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    token: 'legacy-token'
  })
  try {
    await assert.rejects(
      client.call('run.submit', { ...params, submissionKey: '' }),
      (error: unknown) => error instanceof TrussRpcError && error.code === 'INVALID_PARAMS'
    )
    const first = await client.call('run.create', params)
    const second = await client.call('run.create', params)
    assert.notEqual(first.id, second.id)
    const submitted = await client.call('run.submit', { ...params, submissionKey: 'legacy-key' })
    const replayed = await client.call('run.submit', { ...params, submissionKey: 'legacy-key' })
    assert.equal(replayed.id, submitted.id)
    await waitFor(() => starts.length === 3)
    assert.equal(createdEvents(runtime, first.id), 1)
    assert.equal(createdEvents(runtime, second.id), 1)
    assert.equal(createdEvents(runtime, submitted.id), 1)
  } finally {
    await client.close()
  }
})

test('legacy handler contexts still work and run.submit rejects missing scope', { timeout: 5000 }, async (t) => {
  const runtime = new TrussRuntime({ name: 'handler-context' })
  t.after(() => runtime.close())
  const starts: string[] = []
  registerCounter(runtime, starts)
  const ws = workspace(runtime, tmpdir())
  const handlers: RpcHandlerMap = runtime.createRpcHandlers()
  const legacy = { signal: new AbortController().signal, connectionId: 'legacy' }
  const info = await handlers['node.info']?.({}, legacy)
  assert.equal(info?.nodeId, runtime.identity.nodeId)

  const params = {
    submissionKey: 'missing-scope-key',
    workspaceId: ws.id,
    metadata: {},
    tasks: [task()]
  }
  const isUnauthorized = (error: unknown) =>
    error instanceof TrussRpcError && error.code === 'UNAUTHORIZED'
  await assert.rejects(async () => await handlers['run.submit']!(params, legacy), isUnauthorized)
  await assert.rejects(
    async () => await handlers['run.submit']!(params, { ...legacy, callerScope: '' }),
    isUnauthorized
  )
  assert.equal(runtime.store.listRuns().length, 0)
  assert.equal(runtime.store.listEvents({}).length, 0)
  assert.equal(starts.length, 0)
})

test('legacy servers reject run.submit instead of creating a normal run', { timeout: 5000 }, async (t) => {
  let legacyCreates = 0
  const legacy = new TrussRpcServer({
    token: 'legacy-token',
    ws: { host: '127.0.0.1', port: 0 },
    handlers: {
      'run.create': () => {
        legacyCreates++
        throw new Error('Legacy server must not receive keyed submission as run.create')
      }
    }
  })
  await legacy.start()
  const client = new TrussRpcClient({
    endpoint: `ws://127.0.0.1:${legacy.wsPort}`,
    token: 'legacy-token'
  })
  try {
    await assert.rejects(
      client.call('run.submit', {
        submissionKey: 'old-server-key',
        workspaceId: 'ws',
        metadata: {},
        tasks: [task()]
      }),
      (error: unknown) => error instanceof TrussRpcError && error.code === 'METHOD_NOT_FOUND'
    )
    assert.equal(legacyCreates, 0)
  } finally {
    await client.close()
    await legacy.stop()
  }
})
