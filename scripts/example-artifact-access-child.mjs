import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { createHash, randomBytes } from 'node:crypto'
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { TaskSpecSchema } from '@truss/protocol'
import { TrussRuntime } from '@truss/runtime'
import { createTrussClient } from '@truss/sdk'

const challenge = process.argv[2]
const example = process.argv[3]
assert.match(challenge, /^[0-9a-f]{24}$/)
assert(example === 'stage' || example === 'beam')

const workers = await import('./dist/workers.js')
const domain = await import('./dist/domain.js')
const plugin = example === 'stage' ? workers.createStagePlugin() : workers.createBeamPlugin()
const exportExecutor = example === 'stage' ? 'stage.export' : 'beam.export'
const artifactKind = example === 'stage' ? 'stage.shot-list' : 'beam.parts-list'
const stateDir = example === 'stage' ? '.stage' : '.beam'
const fixtureName = example === 'stage' ? 'shot-list.csv' : 'parts-list.csv'
const payload = example === 'stage'
  ? domain.buildShotListPayload(domain.parseShotListCsv(
      readFileSync(join(import.meta.dirname, 'fixtures', fixtureName), 'utf8')
    ))
  : domain.buildPartsPayload(domain.parsePartsCsv(
      readFileSync(join(import.meta.dirname, 'fixtures', fixtureName), 'utf8')
    ))
const payloadBytes = Buffer.from(
  example === 'stage' ? domain.serializeShotList(payload) : domain.serializePartsList(payload),
  'utf8'
)
const payloadSha256 = createHash('sha256').update(payloadBytes).digest('hex')

const expected = {
  'path-outside': ['INVALID_ARTIFACT_URI', 'Artifact URI escapes the workspace'],
  'symlink-final': ['INVALID_ARTIFACT_URI', 'Artifact URI escapes the workspace'],
  'symlink-parent': ['INVALID_ARTIFACT_URI', 'Artifact URI escapes the workspace'],
  directory: ['EXPORT_INTEGRITY', 'Approved artifact is not a regular file'],
  fifo: ['EXPORT_INTEGRITY', 'Approved artifact is not a regular file'],
  missing: ['EXPORT_INTEGRITY', 'Cannot read approved artifact: ENOENT'],
  'access-denied': ['EXPORT_INTEGRITY', 'Cannot read approved artifact: EACCES'],
  'length-mismatch': ['EXPORT_INTEGRITY', 'Approved artifact byte count'],
  'digest-mismatch': ['EXPORT_INTEGRITY', 'Approved artifact SHA-256 does not match its bytes']
}
const expectedCases = Object.keys(expected)
const expectedReceiptKind = `${example}.artifact-access.receipt`

async function waitFor(label, check, timeoutMs = 4_000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const value = await check()
    if (value !== undefined) return value
    await delay(10)
  }
  throw new Error(`Timed out waiting for ${label}`)
}

function artifactDraft(uriPath, overrides = {}) {
  return {
    kind: artifactKind,
    mimeType: 'application/json',
    uri: pathToFileURL(uriPath).href,
    sizeBytes: payloadBytes.byteLength,
    sha256: payloadSha256,
    metadata: {},
    ...overrides
  }
}

const cases = {
  'path-outside'({ workspaceDir, outsideFile }) {
    return { draft: artifactDraft(outsideFile) }
  },
  'symlink-final'({ workspaceDir, outsideFile }) {
    const link = join(workspaceDir, 'final-link.json')
    symlinkSync(outsideFile, link)
    assert.equal(statSync(link).isFile(), true)
    return { draft: artifactDraft(link) }
  },
  'symlink-parent'({ workspaceDir, outsideDir, outsideFile }) {
    const linkDir = join(workspaceDir, 'linked-dir')
    symlinkSync(outsideDir, linkDir, 'dir')
    const linkedFile = join(linkDir, 'outside.json')
    assert.equal(readFileSync(linkedFile).equals(payloadBytes), true)
    assert.equal(outsideFile, join(outsideDir, 'outside.json'))
    return { draft: artifactDraft(linkedFile) }
  },
  directory({ workspaceDir }) {
    const path = join(workspaceDir, 'artifact-dir')
    mkdirSync(path)
    return {
      draft: artifactDraft(path, {
        sizeBytes: 0,
        sha256: createHash('sha256').update(Buffer.alloc(0)).digest('hex')
      })
    }
  },
  fifo({ workspaceDir }) {
    const path = join(workspaceDir, 'artifact.fifo')
    execFileSync('mkfifo', [path], { stdio: 'ignore', timeout: 2_000 })
    assert.equal(statSync(path).isFIFO(), true)
    return { draft: artifactDraft(path) }
  },
  missing({ workspaceDir }) {
    return { draft: artifactDraft(join(workspaceDir, 'missing.json')) }
  },
  'access-denied'({ workspaceDir }) {
    assert.notEqual(process.getuid?.(), 0, 'Access-denied regression requires a non-root user')
    const path = join(workspaceDir, 'denied.json')
    writeFileSync(path, payloadBytes, { mode: 0o600 })
    chmodSync(path, 0)
    return {
      draft: artifactDraft(path),
      restore() {
        chmodSync(path, 0o600)
      }
    }
  },
  'length-mismatch'({ workspaceDir }) {
    const path = join(workspaceDir, 'length.json')
    writeFileSync(path, payloadBytes, { mode: 0o444 })
    return { draft: artifactDraft(path, { sizeBytes: payloadBytes.byteLength + 1 }) }
  },
  'digest-mismatch'({ workspaceDir }) {
    const path = join(workspaceDir, 'digest.json')
    writeFileSync(path, payloadBytes, { mode: 0o444 })
    const wrongSha = createHash('sha256')
      .update(Buffer.alloc(payloadBytes.byteLength, 0x20))
      .digest('hex')
    assert.notEqual(wrongSha, payloadSha256)
    return { draft: artifactDraft(path, { sha256: wrongSha }) }
  }
}

const craftedPlugin = {
  id: 'artifact-access.fixture-producer',
  version: '0.1.0',
  executors: [{
    kind: 'test.crafted',
    async start(ctx) {
      const controller = new AbortController()
      void (async () => {
        try {
          await new Promise((resolveImmediate) => setImmediate(resolveImmediate))
          if (ctx.signal.aborted) return
          ctx.emit({ type: 'artifact', artifact: ctx.input.artifact, ts: Date.now() })
          ctx.emit({ type: 'completed', summary: 'Crafted test artifact', output: {}, ts: Date.now() })
        } catch {
          // Cancelled externally.
        }
      })()
      return {
        dispatchId: ctx.dispatchId,
        async cancel() {
          controller.abort()
        }
      }
    }
  }]
}

const runRoot = mkdtempSync(join(realpathSync(tmpdir()), 'access-regression-'))
const token = randomBytes(24).toString('base64url')
let runtime
let client
let completed = false
try {
  runtime = new TrussRuntime({
    name: `access-${example}`,
    dataDir: join(runRoot, 'data'),
    plugins: [craftedPlugin, plugin]
  })
  const server = await runtime.listen({ token, ws: { host: '127.0.0.1', port: 0 } })
  client = await createTrussClient({
    endpoint: `ws://127.0.0.1:${server.wsPort}`,
    token,
    defaultTimeoutMs: 3_000
  })
  const checks = {}
  const executed = []
  for (const name of expectedCases) {
    const caseRoot = join(runRoot, 'cases', name)
    const workspaceDir = join(caseRoot, 'workspace')
    const outsideDir = join(caseRoot, 'outside')
    mkdirSync(workspaceDir, { recursive: true })
    mkdirSync(outsideDir, { recursive: true })
    const outsideFile = join(outsideDir, 'outside.json')
    writeFileSync(outsideFile, payloadBytes, { mode: 0o444 })
    let restore
    try {
      const prepared = cases[name]({ workspaceDir, outsideDir, outsideFile })
      restore = prepared.restore
      const workspace = await client.workspaces.create({
        name: `access-${example}-${name}`,
        domain: example,
        rootPath: workspaceDir,
        metadata: {}
      })
      const tasks = TaskSpecSchema.array().parse([
        {
          id: 'produce',
          executorKind: 'test.crafted',
          dependsOn: [],
          maxRetries: 0,
          input: { artifact: prepared.draft },
          gateAfter: { prompt: 'Approve the crafted artifact' }
        },
        {
          id: 'export',
          executorKind: exportExecutor,
          dependsOn: ['produce'],
          maxRetries: 0,
          input: {}
        }
      ])
      const run = await client.runs.create({
        workspaceId: workspace.id,
        title: `Artifact access regression ${name}`,
        tasks
      })
      const openGate = await waitFor(`gate for ${name}`, async () => {
        const { gates } = await client.gates.list({ runId: run.id, status: 'open' })
        return gates.length === 1 ? gates[0] : undefined
      })
      assert.equal(openGate.taskId, 'produce')
      const beforeList = (await client.artifacts.list({ runId: run.id })).artifacts
      assert.equal(beforeList.length, 1)
      const source = beforeList[0]
      assert.equal(source.taskId, 'produce')
      assert.equal(source.kind, prepared.draft.kind)
      assert.equal(source.uri, prepared.draft.uri)
      const beforeGet = await client.artifacts.get(source.id)
      assert.deepEqual(beforeGet.artifact, source)
      assert.deepEqual(beforeGet.annotations, [])

      const resolved = await client.gates.resolve({
        gateId: openGate.id,
        decision: 'approve',
        resolvedBy: 'artifact-access-test'
      })
      assert.equal(resolved.status, 'approved')

      const finalRun = await waitFor(`failed run for ${name}`, async () => {
        const current = await client.runs.get(run.id)
        return current.status === 'running' ? undefined : current
      })
      assert.equal(finalRun.status, 'failed')
      const produceTask = await client.tasks.get(run.id, 'produce')
      assert.equal(produceTask.status, 'succeeded')
      const exportTask = await client.tasks.get(run.id, 'export')
      assert.equal(exportTask.status, 'failed')
      assert.equal(exportTask.attempts, 1)
      const errorText = exportTask.error ?? ''
      const [expectedCode, expectedMessage] = expected[name]
      assert(errorText.startsWith(`${expectedCode}:`), `Unexpected error for ${name}: ${errorText}`)
      assert(errorText.includes(expectedMessage), `Unexpected error for ${name}: ${errorText}`)

      const afterList = (await client.artifacts.list({ runId: run.id })).artifacts
      const exportArtifacts = afterList.filter((artifact) => artifact.taskId === 'export')
      assert.equal(exportArtifacts.length, 0)
      assert.equal(afterList.some((artifact) => artifact.id === source.id), true)
      const afterGet = await client.artifacts.get(source.id)
      assert.deepEqual(afterGet.artifact, beforeGet.artifact)
      assert.deepEqual(afterGet.annotations, beforeGet.annotations)
      const exportsDir = join(workspaceDir, stateDir, 'exports')
      const exportFiles = existsSync(exportsDir) ? readdirSync(exportsDir) : []
      assert.deepEqual(exportFiles, [])

      checks[name] = {
        errorCode: expectedCode,
        exportTaskStatus: 'failed',
        exportArtifacts: exportArtifacts.length,
        exportFiles: exportFiles.length,
        sourceQueryable: true
      }
      executed.push(name)
    } finally {
      restore?.()
      rmSync(caseRoot, { recursive: true, force: true })
    }
  }
  assert.deepEqual(executed, expectedCases)
  assert.deepEqual(Object.keys(checks), expectedCases)
  const casesDir = join(runRoot, 'cases')
  assert.equal(existsSync(casesDir) ? readdirSync(casesDir).length : 0, 0)

  await client.close()
  client = undefined
  await runtime.close()
  runtime = undefined
  rmSync(runRoot, { recursive: true, force: true })
  assert.equal(existsSync(runRoot), false, 'Artifact access workspace cleanup failed')
  completed = true
  process.stdout.write(`${JSON.stringify({
    kind: expectedReceiptKind,
    version: 1,
    challenge,
    cases: executed,
    checks,
    count: executed.length,
    cleanup: true
  })}\n`)
} finally {
  if (client) await client.close().catch(() => {})
  if (runtime) await runtime.close().catch(() => {})
  if (!completed) rmSync(runRoot, { recursive: true, force: true })
}
