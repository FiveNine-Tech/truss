import {
  appendFileSync,
  closeSync,
  constants,
  fstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  realpathSync,
  statSync,
  writeFileSync
} from 'node:fs'
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import type {
  ArtifactDraft,
  TrussPlugin,
  WorkerExecutor,
  WorkerHandle,
  WorkerLaunchContext
} from '@truss/protocol'
import {
  applyRevision,
  buildShotListPayload,
  parseRevisionFeedback,
  STAGE_EXPORT_EXECUTOR,
  STAGE_NORMALIZE_EXECUTOR,
  parseShotListCsv,
  serializeShotList,
  sha256Hex,
  validateShotListPayload
} from './domain.js'

interface WorkResult {
  artifact: ArtifactDraft
  summary: string
  output: Record<string, unknown>
}

export interface StagePlugin extends TrussPlugin {
  activeHandleCount(): number
  startedCount(): number
}

class StageError extends Error {
  readonly code: string

  constructor(code: string, message: string) {
    super(message)
    this.name = 'StageError'
    this.code = code
  }
}

function resolveInsideWorkspace(rootPath: string, relativePath: string): string {
  if (!relativePath || isAbsolute(relativePath)) {
    throw new StageError('INVALID_PATH', `Expected a relative workspace path: ${relativePath}`)
  }
  const root = resolve(rootPath)
  const full = resolve(root, relativePath)
  const rel = relative(root, full)
  if (!rel || rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel)) {
    throw new StageError('INVALID_PATH', `Path escapes the workspace: ${relativePath}`)
  }
  return full
}

function resolveFileUriInsideWorkspace(rootPath: string, uri: string): string {
  let url: URL
  try {
    url = new URL(uri)
  } catch {
    throw new StageError('INVALID_ARTIFACT_URI', `Artifact URI is not a URL: ${uri}`)
  }
  if (url.protocol !== 'file:') {
    throw new StageError('INVALID_ARTIFACT_URI', `Artifact URI must be a file URL: ${uri}`)
  }
  const root = resolve(rootPath)
  const full = resolve(fileURLToPath(url))
  const rel = relative(root, full)
  if (!rel || rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel)) {
    throw new StageError('INVALID_ARTIFACT_URI', `Artifact URI escapes the workspace: ${uri}`)
  }
  return full
}

function readApprovedArtifactFile(rootPath: string, uri: string): Buffer {
  const lexicalPath = resolveFileUriInsideWorkspace(rootPath, uri)
  let descriptor: number | undefined
  try {
    const resolvedRoot = realpathSync(resolve(rootPath))
    const resolvedPath = realpathSync(lexicalPath)
    const rel = relative(resolvedRoot, resolvedPath)
    if (!rel || rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel)) {
      throw new StageError('INVALID_ARTIFACT_URI', `Artifact URI escapes the workspace: ${uri}`)
    }
    const checked = statSync(resolvedPath)
    if (!checked.isFile()) {
      throw new StageError('EXPORT_INTEGRITY', 'Approved artifact is not a regular file')
    }
    const flags = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0)
    descriptor = openSync(resolvedPath, flags)
    const opened = fstatSync(descriptor)
    if (!opened.isFile() || opened.dev !== checked.dev || opened.ino !== checked.ino) {
      throw new StageError('EXPORT_INTEGRITY', 'Approved artifact changed while it was checked')
    }
    return readFileSync(descriptor)
  } catch (error) {
    if (error instanceof StageError) throw error
    throw new StageError(
      'EXPORT_INTEGRITY',
      `Cannot read approved artifact: ${error instanceof Error ? error.message : String(error)}`
    )
  } finally {
    if (descriptor !== undefined) closeSync(descriptor)
  }
}

function writeImmutable(rootPath: string, relativePath: string, bytes: Buffer): string {
  const target = resolveInsideWorkspace(rootPath, relativePath)
  mkdirSync(dirname(target), { recursive: true })
  writeFileSync(target, bytes, { flag: 'wx', mode: 0o444 })
  return target
}

function appendStartRecord(ctx: WorkerLaunchContext, kind: string): void {
  const stateDir = join(resolve(ctx.workspace.rootPath), '.stage')
  mkdirSync(stateDir, { recursive: true })
  appendFileSync(
    join(stateDir, 'starts.jsonl'),
    `${JSON.stringify({
      kind,
      taskId: ctx.taskId,
      dispatchId: ctx.dispatchId,
      ts: Date.now()
    })}\n`,
    'utf8'
  )
}

function normalizeShotList(ctx: WorkerLaunchContext): WorkResult {
  const csvPath = ctx.input.csvPath
  if (typeof csvPath !== 'string' || !csvPath) {
    throw new StageError('INVALID_INPUT', 'stage.normalize requires a string csvPath input')
  }
  const sourcePath = resolveInsideWorkspace(ctx.workspace.rootPath, csvPath)
  let raw: string
  try {
    raw = readFileSync(sourcePath, 'utf8')
  } catch (error) {
    throw new StageError(
      'CSV_READ_FAILED',
      `Cannot read CSV at ${csvPath}: ${error instanceof Error ? error.message : String(error)}`
    )
  }
  let shots
  try {
    shots = parseShotListCsv(raw)
  } catch (error) {
    throw new StageError('INVALID_CSV', error instanceof Error ? error.message : String(error))
  }

  let revised = false
  const feedback = ctx.input._revisionFeedback
  if (feedback !== undefined) {
    if (typeof feedback !== 'string') {
      throw new StageError('INVALID_REVISION', 'Revision feedback must be a string')
    }
    try {
      shots = applyRevision(shots, parseRevisionFeedback(feedback))
    } catch (error) {
      throw new StageError('INVALID_REVISION', error instanceof Error ? error.message : String(error))
    }
    revised = true
  }

  const payload = buildShotListPayload(shots)
  const bytes = Buffer.from(serializeShotList(payload), 'utf8')
  const sha256 = sha256Hex(bytes)
  const file = writeImmutable(
    ctx.workspace.rootPath,
    join('.stage', 'artifacts', 'normalize', `${ctx.dispatchId}.json`),
    bytes
  )
  return {
    artifact: {
      kind: 'stage.shot-list',
      mimeType: 'application/json',
      uri: pathToFileURL(file).href,
      sizeBytes: bytes.byteLength,
      sha256,
      metadata: {
        schema: payload.schema,
        rowCount: payload.shots.length,
        totalDurationMs: payload.totalDurationMs,
        revised,
        sourceCsvSha256: sha256Hex(Buffer.from(raw, 'utf8'))
      }
    },
    summary: `Normalized ${payload.shots.length} shots (${payload.totalDurationMs} ms)`,
    output: {
      rowCount: payload.shots.length,
      totalDurationMs: payload.totalDurationMs,
      sha256,
      revised
    }
  }
}

function exportShotList(ctx: WorkerLaunchContext): WorkResult {
  if (ctx.upstreamArtifacts.length !== 1) {
    throw new StageError(
      'EXPORT_UPSTREAM',
      `stage.export requires exactly one approved upstream artifact, got ${ctx.upstreamArtifacts.length}`
    )
  }
  const upstream = ctx.upstreamArtifacts[0]!
  if (upstream.kind !== 'stage.shot-list' || upstream.mimeType !== 'application/json') {
    throw new StageError(
      'EXPORT_UPSTREAM',
      `Unexpected approved upstream artifact kind ${upstream.kind} (${upstream.mimeType})`
    )
  }
  if (!upstream.sha256 || upstream.sizeBytes === undefined) {
    throw new StageError('EXPORT_INTEGRITY', 'Approved upstream artifact lacks size or SHA-256')
  }
  const bytes = readApprovedArtifactFile(ctx.workspace.rootPath, upstream.uri)
  if (bytes.byteLength !== upstream.sizeBytes) {
    throw new StageError(
      'EXPORT_INTEGRITY',
      `Approved artifact byte count ${bytes.byteLength} does not match ${upstream.sizeBytes}`
    )
  }
  const digest = sha256Hex(bytes)
  if (digest !== upstream.sha256) {
    throw new StageError('EXPORT_INTEGRITY', 'Approved artifact SHA-256 does not match its bytes')
  }
  let payload
  try {
    payload = validateShotListPayload(JSON.parse(bytes.toString('utf8')))
  } catch (error) {
    throw new StageError(
      'EXPORT_INTEGRITY',
      `Approved artifact JSON is invalid: ${error instanceof Error ? error.message : String(error)}`
    )
  }

  const file = writeImmutable(
    ctx.workspace.rootPath,
    join('.stage', 'exports', `${ctx.dispatchId}.json`),
    bytes
  )
  return {
    artifact: {
      kind: 'stage.export',
      mimeType: 'application/json',
      uri: pathToFileURL(file).href,
      sizeBytes: bytes.byteLength,
      sha256: digest,
      parentArtifactId: upstream.id,
      metadata: {
        approvedArtifactId: upstream.id,
        approvedDispatchId: upstream.dispatchId,
        rowCount: payload.shots.length,
        totalDurationMs: payload.totalDurationMs
      }
    },
    summary: `Exported approved shot list (${payload.totalDurationMs} ms)`,
    output: {
      approvedArtifactId: upstream.id,
      approvedDispatchId: upstream.dispatchId,
      rowCount: payload.shots.length,
      totalDurationMs: payload.totalDurationMs,
      sha256: digest
    }
  }
}

export function createStagePlugin(): StagePlugin {
  const active = new Map<string, { kind: string }>()
  let started = 0

  function launch(
    ctx: WorkerLaunchContext,
    kind: string,
    work: (ctx: WorkerLaunchContext) => WorkResult
  ): WorkerHandle {
    const controller = new AbortController()
    const signal = AbortSignal.any([ctx.signal, controller.signal])
    active.set(ctx.dispatchId, { kind })
    started += 1
    try {
      appendStartRecord(ctx, kind)
    } catch (error) {
      active.delete(ctx.dispatchId)
      throw error
    }
    const handle: WorkerHandle = {
      dispatchId: ctx.dispatchId,
      async cancel() {
        controller.abort()
        active.delete(ctx.dispatchId)
      }
    }
    void (async () => {
      try {
        await new Promise<void>((resolveImmediate) => setImmediate(resolveImmediate))
        if (signal.aborted) return
        const result = work(ctx)
        if (signal.aborted) return
        ctx.emit({ type: 'artifact', artifact: result.artifact, ts: Date.now() })
        ctx.emit({ type: 'completed', summary: result.summary, output: result.output, ts: Date.now() })
      } catch (error) {
        if (signal.aborted) return
        ctx.emit({
          type: 'failed',
          code: error instanceof StageError ? error.code : 'STAGE_FAILED',
          message: error instanceof Error ? error.message : String(error),
          retryable: false,
          ts: Date.now()
        })
      } finally {
        active.delete(ctx.dispatchId)
      }
    })()
    return handle
  }

  const normalize: WorkerExecutor = {
    kind: STAGE_NORMALIZE_EXECUTOR,
    async start(ctx) {
      return launch(ctx, STAGE_NORMALIZE_EXECUTOR, normalizeShotList)
    }
  }
  const exporter: WorkerExecutor = {
    kind: STAGE_EXPORT_EXECUTOR,
    async start(ctx) {
      return launch(ctx, STAGE_EXPORT_EXECUTOR, exportShotList)
    }
  }

  return {
    id: 'stage.shot-list-review',
    version: '0.1.0',
    executors: [normalize, exporter],
    activeHandleCount: () => active.size,
    startedCount: () => started
  }
}
