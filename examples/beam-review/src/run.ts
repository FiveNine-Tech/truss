import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve, sep } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { TrussRpcError } from '@truss/sdk'
import type { Artifact, RunRecord, RuntimeEventEnvelope } from '@truss/protocol'
import { BeamClient } from './client.js'
import {
  serializePartsList,
  sha256Hex,
  validatePartsPayload,
  type PartsListPayload
} from './domain.js'

const fixturePath = fileURLToPath(new URL('../fixtures/parts-list.csv', import.meta.url))
const malformedFixturePath = fileURLToPath(new URL('../fixtures/malformed.csv', import.meta.url))
const safeLimitFixturePath = fileURLToPath(new URL('../fixtures/safe-limit.csv', import.meta.url))
const overflowCsvFixturePath = fileURLToPath(new URL('../fixtures/overflow-csv.csv', import.meta.url))
const hostEntry = fileURLToPath(new URL('./host.js', import.meta.url))

interface HostReady {
  status: 'ready'
  nodeId: string
  name: string
  fingerprint: string
  wsUrl: string
  tokenFile?: string
  capabilities: string[]
  executors: string[]
}

interface HostProcess {
  child: ReturnType<typeof spawn>
  ready: HostReady
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>
  stderr: () => string
  stdout: () => string
}

interface HostShutdownStatus {
  status: string
  activeHandles: number
  started: number
}

interface StartRecord {
  kind: string
  taskId: string
  dispatchId: string
  ts: number
}

type ScenarioName =
  | 'happy'
  | 'reject'
  | 'cancel'
  | 'malformed'
  | 'limit'
  | 'overflow-csv'
  | 'revision-overflow'

interface ScenarioReceipt {
  kind: 'beam.parts-review.receipt'
  version: 1
  scenario: ScenarioName
  runId: string
  terminalStatus: 'succeeded' | 'failed' | 'cancelled'
  taskStatuses: { validate: string; export: string }
  attempts: { validate: number; export: number }
  validateStarts: number
  exportStarts: number
  activeHandles: number
  challenge: string | null
}

const RECEIPT_KIND = 'beam.parts-review.receipt' as const
const ALL_SCENARIOS: readonly ScenarioName[] = [
  'happy',
  'reject',
  'cancel',
  'malformed',
  'limit',
  'overflow-csv',
  'revision-overflow'
]

function startHost(dataDir: string, token: string): Promise<HostProcess> {
  const child = spawn(
    process.execPath,
    [
      hostEntry,
      '--data-dir',
      dataDir,
      '--host',
      '127.0.0.1',
      '--port',
      '0'
    ],
    { env: { ...process.env, TRUSS_TOKEN: token }, stdio: ['ignore', 'pipe', 'pipe'] }
  )
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolveExit) => {
    child.once('close', (code, signal) => resolveExit({ code, signal }))
  })
  let stderr = ''
  child.stderr?.setEncoding('utf8')
  child.stderr?.on('data', (chunk: string) => {
    stderr += chunk
  })
  child.stdout?.setEncoding('utf8')

  return new Promise<HostProcess>((resolveReady, rejectReady) => {
    let buffer = ''
    let stdout = ''
    let settled = false
    const timer = setTimeout(() => {
      if (settled) return
      settled = true
      child.kill('SIGKILL')
      rejectReady(new Error(`Beam host startup timed out. stderr: ${stderr}`))
    }, 5_000)
    child.stdout?.on('data', (chunk: string) => {
      stdout += chunk
      buffer += chunk
      const lines = buffer.split('\n')
      buffer = lines.pop() ?? ''
      for (const line of lines) {
        if (settled || !line.trim()) continue
        try {
          const message = JSON.parse(line) as HostReady
          if (message.status !== 'ready') throw new Error('Host did not report readiness')
          settled = true
          clearTimeout(timer)
          resolveReady({ child, ready: message, exited, stderr: () => stderr, stdout: () => stdout })
        } catch (error) {
          settled = true
          clearTimeout(timer)
          child.kill('SIGKILL')
          rejectReady(
            new Error(
              `Invalid Beam host readiness line: ${error instanceof Error ? error.message : String(error)}`
            )
          )
        }
      }
    })
    child.once('error', (error) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      rejectReady(error)
    })
    child.once('close', (code, signal) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      rejectReady(
        new Error(`Beam host exited before ready: code=${code} signal=${signal} stderr: ${stderr}`)
      )
    })
  })
}

function assertBeamHost(host: HostProcess, token: string, expected?: HostReady): void {
  assert.equal(host.ready.status, 'ready')
  assert.equal(Object.hasOwn(host.ready, 'token'), false, 'Beam host readiness must not expose the auth token')
  assert.equal(Object.hasOwn(host.ready, 'tokenFile'), false, 'Explicit token must not write a handoff file')
  assert.equal(host.stdout().includes(token) || host.stderr().includes(token), false, 'Beam host output must not include the auth token')
  assert.match(host.ready.wsUrl, /^ws:\/\/127\.0\.0\.1:[1-9]\d*$/)
  assert.deepEqual(host.ready.executors, ['beam.export', 'beam.validate'])
  assert(host.ready.executors.every((kind) => !kind.startsWith('mock.')))
  if (expected) {
    assert.equal(host.ready.nodeId, expected.nodeId)
    assert.equal(host.ready.fingerprint, expected.fingerprint)
  }
}

async function stopHost(host: HostProcess, dataDir: string, label: string): Promise<HostShutdownStatus> {
  if (host.child.exitCode === null && host.child.signalCode === null) {
    host.child.kill('SIGTERM')
  }
  const force = setTimeout(() => {
    if (host.child.exitCode === null && host.child.signalCode === null) host.child.kill('SIGKILL')
  }, 5_000)
  const result = await host.exited.finally(() => clearTimeout(force))
  assert.equal(result.code, 0, `${label} host did not exit cleanly. stderr: ${host.stderr()}`)
  const status = JSON.parse(
    readFileSync(join(dataDir, 'beam-host-status.json'), 'utf8')
  ) as HostShutdownStatus
  assert.equal(status.status, 'stopped')
  assert.equal(status.activeHandles, 0, `${label} host left active handles`)
  return status
}

async function killHost(host: HostProcess | undefined): Promise<void> {
  if (!host || (host.child.exitCode !== null || host.child.signalCode !== null)) return
  host.child.kill('SIGKILL')
  await host.exited.catch(() => {})
}

interface Waiter {
  predicate: (event: RuntimeEventEnvelope) => boolean
  resolve: (event: RuntimeEventEnvelope) => void
  reject: (error: Error) => void
  timer: NodeJS.Timeout
}

class RunEvents {
  readonly events: RuntimeEventEnvelope[] = []
  cursor = 0
  readonly done: Promise<void>
  private readonly controller = new AbortController()
  private waiters: Waiter[] = []
  private stopPredicate?: (event: RuntimeEventEnvelope) => boolean

  constructor(private readonly client: BeamClient, runId: string, afterSeq: number) {
    this.cursor = afterSeq
    this.done = (async () => {
      try {
        for await (const envelope of client.events(runId, afterSeq, this.controller.signal)) {
          this.events.push(envelope)
          if (envelope.seq > this.cursor) this.cursor = envelope.seq
          this.notify(envelope)
          if (this.stopPredicate?.(envelope)) {
            this.controller.abort()
            break
          }
        }
      } catch (error) {
        if (!this.controller.signal.aborted) throw error
      } finally {
        const waiters = this.waiters
        this.waiters = []
        for (const waiter of waiters) {
          clearTimeout(waiter.timer)
          waiter.reject(new Error('Event stream ended'))
        }
      }
    })()
    void this.done.catch(() => {})
  }

  stopAt(predicate: (event: RuntimeEventEnvelope) => boolean): void {
    this.stopPredicate = predicate
  }

  waitFor(predicate: (event: RuntimeEventEnvelope) => boolean, timeoutMs = 5_000): Promise<RuntimeEventEnvelope> {
    const existing = this.events.find(predicate)
    if (existing) return Promise.resolve(existing)
    return new Promise<RuntimeEventEnvelope>((resolveWaiter, rejectWaiter) => {
      const timer = setTimeout(() => {
        this.waiters = this.waiters.filter((waiter) => waiter.timer !== timer)
        rejectWaiter(new Error('Timed out waiting for a matching runtime event'))
      }, timeoutMs)
      this.waiters.push({
        predicate,
        resolve: (event) => {
          clearTimeout(timer)
          resolveWaiter(event)
        },
        reject: rejectWaiter,
        timer
      })
    })
  }

  async stop(): Promise<void> {
    if (!this.controller.signal.aborted) this.controller.abort()
    await this.done
  }

  private notify(envelope: RuntimeEventEnvelope): void {
    const remaining: Waiter[] = []
    for (const waiter of this.waiters) {
      if (waiter.predicate(envelope)) {
        waiter.resolve(envelope)
      } else {
        remaining.push(waiter)
      }
    }
    this.waiters = remaining
  }
}

async function replayRunEvents(
  client: BeamClient,
  runId: string,
  lastSeq: number
): Promise<RuntimeEventEnvelope[]> {
  if (lastSeq <= 0) return []
  const events: RuntimeEventEnvelope[] = []
  const controller = new AbortController()
  try {
    for await (const envelope of client.events(runId, 0, controller.signal)) {
      events.push(envelope)
      if (envelope.seq >= lastSeq) {
        controller.abort()
        break
      }
    }
  } catch (error) {
    if (!controller.signal.aborted) throw error
  }
  return events
}

async function verifyEventLog(
  client: BeamClient,
  runId: string,
  collected: readonly RuntimeEventEnvelope[]
): Promise<RuntimeEventEnvelope[]> {
  assert(collected.length > 0, 'Expected collected runtime events')
  const seqs = collected.map((envelope) => envelope.seq)
  assert.equal(new Set(seqs).size, seqs.length, 'Event stream contained duplicate sequence numbers')
  for (let index = 1; index < seqs.length; index += 1) {
    assert(seqs[index]! > seqs[index - 1]!, 'Event sequence numbers must increase')
  }
  const full = await replayRunEvents(client, runId, seqs[seqs.length - 1]!)
  assert.deepEqual(full, collected, 'Replayed run events differ from the observed stream')
  return full
}

function readArtifactBytes(
  workspaceDir: string,
  artifact: Artifact
): { bytes: Buffer; path: string; json: PartsListPayload } {
  assert.equal(artifact.mimeType, 'application/json')
  assert(artifact.uri.startsWith('file:'), `Expected file URI, got ${artifact.uri}`)
  const path = resolve(fileURLToPath(artifact.uri))
  assert(path.startsWith(`${resolve(workspaceDir)}${sep}`), 'Artifact file escaped the workspace')
  const bytes = readFileSync(path)
  assert.equal(artifact.sizeBytes, bytes.byteLength, 'Artifact byte count does not match its file')
  assert.equal(artifact.sha256, sha256Hex(bytes), 'Artifact SHA-256 does not match its file')
  assert.equal(statSync(path).mode & 0o222, 0, 'Immutable artifact file must not be writable')
  const parsed = validatePartsPayload(JSON.parse(bytes.toString('utf8')))
  assert.equal(
    bytes.equals(Buffer.from(serializePartsList(parsed), 'utf8')),
    true,
    'Artifact bytes must use the canonical JSON encoding'
  )
  return { bytes, path, json: parsed }
}

function readStarts(workspaceDir: string): StartRecord[] {
  const path = join(workspaceDir, '.beam', 'starts.jsonl')
  if (!existsSync(path)) return []
  const text = readFileSync(path, 'utf8').trim()
  if (!text) return []
  return text.split('\n').map((line) => JSON.parse(line) as StartRecord)
}

function countStarts(workspaceDir: string, taskId: string): number {
  return readStarts(workspaceDir).filter((record) => record.taskId === taskId).length
}

function buildReceipt(
  scenario: ScenarioName,
  runId: string,
  finalRun: RunRecord,
  workspaceDir: string,
  activeHandles: number,
  challenge: string | null
): ScenarioReceipt {
  assert.equal(finalRun.id, runId)
  if (finalRun.status === 'running') throw new Error('Final run is still running')
  assert.equal(finalRun.tasks.length, 2)
  const validate = finalRun.tasks.find((task) => task.taskId === 'validate')
  const exporter = finalRun.tasks.find((task) => task.taskId === 'export')
  if (!validate || !exporter) throw new Error('Final run is missing a Beam task')
  return {
    kind: RECEIPT_KIND,
    version: 1,
    scenario,
    runId: finalRun.id,
    terminalStatus: finalRun.status,
    taskStatuses: { validate: validate.status, export: exporter.status },
    attempts: { validate: validate.attempts, export: exporter.attempts },
    validateStarts: countStarts(workspaceDir, 'validate'),
    exportStarts: countStarts(workspaceDir, 'export'),
    activeHandles,
    challenge
  }
}

function expectedPartsList(pivotQuantity: number): PartsListPayload {
  return {
    schema: 'beam.parts-list.v1',
    parts: [
      { part: 'A-100', description: 'Base plate', material: 'Aluminum 6061-T6', quantity: 2 },
      { part: 'A-200', description: 'Clevis bracket', material: 'Steel 1018', quantity: 4 },
      { part: 'A-300', description: 'Pivot pin', material: 'Stainless 304', quantity: pivotQuantity },
      { part: 'A-400', description: 'Retaining ring', material: 'Spring steel', quantity: 8 }
    ],
    totalQuantity: 2 + 4 + pivotQuantity + 8
  }
}

function expectedSafeLimitPayload(): PartsListPayload {
  return {
    schema: 'beam.parts-list.v1',
    parts: [
      { part: 'A-100', description: 'Base plate', material: 'Aluminum 6061-T6', quantity: 9007199254740000 },
      { part: 'A-200', description: 'Clevis bracket', material: 'Steel 1018', quantity: 900 },
      { part: 'A-300', description: 'Pivot pin', material: 'Stainless 304', quantity: 90 },
      { part: 'A-400', description: 'Retaining ring', material: 'Spring steel', quantity: 1 }
    ],
    totalQuantity: Number.MAX_SAFE_INTEGER
  }
}

function artifactByTask(artifacts: readonly Artifact[], taskId: string): Artifact[] {
  return artifacts.filter((artifact) => artifact.taskId === taskId)
}

async function waitForCondition<T>(
  label: string,
  check: () => Promise<T | undefined>,
  timeoutMs = 5_000
): Promise<T> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const value = await check()
    if (value !== undefined) return value
    await delay(20)
  }
  throw new Error(`Timed out waiting for ${label}`)
}

async function createWorkspaceDir(root: string, fixture: string): Promise<string> {
  const workspaceDir = join(root, 'workspace')
  mkdirSync(workspaceDir, { recursive: true })
  writeFileSync(join(workspaceDir, 'parts-list.csv'), readFileSync(fixture))
  return workspaceDir
}

function makeTempRoot(): string {
  const root = mkdtempSync(join(realpathSync(tmpdir()), 'beam-run-'))
  return root
}

async function happyPath(challenge: string | null): Promise<ScenarioReceipt> {
  const root = makeTempRoot()
  const workspaceDir = await createWorkspaceDir(root, fixturePath)
  const dataDir = join(root, 'data')
  const token = `beam-${Math.random().toString(36).slice(2)}-${Date.now()}`
  let host1: HostProcess | undefined
  let host2: HostProcess | undefined
  let finalRun: RunRecord | undefined
  let activeHandles = 0
  try {
    host1 = await startHost(dataDir, token)
    assertBeamHost(host1, token)
    let runId = ''
    let gate1Id: string
    let gate2Id: string
    let v1: Artifact
    let v2: Artifact
    let v1Annotation: Awaited<ReturnType<BeamClient['annotatePart']>>
    let firstEvents: RuntimeEventEnvelope[]
    let resumeCursor: number

    {
      const client = await BeamClient.connect({ endpoint: host1.ready.wsUrl, token })
      try {
        const info = await client.nodeInfo()
        assert.equal(info.nodeId, host1.ready.nodeId)
        assert.equal(info.protocolVersion, 1)
        assert.deepEqual(info.executors, ['beam.export', 'beam.validate'])
        const workspace = await client.createWorkspace(workspaceDir)
        const run = await client.submitPartsList(workspace.id, 'parts-list.csv')
        runId = run.id
        const events = new RunEvents(client, runId, 0)
        const firstGateEvent = await events.waitFor(
          (envelope) =>
            envelope.event.type === 'gate.opened' &&
            envelope.event.gate.taskId === 'validate' &&
            envelope.event.gate.phase === 'after'
        )
        assert.equal(firstGateEvent.event.type, 'gate.opened')
        const openGates = await client.openGates(runId)
        assert.equal(openGates.length, 1)
        gate1Id = openGates[0]!.id
        assert.equal(openGates[0]!.id, firstGateEvent.event.type === 'gate.opened' ? firstGateEvent.event.gate.id : '')

        const artifacts = await client.listArtifacts(runId)
        const validateArtifacts = artifactByTask(artifacts, 'validate')
        assert.equal(validateArtifacts.length, 1)
        v1 = validateArtifacts[0]!
        const v1Data = readArtifactBytes(workspaceDir, v1)
        assert.deepEqual(v1Data.json, expectedPartsList(4))
        assert.equal(v1Data.json.parts.length, 4)
        assert.equal(v1Data.json.totalQuantity, 18)
        assert.equal(v1Data.path.includes(v1.dispatchId), true)
        assert.equal(countStarts(workspaceDir, 'export'), 0)

        v1Annotation = await client.annotatePart(v1.id, 'A-300', 'Increase the pivot pin quantity to 6')
        assert.equal(v1Annotation.artifactId, v1.id)

        events.stopAt(
          (envelope) =>
            envelope.event.type === 'gate.resolved' && envelope.event.gate.id === gate1Id
        )
        const resolved = await client.reviseGate(gate1Id, 'part A-300 quantity=6')
        assert.equal(resolved.status, 'revised')
        await events.done
        assert.equal(events.events.at(-1)?.event.type, 'gate.resolved')
        resumeCursor = events.cursor
        firstEvents = [...events.events]
      } finally {
        await client.close()
      }

      const observer = await BeamClient.connect({ endpoint: host1.ready.wsUrl, token })
      try {
        gate2Id = await waitForCondition('the second review gate', async () => {
          const openGates = await observer.openGates(runId)
          const validateArtifacts = artifactByTask(await observer.listArtifacts(runId), 'validate')
          const validateTask = await observer.task(runId, 'validate')
          if (
            openGates.length === 1 &&
            openGates[0]!.id !== gate1Id &&
            validateArtifacts.length === 2 &&
            validateTask.status === 'review_gate'
          ) {
            return openGates[0]!.id
          }
          return undefined
        })
      } finally {
        await observer.close()
      }
    }

    activeHandles += (await stopHost(host1, dataDir, 'first')).activeHandles

    host2 = await startHost(dataDir, token)
    assertBeamHost(host2, token, host1.ready)

    {
      const client = await BeamClient.connect({ endpoint: host2.ready.wsUrl, token })
      try {
        const events = new RunEvents(client, runId, resumeCursor)
        await events.waitFor(
          (envelope) =>
            envelope.event.type === 'gate.opened' && envelope.event.gate.id === gate2Id
        )

        const openGates = await client.openGates(runId)
        assert.equal(openGates.length, 1, 'Expected exactly one actionable gate after restart')
        assert.equal(openGates[0]!.id, gate2Id)
        assert.equal(openGates[0]!.status, 'open')

        const artifacts = await client.listArtifacts(runId)
        const validateArtifacts = artifactByTask(artifacts, 'validate')
        assert.equal(validateArtifacts.length, 2)
        assert.equal(new Set(validateArtifacts.map((artifact) => artifact.id)).size, 2)
        v2 = validateArtifacts.find((artifact) => artifact.id !== v1!.id)!
        assert.ok(v2)
        assert.notEqual(v2.id, v1!.id)
        assert.notEqual(v2.dispatchId, v1!.dispatchId)

        const v1AfterRestart = await client.getArtifact(v1!.id)
        assert.equal(v1AfterRestart.annotations.length, 1)
        assert.deepEqual(v1AfterRestart.annotations[0], v1Annotation!)
        assert.equal(readArtifactBytes(workspaceDir, v1AfterRestart.artifact).json.totalQuantity, 18)

        const v2Data = readArtifactBytes(workspaceDir, v2)
        assert.deepEqual(v2Data.json, expectedPartsList(6))
        assert.equal(v2Data.json.totalQuantity, 20)
        assert.notEqual(v2Data.path, readArtifactBytes(workspaceDir, v1!).path)
        assert.equal(countStarts(workspaceDir, 'export'), 0)

        events.stopAt(
          (envelope) =>
            envelope.event.type === 'run.status' && envelope.event.status === 'succeeded'
        )
        const approved = await client.approveGate(gate2Id, 'Approved corrected parts list')
        assert.equal(approved.status, 'approved')
        await events.done

        const currentRun = await client.run(runId)
        finalRun = currentRun
        assert.equal(currentRun.status, 'succeeded')
        assert.deepEqual(
          currentRun.tasks.map((task) => [task.taskId, task.status, task.attempts]),
          [
            ['validate', 'succeeded', 2],
            ['export', 'succeeded', 1]
          ]
        )

        const starts = readStarts(workspaceDir)
        assert.equal(starts.filter((record) => record.taskId === 'validate').length, 2)
        assert.equal(starts.filter((record) => record.taskId === 'export').length, 1)

        const finalArtifacts = await client.listArtifacts(runId)
        const finalValidated = artifactByTask(finalArtifacts, 'validate')
        const exports = artifactByTask(finalArtifacts, 'export')
        assert.equal(finalValidated.length, 2)
        assert.equal(exports.length, 1)
        const exported = exports[0]!
        assert.equal(exported.kind, 'beam.parts-export')
        assert.equal(exported.parentArtifactId, v2.id)
        assert.equal(exported.metadata.approvedArtifactId, v2.id)
        assert.notEqual(exported.metadata.approvedArtifactId, v1!.id)

        const expectedBytes = Buffer.from(serializePartsList(expectedPartsList(6)), 'utf8')
        const expectedDigest = sha256Hex(expectedBytes)
        const exportedData = readArtifactBytes(workspaceDir, exported)
        assert.deepEqual(exportedData.bytes, expectedBytes, 'Exported bytes differ from the approved 20-unit JSON')
        assert.equal(exportedData.json.totalQuantity, 20)
        assert.equal(exportedData.json.parts.length, 4)
        assert.equal(exported.sha256, expectedDigest)
        assert.equal(exported.sha256, v2.sha256)
        assert.notEqual(exported.sha256, v1!.sha256)

        const exportTask = await client.task(runId, 'export')
        assert.equal(exportTask.output && typeof exportTask.output === 'object', true)
        assert.equal((exportTask.output as Record<string, unknown>).approvedArtifactId, v2.id)
        assert.equal((exportTask.output as Record<string, unknown>).approvedDispatchId, v2.dispatchId)
        assert.equal((exportTask.output as Record<string, unknown>).totalQuantity, 20)

        const oldDraft = await client.getArtifact(v1!.id)
        assert.deepEqual(oldDraft.annotations, [v1Annotation!])
        assert.equal(readArtifactBytes(workspaceDir, oldDraft.artifact).json.totalQuantity, 18)

        const combined = [...firstEvents!, ...events.events]
        const fullEvents = await verifyEventLog(client, runId, combined)
        assert.equal(
          fullEvents.some(
            (envelope) =>
              envelope.event.type === 'artifact.annotated' &&
              envelope.event.annotation.id === v1Annotation!.id
          ),
          true
        )
        assert.equal(
          fullEvents.filter(
            (envelope) =>
              envelope.event.type === 'artifact.created' &&
              envelope.event.artifact.taskId === 'export'
          ).length,
          1
        )
      } finally {
        await client.close()
      }
    }

    activeHandles += (await stopHost(host2, dataDir, 'restarted')).activeHandles
    if (!finalRun) throw new Error('Happy path did not read the final run')
    assert.match(runId, /^run_/)
    return buildReceipt('happy', runId, finalRun, workspaceDir, activeHandles, challenge)
  } finally {
    await killHost(host2)
    await killHost(host1)
    rmSync(root, { recursive: true, force: true })
  }
}

async function rejectionPath(challenge: string | null): Promise<ScenarioReceipt> {
  const root = makeTempRoot()
  const workspaceDir = await createWorkspaceDir(root, fixturePath)
  const dataDir = join(root, 'data')
  const token = `beam-reject-${Date.now()}`
  let host: HostProcess | undefined
  let finalRun: RunRecord | undefined
  let rejectionRunId = ''
  try {
    host = await startHost(dataDir, token)
    assertBeamHost(host, token)
    const client = await BeamClient.connect({ endpoint: host.ready.wsUrl, token })
    try {
      const workspace = await client.createWorkspace(workspaceDir)
      const run = await client.submitPartsList(workspace.id, 'parts-list.csv')
      const events = new RunEvents(client, run.id, 0)
      const gateEvent = await events.waitFor(
        (envelope) =>
          envelope.event.type === 'gate.opened' &&
          envelope.event.gate.taskId === 'validate'
      )
      assert.equal(gateEvent.event.type, 'gate.opened')
      const gateId = gateEvent.event.type === 'gate.opened' ? gateEvent.event.gate.id : ''
      assert.equal(countStarts(workspaceDir, 'export'), 0)
      events.stopAt(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'failed'
      )
      const rejected = await client.rejectGate(gateId, 'Reject this parts list')
      assert.equal(rejected.status, 'rejected')
      await events.done
      const currentRun = await client.run(run.id)
      finalRun = currentRun
      assert.equal(currentRun.status, 'failed')
      assert.deepEqual(
        currentRun.tasks.map((task) => [task.taskId, task.status, task.attempts]),
        [
          ['validate', 'failed', 1],
          ['export', 'cancelled', 0]
        ]
      )
      assert.equal(countStarts(workspaceDir, 'export'), 0)
      assert.equal(artifactByTask(await client.listArtifacts(run.id), 'export').length, 0)
      await verifyEventLog(client, run.id, events.events)
      assert.match(run.id, /^run_/)
      rejectionRunId = run.id
    } finally {
      await client.close()
    }
    const shutdown = await stopHost(host, dataDir, 'rejection')
    if (!finalRun) throw new Error('Rejection path did not read the final run')
    return buildReceipt('reject', rejectionRunId, finalRun, workspaceDir, shutdown.activeHandles, challenge)
  } finally {
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

async function cancellationPath(challenge: string | null): Promise<ScenarioReceipt> {
  const root = makeTempRoot()
  const workspaceDir = await createWorkspaceDir(root, fixturePath)
  const dataDir = join(root, 'data')
  const token = `beam-cancel-${Date.now()}`
  let host: HostProcess | undefined
  let finalRun: RunRecord | undefined
  let cancellationRunId = ''
  try {
    host = await startHost(dataDir, token)
    assertBeamHost(host, token)
    const client = await BeamClient.connect({ endpoint: host.ready.wsUrl, token })
    try {
      const workspace = await client.createWorkspace(workspaceDir)
      const run = await client.submitPartsList(workspace.id, 'parts-list.csv')
      const events = new RunEvents(client, run.id, 0)
      const gateEvent = await events.waitFor(
        (envelope) =>
          envelope.event.type === 'gate.opened' &&
          envelope.event.gate.taskId === 'validate'
      )
      assert.equal(gateEvent.event.type, 'gate.opened')
      const gateId = gateEvent.event.type === 'gate.opened' ? gateEvent.event.gate.id : ''
      assert.equal(countStarts(workspaceDir, 'export'), 0)
      events.stopAt(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'cancelled'
      )
      const cancelled = await client.cancelRun(run.id, 'Reviewer cancelled the run')
      assert.equal(cancelled.status, 'cancelled')
      await events.done
      let conflict: unknown
      try {
        await client.approveGate(gateId, 'Late approval')
      } catch (error) {
        conflict = error
      }
      assert(conflict instanceof TrussRpcError)
      assert.equal(conflict.code, 'CONFLICT')
      const currentRun = await client.run(run.id)
      finalRun = currentRun
      assert.equal(currentRun.status, 'cancelled')
      assert.deepEqual(
        currentRun.tasks.map((task) => [task.taskId, task.status, task.attempts]),
        [
          ['validate', 'cancelled', 1],
          ['export', 'cancelled', 0]
        ]
      )
      assert.equal(countStarts(workspaceDir, 'export'), 0)
      assert.equal(artifactByTask(await client.listArtifacts(run.id), 'export').length, 0)
      await verifyEventLog(client, run.id, events.events)
      assert.match(run.id, /^run_/)
      cancellationRunId = run.id
    } finally {
      await client.close()
    }
    const shutdown = await stopHost(host, dataDir, 'cancellation')
    if (!finalRun) throw new Error('Cancellation path did not read the final run')
    return buildReceipt('cancel', cancellationRunId, finalRun, workspaceDir, shutdown.activeHandles, challenge)
  } finally {
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

async function malformedPath(challenge: string | null): Promise<ScenarioReceipt> {
  const root = makeTempRoot()
  const workspaceDir = await createWorkspaceDir(root, malformedFixturePath)
  const dataDir = join(root, 'data')
  const token = `beam-malformed-${Date.now()}`
  let host: HostProcess | undefined
  let finalRun: RunRecord | undefined
  let malformedRunId = ''
  try {
    host = await startHost(dataDir, token)
    assertBeamHost(host, token)
    const client = await BeamClient.connect({ endpoint: host.ready.wsUrl, token })
    try {
      const workspace = await client.createWorkspace(workspaceDir)
      const run = await client.submitPartsList(workspace.id, 'parts-list.csv')
      const events = new RunEvents(client, run.id, 0)
      events.stopAt(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'failed'
      )
      await events.waitFor(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'failed'
      )
      await events.done
      const currentRun = await client.run(run.id)
      finalRun = currentRun
      assert.equal(currentRun.status, 'failed')
      assert.deepEqual(
        currentRun.tasks.map((task) => [task.taskId, task.status, task.attempts]),
        [
          ['validate', 'failed', 1],
          ['export', 'cancelled', 0]
        ]
      )
      assert.match(currentRun.tasks[0]!.error ?? '', /INVALID_PARTS_CSV/)
      assert.equal(countStarts(workspaceDir, 'export'), 0)
      assert.equal(countStarts(workspaceDir, 'validate'), 1)
      assert.equal((await client.listArtifacts(run.id)).length, 0)
      assert.equal((await client.openGates(run.id)).length, 0)
      await verifyEventLog(client, run.id, events.events)
      assert.match(run.id, /^run_/)
      malformedRunId = run.id
    } finally {
      await client.close()
    }
    const shutdown = await stopHost(host, dataDir, 'malformed')
    if (!finalRun) throw new Error('Malformed path did not read the final run')
    return buildReceipt('malformed', malformedRunId, finalRun, workspaceDir, shutdown.activeHandles, challenge)
  } finally {
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

async function safeLimitPath(challenge: string | null): Promise<ScenarioReceipt> {
  const root = makeTempRoot()
  const workspaceDir = await createWorkspaceDir(root, safeLimitFixturePath)
  const dataDir = join(root, 'data')
  const token = `beam-limit-${Date.now()}`
  let host: HostProcess | undefined
  let finalRun: RunRecord | undefined
  let limitRunId = ''
  try {
    host = await startHost(dataDir, token)
    assertBeamHost(host, token)
    const client = await BeamClient.connect({ endpoint: host.ready.wsUrl, token })
    try {
      const workspace = await client.createWorkspace(workspaceDir)
      const run = await client.submitPartsList(workspace.id, 'parts-list.csv')
      const events = new RunEvents(client, run.id, 0)
      const gateEvent = await events.waitFor(
        (envelope) =>
          envelope.event.type === 'gate.opened' &&
          envelope.event.gate.taskId === 'validate' &&
          envelope.event.gate.phase === 'after'
      )
      assert.equal(gateEvent.event.type, 'gate.opened')
      const gateId = gateEvent.event.type === 'gate.opened' ? gateEvent.event.gate.id : ''
      const openGates = await client.openGates(run.id)
      assert.equal(openGates.length, 1)
      assert.equal(openGates[0]!.id, gateId)

      const artifacts = await client.listArtifacts(run.id)
      const validateArtifacts = artifactByTask(artifacts, 'validate')
      assert.equal(validateArtifacts.length, 1)
      const v1 = validateArtifacts[0]!
      const v1Data = readArtifactBytes(workspaceDir, v1)
      assert.deepEqual(v1Data.json, expectedSafeLimitPayload())
      assert.equal(v1Data.json.totalQuantity, Number.MAX_SAFE_INTEGER)
      assert.equal(countStarts(workspaceDir, 'export'), 0)

      events.stopAt(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'succeeded'
      )
      const approved = await client.approveGate(gateId, 'Approved exact safe-limit parts list')
      assert.equal(approved.status, 'approved')
      await events.done

      const currentRun = await client.run(run.id)
      finalRun = currentRun
      assert.equal(currentRun.status, 'succeeded')
      assert.deepEqual(
        currentRun.tasks.map((task) => [task.taskId, task.status, task.attempts]),
        [
          ['validate', 'succeeded', 1],
          ['export', 'succeeded', 1]
        ]
      )
      assert.equal(countStarts(workspaceDir, 'validate'), 1)
      assert.equal(countStarts(workspaceDir, 'export'), 1)

      const finalArtifacts = await client.listArtifacts(run.id)
      const exports = artifactByTask(finalArtifacts, 'export')
      assert.equal(exports.length, 1)
      const exported = exports[0]!
      assert.equal(exported.parentArtifactId, v1.id)
      assert.equal(exported.metadata.approvedArtifactId, v1.id)
      const expectedBytes = Buffer.from(serializePartsList(expectedSafeLimitPayload()), 'utf8')
      const exportedData = readArtifactBytes(workspaceDir, exported)
      assert.deepEqual(exportedData.bytes, expectedBytes)
      assert.equal(exportedData.json.totalQuantity, Number.MAX_SAFE_INTEGER)
      assert.equal(exported.sha256, sha256Hex(expectedBytes))
      await verifyEventLog(client, run.id, events.events)
      assert.match(run.id, /^run_/)
      limitRunId = run.id
    } finally {
      await client.close()
    }
    const shutdown = await stopHost(host, dataDir, 'safe-limit')
    if (!finalRun) throw new Error('Safe-limit path did not read the final run')
    return buildReceipt('limit', limitRunId, finalRun, workspaceDir, shutdown.activeHandles, challenge)
  } finally {
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

async function overflowCsvPath(challenge: string | null): Promise<ScenarioReceipt> {
  const root = makeTempRoot()
  const workspaceDir = await createWorkspaceDir(root, overflowCsvFixturePath)
  const dataDir = join(root, 'data')
  const token = `beam-overflow-${Date.now()}`
  let host: HostProcess | undefined
  let finalRun: RunRecord | undefined
  let overflowRunId = ''
  try {
    host = await startHost(dataDir, token)
    assertBeamHost(host, token)
    const client = await BeamClient.connect({ endpoint: host.ready.wsUrl, token })
    try {
      const workspace = await client.createWorkspace(workspaceDir)
      const run = await client.submitPartsList(workspace.id, 'parts-list.csv')
      const events = new RunEvents(client, run.id, 0)
      events.stopAt(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'failed'
      )
      await events.waitFor(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'failed'
      )
      await events.done
      const currentRun = await client.run(run.id)
      finalRun = currentRun
      assert.equal(currentRun.status, 'failed')
      assert.deepEqual(
        currentRun.tasks.map((task) => [task.taskId, task.status, task.attempts]),
        [
          ['validate', 'failed', 1],
          ['export', 'cancelled', 0]
        ]
      )
      assert.match(currentRun.tasks[0]!.error ?? '', /INVALID_PARTS_CSV/)
      assert.match(currentRun.tasks[0]!.error ?? '', /Number\.MAX_SAFE_INTEGER/)
      assert.equal(countStarts(workspaceDir, 'validate'), 1)
      assert.equal(countStarts(workspaceDir, 'export'), 0)
      assert.equal((await client.listArtifacts(run.id)).length, 0)
      assert.equal((await client.openGates(run.id)).length, 0)
      await verifyEventLog(client, run.id, events.events)
      assert.match(run.id, /^run_/)
      overflowRunId = run.id
    } finally {
      await client.close()
    }
    const shutdown = await stopHost(host, dataDir, 'overflow-csv')
    if (!finalRun) throw new Error('Overflow CSV path did not read the final run')
    return buildReceipt('overflow-csv', overflowRunId, finalRun, workspaceDir, shutdown.activeHandles, challenge)
  } finally {
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

async function revisionOverflowPath(challenge: string | null): Promise<ScenarioReceipt> {
  const root = makeTempRoot()
  const workspaceDir = await createWorkspaceDir(root, fixturePath)
  const dataDir = join(root, 'data')
  const token = `beam-revision-overflow-${Date.now()}`
  let host: HostProcess | undefined
  let finalRun: RunRecord | undefined
  let overflowRunId = ''
  try {
    host = await startHost(dataDir, token)
    assertBeamHost(host, token)
    const client = await BeamClient.connect({ endpoint: host.ready.wsUrl, token })
    try {
      const workspace = await client.createWorkspace(workspaceDir)
      const run = await client.submitPartsList(workspace.id, 'parts-list.csv')
      const events = new RunEvents(client, run.id, 0)
      const gateEvent = await events.waitFor(
        (envelope) =>
          envelope.event.type === 'gate.opened' &&
          envelope.event.gate.taskId === 'validate' &&
          envelope.event.gate.phase === 'after'
      )
      assert.equal(gateEvent.event.type, 'gate.opened')
      const gateId = gateEvent.event.type === 'gate.opened' ? gateEvent.event.gate.id : ''
      const before = artifactByTask(await client.listArtifacts(run.id), 'validate')
      assert.equal(before.length, 1)
      assert.equal(countStarts(workspaceDir, 'export'), 0)

      events.stopAt(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'failed'
      )
      const resolved = await client.reviseGate(
        gateId,
        `part A-300 quantity=${Number.MAX_SAFE_INTEGER}`
      )
      assert.equal(resolved.status, 'revised')
      await events.waitFor(
        (envelope) =>
          envelope.event.type === 'run.status' && envelope.event.status === 'failed'
      )
      await events.done

      const currentRun = await client.run(run.id)
      finalRun = currentRun
      assert.equal(currentRun.status, 'failed')
      assert.deepEqual(
        currentRun.tasks.map((task) => [task.taskId, task.status, task.attempts]),
        [
          ['validate', 'failed', 2],
          ['export', 'cancelled', 0]
        ]
      )
      assert.match(currentRun.tasks[0]!.error ?? '', /INVALID_REVISION/)
      assert.match(currentRun.tasks[0]!.error ?? '', /Number\.MAX_SAFE_INTEGER/)
      assert.equal(countStarts(workspaceDir, 'validate'), 2)
      assert.equal(countStarts(workspaceDir, 'export'), 0)
      const artifacts = await client.listArtifacts(run.id)
      assert.equal(artifactByTask(artifacts, 'validate').length, 1)
      assert.equal(artifactByTask(artifacts, 'export').length, 0)
      assert.equal((await client.openGates(run.id)).length, 0)
      await verifyEventLog(client, run.id, events.events)
      assert.match(run.id, /^run_/)
      overflowRunId = run.id
    } finally {
      await client.close()
    }
    const shutdown = await stopHost(host, dataDir, 'revision-overflow')
    if (!finalRun) throw new Error('Revision overflow path did not read the final run')
    return buildReceipt(
      'revision-overflow',
      overflowRunId,
      finalRun,
      workspaceDir,
      shutdown.activeHandles,
      challenge
    )
  } finally {
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

async function runScenarioPath(
  scenario: string,
  challenge: string | null
): Promise<ScenarioReceipt> {
  let receipt: ScenarioReceipt | undefined
  switch (scenario) {
    case 'happy':
      receipt = await happyPath(challenge)
      break
    case 'reject':
      receipt = await rejectionPath(challenge)
      break
    case 'cancel':
      receipt = await cancellationPath(challenge)
      break
    case 'malformed':
      receipt = await malformedPath(challenge)
      break
    case 'limit':
      receipt = await safeLimitPath(challenge)
      break
    case 'overflow-csv':
      receipt = await overflowCsvPath(challenge)
      break
    case 'revision-overflow':
      receipt = await revisionOverflowPath(challenge)
      break
    default:
      throw new Error(`Unknown scenario: ${scenario}`)
  }
  if (!receipt) throw new Error(`Scenario ${scenario} did not produce a receipt`)
  assert.equal(receipt.scenario, scenario)
  return receipt
}

const { values } = parseArgs({
  options: {
    scenario: { type: 'string', default: 'all' },
    challenge: { type: 'string' }
  }
})
const scenario = values.scenario ?? 'all'
const challenge = values.challenge ?? null
const selected: readonly string[] = scenario === 'all' ? ALL_SCENARIOS : [scenario]

for (const name of selected) {
  const receipt = await runScenarioPath(name, challenge)
  process.stdout.write(`${JSON.stringify(receipt)}\n`)
}
