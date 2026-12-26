#!/usr/bin/env node
import assert from 'node:assert/strict'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { cpSync, existsSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve, sep } from 'node:path'
import { performance } from 'node:perf_hooks'
import { verifyExampleHostBootstrap } from './example-host-bootstrap.mjs'
import { verifyArtifactAccessRegressions } from './example-artifact-access.mjs'

const root = resolve(import.meta.dirname, '..')
const libraries = ['protocol', 'transport', 'orchestrator', 'runtime', 'sdk']
const build = { cwd: root, stdio: 'inherit', timeout: 180_000, killSignal: 'SIGKILL' }
const receiptKind = 'stage.shot-list-review.receipt'
const receiptKeys = [
  'activeHandles',
  'attempts',
  'challenge',
  'exportStarts',
  'kind',
  'normalizeStarts',
  'runId',
  'scenario',
  'taskStatuses',
  'terminalStatus',
  'version'
]
const expectedByScenario = {
  happy: {
    terminalStatus: 'succeeded',
    taskStatuses: { normalize: 'succeeded', export: 'succeeded' },
    attempts: { normalize: 2, export: 1 },
    normalizeStarts: 2,
    exportStarts: 1
  },
  reject: {
    terminalStatus: 'failed',
    taskStatuses: { normalize: 'failed', export: 'cancelled' },
    attempts: { normalize: 1, export: 0 },
    normalizeStarts: 1,
    exportStarts: 0
  },
  cancel: {
    terminalStatus: 'cancelled',
    taskStatuses: { normalize: 'cancelled', export: 'cancelled' },
    attempts: { normalize: 1, export: 0 },
    normalizeStarts: 1,
    exportStarts: 0
  },
  malformed: {
    terminalStatus: 'failed',
    taskStatuses: { normalize: 'failed', export: 'cancelled' },
    attempts: { normalize: 1, export: 0 },
    normalizeStarts: 1,
    exportStarts: 0
  }
}
const seenRunIds = new Set()

execFileSync('pnpm', ['clean'], build)
execFileSync('pnpm', ['build'], build)

const dir = mkdtempSync(join(realpathSync(tmpdir()), 'truss-stage-'))
const env = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir }
process.on('exit', () => {
  if (dir) rmSync(dir, { recursive: true, force: true })
})
process.on('SIGINT', () => process.exit(130))
process.on('SIGTERM', () => process.exit(143))

function cleanupInstallDir() {
  if (existsSync(dir)) rmSync(dir, { recursive: true, force: true })
}

function installArchives() {
  assert(!dir.startsWith(root + sep), 'Set TMPDIR outside the repository')
  for (const name of libraries) {
    execFileSync('pnpm', ['pack', '--pack-destination', dir], {
      ...build,
      cwd: join(root, 'packages', name),
      stdio: ['ignore', 'ignore', 'inherit']
    })
  }
  const archives = readdirSync(dir).filter((file) => file.endsWith('.tgz'))
  assert.equal(archives.length, libraries.length)

  writeFileSync(join(dir, '.npmrc'), '@truss:registry=http://127.0.0.1:1/\n')
  writeFileSync(join(dir, 'package.json'), '{"private":true,"type":"module"}\n')
  const tools = ['typescript', '@types/node'].map((name) => {
    const { version } = JSON.parse(readFileSync(join(root, 'node_modules', name, 'package.json'), 'utf8'))
    return `${name}@${version}`
  })
  execFileSync(
    'npm',
    [
      'install',
      '--ignore-scripts',
      '--no-audit',
      '--no-fund',
      '--no-update-notifier',
      '--fetch-retries=1',
      ...archives.map((file) => `./${file}`),
      ...tools
    ],
    { cwd: dir, env, stdio: 'inherit', timeout: 120_000, killSignal: 'SIGKILL' }
  )
  const lock = JSON.parse(readFileSync(join(dir, 'package-lock.json'), 'utf8'))
  const expected = libraries.map((name) => `node_modules/@truss/${name}`)
  const installed = Object.keys(lock.packages).filter((path) =>
    /(^|\/)node_modules\/@truss\/[^/]+$/.test(path)
  )
  assert.deepEqual(installed.sort(), expected.sort(), 'Expected only the five local library packages')
  for (const path of expected) {
    const entry = lock.packages[path]
    assert.equal(realpathSync(join(dir, path)), join(dir, path))
    assert(
      !entry.link && archives.some((file) => entry.resolved === `file:${file}`),
      `Expected local archive for ${path}`
    )
  }
}

function compileExample() {
  cpSync(join(root, 'examples/stage-review/src'), join(dir, 'src'), { recursive: true })
  cpSync(join(root, 'examples/stage-review/fixtures'), join(dir, 'fixtures'), { recursive: true })
  const sources = readdirSync(join(dir, 'src'))
    .filter((file) => file.endsWith('.ts'))
    .sort()
    .map((file) => join('src', file))

  const result = spawnSync(
    './node_modules/.bin/tsc',
    [
      '--strict',
      '--module',
      'NodeNext',
      '--target',
      'ES2023',
      '--types',
      'node',
      '--noEmitOnError',
      '--rootDir',
      'src',
      '--outDir',
      'dist',
      '--listFiles',
      ...sources
    ],
    { cwd: dir, env, timeout: 60_000, encoding: 'utf8', killSignal: 'SIGKILL' }
  )
  if (result.error) throw result.error
  if (result.status !== 0) {
    console.error(result.stdout ?? '')
    console.error(result.stderr ?? '')
    throw new Error('Installed TypeScript compilation failed')
  }
  const files = result.stdout
    .trim()
    .split(/\r?\n/)
    .filter(Boolean)
    .map((file) => realpathSync(resolve(dir, file)))
  for (const file of files) {
    assert(file.startsWith(dir + sep), `External TypeScript input: ${file}`)
    assert(/\.d\.[cm]?ts$/.test(file) || /\.ts$/.test(file), `Unexpected source input: ${file}`)
  }
  for (const name of libraries) {
    assert(
      files.includes(join(dir, 'node_modules/@truss', name, 'dist/index.d.ts')),
      `Missing installed declarations for @truss/${name}`
    )
  }

  const allowedClient = new Set(['@truss/sdk', '@truss/protocol'])
  for (const file of ['client.ts', 'run.ts']) {
    const source = readFileSync(join(dir, 'src', file), 'utf8')
    const imports = [...source.matchAll(/from\s+['"](@truss\/[^'"]+)['"]/g)].map((match) => match[1])
    assert(imports.length > 0, `${file} must import the public Truss packages`)
    for (const specifier of imports) {
      assert(allowedClient.has(specifier), `${file} imports non-public client package ${specifier}`)
    }
  }
  for (const file of readdirSync(join(dir, 'src')).filter((name) => name.endsWith('.ts'))) {
    const source = readFileSync(join(dir, 'src', file), 'utf8')
    assert(!source.includes('@truss/transport'), `${file} must not import @truss/transport`)
    assert(!source.includes('@truss/orchestrator'), `${file} must not import @truss/orchestrator`)
  }
  const hostSource = readFileSync(join(dir, 'src/host.ts'), 'utf8')
  assert(!hostSource.includes('createMockWorkersPlugin'), 'Trusted host must not register mock workers')
  assert(!hostSource.includes('--mock-workers'), 'Trusted host must not expose mock workers')
}

function runChild(command, args, timeoutMs) {
  return new Promise((resolveResult, rejectResult) => {
    const child = spawn(command, args, {
      cwd: dir,
      env,
      stdio: ['ignore', 'pipe', 'pipe'],
      detached: process.platform !== 'win32'
    })
    let stdout = ''
    let stderr = ''
    let timedOut = false
    child.stdout.setEncoding('utf8')
    child.stderr.setEncoding('utf8')
    child.stdout.on('data', (chunk) => {
      stdout += chunk
    })
    child.stderr.on('data', (chunk) => {
      stderr += chunk
    })
    const timer = setTimeout(() => {
      timedOut = true
      if (process.platform !== 'win32' && child.pid) {
        try {
          process.kill(-child.pid, 'SIGKILL')
        } catch {
          // The process already exited.
        }
      } else {
        child.kill('SIGKILL')
      }
    }, timeoutMs)
    child.once('error', (error) => {
      clearTimeout(timer)
      rejectResult(error)
    })
    child.once('close', (status, signal) => {
      clearTimeout(timer)
      if (process.platform !== 'win32' && child.pid) {
        try {
          process.kill(-child.pid, 'SIGKILL')
        } catch {
          // No orphan process group remains.
        }
      }
      resolveResult({ status, signal, stdout, stderr, timedOut })
    })
  })
}

function samePlainObject(actual, expected) {
  if (!actual || typeof actual !== 'object' || Array.isArray(actual)) return false
  const actualKeys = Object.keys(actual).sort()
  const expectedKeys = Object.keys(expected).sort()
  if (actualKeys.length !== expectedKeys.length) return false
  return expectedKeys.every((key, index) => actualKeys[index] === key && actual[key] === expected[key])
}

function validateReceipt(scenario, receipt, challenge, seen = seenRunIds) {
  if (!receipt || typeof receipt !== 'object' || Array.isArray(receipt)) {
    throw new Error(`Invalid receipt for ${scenario}: expected an object`)
  }
  if (Object.keys(receipt).sort().join(',') !== receiptKeys.join(',')) {
    throw new Error(`Invalid receipt fields for ${scenario}`)
  }
  if (receipt.kind !== receiptKind) throw new Error(`Invalid receipt kind for ${scenario}`)
  if (receipt.version !== 1) throw new Error(`Invalid receipt version for ${scenario}`)
  if (receipt.scenario !== scenario) {
    throw new Error(`Mismatched receipt scenario: expected ${scenario}, got ${receipt.scenario}`)
  }
  if (typeof receipt.runId !== 'string' || !/^run_[0-9a-f]{8}-[0-9a-f]{3}$/.test(receipt.runId)) {
    throw new Error(`Invalid receipt run ID for ${scenario}`)
  }
  if (receipt.challenge !== challenge) {
    throw new Error(`Mismatched receipt challenge for ${scenario}`)
  }
  const expected = expectedByScenario[scenario]
  if (!expected) throw new Error(`Unknown receipt scenario: ${scenario}`)
  if (receipt.terminalStatus !== expected.terminalStatus) {
    throw new Error(
      `Mismatched receipt terminal status for ${scenario}: expected ${expected.terminalStatus}, got ${receipt.terminalStatus}`
    )
  }
  if (!samePlainObject(receipt.taskStatuses, expected.taskStatuses)) {
    throw new Error(`Mismatched receipt task statuses for ${scenario}`)
  }
  if (!samePlainObject(receipt.attempts, expected.attempts)) {
    throw new Error(`Mismatched receipt attempts for ${scenario}`)
  }
  if (receipt.normalizeStarts !== expected.normalizeStarts) {
    throw new Error(`Mismatched receipt normalize start count for ${scenario}`)
  }
  if (receipt.exportStarts !== expected.exportStarts) {
    throw new Error(`Mismatched receipt export start count for ${scenario}`)
  }
  if (receipt.activeHandles !== 0) {
    throw new Error(`Invalid receipt active handle count for ${scenario}`)
  }
  if (seen.has(receipt.runId)) {
    throw new Error(`Duplicate receipt run ID: ${receipt.runId}`)
  }
  seen.add(receipt.runId)
  return receipt
}

function failureContext(result) {
  const lines = result.stderr.trim().split(/\r?\n/).filter(Boolean)
  if (lines.length === 0) return ''
  const marked = lines.find((line) => /^(AssertionError|Error|TypeError|RangeError)\b/.test(line))
  return `: ${marked ?? lines.at(-1)}`
}

function parseScenarioResult(scenario, result, challenge, seen = seenRunIds) {
  if (result.timedOut) {
    throw new Error(`Missing receipt for ${scenario}: timed out${failureContext(result)}`)
  }
  if (result.status !== 0) {
    throw new Error(
      `Missing receipt for ${scenario}: exit status ${result.status}${failureContext(result)}`
    )
  }
  const lines = result.stdout.split(/\r?\n/).filter((line) => line.trim().length > 0)
  if (lines.length === 0) throw new Error(`Missing receipt for ${scenario}`)
  if (lines.length > 1) {
    throw new Error(`Duplicate receipts for ${scenario}: expected 1 line, got ${lines.length}`)
  }
  let receipt
  try {
    receipt = JSON.parse(lines[0])
  } catch {
    throw new Error(`Invalid receipt JSON for ${scenario}`)
  }
  return validateReceipt(scenario, receipt, challenge, seen)
}

function assertScenarioCleanup() {
  const leftovers = readdirSync(dir).filter((name) => name.startsWith('stage-run-'))
  assert.deepEqual(leftovers, [], `Scenario temporary directories were not cleaned: ${leftovers.join(', ')}`)
}

async function runScenario(scenario, timeoutMs) {
  const challenge = randomBytes(12).toString('hex')
  const started = performance.now()
  const result = await runChild(
    process.execPath,
    ['dist/run.js', `--scenario=${scenario}`, `--challenge=${challenge}`],
    timeoutMs
  )
  const elapsed = performance.now() - started
  const receipt = parseScenarioResult(scenario, result, challenge)
  assertScenarioCleanup()
  return { receipt, elapsed, result }
}

function expectValidationFailure(label, check, pattern) {
  let caught
  try {
    check()
  } catch (error) {
    caught = error
  }
  assert(caught instanceof Error, `${label} must be rejected`)
  assert.match(caught.message, pattern, `${label}: ${caught.message}`)
}

async function expectMutantRejected(label, runner, scenario) {
  const challenge = randomBytes(12).toString('hex')
  const result = await runChild(
    process.execPath,
    [runner, `--scenario=${scenario}`, `--challenge=${challenge}`],
    10_000
  )
  let caught
  try {
    parseScenarioResult(scenario, result, challenge, new Set())
  } catch (error) {
    caught = error
  }
  assert(caught instanceof Error, `${label} mutation must be rejected`)
  assert.match(caught.message, /receipt/i, `${label}: ${caught.message}`)
  assertScenarioCleanup()
  return { result, error: caught }
}

async function regressionTests() {
  const validReceipt = {
    kind: receiptKind,
    version: 1,
    scenario: 'cancel',
    runId: 'run_01234567-89a',
    terminalStatus: 'cancelled',
    taskStatuses: { normalize: 'cancelled', export: 'cancelled' },
    attempts: { normalize: 1, export: 0 },
    normalizeStarts: 1,
    exportStarts: 0,
    activeHandles: 0,
    challenge: 'regression-challenge'
  }
  const output = (stdout, status = 0, timedOut = false) => ({
    status,
    signal: null,
    stdout,
    stderr: '',
    timedOut
  })
  const parse = (stdout, scenario = 'cancel', challenge = validReceipt.challenge, seen = new Set()) =>
    parseScenarioResult(scenario, output(stdout), challenge, seen)

  expectValidationFailure('missing receipt', () => parse(''), /Missing receipt/)
  expectValidationFailure(
    'duplicate receipt',
    () => parse(`${JSON.stringify(validReceipt)}\n${JSON.stringify(validReceipt)}\n`),
    /Duplicate receipt/
  )
  expectValidationFailure('invalid receipt', () => parse('not json\n'), /Invalid receipt JSON/)
  expectValidationFailure(
    'mismatched scenario receipt',
    () => parse(JSON.stringify(validReceipt), 'malformed'),
    /Mismatched receipt scenario/
  )
  expectValidationFailure(
    'mismatched terminal receipt',
    () => parse(JSON.stringify({ ...validReceipt, terminalStatus: 'failed' })),
    /Mismatched receipt terminal status/
  )
  expectValidationFailure(
    'mismatched attempts receipt',
    () => parse(JSON.stringify({ ...validReceipt, attempts: { normalize: 2, export: 0 } })),
    /Mismatched receipt attempts/
  )
  expectValidationFailure(
    'mismatched export start receipt',
    () => parse(JSON.stringify({ ...validReceipt, exportStarts: 1 })),
    /Mismatched receipt export start count/
  )
  expectValidationFailure(
    'mismatched challenge receipt',
    () => parse(JSON.stringify(validReceipt), 'cancel', 'other-challenge'),
    /Mismatched receipt challenge/
  )
  const seen = new Set()
  parse(JSON.stringify(validReceipt), 'cancel', validReceipt.challenge, seen)
  expectValidationFailure(
    'duplicate run ID receipt',
    () => parse(JSON.stringify(validReceipt), 'cancel', validReceipt.challenge, seen),
    /Duplicate receipt run ID/
  )

  const runSource = readFileSync(join(dir, 'dist/run.js'), 'utf8')
  const switchMarker = 'switch (scenario) {'
  assert(runSource.includes(switchMarker), 'Missing scenario switch in compiled runner')
  writeFileSync(
    join(dir, 'dist/mutant-early-exit.js'),
    runSource.replace(switchMarker, `process.exit(0);\n${switchMarker}`)
  )
  const earlyExit = await expectMutantRejected(
    'early exit',
    'dist/mutant-early-exit.js',
    'happy'
  )
  assert.equal(earlyExit.result.status, 0)
  assert.equal(earlyExit.result.timedOut, false)

  const cancelCall = 'receipt = await cancellationPath(challenge);'
  assert(runSource.includes(cancelCall), 'Missing cancellation call in compiled runner')
  writeFileSync(
    join(dir, 'dist/mutant-skip-cancel.js'),
    runSource.replace(cancelCall, "receipt = { scenario, result: 'passed' };")
  )
  const skippedCancel = await expectMutantRejected(
    'skipped cancellation',
    'dist/mutant-skip-cancel.js',
    'cancel'
  )
  assert.equal(skippedCancel.result.status, 0)
  assert.equal(skippedCancel.result.timedOut, false)
  assert.equal(skippedCancel.result.stdout.trim(), '{"scenario":"cancel","result":"passed"}')
  console.log(
    'Stage receipt regressions passed: missing, duplicate, invalid, mismatched, early exit and skipped cancellation rejected'
  )
}

async function main() {
  console.log('Packing and installing five local Truss library archives')
  installArchives()
  console.log('Compiling the strict TypeScript Stage client and trusted host')
  compileExample()
  await verifyExampleHostBootstrap({ dir, env, label: 'Stage' })
  await verifyArtifactAccessRegressions({ dir, env, label: 'Stage', example: 'stage' })
  await regressionTests()

  const counts = new Map([
    ['happy', 0],
    ['reject', 0],
    ['cancel', 0],
    ['malformed', 0]
  ])
  for (const scenario of ['reject', 'cancel', 'malformed']) {
    const { receipt, elapsed } = await runScenario(scenario, 10_000)
    assert(elapsed <= 10_000, `Stage ${scenario} exceeded the 10-second limit: ${elapsed} ms`)
    counts.set(scenario, counts.get(scenario) + 1)
    console.log(
      `Stage ${scenario} scenario passed with zero exports (run ${receipt.runId}, ${Math.round(elapsed)} ms)`
    )
  }

  const times = []
  for (let index = 1; index <= 20; index += 1) {
    const { receipt, elapsed } = await runScenario('happy', 10_000)
    assert(elapsed <= 10_000, `Happy path ${index} exceeded the 10-second limit: ${elapsed} ms`)
    counts.set('happy', counts.get('happy') + 1)
    times.push(elapsed)
    console.log(
      `Stage happy path ${index}/20: ${Math.round(elapsed)} ms (run ${receipt.runId})`
    )
  }
  for (const scenario of ['reject', 'cancel', 'malformed']) {
    assert.equal(counts.get(scenario), 1, `Stage ${scenario} receipt count was not 1`)
  }
  assert.equal(counts.get('happy'), 20, 'Stage happy receipt count was not 20')
  assertScenarioCleanup()
  cleanupInstallDir()
  assert.equal(existsSync(dir), false, 'Install directory cleanup failed')
  console.log(
    `Stage example passed: 20/20 happy paths (max ${Math.round(Math.max(...times))} ms); rejection, cancellation and malformed CSV exported nothing.`
  )
}

try {
  await main()
} catch (error) {
  console.error(error instanceof Error ? error.stack ?? error.message : String(error))
  try {
    cleanupInstallDir()
  } catch {
    // Report the original failure.
  }
  process.exitCode = 1
}
