import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import {
  chmodSync, existsSync, linkSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync,
  readlinkSync, rmSync, statSync, symlinkSync, writeFileSync
} from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

function baseEnv(env, extra = {}) {
  const childEnv = { ...env, ...extra }
  if (!Object.hasOwn(extra, 'TRUSS_TOKEN')) delete childEnv.TRUSS_TOKEN
  if (!Object.hasOwn(extra, 'NODE_OPTIONS')) delete childEnv.NODE_OPTIONS
  return childEnv
}

function launchHost({ dir, env, dataDir, args = [], envExtra = {}, preload }) {
  const extra = { ...envExtra }
  if (preload) extra.NODE_OPTIONS = `--import=${preload}`
  const child = spawn(
    process.execPath,
    ['dist/host.js', '--data-dir', dataDir, '--host', '127.0.0.1', '--port', '0', ...args],
    { cwd: dir, env: baseEnv(env, extra), stdio: ['ignore', 'pipe', 'pipe'] }
  )
  let stdout = ''
  let stderr = ''
  child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk })
  child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk })
  const exited = once(child, 'close')
  const ready = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill('SIGKILL')
      reject(new Error('Example host readiness timed out'))
    }, 10_000)
    const finish = (value) => {
      clearTimeout(timer)
      resolve(value)
    }
    const check = () => {
      if (!stdout.trimEnd().endsWith('}')) return
      try {
        finish(JSON.parse(stdout))
      } catch {
        clearTimeout(timer)
        reject(new Error('Invalid example host readiness JSON'))
      }
    }
    child.stdout.on('data', check)
    exited.then(() => finish(undefined))
    check()
  })
  return { child, exited, ready, stdout: () => stdout, stderr: () => stderr }
}

async function stopHost(host, signal = 'SIGTERM') {
  if (host.child.exitCode === null && host.child.signalCode === null) host.child.kill(signal)
  const [code] = await host.exited
  return code
}

async function killHost(host) {
  if (!host) return
  if (host.child.exitCode === null && host.child.signalCode === null) host.child.kill('SIGKILL')
  await host.exited.catch(() => {})
}

function assertNoTempFiles(directory) {
  assert.deepEqual(
    readdirSync(directory).filter(name => name.endsWith('.tmp')),
    [],
    'Temporary handoff files must be cleaned up'
  )
}

function sdkProbe({ dir, env, ready, token }) {
  const probe = [
    "import { createTrussClient } from '@truss/sdk'",
    "const client = await createTrussClient({ endpoint: process.env.TRUSS_URL, token: process.env.TRUSS_TOKEN, defaultTimeoutMs: 3000 })",
    'const info = await client.node.info()',
    'await client.close()',
    'console.log(info.nodeId)'
  ].join('; ')
  return spawnSync(process.execPath, ['--input-type=module', '-e', probe], {
    cwd: dir,
    env: baseEnv(env, { TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: token }),
    encoding: 'utf8'
  })
}

function shortWritePreload(root, mode) {
  const path = join(root, `short-write-${mode}.mjs`)
  writeFileSync(path, `import fs from 'node:fs'
import { syncBuiltinESMExports } from 'node:module'
const originalOpenSync = fs.openSync
const originalWriteSync = fs.writeSync
const tokenFds = new Set()
const written = new Set()
fs.openSync = function (path, ...args) {
  const fd = originalOpenSync.call(this, path, ...args)
  const base = typeof path === 'string' ? path.slice(path.lastIndexOf('/') + 1) : ''
  if (base === 'token' || base.startsWith('.token.')) tokenFds.add(fd)
  return fd
}
fs.writeSync = function (fd, buffer, ...args) {
  if (!tokenFds.has(fd)) return originalWriteSync.call(this, fd, buffer, ...args)
  if (${JSON.stringify(mode)} === 'fail' && written.has(fd)) {
    const error = new Error('simulated short write limit')
    error.code = 'ENOSPC'
    throw error
  }
  const bytes = Buffer.isBuffer(buffer) ? buffer : Buffer.from(String(buffer))
  const capped = bytes.subarray(0, Math.min(7, bytes.length))
  written.add(fd)
  return originalWriteSync.call(this, fd, capped)
}
syncBuiltinESMExports()
`, { mode: 0o600 })
  return pathToFileURL(path).href
}

async function checkAutoBootstrap({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  const host = launchHost({ dir, env, dataDir })
  const timer = setTimeout(() => host.child.kill('SIGKILL'), 10_000)
  try {
    const ready = await host.ready
    clearTimeout(timer)
    assert.ok(ready, `${label} host did not become ready`)
    assert.equal(ready.status, 'ready')
    assert.equal(Object.hasOwn(ready, 'token'), false, `${label} readiness must not expose the token`)
    assert.equal(typeof ready.tokenFile, 'string', `${label} host must report a tokenFile`)
    assert.equal(statSync(ready.tokenFile).mode & 0o777, 0o600, `${label} token file must be owner-only`)
    assert.equal(statSync(dataDir).mode & 0o077, 0, `${label} new data directory must be owner-only`)
    const token = readFileSync(ready.tokenFile, 'utf8')
    assert.equal(/^[A-Za-z0-9_-]{32}$/.test(token), true, `${label} generated token format`)
    assert.equal(
      host.stdout().includes(token) || host.stderr().includes(token),
      false,
      `${label} host output must not include the token`
    )
    const sdk = sdkProbe({ dir, env, ready, token })
    if (sdk.error) throw sdk.error
    assert.equal(sdk.status, 0, `${label} SDK failed with the generated token`)
    assert.equal(sdk.stdout.trim(), ready.nodeId, `${label} SDK node ID differs`)
    assert.equal(
      sdk.stdout.includes(token) || sdk.stderr.includes(token),
      false,
      `${label} SDK output must not include the token`
    )
    assert.equal(await stopHost(host), 0, `${label} host did not shut down cleanly`)
    assert.equal(
      host.stdout().includes(token) || host.stderr().includes(token),
      false,
      `${label} shutdown output must not include the token`
    )
    assertNoTempFiles(dataDir)
  } finally {
    clearTimeout(timer)
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

async function checkCollisions({ dir, env, label }) {
  for (const mode of ['ordinary', 'symlink', 'hardlink']) {
    const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
    const caseRoot = join(root, mode)
    const dataDir = join(caseRoot, 'data')
    mkdirSync(dataDir, { recursive: true, mode: 0o700 })
    const fixture = join(caseRoot, 'fixture.txt')
    writeFileSync(fixture, 'unrelated fixture content\n', { mode: 0o644 })
    chmodSync(fixture, 0o644)
    const tokenPath = join(dataDir, 'token')
    if (mode === 'ordinary') {
      writeFileSync(tokenPath, 'unrelated ordinary token file\n', { mode: 0o644 })
      chmodSync(tokenPath, 0o644)
    } else if (mode === 'symlink') {
      symlinkSync(fixture, tokenPath)
    } else {
      linkSync(fixture, tokenPath)
    }
    const beforeFixture = readFileSync(fixture, 'utf8')
    const beforeFixtureMode = statSync(fixture).mode & 0o777
    const host = launchHost({ dir, env, dataDir })
    const timer = setTimeout(() => host.child.kill('SIGKILL'), 10_000)
    try {
      const ready = await host.ready
      clearTimeout(timer)
      assert.equal(ready, undefined, `${label} collision (${mode}) must prevent readiness`)
      assert.equal((await host.exited)[0], 1, `${label} collision (${mode}) must exit nonzero`)
      assert.equal(host.stdout().trim(), '', `${label} collision (${mode}) must not print readiness`)
      assert.equal(readFileSync(fixture, 'utf8'), beforeFixture, `${label} fixture changed for ${mode}`)
      assert.equal(statSync(fixture).mode & 0o777, beforeFixtureMode, `${label} fixture mode changed`)
      if (mode === 'ordinary') {
        assert.equal(lstatSync(tokenPath).isFile(), true)
        assert.equal(lstatSync(tokenPath).nlink, 1)
        assert.equal(statSync(tokenPath).mode & 0o777, 0o644)
        assert.equal(readFileSync(tokenPath, 'utf8'), 'unrelated ordinary token file\n')
      } else if (mode === 'symlink') {
        assert.equal(lstatSync(tokenPath).isSymbolicLink(), true)
        assert.equal(readlinkSync(tokenPath), fixture)
      } else {
        assert.equal(lstatSync(tokenPath).isFile(), true)
        assert.equal(lstatSync(tokenPath).nlink, 2)
        assert.equal(readFileSync(tokenPath, 'utf8'), beforeFixture)
      }
      assertNoTempFiles(dataDir)
    } finally {
      clearTimeout(timer)
      await killHost(host)
      rmSync(root, { recursive: true, force: true })
    }
  }
}

async function checkRotationAndExplicit({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  let first
  let second
  let explicit
  try {
    first = launchHost({ dir, env, dataDir })
    const firstReady = await first.ready
    assert.ok(firstReady?.tokenFile, `${label} initial tokenFile missing`)
    const firstToken = readFileSync(firstReady.tokenFile, 'utf8')
    assert.equal(await stopHost(first), 0)
    assertNoTempFiles(dataDir)

    second = launchHost({ dir, env, dataDir })
    const secondReady = await second.ready
    assert.ok(secondReady?.tokenFile, `${label} rotated tokenFile missing`)
    assert.equal(secondReady.tokenFile, firstReady.tokenFile)
    const secondToken = readFileSync(secondReady.tokenFile, 'utf8')
    assert.equal(/^[A-Za-z0-9_-]{32}$/.test(secondToken), true)
    assert.notEqual(secondToken, firstToken, `${label} restart must rotate the token`)
    const stale = sdkProbe({ dir, env, ready: secondReady, token: firstToken })
    assert.notEqual(stale.status, 0, `${label} previous token must be rejected`)
    const current = sdkProbe({ dir, env, ready: secondReady, token: secondToken })
    assert.equal(current.status, 0, `${label} rotated token must authenticate`)
    assert.equal(await stopHost(second), 0)

    const sentinel = `synthetic-explicit-${Math.random().toString(36).slice(2)}`
    explicit = launchHost({
      dir, env, dataDir, envExtra: { TRUSS_TOKEN: sentinel }
    })
    const explicitReady = await explicit.ready
    assert.ok(explicitReady, `${label} explicit host did not become ready`)
    assert.equal(Object.hasOwn(explicitReady, 'token'), false)
    assert.equal(Object.hasOwn(explicitReady, 'tokenFile'), false)
    assert.equal(existsSync(join(dataDir, 'token')), false, `${label} explicit token must clear prior handoff`)
    assert.equal(
      explicit.stdout().includes(sentinel) || explicit.stderr().includes(sentinel),
      false,
      `${label} explicit output must not include the token`
    )
    const explicitSdk = sdkProbe({ dir, env, ready: explicitReady, token: sentinel })
    assert.equal(explicitSdk.status, 0, `${label} explicit token must authenticate`)
    assert.equal(await stopHost(explicit), 0)
  } finally {
    await killHost(first)
    await killHost(second)
    await killHost(explicit)
    rmSync(root, { recursive: true, force: true })
  }
}

async function checkShortWriteFailure({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  let initial
  let failing
  try {
    initial = launchHost({ dir, env, dataDir })
    const initialReady = await initial.ready
    assert.ok(initialReady?.tokenFile, `${label} initial tokenFile missing`)
    const initialToken = readFileSync(initialReady.tokenFile, 'utf8')
    const initialMode = statSync(initialReady.tokenFile).mode & 0o777
    assert.equal(await stopHost(initial), 0)

    const preload = shortWritePreload(root, 'fail')
    failing = launchHost({ dir, env, dataDir, preload })
    const failedReady = await failing.ready
    assert.equal(failedReady, undefined, `${label} failed short write must prevent readiness`)
    assert.equal((await failing.exited)[0], 1, `${label} failed short write must exit nonzero`)
    assert.equal(
      readFileSync(initialReady.tokenFile, 'utf8'),
      initialToken,
      `${label} failed publish must preserve prior handoff`
    )
    assert.equal(statSync(initialReady.tokenFile).mode & 0o777, initialMode)
    assertNoTempFiles(dataDir)
    assert.equal(
      failing.stdout().includes(initialToken) || failing.stderr().includes(initialToken),
      false,
      `${label} failed publish output must not include the token`
    )
  } finally {
    await killHost(initial)
    await killHost(failing)
    rmSync(root, { recursive: true, force: true })
  }
}

function checkMemoryRejected({ dir, env, label }) {
  const memoryPath = join(dir, ':memory:')
  for (let attempt = 0; attempt < 2; attempt += 1) {
    const result = spawnSync(
      process.execPath,
      ['dist/host.js', '--data-dir', ':memory:', '--host', '127.0.0.1', '--port', '0'],
      { cwd: dir, env: baseEnv(env), encoding: 'utf8', timeout: 10_000 }
    )
    if (result.error) throw result.error
    assert.equal(result.status, 1, `${label} must reject :memory:`)
    assert.equal(/:memory:|persistent/i.test(result.stderr), true, `${label} :memory: error must be explicit`)
    assert.equal(existsSync(memoryPath), false, `${label} must not create :memory: paths`)
  }
}

async function checkPermissions({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const existing = join(root, 'existing')
  mkdirSync(existing, { mode: 0o750 })
  chmodSync(existing, 0o750)
  let host
  let loser
  try {
    host = launchHost({ dir, env, dataDir: existing })
    const ready = await host.ready
    assert.ok(ready, `${label} host did not start on existing directory`)
    assert.equal(statSync(existing).mode & 0o777, 0o750, `${label} must preserve existing directory mode`)
    const token = readFileSync(ready.tokenFile, 'utf8')
    const sentinel = `synthetic-loser-${Math.random().toString(36).slice(2)}`
    loser = launchHost({ dir, env, dataDir: existing, envExtra: { TRUSS_TOKEN: sentinel } })
    assert.equal(await loser.ready, undefined, `${label} duplicate host must not become ready`)
    assert.equal((await loser.exited)[0], 1)
    assert.equal(statSync(existing).mode & 0o777, 0o750, `${label} failed lock must not change directory mode`)
    assert.equal(
      loser.stdout().includes(sentinel) || loser.stderr().includes(sentinel),
      false,
      `${label} failed duplicate must not echo its token`
    )
    const sdk = sdkProbe({ dir, env, ready, token })
    assert.equal(sdk.status, 0, `${label} owner must remain responsive after duplicate launch`)
    assert.equal(await stopHost(host), 0)
  } finally {
    await killHost(loser)
    await killHost(host)
    rmSync(root, { recursive: true, force: true })
  }
}

function metadataFailurePreload(root, mode) {
  const path = join(root, `metadata-failure-${mode}.mjs`)
  writeFileSync(path, `import fs from 'node:fs'
import { syncBuiltinESMExports } from 'node:module'
const originalRename = fs.renameSync
const originalOpen = fs.openSync
const originalLink = fs.linkSync
let failedRenames = 0
fs.renameSync = function (oldPath, newPath, ...args) {
  const base = typeof newPath === 'string' ? newPath.slice(newPath.lastIndexOf('/') + 1) : ''
  if (base === '.token-managed') {
    if (${JSON.stringify(mode)} === 'incomplete' || failedRenames < 2) {
      failedRenames += 1
      const error = new Error('simulated metadata rename failure')
      error.code = 'EIO'
      throw error
    }
  }
  return originalRename.call(this, oldPath, newPath, ...args)
}
if (${JSON.stringify(mode)} === 'incomplete') {
  fs.openSync = function (path, ...args) {
    const base = typeof path === 'string' ? path.slice(path.lastIndexOf('/') + 1) : ''
    if (base === '.token-managed') {
      const error = new Error('simulated metadata open failure')
      error.code = 'EIO'
      throw error
    }
    return originalOpen.call(this, path, ...args)
  }
  fs.linkSync = function (oldPath, newPath, ...args) {
    const base = typeof newPath === 'string' ? newPath.slice(newPath.lastIndexOf('/') + 1) : ''
    if (base === '.token-managed') {
      const error = new Error('simulated metadata publish failure')
      error.code = 'EIO'
      throw error
    }
    return originalLink.call(this, oldPath, newPath, ...args)
  }
}
syncBuiltinESMExports()
`, { mode: 0o600 })
  return pathToFileURL(path).href
}

async function checkMetadataRecovery({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  let initial
  let failing
  let recovered
  let again
  try {
    initial = launchHost({ dir, env, dataDir })
    const initialReady = await initial.ready
    assert.ok(initialReady?.tokenFile, `${label} initial tokenFile missing`)
    const previousToken = readFileSync(initialReady.tokenFile, 'utf8')
    assert.equal(await stopHost(initial), 0)

    failing = launchHost({ dir, env, dataDir, preload: metadataFailurePreload(root, 'double') })
    assert.equal(await failing.ready, undefined, `${label} metadata EIO must prevent readiness`)
    assert.equal((await failing.exited)[0], 1)
    assert.equal(failing.stdout().trim(), '')
    assert.equal(
      failing.stdout().includes(previousToken) || failing.stderr().includes(previousToken),
      false,
      `${label} failed rotation output must not include the previous token`
    )
    assert.equal(readFileSync(initialReady.tokenFile, 'utf8'), previousToken)
    assertNoTempFiles(dataDir)

    recovered = launchHost({ dir, env, dataDir })
    const recoveredReady = await recovered.ready
    assert.ok(recoveredReady?.tokenFile, `${label} fault-cleared startup must succeed`)
    const nextToken = readFileSync(recoveredReady.tokenFile, 'utf8')
    assert.notEqual(nextToken, previousToken)
    assert.notEqual(sdkProbe({ dir, env, ready: recoveredReady, token: previousToken }).status, 0)
    assert.equal(sdkProbe({ dir, env, ready: recoveredReady, token: nextToken }).status, 0)
    assert.equal(await stopHost(recovered), 0)

    again = launchHost({ dir, env, dataDir })
    const againReady = await again.ready
    assert.ok(againReady?.tokenFile, `${label} repeated restart must succeed`)
    const finalToken = readFileSync(againReady.tokenFile, 'utf8')
    assert.notEqual(finalToken, nextToken)
    assert.equal(sdkProbe({ dir, env, ready: againReady, token: finalToken }).status, 0)
    assert.equal(await stopHost(again), 0)
    assertNoTempFiles(dataDir)
  } finally {
    await killHost(initial)
    await killHost(failing)
    await killHost(recovered)
    await killHost(again)
    rmSync(root, { recursive: true, force: true })
  }
}

async function checkIncompleteRestoration({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  let initial
  let failing
  let recovered
  let again
  try {
    initial = launchHost({ dir, env, dataDir })
    const initialReady = await initial.ready
    assert.ok(initialReady?.tokenFile, `${label} initial tokenFile missing`)
    const previousToken = readFileSync(initialReady.tokenFile, 'utf8')
    assert.equal(await stopHost(initial), 0)

    failing = launchHost({ dir, env, dataDir, preload: metadataFailurePreload(root, 'incomplete') })
    assert.equal(await failing.ready, undefined, `${label} incomplete restoration must prevent readiness`)
    assert.equal((await failing.exited)[0], 1)
    assert.equal(failing.stdout().trim(), '')
    assert.equal(
      /restoration incomplete/i.test(failing.stderr()),
      true,
      `${label} incomplete restoration must emit an explicit diagnostic`
    )
    assert.equal(
      failing.stdout().includes(previousToken) || failing.stderr().includes(previousToken),
      false,
      `${label} failure diagnostic must not include credentials`
    )
    assert.equal(existsSync(join(dataDir, 'token')), false, `${label} old token must not be published alone`)
    assert.equal(existsSync(join(dataDir, '.token-managed')), false, `${label} metadata must not be orphaned`)

    recovered = launchHost({ dir, env, dataDir })
    const recoveredReady = await recovered.ready
    assert.ok(recoveredReady?.tokenFile, `${label} fault-cleared startup must recover`)
    const token = readFileSync(recoveredReady.tokenFile, 'utf8')
    assert.equal(sdkProbe({ dir, env, ready: recoveredReady, token }).status, 0)
    assert.equal(await stopHost(recovered), 0)

    again = launchHost({ dir, env, dataDir })
    const againReady = await again.ready
    assert.ok(againReady?.tokenFile, `${label} repeated restart after incomplete restoration must succeed`)
    assert.equal(await stopHost(again), 0)
  } finally {
    await killHost(initial)
    await killHost(failing)
    await killHost(recovered)
    await killHost(again)
    rmSync(root, { recursive: true, force: true })
  }
}

function singleRenameFailurePreload(root, mode) {
  const path = join(root, `single-rename-${mode}.mjs`)
  writeFileSync(path, `import fs from 'node:fs'
import { syncBuiltinESMExports } from 'node:module'
const originalRename = fs.renameSync
let failed = false
const base = value => typeof value === 'string' ? value.slice(Math.max(value.lastIndexOf('/'), value.lastIndexOf('\\\\')) + 1) : ''
fs.renameSync = function (oldPath, newPath, ...args) {
  const oldBase = base(oldPath)
  const newBase = base(newPath)
  const hit =
    (${JSON.stringify(mode)} === 'backup-token' && oldBase === 'token' && newBase.startsWith('.token-backup.')) ||
    (${JSON.stringify(mode)} === 'backup-marker' && oldBase === '.token-managed' && newBase.startsWith('.token-marker-backup.')) ||
    (${JSON.stringify(mode)} === 'publish-marker' && newBase === '.token-managed') ||
    (${JSON.stringify(mode)} === 'publish-token' && newBase === 'token')
  if (!failed && hit) {
    failed = true
    const error = new Error('simulated single rename failure')
    error.code = 'EIO'
    throw error
  }
  return originalRename.call(this, oldPath, newPath, ...args)
}
syncBuiltinESMExports()
`, { mode: 0o600 })
  return pathToFileURL(path).href
}

function fallbackInterruptionPreload(root) {
  const path = join(root, 'fallback-interruption.mjs')
  writeFileSync(path, `import fs from 'node:fs'
import { syncBuiltinESMExports } from 'node:module'
const originalRename = fs.renameSync
const originalWrite = fs.writeSync
const originalUnlink = fs.unlinkSync
let metadataFailed = false
let wrotePartial = false
let cleanupFailed = false
const base = value => typeof value === 'string' ? value.slice(Math.max(value.lastIndexOf('/'), value.lastIndexOf('\\\\')) + 1) : ''
fs.renameSync = function (oldPath, newPath, ...args) {
  if (base(newPath) === '.token-managed') {
    metadataFailed = true
    const error = new Error('simulated metadata rename failure')
    error.code = 'EIO'
    throw error
  }
  return originalRename.call(this, oldPath, newPath, ...args)
}
fs.writeSync = function (fd, buffer, ...args) {
  if (metadataFailed) {
    if (!wrotePartial) {
      wrotePartial = true
      const bytes = Buffer.isBuffer(buffer) ? buffer : Buffer.from(String(buffer))
      return originalWrite.call(this, fd, bytes.subarray(0, Math.min(7, bytes.length)))
    }
    const error = new Error('simulated recovery write failure')
    error.code = 'EIO'
    throw error
  }
  return originalWrite.call(this, fd, buffer, ...args)
}
fs.unlinkSync = function (path, ...args) {
  if (metadataFailed && wrotePartial && !cleanupFailed) {
    cleanupFailed = true
    const error = new Error('simulated recovery cleanup failure')
    error.code = 'EIO'
    throw error
  }
  return originalUnlink.call(this, path, ...args)
}
syncBuiltinESMExports()
`, { mode: 0o600 })
  return pathToFileURL(path).href
}

async function checkSingleRenameFailures({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  let initial
  let recovered
  let again
  try {
    initial = launchHost({ dir, env, dataDir })
    const initialReady = await initial.ready
    assert.ok(initialReady?.tokenFile, `${label} initial tokenFile missing`)
    const previousToken = readFileSync(initialReady.tokenFile, 'utf8')
    assert.equal(await stopHost(initial), 0)
    const tokenPath = join(dataDir, 'token')
    const markerPath = join(dataDir, '.token-managed')
    const beforeToken = readFileSync(tokenPath)
    const beforeMarker = readFileSync(markerPath)
    const beforeTokenMode = statSync(tokenPath).mode & 0o777
    const beforeMarkerMode = statSync(markerPath).mode & 0o777

    for (const mode of ['backup-token', 'backup-marker', 'publish-marker', 'publish-token']) {
      const failed = launchHost({
        dir, env, dataDir, preload: singleRenameFailurePreload(root, mode)
      })
      assert.equal(await failed.ready, undefined, `${label} single ${mode} must prevent readiness`)
      assert.equal((await failed.exited)[0], 1)
      assert.equal(failed.stdout().trim(), '')
      assert.equal(
        failed.stdout().includes(previousToken) || failed.stderr().includes(previousToken),
        false,
        `${label} single ${mode} failure must not include credentials`
      )
      assert.equal(/restoration incomplete/i.test(failed.stderr()), false)
      assert.equal(readFileSync(tokenPath).equals(beforeToken), true, `${label} token bytes changed for ${mode}`)
      assert.equal(readFileSync(markerPath).equals(beforeMarker), true, `${label} metadata bytes changed for ${mode}`)
      assert.equal(statSync(tokenPath).mode & 0o777, beforeTokenMode)
      assert.equal(statSync(markerPath).mode & 0o777, beforeMarkerMode)
      assert.equal(lstatSync(tokenPath).nlink, 1)
      assert.equal(lstatSync(markerPath).nlink, 1)
      assertNoTempFiles(dataDir)
    }

    recovered = launchHost({ dir, env, dataDir })
    const recoveredReady = await recovered.ready
    assert.ok(recoveredReady?.tokenFile, `${label} fault-cleared startup must succeed`)
    const nextToken = readFileSync(recoveredReady.tokenFile, 'utf8')
    assert.notEqual(nextToken, previousToken)
    assert.notEqual(sdkProbe({ dir, env, ready: recoveredReady, token: previousToken }).status, 0)
    assert.equal(sdkProbe({ dir, env, ready: recoveredReady, token: nextToken }).status, 0)
    assert.equal(await stopHost(recovered), 0)

    again = launchHost({ dir, env, dataDir })
    const againReady = await again.ready
    assert.ok(againReady?.tokenFile, `${label} repeated restart must succeed`)
    const finalToken = readFileSync(againReady.tokenFile, 'utf8')
    assert.notEqual(finalToken, nextToken)
    assert.equal(sdkProbe({ dir, env, ready: againReady, token: finalToken }).status, 0)
    assert.equal(await stopHost(again), 0)
    assertNoTempFiles(dataDir)
  } finally {
    await killHost(initial)
    await killHost(recovered)
    await killHost(again)
    rmSync(root, { recursive: true, force: true })
  }
}

async function checkFallbackInterruption({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  let initial
  let failed
  let recovered
  let again
  try {
    initial = launchHost({ dir, env, dataDir })
    const initialReady = await initial.ready
    assert.ok(initialReady?.tokenFile, `${label} initial tokenFile missing`)
    const previousToken = readFileSync(initialReady.tokenFile, 'utf8')
    assert.equal(await stopHost(initial), 0)

    failed = launchHost({ dir, env, dataDir, preload: fallbackInterruptionPreload(root) })
    assert.equal(await failed.ready, undefined, `${label} interrupted recovery must prevent readiness`)
    assert.equal((await failed.exited)[0], 1)
    assert.equal(failed.stdout().trim(), '')
    assert.equal(/restoration incomplete/i.test(failed.stderr()), true)
    assert.equal(
      failed.stdout().includes(previousToken) || failed.stderr().includes(previousToken),
      false,
      `${label} recovery diagnostic must not include credentials`
    )
    assert.equal(existsSync(join(dataDir, 'token')), false, `${label} lone token must not be published`)
    assert.equal(lstatSync(join(dataDir, '.token-managed'), { throwIfNoEntry: false }), undefined)

    recovered = launchHost({ dir, env, dataDir })
    const recoveredReady = await recovered.ready
    assert.ok(recoveredReady?.tokenFile, `${label} fault-cleared startup must succeed`)
    const nextToken = readFileSync(recoveredReady.tokenFile, 'utf8')
    assert.equal(sdkProbe({ dir, env, ready: recoveredReady, token: nextToken }).status, 0)
    assert.equal(await stopHost(recovered), 0)

    again = launchHost({ dir, env, dataDir })
    const againReady = await again.ready
    assert.ok(againReady?.tokenFile, `${label} repeated restart must succeed`)
    const finalToken = readFileSync(againReady.tokenFile, 'utf8')
    assert.notEqual(finalToken, nextToken)
    assert.equal(sdkProbe({ dir, env, ready: againReady, token: finalToken }).status, 0)
    assert.equal(await stopHost(again), 0)
  } finally {
    await killHost(initial)
    await killHost(failed)
    await killHost(recovered)
    await killHost(again)
    rmSync(root, { recursive: true, force: true })
  }
}

export async function verifyExampleHostBootstrap({ dir, env, label }) {
  checkMemoryRejected({ dir, env, label })
  await checkAutoBootstrap({ dir, env, label })
  await checkPermissions({ dir, env, label })
  await checkCollisions({ dir, env, label })
  await checkRotationAndExplicit({ dir, env, label })
  await checkShortWriteFailure({ dir, env, label })
  await checkMetadataRecovery({ dir, env, label })
  await checkIncompleteRestoration({ dir, env, label })
  await checkSingleRenameFailures({ dir, env, label })
  await checkFallbackInterruption({ dir, env, label })
}
