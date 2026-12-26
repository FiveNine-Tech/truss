import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import {
  chmodSync, existsSync, linkSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, readlinkSync,
  rmSync, statSync, symlinkSync, writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, sep } from 'node:path'
import { pathToFileURL } from 'node:url'
import test, { type TestContext } from 'node:test'

const daemonEntry = join(import.meta.dirname, 'index.js')
const cliEntry = join(import.meta.dirname, '../../truss-cli/dist/index.js')

interface ReadyMessage {
  status: string
  nodeId: string
  wsUrl: string
  tokenFile?: string
  [key: string]: unknown
}

function daemonEnv(extra: Record<string, string> = {}): NodeJS.ProcessEnv {
  const env = { ...process.env, ...extra }
  if (!Object.hasOwn(extra, 'TRUSS_TOKEN')) delete env.TRUSS_TOKEN
  return env
}

function spawnDaemon(t: TestContext, args: string[], env: Record<string, string> = {}) {
  const child = spawn(process.execPath, [daemonEntry, ...args], {
    env: daemonEnv(env),
    stdio: ['ignore', 'pipe', 'pipe']
  })
  let stdout = ''
  let stderr = ''
  child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk })
  child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk })
  const exited = once(child, 'close')
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL')
      await exited
    }
  })
  const ready = new Promise<ReadyMessage | undefined>((resolve, reject) => {
    const check = (): void => {
      if (!stdout.trimEnd().endsWith('}')) return
      try {
        resolve(JSON.parse(stdout) as ReadyMessage)
      } catch {
        reject(new Error('Invalid trussd readiness JSON'))
      }
    }
    child.stdout.on('data', check)
    exited.then(() => resolve(undefined), reject)
    check()
  })
  return {
    child, ready, exited,
    stdout: () => stdout,
    stderr: () => stderr
  }
}

async function stopDaemon(daemon: ReturnType<typeof spawnDaemon>): Promise<void> {
  if (daemon.child.exitCode === null && daemon.child.signalCode === null) {
    daemon.child.kill('SIGTERM')
  }
  const [code] = await daemon.exited
  assert.equal(code, 0, 'trussd did not shut down cleanly')
}

test('trussd writes an auto-generated token to a private file without logging it', { timeout: 20000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-boot-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const dataDir = join(root, 'data')
  const daemon = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const ready = await daemon.ready
  assert.ok(ready)
  assert.equal(ready.status, 'ready')
  assert.equal(Object.hasOwn(ready, 'token'), false, 'Readiness must not include the token field')
  assert.equal(ready.tokenFile, join(dataDir, 'token'), 'Expected tokenFile inside the data directory')
  assert.equal(statSync(dataDir).mode & 0o077, 0, 'Data directory must be owner-only')
  assert.equal(statSync(ready.tokenFile!).mode & 0o777, 0o600, 'Token file must be owner-only')
  const token = readFileSync(ready.tokenFile!, 'utf8')
  assert.equal(/^[A-Za-z0-9_-]{32}$/.test(token), true, 'Unexpected generated token format')
  assert.equal(
    daemon.stdout().includes(token) || daemon.stderr().includes(token),
    false,
    'trussd output must not include the generated token'
  )

  const cli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', ready.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: token }),
    encoding: 'utf8'
  })
  assert.equal(cli.status, 0, 'CLI failed with the generated token')
  assert.equal(
    cli.stdout.includes(token) || cli.stderr.includes(token),
    false,
    'CLI output must not include the generated token'
  )
  assert.equal(JSON.parse(cli.stdout).nodeId, ready.nodeId)

  const wrong = `synthetic-wrong-${Date.now()}`
  const rejected = spawnSync(
    process.execPath,
    [cliEntry, 'node', 'info', '--url', ready.wsUrl, '--token', wrong],
    { env: daemonEnv(), encoding: 'utf8' }
  )
  assert.notEqual(rejected.status, 0, 'CLI accepted an invalid token')
  assert.equal(
    rejected.stdout.includes(wrong) || rejected.stderr.includes(wrong) ||
      rejected.stdout.includes(token) || rejected.stderr.includes(token),
    false,
    'Failed CLI output must not include a token'
  )

  await stopDaemon(daemon)
  assert.equal(
    daemon.stdout().includes(token) || daemon.stderr().includes(token),
    false,
    'trussd shutdown output must not include the generated token'
  )
})

test('trussd accepts explicit tokens from arguments or environment without logging them', { timeout: 20000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-explicit-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))

  for (const mode of ['argument', 'environment'] as const) {
    const dataDir = join(root, mode)
    const sentinel = `synthetic-sentinel-${mode}-${Math.random().toString(36).slice(2)}`
    const args = ['--data-dir', dataDir, '--port', '0']
    if (mode === 'argument') args.push('--token', sentinel)
    const daemon = spawnDaemon(t, args, mode === 'environment' ? { TRUSS_TOKEN: sentinel } : {})
    const ready = await daemon.ready
    assert.ok(ready)
    assert.equal(Object.hasOwn(ready, 'token'), false, 'Readiness must not include the token field')
    assert.equal(Object.hasOwn(ready, 'tokenFile'), false, 'Explicit token must not create a handoff file')
    assert.equal(existsSync(join(dataDir, 'token')), false, 'Explicit token must not be persisted')
    assert.equal(
      daemon.stdout().includes(sentinel) || daemon.stderr().includes(sentinel),
      false,
      'trussd output must not include the explicit token'
    )
    const cli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', ready.wsUrl], {
      env: daemonEnv({ TRUSS_TOKEN: sentinel }),
      encoding: 'utf8'
    })
    assert.equal(cli.status, 0, `CLI failed with explicit ${mode} token`)
    assert.equal(
      cli.stdout.includes(sentinel) || cli.stderr.includes(sentinel),
      false,
      'CLI output must not include the explicit token'
    )
    assert.equal(JSON.parse(cli.stdout).nodeId, ready.nodeId)
    await stopDaemon(daemon)
    assert.equal(
      daemon.stdout().includes(sentinel) || daemon.stderr().includes(sentinel),
      false,
      'trussd shutdown output must not include the explicit token'
    )
  }
})

test('trussd uses a private temporary handoff for ephemeral auto tokens', { timeout: 20000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-ephemeral-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const daemon = spawnDaemon(t, ['--port', '0'], { TMPDIR: root })
  const ready = await daemon.ready
  assert.ok(ready)
  assert.equal(typeof ready.tokenFile, 'string', 'Expected an ephemeral tokenFile path')
  const tokenFile = ready.tokenFile!
  assert.equal(tokenFile.startsWith(`${root}${sep}`), true, 'Ephemeral token must be in the private temp dir')
  assert.equal(statSync(dirname(tokenFile)).mode & 0o077, 0, 'Token directory must be owner-only')
  assert.equal(statSync(tokenFile).mode & 0o777, 0o600, 'Token file must be owner-only')
  const token = readFileSync(tokenFile, 'utf8')
  assert.equal(/^[A-Za-z0-9_-]{32}$/.test(token), true, 'Unexpected generated token format')
  assert.equal(
    daemon.stdout().includes(token) || daemon.stderr().includes(token),
    false,
    'trussd output must not include the generated token'
  )
  const cli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', ready.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: token }),
    encoding: 'utf8'
  })
  assert.equal(cli.status, 0, 'CLI failed with the ephemeral token')
  await stopDaemon(daemon)
  assert.equal(existsSync(dirname(tokenFile)), false, 'Ephemeral token directory must be removed on shutdown')
})

test('failed trussd startup does not leak or persist tokens', { timeout: 20000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-failure-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))

  const empty = spawnDaemon(t, ['--data-dir', join(root, 'empty'), '--port', '0', '--token', ''])
  assert.equal((await empty.exited)[0], 1)
  assert.equal(await empty.ready, undefined)
  assert.equal(/must not be empty/.test(empty.stderr()), true, 'Expected empty token rejection')
  assert.equal(empty.stdout().trim(), '')

  const owner = spawnDaemon(t, [
    '--data-dir', join(root, 'owner'), '--port', '0', '--token', 'owner-synthetic-token'
  ])
  const ownerReady = await owner.ready
  assert.ok(ownerReady)
  const port = new URL(ownerReady.wsUrl).port

  const autoFailDir = join(root, 'auto-fail')
  const autoFail = spawnDaemon(t, ['--data-dir', autoFailDir, '--port', port])
  assert.equal((await autoFail.exited)[0], 1)
  assert.equal(await autoFail.ready, undefined)
  assert.equal(/EADDRINUSE/.test(autoFail.stderr()), true, 'Expected port conflict')
  assert.equal(existsSync(join(autoFailDir, 'token')), false, 'Failed startup must not create a token file')
  assert.equal(autoFail.stdout().trim(), '')

  const sentinel = `synthetic-failure-${Date.now()}`
  const explicitFail = spawnDaemon(t, [
    '--data-dir', join(root, 'explicit-fail'), '--port', port, '--token', sentinel
  ])
  assert.equal((await explicitFail.exited)[0], 1)
  assert.equal(await explicitFail.ready, undefined)
  assert.equal(
    explicitFail.stderr().includes(sentinel) || explicitFail.stdout().includes(sentinel),
    false,
    'Failed startup output must not include the token'
  )
  assert.equal(explicitFail.stdout().trim(), '')
  await stopDaemon(owner)
})

function shortWritePreload(root: string, mode: 'repair' | 'fail'): string {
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

function assertNoTempFiles(directory: string): void {
  assert.deepEqual(
    readdirSync(directory).filter(name => name.endsWith('.tmp')),
    [],
    'Temporary handoff files must be cleaned up'
  )
}

test('trussd refuses collisions and link targets without modifying them', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-token-collision-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  for (const mode of ['ordinary', 'symlink', 'hardlink'] as const) {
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
    const daemon = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
    const ready = await daemon.ready
    assert.equal(ready, undefined, `Collision (${mode}) must prevent readiness`)
    const [code] = await daemon.exited
    assert.equal(code, 1, `Collision (${mode}) must exit nonzero`)
    assert.equal(daemon.stdout().trim(), '', `Collision (${mode}) must not print readiness`)
    assert.equal(daemon.stderr().includes('unrelated fixture'), false, 'Errors must not dump file contents')
    assert.equal(readFileSync(fixture, 'utf8'), beforeFixture, `Fixture changed for ${mode}`)
    assert.equal(statSync(fixture).mode & 0o777, beforeFixtureMode, `Fixture mode changed for ${mode}`)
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
  }
})

test('trussd rotates managed handoffs on restart and clears them for explicit tokens', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-rotate-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const dataDir = join(root, 'data')
  const first = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const firstReady = await first.ready
  assert.ok(firstReady?.tokenFile)
  const firstToken = readFileSync(firstReady.tokenFile!, 'utf8')
  assert.equal(/^[A-Za-z0-9_-]{32}$/.test(firstToken), true)
  await stopDaemon(first)

  const second = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const secondReady = await second.ready
  assert.ok(secondReady?.tokenFile)
  assert.equal(secondReady.tokenFile, firstReady.tokenFile)
  const secondToken = readFileSync(secondReady.tokenFile!, 'utf8')
  assert.equal(/^[A-Za-z0-9_-]{32}$/.test(secondToken), true)
  assert.notEqual(secondToken, firstToken, 'Restart must rotate the generated token')
  const oldCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', secondReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: firstToken }),
    encoding: 'utf8'
  })
  assert.notEqual(oldCli.status, 0, 'Rotated token must reject the previous token')
  const newCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', secondReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: secondToken }),
    encoding: 'utf8'
  })
  assert.equal(newCli.status, 0, 'Rotated token must authenticate')
  await stopDaemon(second)
  assertNoTempFiles(dataDir)

  const explicitSentinel = `synthetic-explicit-${Date.now()}`
  const explicit = spawnDaemon(t, [
    '--data-dir', dataDir, '--port', '0', '--token', explicitSentinel
  ])
  const explicitReady = await explicit.ready
  assert.ok(explicitReady)
  assert.equal(Object.hasOwn(explicitReady, 'tokenFile'), false)
  assert.equal(existsSync(join(dataDir, 'token')), false, 'Explicit token must clear prior managed handoff')
  assert.equal(
    explicit.stdout().includes(explicitSentinel) || explicit.stderr().includes(explicitSentinel),
    false,
    'Explicit restart must not echo its token'
  )
  const explicitCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', explicitReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: explicitSentinel }),
    encoding: 'utf8'
  })
  assert.equal(explicitCli.status, 0, 'Explicit restart must authenticate')
  await stopDaemon(explicit)
})

test('trussd preserves existing directory permissions and duplicate launches do not chmod', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-dir-mode-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const existing = join(root, 'existing')
  mkdirSync(existing, { mode: 0o750 })
  chmodSync(existing, 0o750)
  const fresh = spawnDaemon(t, ['--data-dir', existing, '--port', '0'])
  const freshReady = await fresh.ready
  assert.ok(freshReady)
  assert.equal(statSync(existing).mode & 0o777, 0o750, 'Existing directory permissions must be preserved')
  await stopDaemon(fresh)

  const owned = join(root, 'owned')
  const owner = spawnDaemon(t, ['--data-dir', owned, '--port', '0'])
  const ownerReady = await owner.ready
  assert.ok(ownerReady?.tokenFile)
  const tokenBefore = readFileSync(ownerReady.tokenFile!, 'utf8')
  chmodSync(owned, 0o750)
  for (const explicit of [false, true]) {
    const args = ['--data-dir', owned, '--port', '0']
    if (explicit) args.push('--token', `synthetic-loser-${Date.now()}`)
    const loser = spawnDaemon(t, args)
    const ready = await loser.ready
    assert.equal(ready, undefined, 'Duplicate launch must fail ownership')
    assert.equal((await loser.exited)[0], 1)
    assert.equal(statSync(owned).mode & 0o777, 0o750, 'Failed lock must not change directory permissions')
  }
  assert.equal(readFileSync(ownerReady.tokenFile!, 'utf8'), tokenBefore, 'Owner handoff must remain intact')
  const ownerCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', ownerReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: tokenBefore }),
    encoding: 'utf8'
  })
  assert.equal(ownerCli.status, 0, 'Owner must remain responsive')
  await stopDaemon(owner)
})

test('trussd completes short writes or fails without harming prior handoff', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-short-write-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const repairDir = join(root, 'repair')
  const repair = spawnDaemon(t, ['--data-dir', repairDir, '--port', '0'], {
    NODE_OPTIONS: `--import=${shortWritePreload(root, 'repair')}`
  })
  const repairReady = await repair.ready
  assert.ok(repairReady?.tokenFile)
  const repairedToken = readFileSync(repairReady.tokenFile!, 'utf8')
  assert.equal(/^[A-Za-z0-9_-]{32}$/.test(repairedToken), true, 'Short writes must be completed')
  const repairedCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', repairReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: repairedToken }),
    encoding: 'utf8'
  })
  assert.equal(repairedCli.status, 0, 'Completed short-write token must authenticate')
  await stopDaemon(repair)

  const failDir = join(root, 'fail')
  const initial = spawnDaemon(t, ['--data-dir', failDir, '--port', '0'])
  const initialReady = await initial.ready
  assert.ok(initialReady?.tokenFile)
  const initialToken = readFileSync(initialReady.tokenFile!, 'utf8')
  await stopDaemon(initial)
  const initialMode = statSync(initialReady.tokenFile!).mode & 0o777

  const failing = spawnDaemon(t, ['--data-dir', failDir, '--port', '0'], {
    NODE_OPTIONS: `--import=${shortWritePreload(root, 'fail')}`
  })
  assert.equal(await failing.ready, undefined, 'Failed short write must prevent readiness')
  assert.equal((await failing.exited)[0], 1)
  assert.equal(readFileSync(initialReady.tokenFile!, 'utf8'), initialToken, 'Failed publish must preserve prior handoff')
  assert.equal(statSync(initialReady.tokenFile!).mode & 0o777, initialMode, 'Failed publish must preserve mode')
  assertNoTempFiles(failDir)
  assert.equal(
    failing.stdout().includes(initialToken) || failing.stderr().includes(initialToken),
    false,
    'Failed publish output must not include the token'
  )

  const recovered = spawnDaemon(t, ['--data-dir', failDir, '--port', '0'])
  const recoveredReady = await recovered.ready
  assert.ok(recoveredReady?.tokenFile)
  assert.notEqual(readFileSync(recoveredReady.tokenFile!, 'utf8'), initialToken)
  await stopDaemon(recovered)
})

function metadataFailurePreload(root: string, mode: 'double' | 'incomplete'): string {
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

test('trussd recovers a managed handoff after metadata publication and restoration EIO', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-recovery-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const dataDir = join(root, 'data')
  const initial = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const initialReady = await initial.ready
  assert.ok(initialReady?.tokenFile)
  const previousToken = readFileSync(initialReady.tokenFile!, 'utf8')
  await stopDaemon(initial)

  const preload = metadataFailurePreload(root, 'double')
  const failed = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'], {
    NODE_OPTIONS: `--import=${preload}`
  })
  assert.equal(await failed.ready, undefined, 'Metadata EIO must prevent readiness')
  assert.equal((await failed.exited)[0], 1)
  assert.equal(failed.stdout().trim(), '')
  assert.equal(
    failed.stdout().includes(previousToken) || failed.stderr().includes(previousToken),
    false,
    'Failed rotation output must not include the previous token'
  )
  assert.equal(readFileSync(initialReady.tokenFile!, 'utf8'), previousToken, 'Previous handoff must remain paired')
  assertNoTempFiles(dataDir)

  const recovered = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const recoveredReady = await recovered.ready
  assert.ok(recoveredReady?.tokenFile, 'Fault-cleared generated startup must succeed')
  const nextToken = readFileSync(recoveredReady.tokenFile!, 'utf8')
  assert.notEqual(nextToken, previousToken)
  const staleCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', recoveredReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: previousToken }),
    encoding: 'utf8'
  })
  assert.notEqual(staleCli.status, 0)
  const currentCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', recoveredReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: nextToken }),
    encoding: 'utf8'
  })
  assert.equal(currentCli.status, 0, 'Recovered generated token must authenticate')
  await stopDaemon(recovered)

  const again = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const againReady = await again.ready
  assert.ok(againReady?.tokenFile, 'Repeated restart must succeed')
  const finalToken = readFileSync(againReady.tokenFile!, 'utf8')
  assert.notEqual(finalToken, nextToken)
  const finalCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', againReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: finalToken }),
    encoding: 'utf8'
  })
  assert.equal(finalCli.status, 0, 'Repeated restart token must authenticate')
  await stopDaemon(again)
  assertNoTempFiles(dataDir)
})

test('trussd reports incomplete restoration without publishing the old token alone', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-incomplete-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const dataDir = join(root, 'data')
  const initial = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const initialReady = await initial.ready
  assert.ok(initialReady?.tokenFile)
  const previousToken = readFileSync(initialReady.tokenFile!, 'utf8')
  await stopDaemon(initial)

  const preload = metadataFailurePreload(root, 'incomplete')
  const failed = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'], {
    NODE_OPTIONS: `--import=${preload}`
  })
  assert.equal(await failed.ready, undefined, 'Incomplete restoration must prevent readiness')
  assert.equal((await failed.exited)[0], 1)
  assert.equal(failed.stdout().trim(), '')
  assert.equal(
    /restoration incomplete/i.test(failed.stderr()),
    true,
    'Incomplete restoration must emit an explicit diagnostic'
  )
  assert.equal(
    failed.stdout().includes(previousToken) || failed.stderr().includes(previousToken),
    false,
    'Failure diagnostic must not include credentials'
  )
  assert.equal(existsSync(join(dataDir, 'token')), false, 'Old token must not be published alone')
  assert.equal(existsSync(join(dataDir, '.token-managed')), false, 'Metadata must not be left orphaned')

  const recovered = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const recoveredReady = await recovered.ready
  assert.ok(recoveredReady?.tokenFile, 'Fault-cleared startup must recover without manual deletion')
  const recoveredToken = readFileSync(recoveredReady.tokenFile!, 'utf8')
  const cli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', recoveredReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: recoveredToken }),
    encoding: 'utf8'
  })
  assert.equal(cli.status, 0, 'Recovered token must authenticate')
  await stopDaemon(recovered)
  const again = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const againReady = await again.ready
  assert.ok(againReady?.tokenFile, 'Repeated restart after incomplete restoration must succeed')
  await stopDaemon(again)
})

type SingleRenameMode = 'backup-token' | 'backup-marker' | 'publish-marker' | 'publish-token'

function singleRenameFailurePreload(root: string, mode: SingleRenameMode): string {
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

function fallbackInterruptionPreload(root: string): string {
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

test('trussd preserves the exact managed pair on each single rename failure', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-single-failure-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const dataDir = join(root, 'data')
  const initial = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const initialReady = await initial.ready
  assert.ok(initialReady?.tokenFile)
  const previousToken = readFileSync(initialReady.tokenFile!, 'utf8')
  await stopDaemon(initial)
  const tokenPath = join(dataDir, 'token')
  const markerPath = join(dataDir, '.token-managed')
  const beforeToken = readFileSync(tokenPath)
  const beforeMarker = readFileSync(markerPath)
  const beforeTokenMode = statSync(tokenPath).mode & 0o777
  const beforeMarkerMode = statSync(markerPath).mode & 0o777

  for (const mode of ['backup-token', 'backup-marker', 'publish-marker', 'publish-token'] as const) {
    const failed = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'], {
      NODE_OPTIONS: `--import=${singleRenameFailurePreload(root, mode)}`
    })
    assert.equal(await failed.ready, undefined, `Single ${mode} failure must prevent readiness`)
    assert.equal((await failed.exited)[0], 1)
    assert.equal(failed.stdout().trim(), '')
    assert.equal(
      failed.stdout().includes(previousToken) || failed.stderr().includes(previousToken),
      false,
      `Single ${mode} failure must not include credentials`
    )
    assert.equal(/restoration incomplete/i.test(failed.stderr()), false, `Single ${mode} failure must restore the pair`)
    assert.equal(readFileSync(tokenPath).equals(beforeToken), true, `Token bytes changed for ${mode}`)
    assert.equal(readFileSync(markerPath).equals(beforeMarker), true, `Metadata bytes changed for ${mode}`)
    assert.equal(statSync(tokenPath).mode & 0o777, beforeTokenMode, `Token mode changed for ${mode}`)
    assert.equal(statSync(markerPath).mode & 0o777, beforeMarkerMode, `Metadata mode changed for ${mode}`)
    assert.equal(lstatSync(tokenPath).nlink, 1)
    assert.equal(lstatSync(markerPath).nlink, 1)
    assertNoTempFiles(dataDir)
  }

  const recovered = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const recoveredReady = await recovered.ready
  assert.ok(recoveredReady?.tokenFile, 'Fault-cleared startup must succeed after single failures')
  const nextToken = readFileSync(recoveredReady.tokenFile!, 'utf8')
  assert.notEqual(nextToken, previousToken)
  const staleCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', recoveredReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: previousToken }),
    encoding: 'utf8'
  })
  assert.notEqual(staleCli.status, 0)
  const currentCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', recoveredReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: nextToken }),
    encoding: 'utf8'
  })
  assert.equal(currentCli.status, 0, 'Rotated token must authenticate after single failures')
  await stopDaemon(recovered)

  const again = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const againReady = await again.ready
  assert.ok(againReady?.tokenFile, 'Repeated restart must succeed')
  const finalToken = readFileSync(againReady.tokenFile!, 'utf8')
  assert.notEqual(finalToken, nextToken)
  const finalCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', againReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: finalToken }),
    encoding: 'utf8'
  })
  assert.equal(finalCli.status, 0, 'Repeated restart token must authenticate')
  await stopDaemon(again)
  assertNoTempFiles(dataDir)
})

test('trussd keeps public paths clean when fallback write and cleanup fail', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-fallback-fail-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const dataDir = join(root, 'data')
  const initial = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const initialReady = await initial.ready
  assert.ok(initialReady?.tokenFile)
  const previousToken = readFileSync(initialReady.tokenFile!, 'utf8')
  await stopDaemon(initial)

  const failed = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'], {
    NODE_OPTIONS: `--import=${fallbackInterruptionPreload(root)}`
  })
  assert.equal(await failed.ready, undefined, 'Interrupted recovery must prevent readiness')
  assert.equal((await failed.exited)[0], 1)
  assert.equal(failed.stdout().trim(), '')
  assert.equal(/restoration incomplete/i.test(failed.stderr()), true, 'Incomplete recovery must emit a diagnostic')
  assert.equal(
    failed.stdout().includes(previousToken) || failed.stderr().includes(previousToken),
    false,
    'Recovery diagnostic must not include credentials'
  )
  assert.equal(existsSync(join(dataDir, 'token')), false, 'Lone token must not be published')
  assert.equal(existsSync(join(dataDir, '.token-managed')), false, 'Partial metadata must not block restart')
  const metadataEntry = lstatSync(join(dataDir, '.token-managed'), { throwIfNoEntry: false })
  assert.equal(metadataEntry, undefined)

  const recovered = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const recoveredReady = await recovered.ready
  assert.ok(recoveredReady?.tokenFile, 'Fault-cleared startup must succeed without manual deletion')
  const nextToken = readFileSync(recoveredReady.tokenFile!, 'utf8')
  const cli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', recoveredReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: nextToken }),
    encoding: 'utf8'
  })
  assert.equal(cli.status, 0, 'Recovered token must authenticate')
  await stopDaemon(recovered)

  const again = spawnDaemon(t, ['--data-dir', dataDir, '--port', '0'])
  const againReady = await again.ready
  assert.ok(againReady?.tokenFile, 'Repeated restart must succeed')
  const finalToken = readFileSync(againReady.tokenFile!, 'utf8')
  assert.notEqual(finalToken, nextToken)
  const finalCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', againReady.wsUrl], {
    env: daemonEnv({ TRUSS_TOKEN: finalToken }),
    encoding: 'utf8'
  })
  assert.equal(finalCli.status, 0, 'Repeated restart token must authenticate')
  await stopDaemon(again)
})
