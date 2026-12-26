import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { existsSync, mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, sep } from 'node:path'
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
