import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import {
  chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test, { type TestContext } from 'node:test'

const daemonEntry = join(import.meta.dirname, 'index.js')
const cliEntry = join(import.meta.dirname, '../../truss-cli/dist/index.js')

interface ReadyMessage {
  status: string
  nodeId: string
  wsUrl: string
  [key: string]: unknown
}

const OPERATOR_TOKEN = 'synthetic-daemon-operator'
const PEER_A = 'synthetic-daemon-peer-a'
const PEER_B = 'synthetic-daemon-peer-b'

function daemonEnv(extra: Record<string, string> = {}): NodeJS.ProcessEnv {
  const env = { ...process.env }
  for (const key of ['TRUSS_TOKEN', 'TRUSS_PEER_TOKENS_FILE', 'TRUSS_PEER_TOKENS']) {
    if (!Object.hasOwn(extra, key)) delete env[key]
  }
  return { ...env, ...extra }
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
    child,
    ready,
    exited,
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

function assertNoSecrets(output: string, secrets: readonly string[], label: string): void {
  for (const secret of secrets) {
    assert.equal(output.includes(secret), false, `${label} must not include ${secret}`)
  }
}

function writeTokenFile(path: string, content: string, mode = 0o600): void {
  writeFileSync(path, content, { mode })
  chmodSync(path, mode)
}

function runCli(url: string, token: string): { status: number | null; output: string } {
  const result = spawnSync(process.execPath, [cliEntry, 'workspace', 'list', '--url', url], {
    env: daemonEnv({ TRUSS_TOKEN: token }),
    encoding: 'utf8'
  })
  assert.equal(result.error, undefined)
  return { status: result.status, output: `${result.stdout}${result.stderr}` }
}

test('trussd accepts peer tokens from secure file or environment without leaking them', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-peer-config-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const peerFile = join(root, 'peer-tokens')
  writeTokenFile(peerFile, `${PEER_A}\n${PEER_B}\n`)
  const sources = [
    { name: 'file-arg', args: ['--peer-tokens-file', peerFile], env: {} },
    { name: 'file-env', args: [], env: { TRUSS_PEER_TOKENS_FILE: peerFile } },
    { name: 'inline-env', args: [], env: { TRUSS_PEER_TOKENS: `${PEER_A},${PEER_B}` } }
  ] as const
  for (const source of sources) {
    const dataDir = join(root, source.name)
    const daemon = spawnDaemon(
      t,
      ['--data-dir', dataDir, '--port', '0', '--token', OPERATOR_TOKEN, ...source.args],
      source.env
    )
    const ready = await daemon.ready
    assert.ok(ready, `${source.name} must start`)
    assert.equal(ready.status, 'ready')
    assert.equal(Object.hasOwn(ready, 'token'), false)
    assert.equal(Object.hasOwn(ready, 'tokenFile'), false)
    assert.equal(Object.hasOwn(ready, 'peerTokens'), false)
    assertNoSecrets(daemon.stdout(), [OPERATOR_TOKEN, PEER_A, PEER_B], `${source.name} readiness`)
    assertNoSecrets(daemon.stderr(), [OPERATOR_TOKEN, PEER_A, PEER_B], `${source.name} startup stderr`)

    for (const token of [PEER_A, PEER_B]) {
      const peerInfo: { status: number | null; stdout: string; stderr: string; error?: Error } = spawnSync(
        process.execPath,
        [cliEntry, 'node', 'info', '--url', ready.wsUrl],
        { env: daemonEnv({ TRUSS_TOKEN: token }), encoding: 'utf8' }
      )
      assert.equal(peerInfo.status, 0, `${source.name} peer node.info failed`)
      assert.equal(JSON.parse(peerInfo.stdout).nodeId, ready.nodeId)
      assertNoSecrets(`${peerInfo.stdout}${peerInfo.stderr}`, [token, OPERATOR_TOKEN], `${source.name} peer info`)
    }
    const denied = runCli(ready.wsUrl, PEER_A)
    assert.notEqual(denied.status, 0, `${source.name} peer must not list workspaces`)
    assert.match(denied.output, /not authorized|UNAUTHORIZED/i)
    assertNoSecrets(denied.output, [PEER_A, PEER_B, OPERATOR_TOKEN], `${source.name} peer denial`)

    const operator = runCli(ready.wsUrl, OPERATOR_TOKEN)
    assert.equal(operator.status, 0, `${source.name} operator must remain unrestricted`)
    assertNoSecrets(operator.output, [OPERATOR_TOKEN, PEER_A, PEER_B], `${source.name} operator output`)
    assert.equal(existsSync(join(dataDir, 'token')), false, 'Explicit operator token must not create a handoff file')

    await stopDaemon(daemon)
    assertNoSecrets(daemon.stdout(), [OPERATOR_TOKEN, PEER_A, PEER_B], `${source.name} stdout`)
    assertNoSecrets(daemon.stderr(), [OPERATOR_TOKEN, PEER_A, PEER_B], `${source.name} stderr`)
  }
})

test('trussd rejects invalid or conflicting peer token configuration without echoing secrets', { timeout: 30000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-peer-invalid-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))

  async function expectFailure(
    name: string,
    args: string[],
    env: Record<string, string>,
    pattern: RegExp,
    secrets: readonly string[]
  ): Promise<void> {
    const daemon = spawnDaemon(t, ['--data-dir', join(root, name), '--port', '0', ...args], env)
    assert.equal(await daemon.ready, undefined, `${name} must not become ready`)
    assert.equal((await daemon.exited)[0], 1, `${name} must exit nonzero`)
    assert.equal(daemon.stdout().trim(), '', `${name} must not print readiness`)
    assert.match(daemon.stderr(), pattern, `${name} must explain the rejection`)
    assertNoSecrets(daemon.stdout(), secrets, `${name} stdout`)
    assertNoSecrets(daemon.stderr(), secrets, `${name} stderr`)
  }

  const sentinel = 'synthetic-unsafe-peer-sentinel'
  const publicFile = join(root, 'public-file')
  writeTokenFile(publicFile, `${sentinel}\n`, 0o644)
  await expectFailure(
    'public',
    ['--token', OPERATOR_TOKEN, '--peer-tokens-file', publicFile],
    {},
    /Unsafe peer tokens file/,
    [OPERATOR_TOKEN, sentinel]
  )

  const safeTarget = join(root, 'safe-target')
  writeTokenFile(safeTarget, `${sentinel}\n`)
  const link = join(root, 'peer-link')
  symlinkSync(safeTarget, link)
  await expectFailure(
    'symlink',
    ['--token', OPERATOR_TOKEN, '--peer-tokens-file', link],
    {},
    /Unsafe peer tokens file/,
    [OPERATOR_TOKEN, sentinel]
  )
  assert.equal(readFileSync(safeTarget, 'utf8'), `${sentinel}\n`)

  const emptyFile = join(root, 'empty-file')
  writeTokenFile(emptyFile, '')
  await expectFailure(
    'empty-file',
    ['--token', OPERATOR_TOKEN, '--peer-tokens-file', emptyFile],
    {},
    /non-empty/,
    [OPERATOR_TOKEN]
  )

  const blankLineFile = join(root, 'blank-line')
  writeTokenFile(blankLineFile, `${sentinel}\n\n`)
  await expectFailure(
    'blank-line',
    ['--token', OPERATOR_TOKEN, '--peer-tokens-file', blankLineFile],
    {},
    /must not be empty/,
    [OPERATOR_TOKEN, sentinel]
  )

  const duplicateFile = join(root, 'duplicate')
  writeTokenFile(duplicateFile, `${sentinel}\n${sentinel}\n`)
  await expectFailure(
    'duplicate-file',
    ['--token', OPERATOR_TOKEN, '--peer-tokens-file', duplicateFile],
    {},
    /duplicate/,
    [OPERATOR_TOKEN, sentinel]
  )

  const conflictFile = join(root, 'conflict')
  writeTokenFile(conflictFile, `${sentinel}\n`)
  await expectFailure(
    'operator-conflict',
    ['--token', sentinel, '--peer-tokens-file', conflictFile],
    {},
    /duplicate/,
    [sentinel]
  )

  const bothFile = join(root, 'both-file')
  writeTokenFile(bothFile, `${PEER_A}\n`)
  await expectFailure(
    'both-sources',
    ['--token', OPERATOR_TOKEN, '--peer-tokens-file', bothFile],
    { TRUSS_PEER_TOKENS: PEER_B },
    /not both/,
    [OPERATOR_TOKEN, PEER_A, PEER_B]
  )

  await expectFailure(
    'empty-inline',
    ['--token', OPERATOR_TOKEN],
    { TRUSS_PEER_TOKENS: '' },
    /non-empty/,
    [OPERATOR_TOKEN]
  )

  await expectFailure(
    'empty-path',
    ['--token', OPERATOR_TOKEN, '--peer-tokens-file', ''],
    {},
    /must not be empty/,
    [OPERATOR_TOKEN]
  )

  await expectFailure(
    'duplicate-inline',
    ['--token', OPERATOR_TOKEN],
    { TRUSS_PEER_TOKENS: `${PEER_A},${PEER_A}` },
    /duplicate/,
    [OPERATOR_TOKEN, PEER_A]
  )
})
