import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { createTrussClient } from '@truss/sdk'

const daemonEntry = join(import.meta.dirname, '../../trussd/dist/index.js')
const cliEntry = join(import.meta.dirname, 'index.js')

function cleanEnv(extra: Record<string, string> = {}): NodeJS.ProcessEnv {
  const env = { ...process.env, ...extra }
  if (!Object.hasOwn(extra, 'TRUSS_TOKEN')) delete env.TRUSS_TOKEN
  if (!Object.hasOwn(extra, 'TRUSS_URL')) delete env.TRUSS_URL
  return env
}

test('CLI and SDK keep tokens out of output on success and failure', { timeout: 20000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-cli-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const token = `synthetic-cli-token-${Math.random().toString(36).slice(2)}`
  const wrongToken = `synthetic-wrong-token-${Math.random().toString(36).slice(2)}`
  const daemon = spawn(process.execPath, [
    daemonEntry, '--data-dir', join(root, 'data'), '--port', '0', '--token', token
  ], { env: cleanEnv(), stdio: ['ignore', 'pipe', 'pipe'] })
  const closed = once(daemon, 'close')
  let stdout = ''
  let stderr = ''
  daemon.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk })
  daemon.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk })
  t.after(async () => {
    if (daemon.exitCode === null && daemon.signalCode === null) {
      daemon.kill('SIGKILL')
      await closed
    }
  })

  const ready = await new Promise<{ nodeId: string; wsUrl: string }>((resolve, reject) => {
    const check = (): void => {
      if (!stdout.trimEnd().endsWith('}')) return
      try {
        resolve(JSON.parse(stdout))
      } catch {
        reject(new Error('Invalid trussd readiness JSON'))
      }
    }
    daemon.stdout.on('data', check)
    closed.then(() => reject(new Error('trussd exited before readiness')))
    check()
  })
  assert.equal(JSON.stringify(ready).includes(token), false, 'Daemon readiness must not expose the token')

  const argCli = spawnSync(process.execPath, [cliEntry, 'node', 'info', '--url', ready.wsUrl, '--token', token], {
    env: cleanEnv(),
    encoding: 'utf8'
  })
  assert.equal(argCli.status, 0, 'CLI with --token failed')
  assert.equal(argCli.stdout.includes(token) || argCli.stderr.includes(token), false, 'CLI output leaked token')
  assert.equal(JSON.parse(argCli.stdout).nodeId, ready.nodeId)

  const envCli = spawnSync(process.execPath, [cliEntry, 'node', 'info'], {
    env: cleanEnv({ TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: token }),
    encoding: 'utf8'
  })
  assert.equal(envCli.status, 0, 'CLI with TRUSS_TOKEN failed')
  assert.equal(envCli.stdout.includes(token) || envCli.stderr.includes(token), false, 'CLI output leaked token')

  const failedCli = spawnSync(process.execPath, [cliEntry, 'node', 'info'], {
    env: cleanEnv({ TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: wrongToken }),
    encoding: 'utf8'
  })
  assert.notEqual(failedCli.status, 0, 'CLI accepted an invalid token')
  assert.equal(
    failedCli.stdout.includes(wrongToken) || failedCli.stderr.includes(wrongToken) ||
      failedCli.stdout.includes(token) || failedCli.stderr.includes(token),
    false,
    'Failed CLI output leaked a token'
  )

  const missingCli = spawnSync(process.execPath, [cliEntry, 'node', 'info'], {
    env: cleanEnv(),
    encoding: 'utf8'
  })
  assert.equal(missingCli.status, 1)
  assert.equal(
    missingCli.stdout.includes(token) || missingCli.stderr.includes(token),
    false,
    'Missing-token CLI output leaked a token'
  )

  const client = await createTrussClient({ endpoint: ready.wsUrl, token, defaultTimeoutMs: 3_000 })
  try {
    assert.equal((await client.node.info()).nodeId, ready.nodeId)
  } finally {
    await client.close()
  }
  await assert.rejects(
    createTrussClient({ endpoint: ready.wsUrl, token: wrongToken, defaultTimeoutMs: 3_000 }),
    (error: unknown) => {
      assert.ok(error instanceof Error)
      assert.equal(
        error.message.includes(wrongToken) || error.message.includes(token),
        false,
        'SDK error leaked a token'
      )
      return true
    }
  )

  daemon.kill('SIGTERM')
  assert.equal((await closed)[0], 0)
  assert.equal(
    stdout.includes(token) || stderr.includes(token),
    false,
    'Daemon output leaked the token'
  )
})
