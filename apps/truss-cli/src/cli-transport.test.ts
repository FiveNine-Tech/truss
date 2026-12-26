import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'

const daemonEntry = join(import.meta.dirname, '../../trussd/dist/index.js')
const cliEntry = join(import.meta.dirname, 'index.js')
const tlsHelpersUrl = new URL('../../../scripts/test-tls-fixture.mjs', import.meta.url).href

interface TlsFixture {
  caFile: string
  ca: string
  server: { cert: string; key: string }
  mismatched: { cert: string; key: string }
  cleanup(): void
}

interface TlsTerminator {
  endpoint: string
  upstreamConnections(): number
  close(): Promise<void>
}

async function loadTlsHelpers(): Promise<{
  createTlsFixture(): TlsFixture
  startTlsTerminator(options: {
    cert: string
    key: string
    targetPort: number
  }): Promise<TlsTerminator>
}> {
  return (await import(tlsHelpersUrl)) as never
}

function cleanEnv(extra: Record<string, string>): NodeJS.ProcessEnv {
  const env = { ...process.env, ...extra }
  for (const key of ['TRUSS_TOKEN', 'TRUSS_URL', 'NODE_EXTRA_CA_CERTS']) {
    if (!Object.hasOwn(extra, key)) delete env[key]
  }
  return env
}

async function startDaemon(t: test.TestContext, root: string, token: string) {
  const daemon = spawn(process.execPath, [
    daemonEntry,
    '--data-dir', join(root, 'data'),
    '--host', '127.0.0.1',
    '--port', '0',
    '--token', token
  ], { env: cleanEnv({ HOME: root }), stdio: ['ignore', 'pipe', 'pipe'] })
  const closed = once(daemon, 'close')
  let stdout = ''
  let stderr = ''
  daemon.stdout.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk })
  daemon.stderr.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })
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
    closed.then(() => reject(new Error(`trussd exited before readiness: ${stderr}`)))
    check()
  })
  t.after(async () => {
    if (daemon.exitCode === null && daemon.signalCode === null) {
      daemon.kill('SIGTERM')
      const [code] = await closed
      assert.equal(code, 0, 'daemon did not stop cleanly')
    }
  })
  return { ready, port: Number(new URL(ready.wsUrl).port), output: () => stdout + stderr }
}

function runCli(args: string[], env: NodeJS.ProcessEnv): Promise<{
  status: number | null
  stdout: string
  stderr: string
}> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliEntry, ...args], {
      env,
      stdio: ['ignore', 'pipe', 'pipe']
    })
    let stdout = ''
    let stderr = ''
    child.stdout.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk })
    child.stderr.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })
    const timer = setTimeout(() => {
      child.kill('SIGKILL')
      reject(new Error(`CLI timed out: ${stderr}`))
    }, 10_000)
    child.once('error', (error) => {
      clearTimeout(timer)
      reject(error)
    })
    child.once('close', (status) => {
      clearTimeout(timer)
      resolve({ status, stdout, stderr })
    })
  })
}

test('CLI uses trusted TLS and rejects insecure or untrusted transports without leaking tokens', {
  timeout: 30000
}, async (t) => {
  const helpers = await loadTlsHelpers()
  const fixture = helpers.createTlsFixture()
  t.after(() => fixture.cleanup())
  const root = mkdtempSync(join(tmpdir(), 'truss-cli-transport-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const token = `synthetic-cli-transport-${Math.random().toString(36).slice(2)}`
  const daemon = await startDaemon(t, root, token)
  const trusted = await helpers.startTlsTerminator({
    ...fixture.server,
    targetPort: daemon.port
  })
  const mismatched = await helpers.startTlsTerminator({
    ...fixture.mismatched,
    targetPort: daemon.port
  })
  t.after(async () => {
    await trusted.close()
    await mismatched.close()
  })

  const trustedCli = await runCli(
    ['node', 'info', '--url', trusted.endpoint, '--token', token],
    cleanEnv({ HOME: root, TMPDIR: root, NODE_EXTRA_CA_CERTS: fixture.caFile })
  )
  assert.equal(trustedCli.status, 0, trustedCli.stderr)
  assert.equal(JSON.parse(trustedCli.stdout).nodeId, daemon.ready.nodeId)
  assert.equal(trustedCli.stdout.includes(token) || trustedCli.stderr.includes(token), false)
  assert.equal(trusted.upstreamConnections(), 1)

  const plaintextCli = await runCli(
    ['node', 'info', '--url', `ws://0.0.0.0:${daemon.port}`, '--token', token],
    cleanEnv({ HOME: root, TMPDIR: root })
  )
  assert.notEqual(plaintextCli.status, 0)
  assert.match(plaintextCli.stderr, /loopback/i)
  assert.equal(plaintextCli.stdout.includes(token) || plaintextCli.stderr.includes(token), false)

  const untrustedCli = await runCli(
    ['node', 'info', '--url', trusted.endpoint, '--token', token],
    cleanEnv({ HOME: root, TMPDIR: root })
  )
  assert.notEqual(untrustedCli.status, 0)
  assert.equal(untrustedCli.stdout.includes(token) || untrustedCli.stderr.includes(token), false)
  const envDisabled = await runCli(
    ['node', 'info', '--url', trusted.endpoint, '--token', token],
    cleanEnv({ HOME: root, TMPDIR: root, NODE_TLS_REJECT_UNAUTHORIZED: '0' })
  )
  assert.notEqual(envDisabled.status, 0, 'TLS verification must not be disabled by environment')
  assert.equal(envDisabled.stdout.includes(token) || envDisabled.stderr.includes(token), false)
  assert.equal(trusted.upstreamConnections(), 1)
  const trustedBefore = trusted.upstreamConnections()
  const mismatchCli = await runCli(
    ['node', 'info', '--url', mismatched.endpoint, '--token', token],
    cleanEnv({ HOME: root, TMPDIR: root, NODE_EXTRA_CA_CERTS: fixture.caFile })
  )
  assert.notEqual(mismatchCli.status, 0)
  assert.match(mismatchCli.stderr, /altname|Hostname|IP:/i)
  assert.equal(mismatchCli.stdout.includes(token) || mismatchCli.stderr.includes(token), false)
  assert.equal(trusted.upstreamConnections(), trustedBefore)
  assert.equal(mismatched.upstreamConnections(), 0)
  assert.equal(daemon.output().includes(token), false)
})
