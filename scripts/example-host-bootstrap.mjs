import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs'
import { join } from 'node:path'

export async function verifyExampleHostBootstrap({ dir, env, label }) {
  const root = mkdtempSync(join(env.TMPDIR ?? dir, 'host-bootstrap-'))
  const dataDir = join(root, 'data')
  const childEnv = { ...env }
  delete childEnv.TRUSS_TOKEN
  const child = spawn(
    process.execPath,
    ['dist/host.js', '--data-dir', dataDir, '--host', '127.0.0.1', '--port', '0'],
    { cwd: dir, env: childEnv, stdio: ['ignore', 'pipe', 'pipe'] }
  )
  let stdout = ''
  let stderr = ''
  child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk })
  child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk })
  const exited = once(child, 'close')
  const timer = setTimeout(() => child.kill('SIGKILL'), 10_000)
  try {
    const ready = await new Promise((resolve, reject) => {
      const check = () => {
        if (!stdout.trimEnd().endsWith('}')) return
        try {
          resolve(JSON.parse(stdout))
        } catch {
          reject(new Error(`Invalid ${label} readiness JSON`))
        }
      }
      child.stdout.on('data', check)
      exited.then(() => reject(new Error(`${label} host exited before readiness`)))
      check()
    })
    clearTimeout(timer)
    assert.equal(ready.status, 'ready')
    assert.equal(Object.hasOwn(ready, 'token'), false, `${label} readiness must not expose the token`)
    assert.equal(typeof ready.tokenFile, 'string', `${label} host must report a tokenFile`)
    assert.equal(statSync(ready.tokenFile).mode & 0o777, 0o600, `${label} token file must be owner-only`)
    assert.equal(statSync(dataDir).mode & 0o077, 0, `${label} data directory must be owner-only`)
    const token = readFileSync(ready.tokenFile, 'utf8')
    assert.equal(/^[A-Za-z0-9_-]{32}$/.test(token), true, `${label} generated token format`)
    assert.equal(
      stdout.includes(token) || stderr.includes(token),
      false,
      `${label} host output must not include the token`
    )
    const probe = [
      "import { createTrussClient } from '@truss/sdk'",
      "const client = await createTrussClient({ endpoint: process.env.TRUSS_URL, token: process.env.TRUSS_TOKEN, defaultTimeoutMs: 3000 })",
      'const info = await client.node.info()',
      'await client.close()',
      'console.log(info.nodeId)'
    ].join('; ')
    const sdk = spawnSync(process.execPath, ['--input-type=module', '-e', probe], {
      cwd: dir,
      env: { ...childEnv, TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: token },
      encoding: 'utf8'
    })
    if (sdk.error) throw sdk.error
    assert.equal(sdk.status, 0, `${label} SDK failed with the generated token`)
    assert.equal(sdk.stdout.trim(), ready.nodeId, `${label} SDK node ID differs`)
    assert.equal(
      sdk.stdout.includes(token) || sdk.stderr.includes(token),
      false,
      `${label} SDK output must not include the token`
    )
    child.kill('SIGTERM')
    const [code] = await exited
    assert.equal(code, 0, `${label} host did not shut down cleanly`)
    assert.equal(
      stdout.includes(token) || stderr.includes(token),
      false,
      `${label} shutdown output must not include the token`
    )
  } finally {
    clearTimeout(timer)
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL')
      await exited
    }
    rmSync(root, { recursive: true, force: true })
  }
}
