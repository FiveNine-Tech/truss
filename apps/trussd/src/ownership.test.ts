import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtempSync, readFileSync, rmSync, statSync, symlinkSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test, { type TestContext } from 'node:test'
import { TrussRuntime } from '@truss/runtime'

function launch(t: TestContext, dir: string, port = '0') {
  const child = spawn(process.execPath, [
    join(import.meta.dirname, 'index.js'), '--data-dir', dir, '--port', port, '--token', 'test-secret'
  ])
  const exited = once(child, 'close')
  t.after(async () => {
    child.kill('SIGKILL')
    await exited
  })
  let stderr = ''
  child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk })
  const ready = new Promise<{ nodeId: string; wsUrl: string } | undefined>((resolve, reject) => {
    let stdout = ''
    child.stdout.setEncoding('utf8').on('data', chunk => {
      stdout += chunk
      if (stdout.endsWith('\n}\n')) {
        try {
          assert.doesNotMatch(stdout, /test-secret/, 'trussd readiness must not expose the token')
          const parsed = JSON.parse(stdout)
          assert.equal(Object.hasOwn(parsed, 'token'), false, 'trussd readiness must not include a token field')
          resolve(parsed)
        } catch (error) {
          reject(error)
        }
      }
    })
    exited.then(() => resolve(undefined), reject)
  })
  return {
    ready,
    async rejected(pattern: RegExp) {
      assert.equal(Boolean(await ready), false)
      assert.equal((await exited)[0], 1)
      assert.match(stderr, pattern)
      assert.doesNotMatch(stderr, /test-secret|PRIVATE KEY/)
    },
    async stop(signal: NodeJS.Signals) {
      child.kill(signal)
      const [code, cause] = await exited
      if (signal === 'SIGKILL') assert.equal(cause, signal)
      else assert.equal(code, 0)
      assert.doesNotMatch(stderr, /test-secret|PRIVATE KEY/)
    }
  }
}

test('one daemon owns a local directory across aliases and restarts', { timeout: 20000 }, async t => {
  const root = mkdtempSync(join(tmpdir(), 'truss-owner-'))
  const dir = join(root, 'node')
  const alias = join(root, 'alias')
  const conflict = /data directory is already owned/
  try {
    const a = launch(t, dir)
    const b = launch(t, dir)
    const [first, second] = await Promise.all([a.ready, b.ready])
    assert.equal(Number(!!first) + Number(!!second), 1)
    const info = first ?? second
    assert.ok(info)
    await (first ? b : a).rejected(conflict)
    const identity = () => readFileSync(join(dir, 'identity.json'), 'utf8')
    const original = identity()
    assert.equal(JSON.parse(original).nodeId, info.nodeId)
    symlinkSync(dir, alias, 'junction')
    await launch(t, alias).rejected(conflict)
    await launch(t, dir).rejected(conflict)
    const other = launch(t, join(root, 'other'))
    const peer = await other.ready
    assert.ok(peer)
    assert.notEqual(peer.nodeId, info.nodeId)
    await (first ? a : b).stop('SIGTERM')
    await launch(t, dir, new URL(peer.wsUrl).port).rejected(/EADDRINUSE/)
    const next = launch(t, alias)
    assert.equal((await next.ready)?.nodeId, info.nodeId)
    await next.stop('SIGKILL')
    const last = launch(t, dir)
    assert.equal((await last.ready)?.nodeId, info.nodeId)
    assert.ok(identity() === original, 'identity changed')
    await last.stop('SIGTERM')
    await other.stop('SIGTERM')
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
})

test('reading the lock in the owner process preserves exclusion', { timeout: 20000 }, async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'truss-read-'))
  const owner = new TrussRuntime({ name: 'embedded', dataDir })
  try {
    await owner.listen({ ws: { port: 0 }, token: 'test-secret' })
    const lock = join(dataDir, 'runtime-lock.sqlite')
    const inode = statSync(lock).ino
    await launch(t, dataDir).rejected(/already owned/)
    readFileSync(lock)
    assert.equal(statSync(lock).ino, inode)
    await launch(t, dataDir).rejected(/already owned/)
    await owner.close()

    const next = launch(t, dataDir)
    assert.equal((await next.ready)?.nodeId, owner.identity.nodeId)
    await next.stop('SIGKILL')
    const last = launch(t, dataDir)
    assert.equal((await last.ready)?.nodeId, owner.identity.nodeId)
    await last.stop('SIGTERM')
  } finally {
    await owner.close()
    rmSync(dataDir, { recursive: true, force: true })
  }
})
