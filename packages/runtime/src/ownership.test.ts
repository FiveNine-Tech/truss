import assert from 'node:assert/strict'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { TrussStore } from '@truss/orchestrator'
import { TrussRuntime } from './runtime.js'

test('ownership spans initialization and shutdown, independently of store connections', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'truss-runtime-'))
  t.after(() => rmSync(dataDir, { recursive: true, force: true }))
  const open = () => new TrussRuntime({ name: 'local', dataDir })
  const identity = join(dataDir, 'identity.json')
  writeFileSync(identity, '{')
  assert.throws(open, SyntaxError)
  rmSync(identity)
  const runtime = open()
  const raw = new TrussStore(join(dataDir, 'truss.sqlite'))
  raw.close()
  writeFileSync(identity, '{')
  assert.throws(open, /already owned/)
  rmSync(identity)
  const closing = runtime.close()
  assert.throws(open, /already owned/)
  await closing
  const failed = open()
  await assert.rejects(failed.listen({ token: 'test', ws: { port: -1 } }), RangeError)
  await open().close()
})
