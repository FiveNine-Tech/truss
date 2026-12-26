import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync, StatementSync } from 'node:sqlite'
import test, { type TestContext } from 'node:test'
import { TrussStore } from '@truss/orchestrator'
import { TrussRuntime } from './runtime.js'

function database(t: TestContext) {
  const dataDir = mkdtempSync(join(tmpdir(), 'truss-schema-'))
  const path = join(dataDir, 'truss.sqlite')
  const db = new DatabaseSync(path)
  t.after(() => {
    db.close()
    rmSync(dataDir, { recursive: true, force: true })
  })
  const version = () => db.prepare('PRAGMA user_version').get()?.user_version
  return { dataDir, path, db, version }
}

test('empty and in-memory stores accept events', t => {
  const { path, version } = database(t)
  for (const file of [':memory:', path]) {
    const store = new TrussStore(file)
    try {
      assert.equal(store.appendEvent({ type: 'peer.disconnected', nodeId: 'node' }).seq, 1)
    } finally {
      store.close()
    }
  }
  assert.equal(version(), 2)
})

test('two opens preserve the unversioned 0.1.0 records and event cursor', t => {
  const { path, db, version } = database(t)
  db.exec(readFileSync(new URL('../fixtures/0.1.0.sql', import.meta.url), 'utf8'))
  const snapshot = () => db.prepare(
    "SELECT name FROM sqlite_schema WHERE type = 'table' AND name <> 'run_submissions' ORDER BY name"
  ).all().map(({ name }) => [name, db.prepare(`SELECT * FROM "${name}"`).all()])
  const before = snapshot()
  assert.equal(version(), 0)
  for (let i = 0; i < 2; i++) {
    const store = new TrussStore(path)
    try {
      assert.equal(store.getRun('r').status, 'succeeded')
      assert.equal(store.getGate('g').feedback, 'OK')
      const { artifact, annotations } = store.getArtifact('a')
      assert.equal(artifact.uri, 'file:///demo/result')
      assert.equal(annotations[0]?.comment, 'Looks good')
      assert.equal(store.listEvents({ afterSeq: 41 })[0]?.seq, 42)
      assert.deepEqual(store.listEvents({ afterSeq: 42 }), [])
      assert.deepEqual(snapshot(), before)
      assert.ok(db.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'run_submissions'").get())
      assert.equal(version(), 2)
    } finally {
      store.close()
    }
  }
})

test('a late DDL failure rolls back the schema and version before retry', t => {
  const { path, db, version } = database(t)
  db.exec('CREATE TABLE sentinel (id INTEGER); CREATE INDEX events ON sentinel(id)')
  assert.throws(() => new TrussStore(path), /index.*events/i)
  assert.equal(version(), 0)
  assert.deepEqual(db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'").all().map(row => row.name), ['sentinel'])
  db.exec('DROP INDEX events')
  new TrussStore(path).close()
  assert.equal(version(), 2)
})

test('a newer schema is refused before WAL and releases directory ownership', async t => {
  const { dataDir, db, version } = database(t)
  db.exec('PRAGMA user_version = 99')
  const open = () => new TrussRuntime({ dataDir, name: 'local' })
  assert.throws(open, /schema version 99.*newer.*2/i)
  assert.equal(version(), 99)
  assert.equal(db.prepare('PRAGMA journal_mode').get()?.journal_mode, 'delete')
  assert.equal(db.prepare('SELECT name FROM sqlite_schema').get(), undefined)
  db.exec('PRAGMA user_version = 0')
  await open().close()
  assert.equal(version(), 2)
})

test('failure after writing the version rolls back both changes and closes the store', t => {
  const { path, db, version } = database(t)
  const exec = DatabaseSync.prototype.exec
  let connection: DatabaseSync | undefined
  const fault = t.mock.method(DatabaseSync.prototype, 'exec', function (this: DatabaseSync, sql: string) {
    exec.call(this, sql)
    if (/PRAGMA user_version\s*=/.test(sql)) {
      connection = this
      assert.equal(this.prepare('PRAGMA user_version').get()?.user_version, 1)
      throw new Error('injected migration failure')
    }
  })
  assert.throws(() => new TrussStore(path), /injected migration failure/)
  fault.mock.restore()
  assert.equal(connection?.isOpen, false)
  assert.equal(version(), 0)
  assert.equal(db.prepare('SELECT name FROM sqlite_schema').get(), undefined)
})

test('a second direct opener can finish a WAL migration after the first version read', t => {
  const { path, db, version } = database(t)
  db.exec('PRAGMA journal_mode = WAL')
  db.exec(readFileSync(new URL('../fixtures/0.1.0.sql', import.meta.url), 'utf8'))
  const get: (this: StatementSync) => ReturnType<StatementSync['get']> = StatementSync.prototype.get
  let opened = false
  const hook = t.mock.method(StatementSync.prototype, 'get', function (this: StatementSync) {
    const row = get.call(this)
    if (!opened && row?.user_version === 0) {
      opened = true
      new TrussStore(path).close()
    }
    return row
  })
  new TrussStore(path).close()
  hook.mock.restore()
  assert.ok(opened)
  assert.equal(version(), 2)
  db.exec('BEGIN IMMEDIATE')
  try {
    const current = new TrussStore(path)
    try {
      assert.equal(current.getRun('r').status, 'succeeded')
    } finally {
      current.close()
    }
  } finally {
    db.exec('ROLLBACK')
  }
})
