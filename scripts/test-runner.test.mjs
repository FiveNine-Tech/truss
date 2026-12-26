import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'

const runner = join(import.meta.dirname, 'test.mjs')

for (const [name, body, expected] of [
  ['blank file', '', 1],
  ['empty suite', 'describe("suite", () => {})', 1],
  ['skipped only', 'test.skip("skip")', 1],
  ['TODO only', 'test.todo("todo")', 1],
  ['imported test only', 'import "./helper.js"', 1],
  ['mixed', 'test.skip("skip"); test("runs", () => {})', 0]
]) {
  test(`required file with a passing sibling: ${name}`, (t) => {
    const cwd = mkdtempSync(join(tmpdir(), 'truss-tests-'))
    t.after(() => rmSync(cwd, { recursive: true }))
    mkdirSync(join(cwd, 'src'))
    mkdirSync(join(cwd, 'dist/nested'), { recursive: true })
    const source = body ? `import { test, describe } from 'node:test'\n${body}` : '\n'
    writeFileSync(join(cwd, 'src/required.test.ts'), source)
    writeFileSync(join(cwd, 'dist/required.test.js'), source)
    writeFileSync(join(cwd, 'dist/helper.js'), 'import test from "node:test"; test("helper", () => {})')
    writeFileSync(join(cwd, 'dist/nested/other.test.js'), 'import test from "node:test"; test("sibling", () => {})')

    const result = spawnSync(process.execPath, [runner, 'required.test.ts'], {
      cwd,
      encoding: 'utf8',
      env: { ...process.env, NODE_TEST_CONTEXT: undefined }
    })
    assert.equal(result.status, expected, result.stdout + result.stderr)
    assert.match(result.stdout, /sibling/)
    if (expected) assert.match(result.stderr, /No tests ran in .*required\.test\.js/)
  })
}
