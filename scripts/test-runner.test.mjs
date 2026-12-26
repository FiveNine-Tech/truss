import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import ts from 'typescript'

const runner = join(import.meta.dirname, 'test.mjs')

function buildFixture(cwd, name, source) {
  const rootDir = join(cwd, 'src')
  const outDir = join(cwd, 'dist')
  const fileName = join(rootDir, `${name}.ts`)
  const output = join(outDir, `${name}.js`)
  const { outputText, sourceMapText } = ts.transpileModule(source, {
    fileName,
    compilerOptions: { rootDir, outDir, sourceMap: true, module: ts.ModuleKind.ESNext }
  })
  writeFileSync(fileName, source)
  writeFileSync(output, outputText)
  writeFileSync(`${output}.map`, sourceMapText)
}

for (const [name, body, expected] of [
  ['blank file', '', 1],
  ['empty suite', 'describe("suite", () => {})', 1],
  ['skipped only', 'test.skip("skip")', 1],
  ['TODO only', 'test.todo("todo")', 1],
  ['imported test only', 'import "./helper.js"', 1],
  ['mixed', 'test.skip("skip"); test("runs", () => {})', 0]
]) {
  test(`required file with a passing sibling: ${name}`, (t) => {
    const cwd = mkdtempSync(join(realpathSync(tmpdir()), 'truss-tests-'))
    t.after(() => rmSync(cwd, { recursive: true }))
    mkdirSync(join(cwd, 'src/nested'), { recursive: true })
    mkdirSync(join(cwd, 'dist/nested'), { recursive: true })
    const source = body ? `import { test, describe } from 'node:test'\n${body}` : '\n'
    buildFixture(cwd, 'required.test', source)
    buildFixture(cwd, 'helper', 'import test from "node:test"; test("helper", () => {})')
    buildFixture(cwd, 'nested/required.test', 'import test from "node:test"; test("sibling", () => {})')

    for (const flags of [[], ['--enable-source-maps']]) {
      const result = spawnSync(process.execPath, [...flags, runner, 'required.test.ts'], {
        cwd,
        encoding: 'utf8',
        env: { ...process.env, NODE_TEST_CONTEXT: undefined }
      })
      assert.equal(result.status, expected, result.stdout + result.stderr)
      assert.equal(result.stdout.match(/sibling/g)?.length, 1)
      if (name === 'imported test only') assert.match(result.stdout, /helper/)
      if (expected) {
        assert.ok(result.stderr.includes(`No tests ran in ${join(cwd, 'dist/required.test.js')}`), result.stderr)
      }
    }
  })
}
