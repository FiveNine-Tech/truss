import assert from 'node:assert/strict'
import { existsSync, readFileSync, statSync } from 'node:fs'
import { join } from 'node:path'
import test from 'node:test'

const root = join(import.meta.dirname, '..')
const expectedFiles = new Map([
  ['packages/protocol', ['dist']],
  ['packages/transport', ['dist']],
  ['packages/orchestrator', ['dist']],
  ['packages/runtime', ['dist', 'fixtures']],
  ['packages/sdk', ['dist']],
  ['apps/truss-cli', ['dist']],
  ['apps/trussd', ['dist']]
])

// pnpm 12 honors the workspace root .gitignore for packages without "files",
// so guard the explicit package contents even when CI runs pnpm 10.
for (const [directory, files] of expectedFiles) {
  test(`${directory} explicitly packs compiled output`, () => {
    const pkg = join(root, directory)
    const manifest = JSON.parse(readFileSync(join(pkg, 'package.json'), 'utf8'))
    assert.deepEqual(manifest.files, files)
    for (const entry of files) {
      const path = join(pkg, entry)
      assert(existsSync(path) && statSync(path).isDirectory(), `Missing ${directory}/${entry}`)
    }
    for (const target of Object.values(manifest.bin ?? {})) {
      const path = join(pkg, target)
      assert(existsSync(path) && statSync(path).size > 0, `Missing ${directory} bin ${target}`)
    }
  })
}
