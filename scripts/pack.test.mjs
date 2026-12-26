import assert from 'node:assert/strict'
import { copyFileSync, cpSync, existsSync, mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { listFiles, publishablePackages, verifyInstalledPackage, verifySourceMaps } from './installed-files.mjs'

const root = join(import.meta.dirname, '..')

// pnpm 12 honors the workspace root .gitignore for packages without "files",
// so guard the explicit package contents even when CI runs pnpm 10.
for (const pkg of publishablePackages) {
  test(`${pkg.directory} explicitly packs compiled output and sources`, () => {
    const packageDir = join(root, pkg.directory)
    const manifest = JSON.parse(readFileSync(join(packageDir, 'package.json'), 'utf8'))
    assert.deepEqual(manifest.files, pkg.files)
    for (const entry of pkg.files) {
      const path = join(packageDir, entry)
      assert(existsSync(path) && statSync(path).isDirectory(), `Missing ${pkg.directory}/${entry}`)
      assert(listFiles(path).length > 0, `Empty ${pkg.directory}/${entry}`)
    }
    for (const target of Object.values(manifest.bin ?? {})) {
      const path = join(packageDir, target)
      assert(existsSync(path) && statSync(path).size > 0, `Missing ${pkg.directory} bin ${target}`)
    }
    for (const file of listFiles(join(packageDir, 'src')).filter(file => file.endsWith('.ts'))) {
      const base = file.slice(0, -'.ts'.length)
      for (const output of [`${base}.js`, `${base}.js.map`, `${base}.d.ts`, `${base}.d.ts.map`]) {
        const path = join(packageDir, 'dist', output)
        assert(existsSync(path) && statSync(path).size > 0, `Missing ${pkg.directory}/dist/${output}`)
      }
    }
    verifySourceMaps(packageDir, pkg.directory)
  })
}

function createRuntimeInstall(t) {
  const dir = mkdtempSync(join(tmpdir(), 'truss-pack-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const pkgDir = join(dir, 'node_modules/@truss/runtime')
  const runtime = join(root, 'packages/runtime')
  cpSync(join(runtime, 'dist'), join(pkgDir, 'dist'), { recursive: true })
  cpSync(join(runtime, 'src'), join(pkgDir, 'src'), { recursive: true })
  cpSync(join(runtime, 'fixtures'), join(pkgDir, 'fixtures'), { recursive: true })
  copyFileSync(join(runtime, 'package.json'), join(pkgDir, 'package.json'))
  copyFileSync(join(root, 'LICENSE'), join(pkgDir, 'LICENSE'))
  return dir
}

const runtime = publishablePackages.find(pkg => pkg.name === 'runtime')

test('installed verification rejects a missing non-entry runtime.js.map', t => {
  const dir = createRuntimeInstall(t)
  verifyInstalledPackage(runtime, root, dir)
  rmSync(join(dir, 'node_modules/@truss/runtime/dist/runtime.js.map'))
  assert.throws(() => verifyInstalledPackage(runtime, root, dir), /Installed runtime\/dist files differ/)
})

test('installed verification rejects a missing mapped source file', t => {
  const dir = createRuntimeInstall(t)
  verifyInstalledPackage(runtime, root, dir)
  const pkgDir = join(dir, 'node_modules/@truss/runtime')
  rmSync(join(pkgDir, 'src/runtime.ts'))
  assert.throws(() => verifySourceMaps(pkgDir, 'runtime'), /Missing runtime source \.\.\/src\/runtime\.ts/)
  assert.throws(() => verifyInstalledPackage(runtime, root, dir), /Installed runtime\/src files differ/)
})
