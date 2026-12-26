import assert from 'node:assert/strict'
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs'
import { dirname, join, resolve, sep } from 'node:path'

export const publishablePackages = [
  { name: 'protocol', directory: 'packages/protocol', files: ['dist', 'src'] },
  { name: 'transport', directory: 'packages/transport', files: ['dist', 'src'] },
  { name: 'orchestrator', directory: 'packages/orchestrator', files: ['dist', 'src'] },
  { name: 'runtime', directory: 'packages/runtime', files: ['dist', 'src', 'fixtures'] },
  { name: 'sdk', directory: 'packages/sdk', files: ['dist', 'src'] },
  { name: 'cli', directory: 'apps/truss-cli', files: ['dist', 'src'] },
  { name: 'trussd', directory: 'apps/trussd', files: ['dist', 'src'] }
]

export function listFiles(directory) {
  return readdirSync(directory, { withFileTypes: true }).flatMap(entry =>
    entry.isDirectory()
      ? listFiles(join(directory, entry.name)).map(file => join(entry.name, file))
      : [entry.name]
  ).sort()
}

export function verifySourceMaps(packageDir, label) {
  const srcDir = join(packageDir, 'src')
  for (const file of listFiles(join(packageDir, 'dist')).filter(file => file.endsWith('.map'))) {
    const mapPath = join(packageDir, 'dist', file)
    const map = JSON.parse(readFileSync(mapPath, 'utf8'))
    assert(Array.isArray(map.sources) && map.sources.length > 0, `Missing sources in ${label}/dist/${file}`)
    for (const source of map.sources) {
      const target = resolve(dirname(mapPath), map.sourceRoot ?? '', source)
      assert(target.startsWith(srcDir + sep), `Map source outside src in ${label}/dist/${file}: ${source}`)
      assert(existsSync(target) && statSync(target).isFile(),
        `Missing ${label} source ${source} referenced by dist/${file}`)
    }
  }
}

export function verifyInstalledPackage({ name, directory, files }, root, installDir) {
  const source = join(root, directory)
  const installed = join(installDir, 'node_modules/@truss', name)
  const manifest = JSON.parse(readFileSync(join(installed, 'package.json'), 'utf8'))
  const license = join(installed, 'LICENSE')
  assert(existsSync(license) && statSync(license).size > 0, `Missing installed ${name} license`)
  for (const target of Object.values(manifest.bin ?? {})) {
    const path = join(installed, target)
    assert(existsSync(path) && statSync(path).size > 0, `Missing installed ${name} bin ${target}`)
  }
  for (const excluded of ['tsconfig.json', 'tsconfig.tsbuildinfo']) {
    assert(!existsSync(join(installed, excluded)), `Unexpected shipped ${name}/${excluded}`)
  }
  for (const entry of files) {
    const built = listFiles(join(source, entry))
    assert(existsSync(join(installed, entry)) && statSync(join(installed, entry)).isDirectory(),
      `Missing installed ${name}/${entry}`)
    assert.deepEqual(listFiles(join(installed, entry)), built, `Installed ${name}/${entry} files differ`)
    for (const file of built) {
      assert(
        readFileSync(join(source, entry, file)).equals(readFileSync(join(installed, entry, file))),
        `Installed ${name}/${entry}/${file} differs from the build`
      )
    }
  }
  verifySourceMaps(installed, name)
}
