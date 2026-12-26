#!/usr/bin/env node
import assert from 'node:assert/strict'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import {
  copyFileSync, existsSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, statSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve, sep } from 'node:path'

const root = resolve(import.meta.dirname, '..')
const libraries = ['protocol', 'transport', 'orchestrator', 'runtime', 'sdk']
const packages = [...libraries, 'cli', 'trussd']
const build = { cwd: root, stdio: 'inherit', timeout: 180_000, killSignal: 'SIGKILL' }
execFileSync('pnpm', ['clean'], build)
execFileSync('pnpm', ['build'], build)

const dir = mkdtempSync(join(realpathSync(tmpdir()), 'truss-installed-'))
const env = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir }
const consumer = { cwd: dir, env, timeout: 90_000, killSignal: 'SIGKILL', encoding: 'utf8' }
let daemon
process.on('exit', () => {
  daemon?.kill('SIGKILL')
  rmSync(dir, { recursive: true, force: true })
})
process.on('SIGINT', () => process.exit(130))
process.on('SIGTERM', () => process.exit(143))

function install() {
  assert(!dir.startsWith(root + sep), 'Set TMPDIR outside the repository')
  for (const path of [...libraries.map(name => `packages/${name}`), 'apps/truss-cli', 'apps/trussd']) {
    execFileSync('pnpm', ['pack', '--pack-destination', dir], {
      ...build, cwd: join(root, path), stdio: ['ignore', 'ignore', 'inherit']
    })
  }
  const archives = readdirSync(dir).filter(file => file.endsWith('.tgz'))
  assert.equal(archives.length, packages.length)

  // Block registry fallback even if a packed dependency has the wrong version.
  writeFileSync(join(dir, '.npmrc'), '@truss:registry=http://127.0.0.1:1/\n')
  writeFileSync(join(dir, 'package.json'), '{"private":true,"type":"module"}')
  const tools = ['typescript', '@types/node'].map(name => {
    const { version } = JSON.parse(readFileSync(join(root, 'node_modules', name, 'package.json')))
    return `${name}@${version}`
  })
  execFileSync('npm', [
    'install', '--ignore-scripts', '--no-audit', '--no-fund', '--no-update-notifier', '--fetch-retries=1',
    ...archives.map(file => `./${file}`), ...tools
  ], { ...consumer, stdio: 'inherit' })
  const lock = JSON.parse(readFileSync(join(dir, 'package-lock.json')))
  const expected = packages.map(name => `node_modules/@truss/${name}`)
  const installed = Object.keys(lock.packages).filter(path => /(^|\/)node_modules\/@truss\/[^/]+$/.test(path))
  assert.deepEqual(installed.sort(), expected.sort(), 'Expected only the seven top-level Truss packages')
  for (const path of expected) {
    const entry = lock.packages[path]
    assert.equal(realpathSync(join(dir, path)), join(dir, path))
    assert(!entry.link && archives.some(file => entry.resolved === `file:${file}`),
      `Expected local archive for ${path}`)
  }
  verifyInstalledFiles()
}

function verifyInstalledFiles() {
  const required = [
    'LICENSE', 'package.json',
    'dist/index.js', 'dist/index.js.map', 'dist/index.d.ts', 'dist/index.d.ts.map'
  ]
  for (const name of packages) {
    const pkg = join(dir, 'node_modules/@truss', name)
    for (const file of required) {
      const path = join(pkg, file)
      assert(existsSync(path) && statSync(path).size > 0, `Missing installed ${name}/${file}`)
    }
    const manifest = JSON.parse(readFileSync(join(pkg, 'package.json'), 'utf8'))
    for (const target of Object.values(manifest.bin ?? {})) {
      const path = join(pkg, target)
      assert(existsSync(path) && statSync(path).size > 0, `Missing installed ${name} bin ${target}`)
    }
    for (const excluded of ['src', 'tsconfig.json', 'tsconfig.tsbuildinfo']) {
      assert(!existsSync(join(pkg, excluded)), `Unexpected shipped ${name}/${excluded}`)
    }
  }
  const fixture = join(dir, 'node_modules/@truss/runtime/fixtures/0.1.0.sql')
  assert(existsSync(fixture) && statSync(fixture).size > 0, 'Missing installed runtime fixture')
}

function compile() {
  copyFileSync(join(import.meta.dirname, 'installed-consumer.mts'), join(dir, 'consumer.mts'))
  const result = spawnSync('./node_modules/.bin/tsc', [
    '--strict', '--module', 'NodeNext', '--target', 'ES2023', '--types', 'node',
    '--noEmitOnError', '--listFiles', 'consumer.mts'
  ], { ...consumer, stdio: ['ignore', 'pipe', 'inherit'] })
  if (result.status !== 0) {
    console.error(result.stdout?.split('\n').filter(line => !line.startsWith(dir)).join('\n'))
    throw result.error ?? new Error('Installed consumer failed to compile')
  }
  const files = result.stdout.trim().split(/\r?\n/).map(file => realpathSync(resolve(dir, file)))
  for (const file of files) {
    assert(file.startsWith(dir + sep), `External TypeScript input: ${file}`)
    assert(/\.d\.[cm]?ts$/.test(file) || file === join(dir, 'consumer.mts'),
      `Unexpected source input: ${file}`)
  }
  for (const name of libraries) {
    assert(files.includes(join(dir, 'node_modules/@truss', name, 'dist/index.d.ts')),
      `Missing installed declarations for @truss/${name}`)
  }
}

function parseMessage(output, command) {
  // JSON syntax errors can include part of the generated token.
  try {
    return JSON.parse(output)
  } catch {
    throw new Error(`Invalid JSON from ${command}`)
  }
}

async function readReady() {
  let output = ''
  for await (const chunk of daemon.stdout) {
    output += chunk
    if (output.trimEnd().endsWith('}')) return parseMessage(output, 'trussd')
  }
  throw new Error('trussd exited before readiness')
}

async function smoke() {
  copyFileSync(join(import.meta.dirname, 'installed-imports.mjs'), join(dir, 'installed-imports.mjs'))
  const runtimeEnv = { ...env, NODE_OPTIONS: '--import=./installed-imports.mjs' }
  daemon = spawn('./node_modules/.bin/trussd', [
    '--host', '127.0.0.1', '--port', '0', '--data-dir', join(dir, 'data'), '--mock-workers'
  ], { cwd: dir, env: runtimeEnv, stdio: ['ignore', 'pipe', 'ignore'] })
  const closed = once(daemon, 'close')
  const timeout = setTimeout(() => daemon.kill('SIGKILL'), 10_000)
  try {
    const ready = await Promise.race([readReady(), closed.then(() => null)])
    clearTimeout(timeout)
    assert(ready?.status === 'ready' && ready.nodeId && ready.fingerprint && ready.token,
      'Expected a ready trussd with a node identity and token')
    assert(/^ws:\/\/127\.0\.0\.1:[1-9]\d*$/.test(ready.wsUrl))
    const options = {
      ...consumer, timeout: 15_000,
      env: { ...runtimeEnv, TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: ready.token }
    }
    const cli = spawnSync('./node_modules/.bin/truss', ['node', 'info'], options)
    if (cli.error) throw cli.error
    assert.equal(cli.status, 0, 'Installed truss node info failed')
    const info = parseMessage(cli.stdout, 'truss node info')
    assert(info.nodeId === ready.nodeId, 'CLI and daemon node IDs differ')
    assert(info.fingerprint === ready.fingerprint, 'CLI and daemon fingerprints differ')
    const sdk = spawnSync(process.execPath, ['consumer.mjs', ready.nodeId], options)
    if (sdk.status !== 0) {
      console.error(sdk.stderr?.replaceAll(ready.token, '[redacted]'))
      throw sdk.error ?? new Error('Installed SDK consumer failed')
    }
    assert(sdk.stdout.trim() === 'smoke completed', 'Missing SDK completion message')
  } finally {
    clearTimeout(timeout)
    daemon.kill('SIGTERM')
    const force = setTimeout(() => daemon.kill('SIGKILL'), 3_000)
    await closed.finally(() => clearTimeout(force))
  }
  assert.equal(daemon.exitCode, 0, 'trussd did not shut down cleanly')
}

console.log('Packing and installing seven local Truss archives')
install()
console.log('Compiling the strict TypeScript consumer')
compile()
console.log('Checking the installed daemon, CLI and SDK')
await smoke()
console.log('Installed packages passed. CLI identity matched and the mock task succeeded.')
