#!/usr/bin/env node
import assert from 'node:assert/strict'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import {
  copyFileSync, existsSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, statSync,
  writeFileSync
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve, sep } from 'node:path'
import { publishablePackages, verifyInstalledPackage } from './installed-files.mjs'

const root = resolve(import.meta.dirname, '..')
const libraries = ['protocol', 'transport', 'orchestrator', 'runtime', 'sdk']
const packages = [...libraries, 'cli', 'trussd']
const build = { cwd: root, stdio: 'inherit', timeout: 180_000, killSignal: 'SIGKILL' }
execFileSync('pnpm', ['clean'], build)
execFileSync('pnpm', ['build'], build)

const dir = mkdtempSync(join(realpathSync(tmpdir()), 'truss-installed-'))
const env = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir }
const consumer = { cwd: dir, env, timeout: 90_000, killSignal: 'SIGKILL', encoding: 'utf8' }
const children = new Set()
process.on('exit', () => {
  for (const child of children) child.kill('SIGKILL')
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
  for (const pkg of publishablePackages) verifyInstalledPackage(pkg, root, dir)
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

async function launchDaemon(runtimeEnv, args) {
  const child = spawn('./node_modules/.bin/trussd', [
    '--host', '127.0.0.1', '--port', '0', ...args
  ], { cwd: dir, env: runtimeEnv, stdio: ['ignore', 'pipe', 'pipe'] })
  children.add(child)
  let stdout = ''
  let stderr = ''
  child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk })
  child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk })
  const closed = once(child, 'close')
  closed.then(() => children.delete(child), () => children.delete(child))
  const timeout = setTimeout(() => child.kill('SIGKILL'), 10_000)
  try {
    const ready = await new Promise((resolveReady, rejectReady) => {
      let settled = false
      const check = () => {
        if (settled || !stdout.trimEnd().endsWith('}')) return
        settled = true
        try {
          resolveReady(JSON.parse(stdout))
        } catch {
          rejectReady(new Error('Invalid JSON from trussd'))
        }
      }
      child.stdout.on('data', check)
      closed.then(() => {
        if (settled) return
        settled = true
        rejectReady(new Error('trussd exited before readiness'))
      })
      check()
    })
    clearTimeout(timeout)
    return {
      child, closed, ready,
      stdout: () => stdout,
      stderr: () => stderr
    }
  } catch (error) {
    clearTimeout(timeout)
    child.kill('SIGKILL')
    await closed.catch(() => {})
    throw error
  }
}

async function stopDaemon(daemon) {
  if (daemon.child.exitCode === null && daemon.child.signalCode === null) daemon.child.kill('SIGTERM')
  const force = setTimeout(() => daemon.child.kill('SIGKILL'), 3_000)
  const [code] = await daemon.closed.finally(() => clearTimeout(force))
  assert.equal(code, 0, 'trussd did not shut down cleanly')
}

function readHandoffToken(ready, dataDir) {
  assert.equal(Object.hasOwn(ready, 'token'), false, 'trussd readiness must not expose the token')
  assert.equal(ready.tokenFile, join(dataDir, 'token'), 'Expected a tokenFile inside the data directory')
  const fileMode = statSync(ready.tokenFile).mode & 0o777
  assert.equal(fileMode, 0o600, 'Generated token file must be owner-only')
  assert.equal(statSync(dataDir).mode & 0o077, 0, 'Data directory must be private')
  const token = readFileSync(ready.tokenFile, 'utf8')
  assert(token.length >= 32 && !/\s/.test(token), 'Unexpected generated token format')
  return token
}

async function autoTokenSmoke(runtimeEnv) {
  const dataDir = join(dir, 'data')
  const daemon = await launchDaemon(runtimeEnv, ['--data-dir', dataDir, '--mock-workers'])
  let token
  try {
    const ready = daemon.ready
    assert(ready?.status === 'ready' && ready.nodeId && ready.fingerprint,
      'Expected a ready trussd with a node identity')
    assert(/^ws:\/\/127\.0\.0\.1:[1-9]\d*$/.test(ready.wsUrl))
    token = readHandoffToken(ready, dataDir)
    assert(!daemon.stdout().includes(token) && !daemon.stderr().includes(token),
      'trussd output must not include the generated token')
    const options = {
      ...consumer, timeout: 15_000,
      env: { ...runtimeEnv, TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: token }
    }
    const cli = spawnSync('./node_modules/.bin/truss', ['node', 'info'], options)
    if (cli.error) throw cli.error
    assert.equal(cli.status, 0, 'Installed truss node info failed')
    assert(!cli.stdout.includes(token) && !cli.stderr.includes(token),
      'CLI output must not include the auth token')
    const info = JSON.parse(cli.stdout)
    assert(info.nodeId === ready.nodeId, 'CLI and daemon node IDs differ')
    assert(info.fingerprint === ready.fingerprint, 'CLI and daemon fingerprints differ')

    const wrongToken = `synthetic-invalid-${randomBytes(8).toString('hex')}`
    const failed = spawnSync('./node_modules/.bin/truss', ['node', 'info'], {
      ...options,
      env: { ...runtimeEnv, TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: wrongToken }
    })
    if (failed.error) throw failed.error
    assert.notEqual(failed.status, 0, 'Installed CLI accepted an invalid token')
    assert(!failed.stdout.includes(wrongToken) && !failed.stderr.includes(wrongToken) &&
      !failed.stdout.includes(token) && !failed.stderr.includes(token),
    'Failed CLI output must not include an auth token')

    const sdk = spawnSync(process.execPath, ['consumer.mjs', ready.nodeId], options)
    if (sdk.status !== 0) {
      console.error(sdk.stderr?.replaceAll(token, '[redacted]'))
      throw sdk.error ?? new Error('Installed SDK consumer failed')
    }
    assert(sdk.stdout.trim() === 'smoke completed', 'Missing SDK completion message')
    assert(!sdk.stdout.includes(token) && !sdk.stderr.includes(token),
      'SDK output must not include the auth token')
  } finally {
    await stopDaemon(daemon)
  }
  assert(!daemon.stdout().includes(token) && !daemon.stderr().includes(token),
    'trussd shutdown output must not include the generated token')
}

async function explicitTokenSmoke(runtimeEnv) {
  const dataDir = join(dir, 'explicit-data')
  const sentinel = `synthetic-sentinel-${randomBytes(12).toString('hex')}`
  const daemon = await launchDaemon(runtimeEnv, [
    '--data-dir', dataDir, '--token', sentinel, '--mock-workers'
  ])
  try {
    const ready = daemon.ready
    assert(ready?.status === 'ready' && ready.nodeId && ready.fingerprint)
    assert.equal(Object.hasOwn(ready, 'token'), false, 'trussd readiness must not expose the token')
    assert.equal(Object.hasOwn(ready, 'tokenFile'), false, 'Explicit token must not write a handoff file')
    assert(!existsSync(join(dataDir, 'token')), 'Explicit token must not be persisted')
    assert(!daemon.stdout().includes(sentinel) && !daemon.stderr().includes(sentinel),
      'trussd output must not include the explicit token')
    const cli = spawnSync('./node_modules/.bin/truss', ['node', 'info'], {
      ...consumer, timeout: 15_000,
      env: { ...runtimeEnv, TRUSS_URL: ready.wsUrl, TRUSS_TOKEN: sentinel }
    })
    if (cli.error) throw cli.error
    assert.equal(cli.status, 0, 'Installed truss node info failed with explicit token')
    assert(!cli.stdout.includes(sentinel) && !cli.stderr.includes(sentinel),
      'CLI output must not include the explicit token')
    assert.equal(JSON.parse(cli.stdout).nodeId, ready.nodeId)
  } finally {
    await stopDaemon(daemon)
  }
  assert(!daemon.stdout().includes(sentinel) && !daemon.stderr().includes(sentinel),
    'trussd shutdown output must not include the explicit token')
}

async function smoke() {
  copyFileSync(join(import.meta.dirname, 'installed-imports.mjs'), join(dir, 'installed-imports.mjs'))
  const runtimeEnv = { ...env, NODE_OPTIONS: '--import=./installed-imports.mjs' }
  await autoTokenSmoke(runtimeEnv)
  await explicitTokenSmoke(runtimeEnv)
}

console.log('Packing and installing seven local Truss archives')
install()
console.log('Compiling the strict TypeScript consumer')
compile()
console.log('Checking the installed daemon, CLI and SDK')
await smoke()
console.log('Installed packages passed. CLI identity matched and the mock task succeeded.')
