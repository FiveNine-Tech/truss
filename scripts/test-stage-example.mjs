#!/usr/bin/env node
import assert from 'node:assert/strict'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { cpSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve, sep } from 'node:path'
import { performance } from 'node:perf_hooks'

const root = resolve(import.meta.dirname, '..')
const libraries = ['protocol', 'transport', 'orchestrator', 'runtime', 'sdk']
const build = { cwd: root, stdio: 'inherit', timeout: 180_000, killSignal: 'SIGKILL' }

execFileSync('pnpm', ['clean'], build)
execFileSync('pnpm', ['build'], build)

const dir = mkdtempSync(join(realpathSync(tmpdir()), 'truss-stage-'))
const env = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir }
process.on('exit', () => rmSync(dir, { recursive: true, force: true }))
process.on('SIGINT', () => process.exit(130))
process.on('SIGTERM', () => process.exit(143))

function installArchives() {
  assert(!dir.startsWith(root + sep), 'Set TMPDIR outside the repository')
  for (const name of libraries) {
    execFileSync('pnpm', ['pack', '--pack-destination', dir], {
      ...build,
      cwd: join(root, 'packages', name),
      stdio: ['ignore', 'ignore', 'inherit']
    })
  }
  const archives = readdirSync(dir).filter((file) => file.endsWith('.tgz'))
  assert.equal(archives.length, libraries.length)

  writeFileSync(join(dir, '.npmrc'), '@truss:registry=http://127.0.0.1:1/\n')
  writeFileSync(join(dir, 'package.json'), '{"private":true,"type":"module"}\n')
  const tools = ['typescript', '@types/node'].map((name) => {
    const { version } = JSON.parse(readFileSync(join(root, 'node_modules', name, 'package.json'), 'utf8'))
    return `${name}@${version}`
  })
  execFileSync(
    'npm',
    [
      'install',
      '--ignore-scripts',
      '--no-audit',
      '--no-fund',
      '--no-update-notifier',
      '--fetch-retries=1',
      ...archives.map((file) => `./${file}`),
      ...tools
    ],
    { cwd: dir, env, stdio: 'inherit', timeout: 120_000, killSignal: 'SIGKILL' }
  )
  const lock = JSON.parse(readFileSync(join(dir, 'package-lock.json'), 'utf8'))
  const expected = libraries.map((name) => `node_modules/@truss/${name}`)
  const installed = Object.keys(lock.packages).filter((path) =>
    /(^|\/)node_modules\/@truss\/[^/]+$/.test(path)
  )
  assert.deepEqual(installed.sort(), expected.sort(), 'Expected only the five local library packages')
  for (const path of expected) {
    const entry = lock.packages[path]
    assert.equal(realpathSync(join(dir, path)), join(dir, path))
    assert(
      !entry.link && archives.some((file) => entry.resolved === `file:${file}`),
      `Expected local archive for ${path}`
    )
  }
}

function compileExample() {
  cpSync(join(root, 'examples/stage-review/src'), join(dir, 'src'), { recursive: true })
  cpSync(join(root, 'examples/stage-review/fixtures'), join(dir, 'fixtures'), { recursive: true })
  const sources = readdirSync(join(dir, 'src'))
    .filter((file) => file.endsWith('.ts'))
    .sort()
    .map((file) => join('src', file))

  const result = spawnSync(
    './node_modules/.bin/tsc',
    [
      '--strict',
      '--module',
      'NodeNext',
      '--target',
      'ES2023',
      '--types',
      'node',
      '--noEmitOnError',
      '--rootDir',
      'src',
      '--outDir',
      'dist',
      '--listFiles',
      ...sources
    ],
    { cwd: dir, env, timeout: 60_000, encoding: 'utf8', killSignal: 'SIGKILL' }
  )
  if (result.error) throw result.error
  if (result.status !== 0) {
    console.error(result.stdout ?? '')
    console.error(result.stderr ?? '')
    throw new Error('Installed TypeScript compilation failed')
  }
  const files = result.stdout
    .trim()
    .split(/\r?\n/)
    .filter(Boolean)
    .map((file) => realpathSync(resolve(dir, file)))
  for (const file of files) {
    assert(file.startsWith(dir + sep), `External TypeScript input: ${file}`)
    assert(/\.d\.[cm]?ts$/.test(file) || /\.ts$/.test(file), `Unexpected source input: ${file}`)
  }
  for (const name of libraries) {
    assert(
      files.includes(join(dir, 'node_modules/@truss', name, 'dist/index.d.ts')),
      `Missing installed declarations for @truss/${name}`
    )
  }

  const allowedClient = new Set(['@truss/sdk', '@truss/protocol'])
  for (const file of ['client.ts', 'run.ts']) {
    const source = readFileSync(join(dir, 'src', file), 'utf8')
    const imports = [...source.matchAll(/from\s+['"](@truss\/[^'"]+)['"]/g)].map((match) => match[1])
    assert(imports.length > 0, `${file} must import the public Truss packages`)
    for (const specifier of imports) {
      assert(allowedClient.has(specifier), `${file} imports non-public client package ${specifier}`)
    }
  }
  for (const file of readdirSync(join(dir, 'src')).filter((name) => name.endsWith('.ts'))) {
    const source = readFileSync(join(dir, 'src', file), 'utf8')
    assert(!source.includes('@truss/transport'), `${file} must not import @truss/transport`)
    assert(!source.includes('@truss/orchestrator'), `${file} must not import @truss/orchestrator`)
  }
  const hostSource = readFileSync(join(dir, 'src/host.ts'), 'utf8')
  assert(!hostSource.includes('createMockWorkersPlugin'), 'Trusted host must not register mock workers')
  assert(!hostSource.includes('--mock-workers'), 'Trusted host must not expose mock workers')
}

function runChild(command, args, timeoutMs) {
  return new Promise((resolveResult, rejectResult) => {
    const child = spawn(command, args, {
      cwd: dir,
      env,
      stdio: ['ignore', 'pipe', 'pipe'],
      detached: process.platform !== 'win32'
    })
    let stdout = ''
    let stderr = ''
    let timedOut = false
    child.stdout.setEncoding('utf8')
    child.stderr.setEncoding('utf8')
    child.stdout.on('data', (chunk) => {
      stdout += chunk
    })
    child.stderr.on('data', (chunk) => {
      stderr += chunk
    })
    const timer = setTimeout(() => {
      timedOut = true
      if (process.platform !== 'win32' && child.pid) {
        try {
          process.kill(-child.pid, 'SIGKILL')
        } catch {
          // The process already exited.
        }
      } else {
        child.kill('SIGKILL')
      }
    }, timeoutMs)
    child.once('error', (error) => {
      clearTimeout(timer)
      rejectResult(error)
    })
    child.once('close', (status, signal) => {
      clearTimeout(timer)
      if (process.platform !== 'win32' && child.pid) {
        try {
          process.kill(-child.pid, 'SIGKILL')
        } catch {
          // No orphan process group remains.
        }
      }
      resolveResult({ status, signal, stdout, stderr, timedOut })
    })
  })
}

async function runScenario(scenario, timeoutMs) {
  const result = await runChild(
    process.execPath,
    ['dist/run.js', `--scenario=${scenario}`],
    timeoutMs
  )
  if (result.status !== 0 || result.timedOut) {
    console.error(result.stdout ?? '')
    console.error(result.stderr ?? '')
    throw new Error(
      `Stage scenario ${scenario} failed (status=${result.status}, signal=${result.signal}, timedOut=${result.timedOut})`
    )
  }
  return result
}

console.log('Packing and installing five local Truss library archives')
installArchives()
console.log('Compiling the strict TypeScript Stage client and trusted host')
compileExample()

for (const scenario of ['reject', 'cancel', 'malformed']) {
  await runScenario(scenario, 15_000)
  console.log(`Stage ${scenario} scenario passed with zero exports`)
}

const times = []
for (let index = 1; index <= 20; index += 1) {
  const started = performance.now()
  await runScenario('happy', 10_000)
  const elapsed = performance.now() - started
  assert(elapsed <= 10_000, `Happy path ${index} exceeded the 10-second limit: ${elapsed} ms`)
  times.push(elapsed)
  console.log(`Stage happy path ${index}/20: ${Math.round(elapsed)} ms`)
}
console.log(
  `Stage example passed: 20/20 happy paths (max ${Math.round(Math.max(...times))} ms); rejection, cancellation and malformed CSV exported nothing.`
)
