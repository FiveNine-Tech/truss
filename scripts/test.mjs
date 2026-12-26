import { globSync, statSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { pipeline } from 'node:stream/promises'
import { run } from 'node:test'
import { spec } from 'node:test/reporters'

const sources = globSync('**/*.test.ts', { cwd: 'src' })
const pending = new Set()
const outputFor = (source) => resolve('dist', source.replace(/\.ts$/, '.js'))
for (const required of process.argv.slice(2)) {
  if (!sources.includes(required)) {
    throw new Error(`Missing required test source: src/${required}`)
  }
  pending.add(outputFor(required))
}

for (const source of sources) {
  const input = statSync(join('src', source))
  const output = outputFor(source)
  const built = statSync(output, { throwIfNoEntry: false })
  if (!input.isFile() || !input.size) throw new Error(`Invalid test source: src/${source}`)
  if (!built?.isFile() || !built.size || built.mtimeMs < input.mtimeMs) {
    throw new Error(`Missing, empty or stale ${output}. Run pnpm clean && pnpm build at the repository root.`)
  }
}

const tests = globSync('dist/**/*.test.js')
if (tests.length === 0) {
  console.log('No tests in this package.')
} else {
  const results = run({ files: tests })
  const passed = new Set()
  results.on('test:pass', ({ file, details, skip, todo }) => {
    if (details.type === 'test' && !skip && !todo) passed.add(file)
  })
  results.on('test:summary', ({ file, counts, success }) => {
    if (!success) process.exitCode = 1
    // The file summary excludes synthetic passes. The event location excludes imported tests.
    if (file && counts.passed && passed.has(file)) pending.delete(file)
  })
  await pipeline(results, new spec(), process.stdout, { end: false })
}

if (pending.size && !process.exitCode) {
  console.error(`No tests ran in ${[...pending].join(', ')}`)
  process.exitCode = 1
}
