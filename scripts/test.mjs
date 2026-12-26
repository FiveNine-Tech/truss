import { spawnSync } from 'node:child_process'
import { globSync, statSync } from 'node:fs'
import { join } from 'node:path'

const sources = globSync('**/*.test.ts', { cwd: 'src' })
for (const required of process.argv.slice(2)) {
  if (!sources.includes(required)) {
    throw new Error(`Missing required test source: src/${required}`)
  }
}

for (const source of sources) {
  const input = statSync(join('src', source))
  const output = join('dist', source.replace(/\.ts$/, '.js'))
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
  const result = spawnSync(process.execPath, ['--test', ...tests], { stdio: 'inherit' })
  if (result.error) throw result.error
  process.exitCode = result.status ?? 1
}
