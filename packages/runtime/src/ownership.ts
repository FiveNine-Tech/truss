import { mkdirSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'

export function acquireOwnership(dataDir: string): DatabaseSync {
  mkdirSync(dataDir, { recursive: true })
  const lock = new DatabaseSync(join(dataDir, 'runtime-lock.sqlite'))
  try {
    // Keep the transaction open on a separate file so store writers remain independent.
    lock.exec('BEGIN EXCLUSIVE')
    return lock
  } catch (error) {
    lock.close()
    if (error instanceof Error && 'errcode' in error && error.errcode === 5) {
      throw new Error('Truss data directory is already owned by another runtime. Use its RPC endpoint or a different directory.')
    }
    throw error
  }
}
