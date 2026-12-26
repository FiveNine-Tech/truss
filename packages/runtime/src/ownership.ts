import { chmodSync, closeSync, mkdirSync, openSync } from 'node:fs'
import { createRequire } from 'node:module'
import { join } from 'node:path'

const require = createRequire(import.meta.url)

export function acquireOwnership(dataDir: string): () => void {
  // Ephemeral runtimes do not need a native filesystem binding.
  const { tryLock }: typeof import('fs-native-extensions') = require('fs-native-extensions')
  mkdirSync(dataDir, { recursive: true, mode: 0o700 })
  if (process.platform !== 'win32') chmodSync(dataDir, 0o700)
  const fd = openSync(join(dataDir, 'runtime-lock.sqlite'), 'a+', 0o600)
  try {
    // Linux OFD locks survive unrelated opens and closes of the same inode.
    if (!tryLock(fd)) {
      throw new Error(
        'Truss data directory is already owned by another runtime. Use its RPC endpoint or a different directory.'
      )
    }
    return () => closeSync(fd)
  } catch (error) {
    closeSync(fd)
    throw error
  }
}
