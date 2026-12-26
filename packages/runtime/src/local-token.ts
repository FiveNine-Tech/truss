import { chmodSync, closeSync, fchmodSync, mkdirSync, openSync, writeSync } from 'node:fs'
import { join } from 'node:path'

export function writeLocalTokenFile(directory: string, token: string, fileName = 'token'): string {
  if (!token) throw new Error('Auth token must not be empty')
  mkdirSync(directory, { recursive: true, mode: 0o700 })
  if (process.platform !== 'win32') chmodSync(directory, 0o700)
  const path = join(directory, fileName)
  const fd = openSync(path, 'w', 0o600)
  try {
    if (process.platform !== 'win32') fchmodSync(fd, 0o600)
    writeSync(fd, token)
  } finally {
    closeSync(fd)
  }
  return path
}
