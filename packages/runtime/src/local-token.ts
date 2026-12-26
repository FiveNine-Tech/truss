import { createHash, randomBytes } from 'node:crypto'
import {
  closeSync, fchmodSync, fstatSync, fsyncSync, linkSync, lstatSync, mkdirSync, openSync, readFileSync,
  renameSync, unlinkSync, writeSync, type Stats
} from 'node:fs'
import { dirname, join } from 'node:path'

interface TokenMarker {
  version: 1
  sha256: string
}

interface ExistingHandoff {
  hasToken: boolean
  hasMarker: boolean
}

function sha256(value: string): string {
  return createHash('sha256').update(value).digest('hex')
}

function markerPathFor(directory: string, fileName: string): string {
  return join(directory, `.${fileName}-managed`)
}

function lstatMaybe(path: string): Stats | undefined {
  try {
    return lstatSync(path)
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined
    throw error
  }
}

function ownedByCurrentUser(stats: Stats): boolean {
  if (process.platform === 'win32' || typeof process.getuid !== 'function') return true
  return stats.uid === process.getuid()
}

function ownerOnlyMode(stats: Stats): boolean {
  return process.platform === 'win32' || (stats.mode & 0o777) === 0o600
}

function assertSafeFile(stats: Stats, label: string): void {
  if (
    stats.isSymbolicLink() || !stats.isFile() || stats.nlink !== 1 ||
    !ownedByCurrentUser(stats) || !ownerOnlyMode(stats)
  ) {
    throw new Error(`Unsafe local ${label} path: expected an owner-only regular file`)
  }
}

function parseMarker(raw: string): TokenMarker | undefined {
  try {
    const parsed = JSON.parse(raw) as Partial<TokenMarker> | null
    if (
      parsed && parsed.version === 1 && typeof parsed.sha256 === 'string' &&
      /^[0-9a-f]{64}$/.test(parsed.sha256)
    ) {
      return { version: 1, sha256: parsed.sha256 }
    }
  } catch {
    // Invalid metadata is treated as a collision, not parsed further.
  }
  return undefined
}

function inspectHandoff(directory: string, fileName: string): ExistingHandoff {
  const tokenPath = join(directory, fileName)
  const markerPath = markerPathFor(directory, fileName)
  const tokenStats = lstatMaybe(tokenPath)
  const markerStats = lstatMaybe(markerPath)
  if (tokenStats) assertSafeFile(tokenStats, 'token file')
  if (markerStats) assertSafeFile(markerStats, 'token metadata')
  if (tokenStats && !markerStats) {
    throw new Error('Refusing to replace unmanaged local token file')
  }
  if (markerStats) {
    const marker = parseMarker(readFileSync(markerPath, 'utf8'))
    if (!marker) throw new Error('Refusing to use invalid local token metadata')
    if (tokenStats) {
      const existing = readFileSync(tokenPath, 'utf8')
      if (sha256(existing) !== marker.sha256) {
        throw new Error('Refusing to replace mismatched local token file')
      }
    }
  }
  return { hasToken: Boolean(tokenStats), hasMarker: Boolean(markerStats) }
}

function unusedTempPath(directory: string, label: string): string {
  for (let attempt = 0; attempt < 32; attempt += 1) {
    const path = join(directory, `.${label}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`)
    if (!lstatMaybe(path)) return path
  }
  throw new Error('Unable to allocate a temporary local token path')
}

function errorCode(error: unknown): string {
  const code = (error as NodeJS.ErrnoException | undefined)?.code
  return typeof code === 'string' && /^[A-Z0-9_]+$/.test(code) ? code : 'ERROR'
}

function writeExclusiveFile(path: string, content: string): void {
  const fd = openSync(path, 'wx', 0o600)
  let closed = false
  try {
    if (process.platform !== 'win32') fchmodSync(fd, 0o600)
    const bytes = Buffer.from(content, 'utf8')
    let offset = 0
    while (offset < bytes.length) {
      const written = writeSync(fd, bytes.subarray(offset))
      if (written <= 0) throw new Error('Short write while creating a local token file')
      offset += written
    }
    if (fstatSync(fd).size !== bytes.length) {
      throw new Error('Incomplete write while creating a local token file')
    }
    fsyncSync(fd)
    closeSync(fd)
    closed = true
  } catch (error) {
    if (!closed) {
      try {
        closeSync(fd)
      } catch {
        // The descriptor may already be closed after a failed close.
      }
    }
    try {
      unlinkSync(path)
    } catch {
      // Keep the original write failure.
    }
    throw error
  }
  try {
    if (readFileSync(path, 'utf8') !== content) {
      throw new Error('Incomplete write while creating a local token file')
    }
    assertSafeFile(lstatSync(path), 'temporary token file')
  } catch (error) {
    try {
      unlinkSync(path)
    } catch {
      // Keep the original verification failure.
    }
    throw error
  }
}

function writeExclusiveTemp(directory: string, label: string, content: string): string {
  for (let attempt = 0; attempt < 32; attempt += 1) {
    const candidate = unusedTempPath(directory, label)
    try {
      writeExclusiveFile(candidate, content)
      return candidate
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error
    }
  }
  throw new Error('Unable to create a temporary local token file')
}

function restoreBackup(backupPath: string, targetPath: string): { ok: true } | { ok: false; code: string } {
  try {
    renameSync(backupPath, targetPath)
    return { ok: true }
  } catch (renameError) {
    let staged: string | undefined
    try {
      assertSafeFile(lstatSync(backupPath), 'recovery backup')
      const content = readFileSync(backupPath, 'utf8')
      // Stage privately so interrupted fallback writes never leave partial public files.
      staged = writeExclusiveTemp(dirname(targetPath), 'restore', content)
      try {
        linkSync(staged, targetPath)
      } catch (linkError) {
        return { ok: false, code: `${errorCode(renameError)}/${errorCode(linkError)}` }
      }
      try {
        unlinkSync(staged)
        staged = undefined
      } catch (cleanupError) {
        try {
          unlinkSync(targetPath)
        } catch {
          // Keep the cleanup failure diagnostic.
        }
        return { ok: false, code: `${errorCode(renameError)}/${errorCode(cleanupError)}` }
      }
      try {
        unlinkSync(backupPath)
      } catch {
        // The restored public file is authoritative; a stale backup is harmless.
      }
      return { ok: true }
    } catch (fallbackError) {
      return { ok: false, code: `${errorCode(renameError)}/${errorCode(fallbackError)}` }
    } finally {
      if (staged) {
        try {
          unlinkSync(staged)
        } catch {
          // A private staging file cannot block a later handoff.
        }
      }
    }
  }
}

export function writeLocalTokenFile(directory: string, token: string, fileName = 'token'): string {
  if (!token) throw new Error('Auth token must not be empty')
  mkdirSync(directory, { recursive: true, mode: 0o700 })
  const tokenPath = join(directory, fileName)
  const markerPath = markerPathFor(directory, fileName)
  const existing = inspectHandoff(directory, fileName)
  const markerContent = JSON.stringify({ version: 1, sha256: sha256(token) } satisfies TokenMarker)
  let tokenTemp: string | undefined
  let markerTemp: string | undefined
  let tokenBackup: string | undefined
  let markerBackup: string | undefined
  let markerPublished = false
  let tokenPublished = false
  try {
    tokenTemp = writeExclusiveTemp(directory, fileName, token)
    markerTemp = writeExclusiveTemp(directory, `${fileName}-managed`, markerContent)
    if (existing.hasToken) {
      const backup = unusedTempPath(directory, `${fileName}-backup`)
      renameSync(tokenPath, backup)
      tokenBackup = backup
    }
    if (existing.hasMarker) {
      const backup = unusedTempPath(directory, `${fileName}-marker-backup`)
      renameSync(markerPath, backup)
      markerBackup = backup
    }
    renameSync(markerTemp, markerPath)
    markerTemp = undefined
    markerPublished = true
    renameSync(tokenTemp, tokenPath)
    tokenTemp = undefined
    tokenPublished = true
  } catch (error) {
    const restoreFailures: string[] = []
    if (tokenPublished) {
      try {
        unlinkSync(tokenPath)
      } catch (cleanupError) {
        restoreFailures.push(`published token cleanup failed (${errorCode(cleanupError)})`)
      }
      tokenPublished = false
    }
    if (markerPublished) {
      try {
        unlinkSync(markerPath)
      } catch (cleanupError) {
        restoreFailures.push(`published metadata cleanup failed (${errorCode(cleanupError)})`)
      }
      markerPublished = false
    }
    let markerRestored = true
    if (markerBackup) {
      const result = restoreBackup(markerBackup, markerPath)
      if (result.ok) {
        markerBackup = undefined
      } else {
        markerRestored = false
        restoreFailures.push(`metadata restoration failed (${result.code})`)
      }
    }
    if (!markerRestored) {
      restoreFailures.push('previous credential retained in recovery backup instead of being restored alone')
    } else if (tokenBackup) {
      const result = restoreBackup(tokenBackup, tokenPath)
      if (result.ok) {
        tokenBackup = undefined
      } else {
        restoreFailures.push(`token restoration failed (${result.code})`)
      }
    }
    if (restoreFailures.length > 0) {
      throw new Error(`Local token handoff restoration incomplete: ${restoreFailures.join('; ')}`)
    }
    throw error
  } finally {
    for (const path of [tokenTemp, markerTemp]) {
      if (!path) continue
      try {
        unlinkSync(path)
      } catch {
        // Temporary file may already have been published or removed.
      }
    }
  }
  for (const path of [tokenBackup, markerBackup]) {
    if (!path) continue
    try {
      unlinkSync(path)
    } catch {
      // Cleanup failure must not revoke a published handoff.
    }
  }
  return tokenPath
}

export function removeManagedLocalTokenFile(directory: string, fileName = 'token'): void {
  const tokenPath = join(directory, fileName)
  const markerPath = markerPathFor(directory, fileName)
  const markerStats = lstatMaybe(markerPath)
  if (!markerStats) return
  try {
    assertSafeFile(markerStats, 'token metadata')
    const marker = parseMarker(readFileSync(markerPath, 'utf8'))
    if (!marker) return
    const tokenStats = lstatMaybe(tokenPath)
    if (tokenStats) {
      assertSafeFile(tokenStats, 'token file')
      if (sha256(readFileSync(tokenPath, 'utf8')) !== marker.sha256) return
      unlinkSync(tokenPath)
    }
    unlinkSync(markerPath)
  } catch {
    // Leave collisions and unsafe paths untouched.
  }
}
