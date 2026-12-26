import { closeSync, constants, fstatSync, lstatSync, openSync, readFileSync, type Stats } from 'node:fs'

function assertOwnerOnlyFile(stats: Stats): void {
  const owned = process.platform === 'win32' || typeof process.getuid !== 'function' ||
    stats.uid === process.getuid()
  const privateMode = process.platform === 'win32' || (stats.mode & 0o077) === 0
  if (stats.isSymbolicLink() || !stats.isFile() || stats.nlink !== 1 || !owned || !privateMode) {
    throw new Error('Unsafe peer tokens file: expected an owner-only regular file with one link')
  }
}

export function parsePeerTokens(raw: string): string[] {
  if (raw.length === 0 || raw.includes('\0')) {
    throw new Error('Invalid peer tokens: expected one or more non-empty tokens')
  }
  const lines = raw.split(/\r?\n/)
  if (lines[lines.length - 1] === '') lines.pop()
  if (lines.length === 0) {
    throw new Error('Invalid peer tokens: expected one or more non-empty tokens')
  }
  const tokens: string[] = []
  const seen = new Set<string>()
  for (const line of lines) {
    if (line.length === 0) {
      throw new Error('Invalid peer tokens: token values must not be empty')
    }
    if (!/^\S+$/.test(line)) {
      throw new Error('Invalid peer tokens: token values must not contain whitespace')
    }
    if (seen.has(line)) {
      throw new Error('Invalid peer tokens: duplicate token values are not allowed')
    }
    seen.add(line)
    tokens.push(line)
  }
  return tokens
}

export function readPeerTokensFile(path: string): string[] {
  const initial = lstatSync(path)
  assertOwnerOnlyFile(initial)
  const flags = constants.O_RDONLY |
    (typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0)
  let fd: number
  try {
    fd = openSync(path, flags)
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ELOOP') {
      throw new Error('Unsafe peer tokens file: expected an owner-only regular file with one link')
    }
    throw error
  }
  try {
    const stats = fstatSync(fd)
    assertOwnerOnlyFile(stats)
    if (stats.dev !== initial.dev || stats.ino !== initial.ino) {
      throw new Error('Peer tokens file changed while reading')
    }
    return parsePeerTokens(readFileSync(fd, 'utf8'))
  } finally {
    closeSync(fd)
  }
}
