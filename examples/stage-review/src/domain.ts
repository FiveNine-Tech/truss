import { createHash } from 'node:crypto'

export const SHOT_LIST_SCHEMA = 'stage.shot-list.v1' as const
export const STAGE_NORMALIZE_EXECUTOR = 'stage.normalize'
export const STAGE_EXPORT_EXECUTOR = 'stage.export'

export interface Shot {
  shot: number
  label: string
  durationMs: number
}

export interface ShotListPayload {
  schema: typeof SHOT_LIST_SCHEMA
  shots: Shot[]
  totalDurationMs: number
}

export interface RevisionFeedback {
  row: number
  durationMs: number
}

function parseCsvRows(raw: string): string[][] {
  const text = raw.startsWith('\uFEFF') ? raw.slice(1) : raw
  if (text.includes('\r') && text.replaceAll('\r\n', '').includes('\r')) {
    throw new Error('CSV contains a bare carriage return')
  }
  const normalized = text.replaceAll('\r\n', '\n')
  const rows: string[][] = []
  let row: string[] = []
  let field = ''
  let inQuotes = false
  let afterQuote = false

  for (let i = 0; i < normalized.length; i += 1) {
    const ch = normalized[i]!
    if (inQuotes) {
      if (ch === '"') {
        if (normalized[i + 1] === '"') {
          field += '"'
          i += 1
        } else {
          inQuotes = false
          afterQuote = true
        }
      } else {
        field += ch
      }
      continue
    }
    if (afterQuote) {
      if (ch === ',') {
        row.push(field)
        field = ''
        afterQuote = false
        continue
      }
      if (ch === '\n') {
        row.push(field)
        rows.push(row)
        row = []
        field = ''
        afterQuote = false
        continue
      }
      throw new Error('Unexpected character after a quoted CSV field')
    }
    if (ch === '"') {
      if (field.length !== 0) throw new Error('Unexpected quote inside an unquoted CSV field')
      inQuotes = true
      continue
    }
    if (ch === ',') {
      row.push(field)
      field = ''
      continue
    }
    if (ch === '\n') {
      row.push(field)
      rows.push(row)
      row = []
      field = ''
      continue
    }
    field += ch
  }

  if (inQuotes) throw new Error('Unterminated quoted CSV field')
  if (afterQuote || field.length > 0 || row.length > 0) {
    row.push(field)
    rows.push(row)
  }
  return rows
}

function parsePositiveInteger(raw: string, name: string): number {
  if (!/^[1-9]\d*$/.test(raw)) throw new Error(`${name} must be a positive integer: ${raw}`)
  const value = Number(raw)
  if (!Number.isSafeInteger(value)) throw new Error(`${name} is outside the safe integer range`)
  return value
}

export function parseShotListCsv(raw: string): Shot[] {
  const rows = parseCsvRows(raw)
  const header = rows[0]
  if (
    !header ||
    header.length !== 3 ||
    header[0] !== 'shot' ||
    header[1] !== 'label' ||
    header[2] !== 'durationMs'
  ) {
    throw new Error('CSV header must be exactly shot,label,durationMs')
  }
  const data = rows.slice(1)
  if (data.length !== 3) {
    throw new Error(`Shot list must contain exactly 3 rows, got ${data.length}`)
  }
  const shots: Shot[] = []
  const seen = new Set<number>()
  for (const [index, row] of data.entries()) {
    if (row.length !== 3) {
      throw new Error(`CSV row ${index + 2} must contain 3 columns, got ${row.length}`)
    }
    const shot = parsePositiveInteger(row[0]!, `shot on row ${index + 2}`)
    if (seen.has(shot)) throw new Error(`Duplicate shot ${shot}`)
    seen.add(shot)
    const label = row[1]!.trim()
    if (!label) throw new Error(`label on row ${index + 2} must not be empty`)
    const durationMs = parsePositiveInteger(row[2]!, `durationMs on row ${index + 2}`)
    shots.push({ shot, label, durationMs })
  }
  return shots
}

export function parseRevisionFeedback(raw: string): RevisionFeedback {
  const match = /^row\s+([1-3])\s+durationMs=([1-9]\d*)$/.exec(raw.trim())
  if (!match) {
    throw new Error('Revision feedback must look like: row 2 durationMs=2500')
  }
  return {
    row: Number(match[1]),
    durationMs: parsePositiveInteger(match[2]!, 'revision durationMs')
  }
}

export function applyRevision(shots: readonly Shot[], revision: RevisionFeedback): Shot[] {
  const target = revision.row - 1
  if (!shots[target]) throw new Error(`Revision row ${revision.row} does not exist`)
  return shots.map((shot, index) =>
    index === target ? { ...shot, durationMs: revision.durationMs } : { ...shot }
  )
}

export function buildShotListPayload(shots: readonly Shot[]): ShotListPayload {
  if (shots.length !== 3) throw new Error(`Shot list must contain exactly 3 rows, got ${shots.length}`)
  const totalDurationMs = shots.reduce((sum, shot) => sum + shot.durationMs, 0)
  return {
    schema: SHOT_LIST_SCHEMA,
    shots: shots.map((shot) => ({ ...shot })),
    totalDurationMs
  }
}

export function validateShotListPayload(value: unknown): ShotListPayload {
  if (!value || typeof value !== 'object') throw new Error('Shot list payload must be an object')
  const candidate = value as Record<string, unknown>
  if (candidate.schema !== SHOT_LIST_SCHEMA) throw new Error('Unsupported shot list schema')
  if (!Array.isArray(candidate.shots) || candidate.shots.length !== 3) {
    throw new Error('Shot list payload must contain exactly 3 shots')
  }
  const shots: Shot[] = []
  const seen = new Set<number>()
  for (const [index, item] of candidate.shots.entries()) {
    if (!item || typeof item !== 'object') throw new Error(`Shot ${index + 1} must be an object`)
    const record = item as Record<string, unknown>
    if (typeof record.shot !== 'number' || !Number.isSafeInteger(record.shot) || record.shot <= 0) {
      throw new Error(`Shot ${index + 1} has an invalid shot id`)
    }
    if (seen.has(record.shot)) throw new Error(`Duplicate shot ${record.shot}`)
    seen.add(record.shot)
    if (typeof record.label !== 'string' || !record.label.trim()) {
      throw new Error(`Shot ${record.shot} has an invalid label`)
    }
    if (
      typeof record.durationMs !== 'number' ||
      !Number.isSafeInteger(record.durationMs) ||
      record.durationMs <= 0
    ) {
      throw new Error(`Shot ${record.shot} has an invalid durationMs`)
    }
    shots.push({ shot: record.shot, label: record.label, durationMs: record.durationMs })
  }
  const totalDurationMs = shots.reduce((sum, shot) => sum + shot.durationMs, 0)
  if (candidate.totalDurationMs !== totalDurationMs) {
    throw new Error('Shot list totalDurationMs does not match the shot rows')
  }
  return { schema: SHOT_LIST_SCHEMA, shots, totalDurationMs }
}

export function serializeShotList(payload: ShotListPayload): string {
  return `${JSON.stringify(payload, null, 2)}\n`
}

export function serializeJson(value: unknown): string {
  return `${JSON.stringify(value, null, 2)}\n`
}

export function sha256Hex(data: string | Uint8Array): string {
  return createHash('sha256').update(data).digest('hex')
}
