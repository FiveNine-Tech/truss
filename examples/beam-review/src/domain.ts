import { createHash } from 'node:crypto'

export const PARTS_LIST_SCHEMA = 'beam.parts-list.v1' as const
export const BEAM_VALIDATE_EXECUTOR = 'beam.validate'
export const BEAM_EXPORT_EXECUTOR = 'beam.export'

const PART_CODE = /^[A-Z]-\d{3}$/

export interface Part {
  part: string
  description: string
  material: string
  quantity: number
}

export interface PartsListPayload {
  schema: typeof PARTS_LIST_SCHEMA
  parts: Part[]
  totalQuantity: number
}

export interface RevisionFeedback {
  part: string
  quantity: number
}

function parseCsvRows(raw: string): string[][] {
  let text = raw.startsWith('\uFEFF') ? raw.slice(1) : raw
  if (text.includes('\r') && text.replaceAll('\r\n', '').includes('\r')) {
    throw new Error('CSV contains a bare carriage return')
  }
  text = text.replaceAll('\r\n', '\n')
  const rows: string[][] = []
  let row: string[] = []
  let field = ''
  let inQuotes = false
  let afterQuote = false

  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i]!
    if (inQuotes) {
      if (ch === '"') {
        if (text[i + 1] === '"') {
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

function parsePartCode(raw: string, context: string): string {
  const value = raw.trim()
  if (!PART_CODE.test(value)) {
    throw new Error(`${context} must match A-000 style part codes: ${raw}`)
  }
  return value
}

function sumSafeQuantities(parts: readonly Pick<Part, 'quantity'>[]): number {
  let total = 0
  for (const part of parts) {
    total += part.quantity
    if (!Number.isSafeInteger(total)) {
      throw new Error('Parts list totalQuantity exceeds Number.MAX_SAFE_INTEGER')
    }
  }
  return total
}

export function parsePartsCsv(raw: string): Part[] {
  const rows = parseCsvRows(raw)
  const header = rows[0]
  if (
    !header ||
    header.length !== 4 ||
    header[0] !== 'part' ||
    header[1] !== 'description' ||
    header[2] !== 'material' ||
    header[3] !== 'quantity'
  ) {
    throw new Error('CSV header must be exactly part,description,material,quantity')
  }
  const data = rows.slice(1)
  if (data.length !== 4) {
    throw new Error(`Parts list must contain exactly 4 rows, got ${data.length}`)
  }
  const parts: Part[] = []
  const seen = new Set<string>()
  for (const [index, row] of data.entries()) {
    const rowNumber = index + 2
    if (row.length !== 4) {
      throw new Error(`CSV row ${rowNumber} must contain 4 columns, got ${row.length}`)
    }
    const part = parsePartCode(row[0]!, `part on row ${rowNumber}`)
    if (seen.has(part)) throw new Error(`Duplicate part ${part}`)
    seen.add(part)
    const description = row[1]!.trim()
    if (!description) throw new Error(`description on row ${rowNumber} must not be empty`)
    const material = row[2]!.trim()
    if (!material) throw new Error(`material on row ${rowNumber} must not be empty`)
    const quantity = parsePositiveInteger(row[3]!, `quantity on row ${rowNumber}`)
    parts.push({ part, description, material, quantity })
  }
  sumSafeQuantities(parts)
  return parts
}

export function parseRevisionFeedback(raw: string): RevisionFeedback {
  const match = /^part\s+([A-Z]-\d{3})\s+quantity=([1-9]\d*)$/.exec(raw.trim())
  if (!match) {
    throw new Error('Revision feedback must look like: part A-300 quantity=6')
  }
  return {
    part: match[1]!,
    quantity: parsePositiveInteger(match[2]!, 'revision quantity')
  }
}

export function applyRevision(parts: readonly Part[], revision: RevisionFeedback): Part[] {
  if (!parts.some((part) => part.part === revision.part)) {
    throw new Error(`Revision part ${revision.part} does not exist`)
  }
  const revised = parts.map((part) =>
    part.part === revision.part ? { ...part, quantity: revision.quantity } : { ...part }
  )
  sumSafeQuantities(revised)
  return revised
}

export function buildPartsPayload(parts: readonly Part[]): PartsListPayload {
  if (parts.length !== 4) throw new Error(`Parts list must contain exactly 4 rows, got ${parts.length}`)
  const totalQuantity = sumSafeQuantities(parts)
  return {
    schema: PARTS_LIST_SCHEMA,
    parts: parts.map((part) => ({ ...part })),
    totalQuantity
  }
}

export function validatePartsPayload(value: unknown): PartsListPayload {
  if (!value || typeof value !== 'object') throw new Error('Parts list payload must be an object')
  const candidate = value as Record<string, unknown>
  if (candidate.schema !== PARTS_LIST_SCHEMA) throw new Error('Unsupported parts list schema')
  if (!Array.isArray(candidate.parts) || candidate.parts.length !== 4) {
    throw new Error('Parts list payload must contain exactly 4 parts')
  }
  const parts: Part[] = []
  const seen = new Set<string>()
  for (const [index, item] of candidate.parts.entries()) {
    if (!item || typeof item !== 'object') throw new Error(`Part ${index + 1} must be an object`)
    const record = item as Record<string, unknown>
    if (typeof record.part !== 'string' || !PART_CODE.test(record.part)) {
      throw new Error(`Part ${index + 1} has an invalid part code`)
    }
    if (seen.has(record.part)) throw new Error(`Duplicate part ${record.part}`)
    seen.add(record.part)
    if (typeof record.description !== 'string' || !record.description.trim()) {
      throw new Error(`Part ${record.part} has an invalid description`)
    }
    if (typeof record.material !== 'string' || !record.material.trim()) {
      throw new Error(`Part ${record.part} has an invalid material`)
    }
    if (
      typeof record.quantity !== 'number' ||
      !Number.isSafeInteger(record.quantity) ||
      record.quantity <= 0
    ) {
      throw new Error(`Part ${record.part} has an invalid quantity`)
    }
    parts.push({
      part: record.part,
      description: record.description,
      material: record.material,
      quantity: record.quantity
    })
  }
  const totalQuantity = sumSafeQuantities(parts)
  if (candidate.totalQuantity !== totalQuantity) {
    throw new Error('Parts list totalQuantity does not match the part rows')
  }
  return { schema: PARTS_LIST_SCHEMA, parts, totalQuantity }
}

export function serializePartsList(payload: PartsListPayload): string {
  return `${JSON.stringify(payload, null, 2)}\n`
}

export function sha256Hex(data: string | Uint8Array): string {
  return createHash('sha256').update(data).digest('hex')
}
