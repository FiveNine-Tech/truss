import { createHash } from 'node:crypto'
import type { TaskSpec } from '@truss/protocol'

export interface RunSubmissionRequest {
  workspaceId: string
  title?: string
  metadata: Record<string, unknown>
  tasks: readonly TaskSpec[]
}

function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) return value.map((entry) => canonicalize(entry))
  if (value && typeof value === 'object') {
    const object = value as Record<string, unknown>
    const sorted = Object.create(null) as Record<string, unknown>
    for (const key of Object.keys(object).sort()) {
      if (object[key] !== undefined) sorted[key] = canonicalize(object[key])
    }
    return sorted
  }
  return value
}

export function runSubmissionFingerprint(input: RunSubmissionRequest): string {
  const canonical = JSON.stringify(canonicalize({
    workspaceId: input.workspaceId,
    title: input.title,
    metadata: input.metadata,
    tasks: input.tasks
  }))
  return createHash('sha256').update('truss-run-submission-v1\0').update(canonical).digest('hex')
}
