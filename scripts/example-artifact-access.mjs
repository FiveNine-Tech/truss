import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { copyFileSync, existsSync, readdirSync } from 'node:fs'
import { join } from 'node:path'

const expectedCases = [
  'path-outside',
  'symlink-final',
  'symlink-parent',
  'directory',
  'fifo',
  'missing',
  'access-denied',
  'length-mismatch',
  'digest-mismatch'
]
const expectedCodes = {
  'path-outside': 'INVALID_ARTIFACT_URI',
  'symlink-final': 'INVALID_ARTIFACT_URI',
  'symlink-parent': 'INVALID_ARTIFACT_URI',
  directory: 'EXPORT_INTEGRITY',
  fifo: 'EXPORT_INTEGRITY',
  missing: 'EXPORT_INTEGRITY',
  'access-denied': 'EXPORT_INTEGRITY',
  'length-mismatch': 'EXPORT_INTEGRITY',
  'digest-mismatch': 'EXPORT_INTEGRITY'
}
const receiptKeys = 'cases,challenge,checks,cleanup,count,kind,version'

function expectedChecks(example) {
  return Object.fromEntries(
    expectedCases.map((name) => [
      name,
      {
        errorCode: expectedCodes[name],
        exportTaskStatus: 'failed',
        exportArtifacts: 0,
        exportFiles: 0,
        sourceQueryable: true
      }
    ])
  )
}

export function validateArtifactAccessReceipt(receipt, challenge, example) {
  if (!receipt || typeof receipt !== 'object' || Array.isArray(receipt)) {
    throw new Error('Invalid artifact access receipt: expected an object')
  }
  if (Object.keys(receipt).sort().join(',') !== receiptKeys) {
    throw new Error('Invalid artifact access receipt fields')
  }
  if (receipt.kind !== `${example}.artifact-access.receipt`) {
    throw new Error('Invalid artifact access receipt kind')
  }
  if (receipt.version !== 1) throw new Error('Invalid artifact access receipt version')
  if (receipt.challenge !== challenge) {
    throw new Error('Mismatched artifact access receipt challenge')
  }
  assert.deepEqual(receipt.cases, expectedCases, 'Mismatched artifact access cases')
  assert.equal(receipt.count, expectedCases.length, 'Mismatched artifact access case count')
  assert.deepEqual(receipt.checks, expectedChecks(example), 'Mismatched artifact access checks')
  assert.equal(receipt.cleanup, true, 'Artifact access temporary cleanup failed')
  return receipt
}

function parseArtifactAccessResult(result, challenge, example) {
  if (result.error) throw result.error
  if (result.status !== 0) {
    const lines = result.stderr.trim().split(/\r?\n/).filter(Boolean)
    const marked = lines.find((line) => /^(AssertionError|Error|TypeError|RangeError)\b/.test(line))
    const detail = marked ?? lines.at(-1)
    throw new Error(
      `Missing artifact access receipt: exit status ${result.status}${detail ? `: ${detail}` : ''}`
    )
  }
  const lines = result.stdout.split(/\r?\n/).filter((line) => line.trim().length > 0)
  if (lines.length === 0) throw new Error('Missing artifact access receipt')
  if (lines.length > 1) {
    throw new Error(`Duplicate artifact access receipts: expected 1 line, got ${lines.length}`)
  }
  let receipt
  try {
    receipt = JSON.parse(lines[0])
  } catch {
    throw new Error('Invalid artifact access receipt JSON')
  }
  return validateArtifactAccessReceipt(receipt, challenge, example)
}

function expectRejected(label, check, pattern) {
  let caught
  try {
    check()
  } catch (error) {
    caught = error
  }
  assert(caught instanceof Error, `${label} must be rejected`)
  assert.match(caught.message, pattern, `${label}: ${caught.message}`)
}

export async function verifyArtifactAccessRegressions({ dir, env, label, example }) {
  copyFileSync(
    join(import.meta.dirname, 'example-artifact-access-child.mjs'),
    join(dir, 'artifact-access-check.mjs')
  )
  const challenge = randomBytes(12).toString('hex')
  const result = spawnSync(
    process.execPath,
    ['artifact-access-check.mjs', challenge, example],
    {
      cwd: dir,
      env,
      timeout: 20_000,
      encoding: 'utf8',
      killSignal: 'SIGKILL'
    }
  )
  const receipt = parseArtifactAccessResult(result, challenge, example)
  const leftovers = readdirSync(dir).filter((name) => name.startsWith('access-regression-'))
  assert.deepEqual(leftovers, [], `${label} access regression directories were not cleaned`)
  assert.equal(existsSync(join(dir, 'access-regression-')), false)

  const missingCase = {
    ...receipt,
    cases: receipt.cases.slice(1),
    count: receipt.count - 1,
    checks: Object.fromEntries(Object.entries(receipt.checks).slice(1))
  }
  expectRejected(
    `${label} missing artifact access case`,
    () => validateArtifactAccessReceipt(missingCase, challenge, example),
    /Mismatched artifact access cases/
  )
  expectRejected(
    `${label} extra artifact access check`,
    () => validateArtifactAccessReceipt(
      { ...receipt, checks: { ...receipt.checks, extra: receipt.checks['missing'] } },
      challenge,
      example
    ),
    /Mismatched artifact access checks/
  )
  expectRejected(
    `${label} skipped artifact access count`,
    () => validateArtifactAccessReceipt({ ...receipt, count: receipt.count - 1 }, challenge, example),
    /Mismatched artifact access case count/
  )
  expectRejected(
    `${label} mismatched artifact access error code`,
    () => validateArtifactAccessReceipt(
      {
        ...receipt,
        checks: {
          ...receipt.checks,
          missing: { ...receipt.checks.missing, errorCode: 'INVALID_ARTIFACT_URI' }
        }
      },
      challenge,
      example
    ),
    /Mismatched artifact access checks/
  )
  expectRejected(
    `${label} mismatched artifact access challenge`,
    () => validateArtifactAccessReceipt(receipt, 'other-challenge', example),
    /Mismatched artifact access receipt challenge/
  )
  expectRejected(
    `${label} artifact access cleanup failure`,
    () => validateArtifactAccessReceipt({ ...receipt, cleanup: false }, challenge, example),
    /Artifact access temporary cleanup failed/
  )
  console.log(
    `${label} artifact access regressions passed: ${receipt.count}/${expectedCases.length} failure cases rejected with zero exports and readable source metadata; missing, extra, skipped and mismatched case results rejected`
  )
}
