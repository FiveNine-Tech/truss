import { createHash, generateKeyPairSync, randomUUID } from 'node:crypto'
import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

const NODE_ID_PATTERN = /^node_[0-9a-f]{8}-[0-9a-f]{3}$/

export interface NodeIdentity {
  nodeId: string
  publicKeyPem: string
  privateKeyPem: string
  fingerprint: string
}

function fingerprintFromPublicKey(publicKeyPem: string): string {
  return createHash('sha256').update(publicKeyPem).digest('base64url').slice(0, 32)
}

export function loadOrCreateNodeIdentity(dataDir?: string): NodeIdentity {
  if (dataDir && dataDir !== ':memory:') {
    const filePath = join(dataDir, 'identity.json')
    if (existsSync(filePath)) {
      const parsed = JSON.parse(readFileSync(filePath, 'utf8')) as NodeIdentity
      return parsed
    }
    mkdirSync(dataDir, { recursive: true, mode: 0o700 })
    if (process.platform !== 'win32') chmodSync(dataDir, 0o700)
    const identity = generateNodeIdentity()
    writeFileSync(filePath, JSON.stringify(identity, null, 2), { mode: 0o600 })
    return identity
  }
  return generateNodeIdentity()
}

export function isNodeId(value: string): boolean {
  return NODE_ID_PATTERN.test(value)
}

export function generateNodeIdentity(): NodeIdentity {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519')
  const publicKeyPem = publicKey.export({ type: 'spki', format: 'pem' }).toString()
  const privateKeyPem = privateKey.export({ type: 'pkcs8', format: 'pem' }).toString()
  return {
    nodeId: `node_${randomUUID().slice(0, 12)}`,
    publicKeyPem,
    privateKeyPem,
    fingerprint: fingerprintFromPublicKey(publicKeyPem)
  }
}
