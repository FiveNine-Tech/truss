#!/usr/bin/env node
import { randomBytes } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { parseArgs } from 'node:util'
import {
  createMockWorkersPlugin, parsePeerTokens, readPeerTokensFile, removeManagedLocalTokenFile, TrussRuntime,
  writeLocalTokenFile
} from '@truss/runtime'

const rawArgs = process.argv.slice(2)
const args = rawArgs[0] === '--' ? rawArgs.slice(1) : rawArgs

const { values } = parseArgs({
  args,
  options: {
    name: { type: 'string', default: 'truss-node' },
    host: { type: 'string', default: '127.0.0.1' },
    port: { type: 'string', default: '7420' },
    socket: { type: 'string' },
    token: { type: 'string' },
    'peer-tokens-file': { type: 'string' },
    'data-dir': { type: 'string' },
    capability: { type: 'string', multiple: true, default: [] },
    'mock-workers': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false }
  }
})

if (values.help) {
  console.log(`trussd — Headless Truss node daemon

Usage:
  trussd [options]

Options:
  --name <name>           Node display name (default: truss-node)
  --host <host>           Plaintext WebSocket bind host (default: 127.0.0.1; use loopback behind TLS termination)
  --port <port>           WebSocket port, 0 for ephemeral (default: 7420)
  --socket <path>         Optional Unix domain socket / named pipe path
  --token <secret>        Auth token (env: TRUSS_TOKEN; auto-generated if omitted)
  --peer-tokens-file <path>
                          Owner-only peer compute tokens file, one per line
                          (env: TRUSS_PEER_TOKENS_FILE or TRUSS_PEER_TOKENS)
  --data-dir <dir>        Data directory for identity, SQLite DB & generated token (ephemeral if omitted)
  --capability <tag>      Advertise a node capability (repeatable, e.g. --capability gpu:a100)
  --mock-workers          Register built-in mock workers for testing & demos
  -h, --help              Show help
`)
  process.exit(0)
}

const configuredToken = values.token ?? process.env.TRUSS_TOKEN
if (configuredToken !== undefined && configuredToken.length === 0) {
  console.error('Error: --token (or TRUSS_TOKEN) must not be empty.')
  process.exit(1)
}
const generatedToken = configuredToken === undefined
const token = configuredToken ?? randomBytes(24).toString('base64url')

const peerTokensFile = values['peer-tokens-file'] ?? process.env.TRUSS_PEER_TOKENS_FILE
const inlinePeerTokens = process.env.TRUSS_PEER_TOKENS
if (peerTokensFile !== undefined && peerTokensFile.length === 0) {
  console.error('Error: --peer-tokens-file (or TRUSS_PEER_TOKENS_FILE) must not be empty.')
  process.exit(1)
}
if (peerTokensFile !== undefined && inlinePeerTokens !== undefined) {
  console.error('Error: configure either peer tokens file or TRUSS_PEER_TOKENS, not both.')
  process.exit(1)
}
let peerTokens: string[] | undefined
if (peerTokensFile !== undefined || inlinePeerTokens !== undefined) {
  try {
    if (peerTokensFile !== undefined) {
      peerTokens = readPeerTokensFile(peerTokensFile)
    } else {
      if (inlinePeerTokens === undefined || inlinePeerTokens.length === 0) {
        throw new Error('Invalid peer tokens: expected one or more non-empty tokens')
      }
      const separated = inlinePeerTokens.includes('\n')
        ? inlinePeerTokens
        : inlinePeerTokens.replaceAll(',', '\n')
      peerTokens = parsePeerTokens(separated)
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : 'Invalid peer tokens configuration'
    console.error(`Error: ${message}`)
    process.exit(1)
  }
}
const port = Number(values.port)
const dataDir = values['data-dir'] && values['data-dir'] !== ':memory:' ? values['data-dir'] : undefined

const runtime = new TrussRuntime({
  name: values.name,
  dataDir: values['data-dir'],
  capabilities: values.capability,
  plugins: values['mock-workers'] ? [createMockWorkersPlugin()] : []
})

const server = await runtime.listen({
  token,
  ...(peerTokens !== undefined ? { peerTokens } : {}),
  ws: { host: values.host, port },
  ...(values.socket ? { socketPath: values.socket } : {})
})

let tokenFile: string | undefined
let ephemeralTokenDir: string | undefined
if (generatedToken) {
  try {
    if (dataDir) {
      tokenFile = writeLocalTokenFile(dataDir, token)
    } else {
      ephemeralTokenDir = mkdtempSync(join(tmpdir(), 'trussd-'))
      tokenFile = writeLocalTokenFile(ephemeralTokenDir, token)
    }
  } catch (error) {
    await runtime.close().catch(() => {})
    if (ephemeralTokenDir) rmSync(ephemeralTokenDir, { recursive: true, force: true })
    throw error
  }
} else if (dataDir) {
  removeManagedLocalTokenFile(dataDir)
}

const shutdown = async (signal: string): Promise<void> => {
  console.error(`Received ${signal}, shutting down trussd...`)
  try {
    await runtime.close()
  } finally {
    if (ephemeralTokenDir) rmSync(ephemeralTokenDir, { recursive: true, force: true })
  }
  process.exit(0)
}

process.on('SIGINT', () => void shutdown('SIGINT'))
process.on('SIGTERM', () => void shutdown('SIGTERM'))

const info = runtime.getNodeInfo()
console.log(
  JSON.stringify(
    {
      status: 'ready',
      nodeId: info.nodeId,
      name: info.name,
      fingerprint: info.fingerprint,
      wsUrl: `ws://${values.host}:${server.wsPort}`,
      socketPath: server.socketPath,
      ...(tokenFile ? { tokenFile } : {}),
      capabilities: info.capabilities,
      executors: info.executors
    },
    null,
    2
  )
)
