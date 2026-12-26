import { randomBytes } from 'node:crypto'
import { mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { parseArgs } from 'node:util'
import { removeManagedLocalTokenFile, TrussRuntime, writeLocalTokenFile } from '@truss/runtime'
import { createStagePlugin } from './workers.js'

const { values } = parseArgs({
  options: {
    name: { type: 'string', default: 'stage-host' },
    host: { type: 'string', default: '127.0.0.1' },
    port: { type: 'string', default: '0' },
    token: { type: 'string' },
    'data-dir': { type: 'string' }
  }
})

const dataDir = values['data-dir']
if (!dataDir) throw new Error('--data-dir is required')
if (dataDir === ':memory:') {
  throw new Error('Stage host requires a persistent --data-dir; :memory: is not supported')
}
const hostDataDir = dataDir

const configuredToken = values.token ?? process.env.TRUSS_TOKEN
if (configuredToken !== undefined && configuredToken.length === 0) {
  throw new Error('Auth token must not be empty')
}
const generatedToken = configuredToken === undefined
const token = configuredToken ?? randomBytes(24).toString('base64url')
const stagePlugin = createStagePlugin()
const runtime = new TrussRuntime({
  name: values.name,
  dataDir: hostDataDir,
  capabilities: ['stage.local'],
  plugins: [stagePlugin]
})

const server = await runtime.listen({
  token,
  ws: { host: values.host, port: Number(values.port) }
})

let tokenFile: string | undefined
if (generatedToken) {
  try {
    tokenFile = writeLocalTokenFile(hostDataDir, token)
  } catch (error) {
    await runtime.close().catch(() => {})
    throw error
  }
} else {
  removeManagedLocalTokenFile(hostDataDir)
}

let closing = false
async function shutdown(): Promise<void> {
  if (closing) return
  closing = true
  try {
    await runtime.close()
    mkdirSync(hostDataDir, { recursive: true })
    writeFileSync(
      join(hostDataDir, 'stage-host-status.json'),
      `${JSON.stringify({
        status: 'stopped',
        activeHandles: stagePlugin.activeHandleCount(),
        started: stagePlugin.startedCount()
      })}\n`
    )
    process.exitCode = 0
  } catch (error) {
    console.error(error instanceof Error ? error.stack ?? error.message : String(error))
    process.exitCode = 1
  }
}

process.on('SIGINT', () => void shutdown())
process.on('SIGTERM', () => void shutdown())

const info = runtime.getNodeInfo()
console.log(
  JSON.stringify({
    status: 'ready',
    nodeId: info.nodeId,
    name: info.name,
    fingerprint: info.fingerprint,
    wsUrl: `ws://${values.host}:${server.wsPort}`,
    ...(tokenFile ? { tokenFile } : {}),
    capabilities: info.capabilities,
    executors: info.executors
  })
)
