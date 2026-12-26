#!/usr/bin/env node
import { randomBytes } from 'node:crypto'
import { parseArgs } from 'node:util'
import { createMockWorkersPlugin, TrussRuntime } from '@truss/runtime'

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
  --host <host>           WebSocket bind host (default: 127.0.0.1)
  --port <port>           WebSocket port, 0 for ephemeral (default: 7420)
  --socket <path>         Optional Unix domain socket / named pipe path
  --token <secret>        Auth token (auto-generated if omitted)
  --data-dir <dir>        Data directory for identity & SQLite DB (ephemeral if omitted)
  --capability <tag>      Advertise a node capability (repeatable, e.g. --capability gpu:a100)
  --mock-workers          Register built-in mock workers for testing & demos
  -h, --help              Show help
`)
  process.exit(0)
}

const token = values.token ?? randomBytes(24).toString('base64url')
const port = Number(values.port)

const runtime = new TrussRuntime({
  name: values.name,
  dataDir: values['data-dir'],
  capabilities: values.capability,
  plugins: values['mock-workers'] ? [createMockWorkersPlugin()] : []
})

const server = await runtime.listen({
  token,
  ws: { host: values.host, port },
  ...(values.socket ? { socketPath: values.socket } : {})
})

const shutdown = async (signal: string): Promise<void> => {
  console.error(`Received ${signal}, shutting down trussd...`)
  await runtime.close()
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
      token,
      capabilities: info.capabilities,
      executors: info.executors
    },
    null,
    2
  )
)
