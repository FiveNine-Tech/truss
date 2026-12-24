#!/usr/bin/env node
import { parseArgs } from 'node:util'
import { createTrussClient, type GateDecision } from '@truss/sdk'

const HELP = `truss — CLI for operating headless Truss nodes

Usage:
  truss <domain> <action> --url <endpoint> --token <token> [options]

Commands:
  node info                       Show node identity, capabilities, and executors
  peer list                       List connected remote peer nodes
  peer connect                    Connect a remote trussd peer (--peer-url, --peer-token, [--peer-name])
  workspace list                  List workspaces ([--domain])
  workspace create                Create a workspace (--name, --root, [--domain])
  run list                        List runs ([--workspace])
  run get                         Inspect a run (--run)
  run cancel                      Cancel a running DAG (--run, [--reason])
  gate list                       List decision gates ([--run], [--status])
  gate resolve                    Resolve an open gate (--gate, --decision approve|reject|revise, [--feedback])
  artifact list                   List artifacts ([--run], [--workspace])

Global Options:
  --url <endpoint>                Node endpoint (ws://... or unix://..., env: TRUSS_URL)
  --token <secret>                Node auth token (env: TRUSS_TOKEN)
  -h, --help                      Show help
`

const rawArgs = process.argv.slice(2)
const args = rawArgs[0] === '--' ? rawArgs.slice(1) : rawArgs

const { values, positionals } = parseArgs({
  args,
  allowPositionals: true,
  options: {
    url: { type: 'string' },
    token: { type: 'string' },
    name: { type: 'string' },
    root: { type: 'string' },
    domain: { type: 'string' },
    workspace: { type: 'string' },
    run: { type: 'string' },
    gate: { type: 'string' },
    decision: { type: 'string' },
    feedback: { type: 'string' },
    reason: { type: 'string' },
    status: { type: 'string' },
    'peer-url': { type: 'string' },
    'peer-token': { type: 'string' },
    'peer-name': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false }
  }
})

const [group, action] = positionals
if (values.help || !group || !action) {
  console.log(HELP)
  process.exit(0)
}

const endpoint = values.url ?? process.env.TRUSS_URL
const token = values.token ?? process.env.TRUSS_TOKEN
if (!endpoint || !token) {
  console.error('Error: --url (or TRUSS_URL) and --token (or TRUSS_TOKEN) are required.')
  process.exit(1)
}

const client = await createTrussClient({ endpoint, token })

try {
  let result: unknown
  const key = `${group}.${action}`

  switch (key) {
    case 'node.info':
      result = await client.node.info()
      break
    case 'peer.list':
      result = await client.peers.list()
      break
    case 'peer.connect':
      if (!values['peer-url'] || !values['peer-token']) {
        throw new Error('--peer-url and --peer-token are required')
      }
      result = await client.peers.connect({
        url: values['peer-url'],
        token: values['peer-token'],
        ...(values['peer-name'] ? { name: values['peer-name'] } : {})
      })
      break
    case 'workspace.list':
      result = await client.workspaces.list(values.domain)
      break
    case 'workspace.create':
      if (!values.name || !values.root) {
        throw new Error('--name and --root are required')
      }
      result = await client.workspaces.create({
        name: values.name,
        rootPath: values.root,
        domain: values.domain ?? 'generic',
        metadata: {}
      })
      break
    case 'run.list':
      result = await client.runs.list(values.workspace)
      break
    case 'run.get':
      if (!values.run) throw new Error('--run is required')
      result = await client.runs.get(values.run)
      break
    case 'run.cancel':
      if (!values.run) throw new Error('--run is required')
      result = await client.runs.cancel(values.run, values.reason)
      break
    case 'gate.list':
      result = await client.gates.list({
        ...(values.run ? { runId: values.run } : {}),
        ...(values.status
          ? { status: values.status as 'open' | 'approved' | 'rejected' | 'revised' }
          : {})
      })
      break
    case 'gate.resolve':
      if (!values.gate || !values.decision) {
        throw new Error('--gate and --decision are required')
      }
      result = await client.gates.resolve({
        gateId: values.gate,
        decision: values.decision as GateDecision,
        ...(values.feedback ? { feedback: values.feedback } : {}),
        resolvedBy: 'cli-operator'
      })
      break
    case 'artifact.list':
      result = await client.artifacts.list({
        ...(values.run ? { runId: values.run } : {}),
        ...(values.workspace ? { workspaceId: values.workspace } : {})
      })
      break
    default:
      throw new Error(`Unknown command: ${group} ${action}`)
  }

  console.log(JSON.stringify(result, null, 2))
} finally {
  await client.close()
}
