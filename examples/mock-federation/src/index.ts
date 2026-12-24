import { createMockWorkersPlugin, TrussRuntime } from '@truss/runtime'
import { createTrussClient } from '@truss/sdk'

const mockPlugin = createMockWorkersPlugin()
const localExecutors = mockPlugin.executors!.filter(
  (e) => e.kind === 'mock.planner' || e.kind === 'mock.assembler'
)
const remoteExecutors = mockPlugin.executors!.filter((e) => e.kind === 'mock.worker')

const localToken = 'demo-local-token'
const remoteToken = 'demo-remote-token'

const localNode = new TrussRuntime({
  name: 'local-coordinator',
  capabilities: ['cpu', 'coordinator'],
  plugins: [{ id: 'demo.local', version: '0.1.0', executors: localExecutors }]
})

const remoteNode = new TrussRuntime({
  name: 'remote-gpu-node',
  capabilities: ['gpu:a100', 'render'],
  plugins: [{ id: 'demo.remote', version: '0.1.0', executors: remoteExecutors }]
})

const localServer = await localNode.listen({ token: localToken, ws: { host: '127.0.0.1', port: 0 } })
const remoteServer = await remoteNode.listen({
  token: remoteToken,
  ws: { host: '127.0.0.1', port: 0 }
})

const remoteInfo = remoteNode.getNodeInfo()
const client = await createTrussClient({
  endpoint: `ws://127.0.0.1:${localServer.wsPort}`,
  token: localToken
})

try {
  console.log('=== Truss M1 Cross-Node DAG Federation Demo ===\n')

  const coordinatorInfo = await client.node.info()
  console.log(
    `[local]  ${coordinatorInfo.name} (${coordinatorInfo.nodeId}) executors=[${coordinatorInfo.executors.join(', ')}]`
  )

  const peer = await client.peers.connect({
    name: 'remote-gpu-node',
    url: `ws://127.0.0.1:${remoteServer.wsPort}`,
    token: remoteToken,
    expectedFingerprint: remoteInfo.fingerprint
  })
  console.log(
    `[remote] Paired ${peer.name} (${peer.nodeId}) fingerprint=${peer.fingerprint.slice(0, 12)}... capabilities=[${peer.capabilities.join(', ')}]\n`
  )

  const workspace = await client.workspaces.create({
    name: 'episode-01',
    domain: 'generic.demo',
    rootPath: '/tmp/truss-demo/episode-01',
    metadata: { projectType: 'multi-agent-federation-demo' }
  })
  console.log(`[workspace] Created ${workspace.id} (${workspace.name})`)

  const run = await client.runs.create({
    workspaceId: workspace.id,
    title: 'Cross-Node Parallel Pipeline',
    metadata: { triggeredBy: 'mock-federation-demo' },
    tasks: [
      {
        id: 'plan',
        title: 'Generate execution plan',
        executorKind: 'mock.planner',
        input: { brief: 'Two parallel remote assets + gated assembly', delayMs: 30 }
      },
      {
        id: 'asset-a',
        title: 'Compute asset A (auto-retry on remote GPU)',
        executorKind: 'mock.worker',
        dependsOn: ['plan'],
        target: { requiredCapabilities: ['gpu:a100'] },
        maxRetries: 1,
        input: { artifactKind: 'demo.asset-a', failOnce: true, delayMs: 40 }
      },
      {
        id: 'asset-b',
        title: 'Compute asset B (remote HITL question)',
        executorKind: 'mock.worker',
        dependsOn: ['plan'],
        target: { node: 'remote-gpu-node' },
        input: {
          artifactKind: 'demo.asset-b',
          askQuestion: 'Choose quality profile for asset B?',
          delayMs: 40
        }
      },
      {
        id: 'assemble',
        title: 'Assemble final bundle',
        executorKind: 'mock.assembler',
        dependsOn: ['asset-a', 'asset-b'],
        gateBefore: { prompt: 'Inspect remote assets and approve final assembly?' },
        input: { delayMs: 30 }
      }
    ]
  })
  console.log(`[run] Started ${run.id} with ${run.tasks.length} tasks\n`)

  const abortController = new AbortController()
  let annotatedFirstAsset = false

  for await (const envelope of client.events.subscribe(
    { runId: run.id, afterSeq: 0 },
    { signal: abortController.signal }
  )) {
    const ev = envelope.event
    switch (ev.type) {
      case 'task.status':
        console.log(
          `[seq ${envelope.seq}] task=${ev.taskId} status=${ev.status}` +
            (ev.nodeId ? ` node=${ev.nodeId}` : '') +
            (ev.summary ? ` (${ev.summary})` : '') +
            (ev.error ? ` [err: ${ev.error}]` : '')
        )
        break
      case 'worker.event':
        if (ev.event.type === 'progress') {
          console.log(
            `[seq ${envelope.seq}] worker ${ev.taskId}@${ev.nodeId}: ${ev.event.percent}% ${ev.event.stage ?? ''}`
          )
        } else if (ev.event.type === 'question') {
          console.log(
            `[seq ${envelope.seq}] QUESTION from ${ev.taskId}@${ev.nodeId}: "${ev.event.prompt}" -> replying "high-quality"`
          )
          await client.tasks.sendInput({
            runId: run.id,
            taskId: ev.taskId,
            text: 'high-quality',
            replyToQuestionId: ev.event.questionId
          })
        }
        break
      case 'artifact.created':
        console.log(
          `[seq ${envelope.seq}] ARTIFACT ${ev.artifact.id} kind=${ev.artifact.kind} from=${ev.artifact.taskId}`
        )
        if (!annotatedFirstAsset && ev.artifact.taskId === 'asset-a') {
          annotatedFirstAsset = true
          await client.artifacts.annotate({
            artifactId: ev.artifact.id,
            author: 'reviewer',
            anchor: { type: 'timecode', startMs: 1200, endMs: 3400 },
            comment: 'Looks sharp — ready for assembly.'
          })
        }
        break
      case 'gate.opened':
        console.log(
          `[seq ${envelope.seq}] GATE OPENED ${ev.gate.id} (${ev.gate.phase} ${ev.gate.taskId}): "${ev.gate.prompt}"`
        )
        await client.mailbox.send({
          runId: run.id,
          from: 'operator',
          to: ev.gate.taskId,
          subject: 'Assembly note',
          body: { approvedPreset: 'high-quality' }
        })
        await client.gates.resolve({
          gateId: ev.gate.id,
          decision: 'approve',
          feedback: 'Remote assets verified',
          resolvedBy: 'demo-operator'
        })
        break
      case 'run.status':
        console.log(`\n[seq ${envelope.seq}] RUN ${ev.runId} -> ${ev.status.toUpperCase()}`)
        if (ev.status !== 'running') {
          abortController.abort()
        }
        break
    }
  }

  const finalRun = await client.runs.get(run.id)
  const { artifacts } = await client.artifacts.list({ runId: run.id })
  const { messages } = await client.mailbox.list(run.id)

  console.log('\n=== Summary ===')
  console.log(`Run status: ${finalRun.status}`)
  for (const t of finalRun.tasks) {
    console.log(
      `  - ${t.taskId}: status=${t.status}, attempts=${t.attempts}, node=${t.assignedNodeId}`
    )
  }
  console.log(`Artifacts produced: ${artifacts.length}`)
  console.log(`Mailbox messages:   ${messages.length}`)

  if (finalRun.status !== 'succeeded') {
    throw new Error(`Expected run to succeed, got ${finalRun.status}`)
  }
} finally {
  await client.close()
  await localNode.close()
  await remoteNode.close()
}
