import type {
  RpcParamsInput,
  RuntimeEventEnvelope,
  TrussPlugin,
  WorkerExecutor
} from '@truss/protocol'
import { TrussRpcClient, type TrussRpcClientOptions } from '@truss/transport'

export class TrussClient {
  readonly rpc: TrussRpcClient

  constructor(options: TrussRpcClientOptions) {
    this.rpc = new TrussRpcClient(options, 'sdk')
  }

  async connect(): Promise<void> {
    await this.rpc.connect()
  }

  async close(): Promise<void> {
    await this.rpc.close()
  }

  readonly node = {
    info: () => this.rpc.call('node.info', {})
  }

  readonly peers = {
    connect: (params: RpcParamsInput<'node.peers.connect'>) =>
      this.rpc.call('node.peers.connect', params),
    disconnect: (nodeId: string) => this.rpc.call('node.peers.disconnect', { nodeId }),
    list: () => this.rpc.call('node.peers.list', {})
  }

  readonly workspaces = {
    create: (params: RpcParamsInput<'workspace.create'>) =>
      this.rpc.call('workspace.create', params),
    get: (workspaceId: string) => this.rpc.call('workspace.get', { workspaceId }),
    list: (domain?: string) => this.rpc.call('workspace.list', domain ? { domain } : {}),
    delete: (workspaceId: string) => this.rpc.call('workspace.delete', { workspaceId })
  }

  readonly runs = {
    create: (params: RpcParamsInput<'run.create'>) => this.rpc.call('run.create', params),
    submit: (params: RpcParamsInput<'run.submit'>) => this.rpc.call('run.submit', params),
    get: (runId: string) => this.rpc.call('run.get', { runId }),
    list: (workspaceId?: string) =>
      this.rpc.call('run.list', workspaceId ? { workspaceId } : {}),
    cancel: (runId: string, reason?: string) =>
      this.rpc.call('run.cancel', { runId, ...(reason ? { reason } : {}) })
  }

  readonly tasks = {
    get: (runId: string, taskId: string) => this.rpc.call('task.get', { runId, taskId }),
    sendInput: (params: RpcParamsInput<'task.sendInput'>) =>
      this.rpc.call('task.sendInput', params)
  }

  readonly gates = {
    list: (params?: RpcParamsInput<'gate.list'>) => this.rpc.call('gate.list', params ?? {}),
    resolve: (params: RpcParamsInput<'gate.resolve'>) => this.rpc.call('gate.resolve', params)
  }

  readonly artifacts = {
    list: (params?: RpcParamsInput<'artifact.list'>) =>
      this.rpc.call('artifact.list', params ?? {}),
    get: (artifactId: string) => this.rpc.call('artifact.get', { artifactId }),
    annotate: (params: RpcParamsInput<'artifact.annotate'>) =>
      this.rpc.call('artifact.annotate', params)
  }

  readonly mailbox = {
    send: (params: RpcParamsInput<'mailbox.send'>) => this.rpc.call('mailbox.send', params),
    list: (runId: string, to?: string) =>
      this.rpc.call('mailbox.list', { runId, ...(to ? { to } : {}) })
  }

  readonly events = {
    subscribe: (
      params?: RpcParamsInput<'events.subscribe'>,
      options?: { signal?: AbortSignal; timeoutMs?: number }
    ): AsyncIterable<RuntimeEventEnvelope> =>
      this.rpc.subscribe('events.subscribe', params ?? {}, options)
  }
}

export async function createTrussClient(options: TrussRpcClientOptions): Promise<TrussClient> {
  const client = new TrussClient(options)
  await client.connect()
  return client
}

export function defineTrussPlugin(plugin: TrussPlugin): TrussPlugin {
  return plugin
}

export function defineWorkerExecutor(executor: WorkerExecutor): WorkerExecutor {
  return executor
}
