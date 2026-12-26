import assert from 'node:assert/strict'
import { once } from 'node:events'
import test from 'node:test'
import WebSocket from 'ws'
import { TrussRpcClient, TrussRpcServer } from './index.js'

test('a failed error frame disconnects only the affected subscriber', { timeout: 5000 }, async (t) => {
  const token = 'test'
  const aborted = new AbortController()
  const server = new TrussRpcServer({
    token,
    ws: { port: 0 },
    handlers: {
      'events.subscribe': async ({ afterSeq }, emit, { signal }) => {
        if (afterSeq === undefined) {
          await once(signal, 'abort')
          aborted.abort()
        } else if (afterSeq === 0) {
          emit({ seq: 1, ts: 1, event: { type: 'peer.disconnected', nodeId: 'peer' } })
        }
      }
    }
  })
  await server.start()
  const endpoint = `ws://127.0.0.1:${server.wsPort}`
  const client = new TrussRpcClient({ token, endpoint })
  const other = new TrussRpcClient({ token, endpoint })
  t.after(async () => {
    await server.stop()
    await Promise.all([client.close(), other.close()])
  })
  await Promise.all([client.connect(), other.connect()])
  const read = (peer: TrussRpcClient, afterSeq?: number) =>
    peer.subscribe('events.subscribe', { afterSeq })[Symbol.asyncIterator]().next()

  const send = WebSocket.prototype.send
  let failEnd = false
  let failures = 0
  t.mock.method(WebSocket.prototype, 'send', function (this: WebSocket, data: string, ...args: unknown[]) {
    const frame = JSON.parse(data)
    if (frame.kind === 'stream_chunk' || (failEnd && frame.kind === 'stream_end')) {
      failures++
      throw new Error('send failed')
    }
    return Reflect.apply(send, this, [data, ...args])
  })

  await assert.rejects(read(client, 0), { code: 'INTERNAL_ERROR', message: 'send failed' })
  assert.equal((await read(client, 1)).done, true)
  failEnd = true
  const sibling = assert.rejects(read(client), { code: 'PEER_UNAVAILABLE' })
  await assert.rejects(read(client, 0), { code: 'PEER_UNAVAILABLE' })
  await sibling
  if (!aborted.signal.aborted) await once(aborted.signal, 'abort')
  assert.equal(failures, 3)
  failEnd = false
  assert.equal((await read(other, 1)).done, true)
})
