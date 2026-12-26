import dns from 'node:dns'
import { BlockList, isIP } from 'node:net'
import type { LookupAddress, LookupOptions } from 'node:dns'
import { TrussRpcError } from './error.js'

const loopbackAddresses = new BlockList()
loopbackAddresses.addSubnet('127.0.0.0', 8, 'ipv4')
loopbackAddresses.addAddress('::1', 'ipv6')
loopbackAddresses.addSubnet('::ffff:127.0.0.0', 104, 'ipv6')

type LookupCallback = (
  error: NodeJS.ErrnoException | null,
  address: string | LookupAddress[],
  family?: number
) => void

export function isLoopbackAddress(address: string): boolean {
  const family = isIP(address)
  if (family === 4) return loopbackAddresses.check(address, 'ipv4')
  if (family === 6) return loopbackAddresses.check(address, 'ipv6')
  return false
}

export function insecureTransportError(): TrussRpcError {
  return new TrussRpcError(
    'INVALID_PARAMS',
    'Plaintext WebSocket connections are only allowed to loopback targets; use wss:// with certificate and hostname verification for non-loopback hosts'
  )
}

function nonLoopbackLookupError(): NodeJS.ErrnoException {
  const error: NodeJS.ErrnoException = new Error(
    'Plaintext WebSocket target resolved to a non-loopback address'
  )
  error.code = 'ERR_TRUSS_NON_LOOPBACK_TARGET'
  return error
}

function connectionClosedError(): TrussRpcError {
  return new TrussRpcError('CANCELLED', 'Connection closed')
}

function raceWithAbort<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (!signal) return promise
  if (signal.aborted) {
    // A late resolver rejection after close must not become unhandled.
    void promise.catch(() => {})
    return Promise.reject(connectionClosedError())
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false
    const cleanup = (): void => signal.removeEventListener('abort', onAbort)
    const onAbort = (): void => {
      if (settled) return
      settled = true
      cleanup()
      reject(connectionClosedError())
    }
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      (value) => {
        if (settled) return
        settled = true
        cleanup()
        resolve(value)
      },
      (error: unknown) => {
        if (settled) return
        settled = true
        cleanup()
        reject(error)
      }
    )
  })
}

function createLoopbackLookup(signal: AbortSignal | undefined): (
  hostname: string,
  options: LookupOptions,
  callback: LookupCallback
) => void {
  return (hostname, options, callback) => {
    // The closed connection already aborted its dial; ignore late resolution.
    if (signal?.aborted) return
    dns.lookup(hostname, options, (error, address, family) => {
      if (signal?.aborted) return
      if (error) {
        callback(error, '', 0)
        return
      }
      const addresses = Array.isArray(address)
        ? address
        : [{ address, family: family ?? 0 }]
      if (!addresses.length || addresses.some((entry) => !isLoopbackAddress(entry.address))) {
        callback(nonLoopbackLookupError(), '', 0)
        return
      }
      if (Array.isArray(address)) callback(null, address)
      else callback(null, address, family)
    })
  }
}

export interface PlaintextWebSocketTarget {
  lookup?: (
    hostname: string,
    options: LookupOptions,
    callback: LookupCallback
  ) => void
}

export async function assertPlaintextWebSocketTarget(
  url: URL,
  signal?: AbortSignal
): Promise<PlaintextWebSocketTarget> {
  if (url.protocol !== 'ws:') return {}
  const hostname = url.hostname.startsWith('[') && url.hostname.endsWith(']')
    ? url.hostname.slice(1, -1)
    : url.hostname
  if (!hostname) throw insecureTransportError()
  if (signal?.aborted) throw connectionClosedError()

  const family = isIP(hostname)
  if (family) {
    if (!isLoopbackAddress(hostname)) throw insecureTransportError()
    return {}
  }

  let addresses: LookupAddress[]
  try {
    addresses = await raceWithAbort(dns.promises.lookup(hostname, { all: true }), signal)
  } catch (error) {
    if (signal?.aborted) throw connectionClosedError()
    if (error instanceof TrussRpcError) throw error
    throw new TrussRpcError(
      'PEER_UNAVAILABLE',
      `Unable to resolve WebSocket target host: ${hostname}`
    )
  }
  if (signal?.aborted) throw connectionClosedError()
  if (!addresses.length || addresses.some((entry) => !isLoopbackAddress(entry.address))) {
    throw insecureTransportError()
  }
  // Recheck the addresses Node actually connects to so DNS rebinding cannot escape loopback.
  return { lookup: createLoopbackLookup(signal) }
}

export function toTransportConnectionError(error: unknown): Error {
  if (
    error !== null &&
    typeof error === 'object' &&
    (error as NodeJS.ErrnoException).code === 'ERR_TRUSS_NON_LOOPBACK_TARGET'
  ) {
    return insecureTransportError()
  }
  return error instanceof Error ? error : new Error(String(error))
}
