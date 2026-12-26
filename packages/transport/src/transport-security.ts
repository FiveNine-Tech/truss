import { BlockList, isIP } from 'node:net'
import {
  lookup as dnsLookup,
  promises as dnsPromises,
  type LookupAddress,
  type LookupOptions
} from 'node:dns'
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

function createLoopbackLookup(): (
  hostname: string,
  options: LookupOptions,
  callback: LookupCallback
) => void {
  return (hostname, options, callback) => {
    dnsLookup(hostname, options, (error, address, family) => {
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
  url: URL
): Promise<PlaintextWebSocketTarget> {
  if (url.protocol !== 'ws:') return {}
  const hostname = url.hostname.startsWith('[') && url.hostname.endsWith(']')
    ? url.hostname.slice(1, -1)
    : url.hostname
  if (!hostname) throw insecureTransportError()

  const family = isIP(hostname)
  if (family) {
    if (!isLoopbackAddress(hostname)) throw insecureTransportError()
    return {}
  }

  let addresses: LookupAddress[]
  try {
    addresses = await dnsPromises.lookup(hostname, { all: true })
  } catch {
    throw new TrussRpcError(
      'PEER_UNAVAILABLE',
      `Unable to resolve WebSocket target host: ${hostname}`
    )
  }
  if (!addresses.length || addresses.some((entry) => !isLoopbackAddress(entry.address))) {
    throw insecureTransportError()
  }
  // Recheck the addresses Node actually connects to so DNS rebinding cannot escape loopback.
  return { lookup: createLoopbackLookup() }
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
