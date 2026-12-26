import dns from 'node:dns'

const LOOPBACK = [{ address: '127.0.0.1', family: 4 }]

export function installSyntheticDns({ preflight, dial } = {}) {
  const originalPromiseLookup = dns.promises.lookup
  const originalLookup = dns.lookup
  const preflightCalls = []
  const dialCalls = []
  let restored = false

  dns.promises.lookup = async (hostname, options) => {
    const call = preflightCalls.length + 1
    const entry = { hostname, options }
    preflightCalls.push(entry)
    if (preflight) return await preflight({ ...entry, call })
    return LOOPBACK
  }
  dns.lookup = (hostname, options, callback) => {
    if (typeof options === 'function') {
      callback = options
      options = {}
    }
    const call = dialCalls.length + 1
    const entry = { hostname, options }
    dialCalls.push(entry)
    if (dial) {
      dial({ ...entry, callback, call })
      return
    }
    if (options?.all) callback(null, LOOPBACK)
    else callback(null, '127.0.0.1', 4)
  }

  return {
    preflightCalls,
    dialCalls,
    restore() {
      if (restored) return
      restored = true
      dns.promises.lookup = originalPromiseLookup
      dns.lookup = originalLookup
    }
  }
}
