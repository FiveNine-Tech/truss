import { execFileSync } from 'node:child_process'
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:https'
import { connect } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

export function createTlsFixture() {
  const dir = mkdtempSync(join(tmpdir(), 'truss-tls-'))
  const env = { ...process.env, HOME: dir }
  const run = (args) => {
    execFileSync('openssl', args, { cwd: dir, env, stdio: ['ignore', 'ignore', 'pipe'] })
  }
  const writeConfig = (name, cn, names) => {
    const path = join(dir, name)
    writeFileSync(
      path,
      `[req]\ndistinguished_name=dn\nreq_extensions=ext\nprompt=no\n[dn]\nCN=${cn}\n` +
        `[ext]\nsubjectAltName=${names}\n`,
      { mode: 0o600 }
    )
    return name
  }
  const issue = (name, config) => {
    run([
      'req', '-newkey', 'rsa:2048', '-nodes',
      '-keyout', `${name}.key`, '-out', `${name}.csr`, '-config', config
    ])
    run([
      'x509', '-req', '-in', `${name}.csr`, '-CA', 'ca.crt', '-CAkey', 'ca.key',
      '-CAcreateserial', '-out', `${name}.crt`, '-days', '1',
      '-extfile', config, '-extensions', 'ext'
    ])
    chmodSync(join(dir, `${name}.key`), 0o600)
    return {
      cert: readFileSync(join(dir, `${name}.crt`), 'utf8'),
      key: readFileSync(join(dir, `${name}.key`), 'utf8')
    }
  }

  run([
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
    '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '1', '-subj', '/CN=Truss Test CA'
  ])
  chmodSync(join(dir, 'ca.key'), 0o600)
  const server = issue(
    'server',
    writeConfig('server.cnf', '127.0.0.1', 'IP:127.0.0.1,DNS:localhost')
  )
  const mismatched = issue(
    'mismatched',
    writeConfig('mismatched.cnf', 'other.invalid', 'DNS:other.invalid')
  )
  run([
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
    '-keyout', 'untrusted.key', '-out', 'untrusted.crt', '-days', '1',
    '-subj', '/CN=127.0.0.1', '-addext', 'subjectAltName=IP:127.0.0.1'
  ])
  chmodSync(join(dir, 'untrusted.key'), 0o600)
  const untrusted = {
    cert: readFileSync(join(dir, 'untrusted.crt'), 'utf8'),
    key: readFileSync(join(dir, 'untrusted.key'), 'utf8')
  }

  return {
    dir,
    caFile: join(dir, 'ca.crt'),
    ca: readFileSync(join(dir, 'ca.crt'), 'utf8'),
    server,
    mismatched,
    untrusted,
    cleanup: () => rmSync(dir, { recursive: true, force: true })
  }
}

export async function startTlsTerminator({ cert, key, targetPort }) {
  let upstreamConnections = 0
  const sockets = new Set()
  const server = createServer({ cert, key }, (_request, response) => {
    response.statusCode = 404
    response.end()
  })
  server.on('upgrade', (request, clientSocket, head) => {
    upstreamConnections += 1
    const upstream = connect(targetPort, '127.0.0.1')
    sockets.add(clientSocket)
    sockets.add(upstream)
    const close = () => {
      sockets.delete(clientSocket)
      sockets.delete(upstream)
      clientSocket.destroy()
      upstream.destroy()
    }
    clientSocket.on('error', close)
    upstream.on('error', close)
    clientSocket.on('close', () => {
      sockets.delete(clientSocket)
      upstream.destroy()
    })
    upstream.on('close', () => {
      sockets.delete(upstream)
      clientSocket.destroy()
    })
    upstream.once('connect', () => {
      const headers = [`${request.method} ${request.url} HTTP/${request.httpVersion}`]
      for (let index = 0; index < request.rawHeaders.length; index += 2) {
        headers.push(`${request.rawHeaders[index]}: ${request.rawHeaders[index + 1]}`)
      }
      upstream.write(`${headers.join('\r\n')}\r\n\r\n`)
      if (head.length) upstream.write(head)
      clientSocket.pipe(upstream)
      upstream.pipe(clientSocket)
    })
  })
  await new Promise((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', resolve)
  })
  return {
    port: server.address().port,
    endpoint: `wss://127.0.0.1:${server.address().port}`,
    upstreamConnections: () => upstreamConnections,
    async close() {
      for (const socket of sockets) socket.destroy()
      await new Promise((resolve) => server.close(() => resolve()))
    }
  }
}
