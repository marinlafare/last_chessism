// Two fixed TCP destinations; no credentials, arbitrary targets, or request logs.
import net from 'node:net'

const connections = new Set()
const servers = [[8004, 'api', 8000], [6790, 'web', 6789]].map(([port, host, targetPort]) => {
  const server = net.createServer(client => {
    const upstream = net.connect({ host, port: targetPort })
    connections.add(client)
    connections.add(upstream)
    const close = () => {
      client.destroy()
      upstream.destroy()
      connections.delete(client)
      connections.delete(upstream)
    }
    client.on('error', close).on('close', close)
    upstream.on('error', close).on('close', close)
    client.pipe(upstream).pipe(client)
  })
  server.listen(port, '0.0.0.0')
  return server
})

process.once('SIGTERM', () => {
  for (const server of servers) server.close()
  for (const connection of connections) connection.destroy()
})
