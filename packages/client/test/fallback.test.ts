/* eslint-disable @typescript-eslint/no-explicit-any */
import { strict as assert } from 'assert'
import { Server } from 'http'
import { io } from 'socket.io-client'
import { feathers, Id, Params } from '@feathersjs/feathers'
import expressify, { rest, json, urlencoded } from '@feathersjs/express'
import socketio from '@feathersjs/socketio'
import restClient from '@feathersjs/rest-client'
import { MemoryService } from '@feathersjs/memory'
import { CallCancelled, SocketTransport, RestTransport } from '@feathersjs/transport-commons/lib/fallback'
import resilientClient from '@feathersjs/transport-commons/lib/fallback'

// eslint-disable-next-line no-extend-native
Object.defineProperty(Error.prototype, 'toJSON', {
  value() {
    const alt: any = {}

    Object.getOwnPropertyNames(this).forEach((key: string) => {
      alt[key] = this[key]
    })

    return alt
  },
  configurable: true,
  writable: true
})

class SlowService extends MemoryService {
  delays: Record<string, number> = {}

  async get(id: Id, params: Params) {
    if (params.query?.error) {
      throw new Error('Something went wrong')
    }

    const ms = this.delays[String(id)] || 0

    if (ms) {
      await new Promise((resolve) => setTimeout(resolve, ms))
    }

    return super.get(id, params)
  }
}

const PORT = 9966
const URL = `http://localhost:${PORT}`
const EVENTS = ['created', 'updated', 'patched', 'removed']
const METHODS = ['find', 'get', 'create', 'patch', 'update', 'remove']

describe('resilient fallback client (real transports)', () => {
  let server: Server
  let socket: ReturnType<typeof io>
  let client: any
  let registry: any

  const startServer = async () => {
    const app: any = expressify(feathers())
      .use(json())
      .use(urlencoded({ extended: true }))
      .configure(socketio())
      .configure(rest())
      .use('todos', new SlowService({ multi: true }), { methods: METHODS })

    const service = app.service('todos')
    service.delays = { '7': 100 }
    await service.create([
      { id: 0, text: 'first' },
      { id: 7, text: 'slow' }
    ])

    app.on('connection', (connection: any) => app.channel('general').join(connection))
    service.publish(() => app.channel('general'))

    return app.listen(PORT)
  }

  beforeEach(async () => {
    server = await startServer()
    socket = io(URL)

    const restConnection = restClient(URL).fetch(fetch)
    const primary = new SocketTransport(socket)
    const connection = resilientClient({
      primary,
      fallback: new RestTransport((path: string) => restConnection.service(path)),
      concurrency: 4,
      events: EVENTS,
      methods: METHODS
    })

    // A socket disconnect bumps the transport generation, cancelling
    // waiters while keeping resumable subscriptions.
    primary.bindRegistry(connection.registry)
    registry = connection.registry

    client = feathers().configure(connection as any)
    // Registering the path explicitly runs the standard service wrapping
    client.use('todos', connection.service('todos'), { methods: METHODS })

    await new Promise<void>((resolve, reject) => {
      socket.once('connect', resolve)
      socket.once('connect_error', reject)
    })
  })

  afterEach(async () => {
    await registry.close()
    socket.disconnect()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  })

  it('succeeds over the socket transport under normal conditions', async () => {
    const result: any = await client.service('todos').get(0)

    assert.equal(result.id, 0)
    assert.equal(registry.activeCount, 0)
    assert.equal(registry.size, 0)
  })

  it('falls back to REST for read calls when the socket disconnects', async () => {
    const todos = client.service('todos')
    const disconnected = new Promise<void>((resolve) => socket.once('disconnect', () => resolve()))

    socket.disconnect()
    await disconnected

    const result: any = await todos.get(0)
    assert.equal(result.id, 0)

    const list: any = await todos.find()
    assert.ok(Array.isArray(list) || Array.isArray(list.data))
  })

  it('never replays a create over REST after a socket failure', async () => {
    const todos = client.service('todos')
    const before: any = await todos.find()
    const startCount = Array.isArray(before) ? before.length : before.data.length

    const disconnected = new Promise<void>((resolve) => socket.once('disconnect', () => resolve()))
    socket.disconnect()
    await disconnected

    // A non-idempotent call reaches a terminal failure (it is either
    // cancelled by the generation change or rejected because the primary
    // transport is unavailable) but is NEVER replayed over REST.
    await assert.rejects(
      todos.create({ text: 'should not exist' }),
      (error: any) => error instanceof CallCancelled || error.name === 'TransportError'
    )

    socket.connect()
    await new Promise<void>((resolve) => socket.once('connect', resolve))

    const after: any = await todos.find()
    const endCount = Array.isArray(after) ? after.length : after.data.length
    assert.equal(endCount, startCount)
  })

  it('surfaces service errors with the existing serialization unchanged', async () => {
    await assert.rejects(
      client.service('todos').get(0, { query: { error: true } }),
      (error: any) => error.message === 'Something went wrong'
    )
  })

  it('cancels an in-flight call through AbortSignal', async () => {
    const todos = client.service('todos')
    const controller = new AbortController()
    const pending = todos.get(7, { signal: controller.signal } as any)

    controller.abort()

    await assert.rejects(pending, (error: any) => error instanceof CallCancelled)
    assert.equal(registry.size, 0)
    assert.equal(registry.activeCount, 0)
  })

  it('bumps the generation on disconnect and keeps resumable subscriptions', async () => {
    const todos = client.service('todos')
    const created: any[] = []

    todos.on('created', (item: any) => created.push(item))

    const generationBefore = registry.generation
    const disconnected = new Promise<void>((resolve) => socket.once('disconnect', () => resolve()))
    socket.disconnect()
    await disconnected

    assert.equal(registry.generation, generationBefore + 1)
    assert.equal(registry.subscriptionCount, 1)

    socket.connect()
    await new Promise<void>((resolve) => socket.once('connect', resolve))
    await new Promise((resolve) => setTimeout(resolve, 30))

    await todos.create({ text: 'after reconnect' })
    await new Promise((resolve) => setTimeout(resolve, 50))

    assert.ok(created.some((item) => item.text === 'after reconnect'))
  })

  it('leaves no permits or cached calls after repeated use and close', async () => {
    const todos = client.service('todos')

    const onCreated: (...args: any[]) => void = () => undefined
    todos.on('created', onCreated)

    for (let index = 0; index < 10; index++) {
      await todos.get(0)
    }

    assert.equal(registry.size, 0)
    assert.equal(registry.activeCount, 0)
    assert.equal(registry.queuedCount, 0)

    // Before close the transport owns its socket lifecycle listeners
    assert.ok(socket.listeners('disconnect').length > 0)
    assert.ok(socket.listeners('connect').length > 0)
    assert.equal(socket.listeners('todos created').length, 1)

    await registry.close()

    assert.equal(registry.closed, true)
    assert.equal(registry.subscriptionCount, 0)
    // dispose removed every listener the transport registered
    assert.equal(socket.listeners('todos created').length, 0)

    await assert.rejects(todos.get(0), (error: any) => error instanceof CallCancelled)
  })
})
