/* Baseline-API-only reproduction of the concurrency faults.
 * Uses no symbols or methods introduced by the fix, so it compiles and runs
 * against the unmodified source as well. Each assertion documents the
 * expected (fixed) outcome; on the original code the marked ones fail. */
import assert from 'assert'
import { EventEmitter } from 'events'
import { feathers, Application, RealTimeConnection } from '@feathersjs/feathers'
import { channels } from '../../src/channels'
import { getDispatcher } from '../../src/socket/utils'
import { socket as commons, SocketOptions } from '../../src/socket'

class TestService {
  events = ['foo']

  async create(payload: any) {
    return payload
  }
}

const makeSocket = (id: string, connected = true) => {
  const socket = new EventEmitter() as any

  socket.id = id
  socket.connected = connected

  return socket
}

const flush = (ms = 40) => new Promise((resolve) => setTimeout(resolve, ms))

describe('baseline fault reproduction (original public API only)', () => {
  let app: Application

  beforeEach(() => {
    app = feathers().configure(channels())
    app.use('/test', new TestService())
  })

  it('FAULT: event still delivered to a connection removed before dispatch', async () => {
    const socketMap = new WeakMap<RealTimeConnection, any>()
    const c1 = { id: 1 }
    const c2 = { id: 2 }
    const s1 = makeSocket('s1')
    const s2 = makeSocket('s2')
    const got2: any[] = []

    s2.on('test created', (data: any) => got2.push(data))

    app.channel('room').join(c1, c2)
    socketMap.set(c1, s1)
    socketMap.set(c2, s2)
    app.service('test').registerPublisher('created', () => app.channel('room'))
    app.once('publish', () => {
      app.channel('room').leave(c2)
    })
    app.on('publish', getDispatcher('emit', socketMap))

    await app.service('test').create({ message: 'hi' })
    await flush()

    // Fixed: 0. Original code: 1 (delivery to the removed connection).
    assert.strictEqual(got2.length, 0)
  })

  it('FAULT: disconnected socket still receives the event', async () => {
    const socketMap = new WeakMap<RealTimeConnection, any>()
    const c1 = { id: 1 }
    const dead = makeSocket('dead', false)
    const got: any[] = []

    dead.on('test created', (data: any) => got.push(data))

    app.channel('room').join(c1)
    socketMap.set(c1, dead)
    app.service('test').registerPublisher('created', () => app.channel('room'))
    app.on('publish', getDispatcher('emit', socketMap))

    await app.service('test').create({ message: 'hi' })
    await flush()

    // Fixed: 0. Original code: 1 (only truthiness of the socket is checked).
    assert.strictEqual(got.length, 0)
  })

  it('FAULT: hot-swapped rules only partially affect an in-flight event', async () => {
    const provider = new EventEmitter()
    const params = new WeakMap<any, RealTimeConnection>()
    const options: SocketOptions = {
      emit: 'emit',
      done: Promise.resolve(provider),
      socketMap: new WeakMap(),
      getParams: (socket: any) => params.get(socket)
    }

    app = feathers()
      .configure(commons(options))
      .use('/test', new TestService())
    await options.done

    const oldSocket = makeSocket('old')
    const newSocket = makeSocket('new')
    const oldConnection = { id: 'old' }
    const newConnection = { id: 'new' }
    const oldGot: any[] = []
    const newGot: any[] = []

    oldSocket.on('test created', (data: any) => oldGot.push(data))
    newSocket.on('test created', (data: any) => newGot.push(data))

    params.set(oldSocket, oldConnection)
    params.set(newSocket, newConnection)
    options.socketMap.set(oldConnection, oldSocket)
    options.socketMap.set(newConnection, newSocket)

    app.channel('old').join(oldConnection)
    app.channel('new').join(newConnection)

    const service = app.service('test')

    service.registerPublisher(
      'created',
      () => new Promise((resolve) => setTimeout(() => resolve(app.channel('old')), 25))
    )

    const pending = service.create({ phase: 'stale' })

    await flush(5)
    service.registerPublisher('created', () => app.channel('new'))
    await pending
    await flush()

    // Fixed: both 0 (stale-generation batch suppressed, new rules never picked
    // this event). Original code: oldGot.length === 1 (old rules still applied).
    assert.strictEqual(oldGot.length, 0)
    assert.strictEqual(newGot.length, 0)

    await service.create({ phase: 'fresh' })
    await flush()

    // Subsequent events follow the new rules in full on both versions.
    assert.strictEqual(oldGot.length, 0)
    assert.deepStrictEqual(newGot, [{ phase: 'fresh' }])
  })
})
