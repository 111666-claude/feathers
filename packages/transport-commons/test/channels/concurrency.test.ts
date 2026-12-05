/* eslint-disable @typescript-eslint/no-empty-function */
import assert from 'assert'
import { EventEmitter } from 'events'
import { feathers, Application, RealTimeConnection } from '@feathersjs/feathers'
import { channels, keys } from '../../src/channels'
import { Channel } from '../../src/channels/channel/base'
import { CombinedChannel } from '../../src/channels/channel/combined'
import { getDispatcher } from '../../src/socket/utils'
import { socket as commons, SocketOptions } from '../../src/socket'

class TestService {
  events = ['foo']

  async create(payload: any) {
    return payload
  }
}

type FakeSocket = EventEmitter & { id: string; connected?: boolean }

const makeSocket = (id: string, connected = true): FakeSocket => {
  const socket = new EventEmitter() as FakeSocket

  socket.id = id
  socket.connected = connected

  return socket
}

// Persistent collector that records every payload delivered to a socket and
// supports checkpoints so tests can deterministically tell whether anything
// arrived after a given point in time.
class Collector {
  payloads: any[] = []

  constructor(socket: FakeSocket, event = 'test created') {
    socket.on(event, (data: any) => this.payloads.push(data))
  }

  get count() {
    return this.payloads.length
  }

  snapshot() {
    return this.payloads.slice()
  }
}

const mapSockets = (
  socketMap: WeakMap<RealTimeConnection, FakeSocket>,
  entries: [RealTimeConnection, FakeSocket][]
) => entries.forEach(([connection, socket]) => socketMap.set(connection, socket))

const flush = (ms = 40) => new Promise((resolve) => setTimeout(resolve, ms))

describe('channel membership, rule generations and dispatch validation', () => {
  let app: Application

  beforeEach(() => {
    app = feathers().configure(channels())
    app.use('/test', new TestService())
  })

  describe('atomic membership updates', () => {
    it('re-assigns the membership array in one step, leaving older snapshots untouched', () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }
      const c3 = { id: 3 }
      const named = app.channel('room')

      named.join(c1, c2, c3)

      const snapshot = new CombinedChannel([named])
      const snapshotConnections = snapshot.connections.slice()

      named.leave(c2)

      assert.deepStrictEqual(snapshot.connections, snapshotConnections, 'older snapshot stays stable')
      assert.deepStrictEqual(named.connections, [c1, c3], 'named channel reflects the removal')
    })

    it('conditional leave removes every match in a single update', () => {
      const c1 = { id: 1, gone: true }
      const c2 = { id: 2, gone: true }
      const c3 = { id: 3 }
      const named = app.channel('room')

      named.join(c1, c2, c3)
      named.leave((connection: RealTimeConnection) => connection.gone)

      assert.deepStrictEqual(named.connections, [c3])
    })

    it('leave is idempotent and never leaves a half-updated state', () => {
      const c1 = { id: 1 }
      const named = app.channel('room')

      named.join(c1)
      named.leave(c1)
      assert.strictEqual(named.length, 0)

      // Repeating the removal (a cancelled/duplicated operation) is a no-op
      named.leave(c1)
      named.leave((connection: RealTimeConnection) => connection === c1)
      assert.strictEqual(named.length, 0)

      // Re-joining after leaving works and the connection is tracked again
      named.join(c1)
      assert.strictEqual(named.length, 1)
      assert.ok(named.connections.indexOf(c1) !== -1)
    })

    it('combined channel leave/join propagate to every child atomically', () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }

      app.channel('a').join(c1, c2)
      app.channel('b').join(c1)

      const combined = app.channel('a', 'b')

      combined.leave(c1)

      assert.deepStrictEqual(app.channel('a').connections, [c2])
      assert.deepStrictEqual(app.channel('b').connections, [])
      assert.deepStrictEqual(combined.connections, [c2])
    })

    it('disconnect of one connection only removes that connection', () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }
      const c3 = { id: 3 }

      app.channel('room').join(c1, c2, c3)
      app.channel('other').join(c1)

      app.channel(app.channels).leave(c2)

      assert.deepStrictEqual(app.channel('room').connections, [c1, c3])
      assert.deepStrictEqual(app.channel('other').connections, [c1])
    })

    it('emptying a channel removes it from app.channels exactly once', () => {
      const c1 = { id: 1 }
      const named = app.channel('room')

      named.join(c1)
      assert.deepStrictEqual(app.channels, ['room'])

      named.leave(c1)
      assert.deepStrictEqual(app.channels, [])

      // A later request must not see the deleted channel instance
      const recreated = app.channel('room')
      assert.ok(recreated !== named)
      assert.strictEqual(recreated.length, 0)
    })
  })

  describe('rule generation', () => {
    it('bumps the generation when a publisher rule changes', () => {
      const service = app.service('test') as any
      const ruleA = () => app.channel('a')
      const ruleB = () => app.channel('b')

      assert.strictEqual(service[keys.RULES_VERSION], 0)

      service.registerPublisher('created', ruleA)
      assert.strictEqual(service[keys.RULES_VERSION], 1)

      service.registerPublisher('created', ruleB)
      assert.strictEqual(service[keys.RULES_VERSION], 2)
    })

    it('does not bump the generation when the identical rule is re-registered', () => {
      const service = app.service('test') as any
      const rule = () => app.channel('a')

      service.registerPublisher('created', rule)
      assert.strictEqual(service[keys.RULES_VERSION], 1)

      service.publish('created', rule)
      assert.strictEqual(service[keys.RULES_VERSION], 1)
    })

    it('keeps the generation and publisher map untouched on an invalid event', () => {
      const service = app.service('test') as any
      const rule = () => app.channel('a')

      service.registerPublisher('created', rule)
      const versionBefore = service[keys.RULES_VERSION]

      assert.throws(() => service.registerPublisher('not-an-event', rule), /not a valid service event/)

      assert.strictEqual(service[keys.RULES_VERSION], versionBefore)
      assert.strictEqual(service[keys.PUBLISHERS]['not-an-event'], undefined)
      assert.strictEqual(service[keys.PUBLISHERS].created, rule)
    })

    it('tracks app level and service level rules independently', () => {
      const service = app.service('test') as any
      const appAny = app as any

      app.registerPublisher(() => app.channel('all'))
      service.registerPublisher('created', () => app.channel('one'))

      assert.strictEqual(appAny[keys.RULES_VERSION], 1)
      assert.strictEqual(service[keys.RULES_VERSION], 1)
    })

    it('stamps every published combined channel with the committed generation', (done) => {
      app.channel('room').join({ id: 1 })
      app.service('test').registerPublisher('created', () => app.channel('room'))

      app.once('publish', (_event: string, channel: CombinedChannel) => {
        try {
          assert.ok(channel.rulesVersion > 0)
          done()
        } catch (error: any) {
          done(error)
        }
      })

      app.service('test').create({ message: 'hi' }).catch(done)
    })
  })

  describe('send-time target validation', () => {
    let socketMap: WeakMap<RealTimeConnection, FakeSocket>

    beforeEach(() => {
      socketMap = new WeakMap()
    })

    it('never delivers to a connection removed after the snapshot was committed', async () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }
      const s1 = makeSocket('s1')
      const s2 = makeSocket('s2')
      const collector1 = new Collector(s1)
      const collector2 = new Collector(s2)

      app.channel('room').join(c1, c2)
      mapSockets(socketMap, [
        [c1, s1],
        [c2, s2]
      ])
      app.service('test').registerPublisher('created', () => app.channel('room'))

      // Listener ordering: mutate membership right after the snapshot is
      // committed but before the dispatcher walks the stale connection list.
      app.once('publish', () => {
        app.channel('room').leave(c2)
      })
      app.on('publish', getDispatcher('emit', socketMap, undefined, app))

      await app.service('test').create({ message: 'hi' })
      await flush()

      assert.strictEqual(collector1.count, 1, 'remaining member still receives the event')
      assert.strictEqual(collector2.count, 0, 'removed connection must not receive anything')
    })

    it('a disconnected socket is skipped while the rest of the batch is delivered', async () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }
      const s1 = makeSocket('s1')
      const dead = makeSocket('s2', false)
      const collector1 = new Collector(s1)
      const collector2 = new Collector(dead)

      app.channel('room').join(c1, c2)
      mapSockets(socketMap, [
        [c1, s1],
        [c2, dead]
      ])
      app.service('test').registerPublisher('created', () => app.channel('room'))
      app.on('publish', getDispatcher('emit', socketMap, undefined, app))

      await app.service('test').create({ message: 'hi' })
      await flush()

      assert.strictEqual(collector1.count, 1)
      assert.strictEqual(collector2.count, 0)
    })

    it('resolves detached .send channels back to their source for membership checks', async () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }
      const s1 = makeSocket('s1')
      const s2 = makeSocket('s2')
      const collector1 = new Collector(s1)
      const collector2 = new Collector(s2)
      const sendData = { only: 'for-members' }

      app.channel('room').join(c1, c2)
      mapSockets(socketMap, [
        [c1, s1],
        [c2, s2]
      ])
      app.service('test').registerPublisher('created', () => app.channel('room').send(sendData))

      app.once('publish', () => {
        app.channel('room').leave(c2)
      })
      app.on('publish', getDispatcher('emit', socketMap, undefined, app))

      await app.service('test').create({ message: 'hi' })
      await flush()

      assert.deepStrictEqual(collector1.snapshot(), [sendData], 'per-channel send data is preserved')
      assert.strictEqual(collector2.count, 0)
    })

    it('keeps legacy behavior for a directly constructed channel without join tracking', () => {
      const c1 = { id: 1 }
      const standalone = new Channel([c1])
      const combined = new CombinedChannel([standalone])

      assert.strictEqual(combined.containsConnection(c1), true)
      assert.strictEqual(combined.containsConnection({ id: 'other' }), false)
    })

    it('combined channels de-duplicate and validate membership across all children', () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }

      app.channel('a').join(c1, c2)
      app.channel('b').join(c1)

      const combined = app.channel('a', 'b') as CombinedChannel

      assert.deepStrictEqual(combined.connections, [c1, c2])
      assert.strictEqual(combined.containsConnection(c1), true)
      assert.strictEqual(combined.containsConnection(c2), true)

      app.channel('a').leave(c2)
      assert.strictEqual(combined.containsConnection(c2), false, 'snapshot sees the live removal')
      assert.strictEqual(combined.containsConnection(c1), true)
    })
  })

  describe('rule hot-swapping', () => {
    let socketMap: WeakMap<RealTimeConnection, FakeSocket>

    beforeEach(() => {
      socketMap = new WeakMap()
    })

    it('suppresses a batch committed under an older generation and fully applies new rules', async () => {
      const oldConnection = { id: 'old' }
      const newConnection = { id: 'new' }
      const oldSocket = makeSocket('old')
      const newSocket = makeSocket('new')
      const oldCollector = new Collector(oldSocket)
      const newCollector = new Collector(newSocket)

      app.channel('old').join(oldConnection)
      app.channel('new').join(newConnection)
      mapSockets(socketMap, [
        [oldConnection, oldSocket],
        [newConnection, newSocket]
      ])

      const service = app.service('test')

      // Slow publisher: the event is selected under rule v1 but the snapshot
      // is only committed after the rules are swapped to v2.
      service.registerPublisher(
        'created',
        () => new Promise((resolve) => setTimeout(() => resolve(app.channel('old')), 25))
      )
      app.on('publish', getDispatcher('emit', socketMap, undefined, app))

      const staleCreate = service.create({ phase: 'stale' })

      await flush(5)
      service.registerPublisher('created', () => app.channel('new'))
      await staleCreate
      await flush()

      assert.strictEqual(oldCollector.count, 0, 'stale batch under old rules is not delivered')
      assert.strictEqual(newCollector.count, 0, 'the new rule never selected this event either')

      // Every subsequent event follows the new rules only — no partial effect
      await service.create({ phase: 'fresh' })
      await flush()

      assert.strictEqual(oldCollector.count, 0)
      assert.deepStrictEqual(newCollector.snapshot(), [{ phase: 'fresh' }])
    })

    it('does not interrupt a batch whose dispatch already started', async () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }
      const s1 = makeSocket('s1')
      const s2 = makeSocket('s2')
      const collector1 = new Collector(s1)
      const collector2 = new Collector(s2)

      app.channel('room').join(c1, c2)
      mapSockets(socketMap, [
        [c1, s1],
        [c2, s2]
      ])
      app.service('test').registerPublisher('created', () => app.channel('room'))

      // Hot-swap the rule from inside the first socket's delivery, i.e. while
      // the batch is already being walked.
      s1.once('test created', () => {
        app.service('test').registerPublisher('created', () => app.channel('elsewhere'))
      })
      app.on('publish', getDispatcher('emit', socketMap, undefined, app))

      await app.service('test').create({ message: 'hi' })
      await flush()

      assert.strictEqual(collector1.count, 1)
      assert.strictEqual(collector2.count, 1, 'in-flight batch finishes for every selected target')
    })

    it('a rule swap between two events changes only the later event', async () => {
      const c1 = { id: 1 }
      const c2 = { id: 2 }
      const s1 = makeSocket('s1')
      const s2 = makeSocket('s2')
      const collector1 = new Collector(s1)
      const collector2 = new Collector(s2)

      app.channel('a').join(c1)
      app.channel('b').join(c2)
      mapSockets(socketMap, [
        [c1, s1],
        [c2, s2]
      ])
      app.service('test').registerPublisher('created', () => app.channel('a'))
      app.on('publish', getDispatcher('emit', socketMap, undefined, app))

      await app.service('test').create({ n: 1 })
      await flush()

      app.service('test').registerPublisher('created', () => app.channel('b'))

      await app.service('test').create({ n: 2 })
      await flush()

      assert.deepStrictEqual(collector1.snapshot(), [{ n: 1 }], 'first event used the old rule')
      assert.deepStrictEqual(collector2.snapshot(), [{ n: 2 }], 'second event uses the new rule')
    })
  })

  describe('full socket integration', () => {
    let provider: EventEmitter
    let options: SocketOptions
    let connections: WeakMap<FakeSocket, RealTimeConnection>

    beforeEach(() => {
      provider = new EventEmitter()
      connections = new WeakMap()
      options = {
        emit: 'emit',
        done: Promise.resolve(provider),
        socketMap: new WeakMap(),
        getParams: (socket: FakeSocket) => connections.get(socket)
      }

      app = feathers()
        .configure(commons(options))
        .use('/test', new TestService())

      return options.done
    })

    const connect = (id: string): FakeSocket => {
      const socket = makeSocket(id)
      const connection = { id }

      connections.set(socket, connection)
      options.socketMap.set(connection, socket)
      provider.emit('connection', socket)

      return socket
    }

    it('disconnect leaves all channels of that connection and stops further events', async () => {
      const socket = connect('c1')
      const collector = new Collector(socket)
      const connection = options.getParams(socket)

      app.channel('room').join(connection)
      app.publish(() => app.channel('room'))

      await app.service('test').create({ n: 1 })
      await flush()
      assert.deepStrictEqual(collector.snapshot(), [{ n: 1 }])

      app.emit('disconnect', connection)
      assert.deepStrictEqual(app.channels, [], 'empty channel is cleaned up')

      await app.service('test').create({ n: 2 })
      await flush()
      assert.strictEqual(collector.count, 1, 'no event after the disconnect')
    })

    it('one connection disconnecting does not affect the other connections', async () => {
      const s1 = connect('c1')
      const s2 = connect('c2')
      const collector1 = new Collector(s1)
      const collector2 = new Collector(s2)
      const conn1 = options.getParams(s1)
      const conn2 = options.getParams(s2)

      app.channel('room').join(conn1, conn2)
      app.publish(() => app.channel('room'))

      app.emit('disconnect', conn1)

      await app.service('test').create({ n: 1 })
      await flush()

      assert.strictEqual(collector1.count, 0)
      assert.deepStrictEqual(collector2.snapshot(), [{ n: 1 }])
    })

    it('a connection joining after the snapshot was committed receives nothing', async () => {
      const s1 = connect('c1')
      const collector1 = new Collector(s1)
      const conn1 = options.getParams(s1)
      let lateCollector: Collector

      app.channel('room').join(conn1)
      app.service('test').registerPublisher(
        'created',
        () => new Promise((resolve) => setTimeout(() => resolve(app.channel('room')), 25))
      )

      const createPromise = app.service('test').create({ n: 1 })

      // Wait until the membership snapshot has been committed, then join.
      const joinedAfterSnapshot = new Promise<void>((resolve) => {
        app.once('publish', () => {
          const s2 = connect('c2')

          lateCollector = new Collector(s2)
          app.channel('room').join(options.getParams(s2))
          resolve()
        })
      })

      await createPromise
      await joinedAfterSnapshot
      await flush()

      assert.deepStrictEqual(collector1.snapshot(), [{ n: 1 }])

      // The late joiner is a regular member for subsequent events
      await app.service('test').create({ n: 2 })
      await flush()

      assert.deepStrictEqual(lateCollector!.snapshot(), [{ n: 2 }])
    })
  })
})
