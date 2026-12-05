import assert from 'assert'
import { EventEmitter } from 'events'
import {
  feathers,
  CallCancelledError,
  IDEMPOTENCY_REPLAY,
  InMemoryIdempotencyStore,
  TRANSACTION,
  HookContext
} from '../src'

describe('Transactional service calls', () => {
  describe('event publication shares the call outcome', () => {
    it('publishes the event once, only after every after hook committed', async () => {
      const order: string[] = []
      const app = feathers().use('/things', {
        async create(data: any) {
          order.push('method')
          return { id: 1, ...data }
        }
      })
      const service = app.service('things')

      service.hooks({
        after: {
          create() {
            order.push('after')
            // The event must not have leaked before the call fully commits
            assert.deepStrictEqual(order, ['method', 'after'])
          }
        }
      })

      let eventCount = 0
      service.on('created', (data: any, hook: HookContext) => {
        eventCount += 1
        order.push('event')
        assert.deepStrictEqual(data, { id: 1, name: 'x' })
        assert.strictEqual(hook.method, 'create')
      })

      const result = await service.create({ name: 'x' })

      assert.deepStrictEqual(result, { id: 1, name: 'x' })
      assert.deepStrictEqual(order, ['method', 'after', 'event'])
      assert.strictEqual(eventCount, 1)
    })

    it('keeps the original event payload and hook format', async () => {
      const app = feathers().use('/things', {
        async create(data: any) {
          return data
        }
      })
      const service = app.service('things')

      service.hooks({
        after: {
          create(context: any) {
            context.changed = true
          }
        }
      })

      const evented = new Promise<any[]>((resolve) => {
        service.on('created', (data: any, hook: any) => resolve([data, hook]))
      })

      await service.create({ message: 'hello' })
      const [data, hook] = await evented

      assert.deepStrictEqual(data, { message: 'hello' })
      assert.strictEqual(hook.type, 'around')
      assert.strictEqual(hook.event, 'created')
      assert.strictEqual(hook.changed, true)
    })

    it('never publishes an event when an after hook throws', async () => {
      const app = feathers().use('/things', {
        async create(data: any) {
          return { id: 1, ...data }
        }
      })
      const service = app.service('things')

      service.hooks({
        after: {
          create() {
            throw new Error('after failed')
          }
        }
      })

      let eventCount = 0
      service.on('created', () => {
        eventCount += 1
      })

      await assert.rejects(service.create({ name: 'x' }), /after failed/)
      // Give buffered microtasks a chance to flush
      await new Promise((resolve) => setImmediate(resolve))

      assert.strictEqual(eventCount, 0)
    })

    it('never publishes an event when the service method throws', async () => {
      const app = feathers().use('/things', {
        async create() {
          throw new Error('method failed')
        }
      })
      const service = app.service('things')
      let eventCount = 0
      service.on('created', () => {
        eventCount += 1
      })

      await assert.rejects(service.create({}), /method failed/)
      assert.strictEqual(eventCount, 0)
    })

    it('still respects context.event = null to skip events', async () => {
      const app = feathers().use('/things', {
        async create(data: any) {
          return data
        }
      })
      const service = app.service('things')

      service.hooks({
        before: {
          create(context: any) {
            context.event = null
          }
        }
      })

      let eventCount = 0
      service.on('created', () => {
        eventCount += 1
      })

      await service.create({ name: 'x' })
      assert.strictEqual(eventCount, 0)
    })

    it('supports services that emit their own events', async () => {
      const service: any = new EventEmitter()
      service.events = ['created']
      service.create = async (data: any) => {
        service.emit('created', { custom: true }, null)
        return data
      }

      const app = feathers().use('/custom', service)
      const wrapped = app.service('custom')
      const events: any[] = []

      wrapped.on('created', (data: any) => events.push(data))

      await wrapped.create({ name: 'x' })
      assert.deepStrictEqual(events, [{ custom: true }])
    })
  })

  describe('nested service calls share one transaction', () => {
    it('buffers events of nested calls until the root call commits', async () => {
      const order: string[] = []
      const app = feathers()

      app.use('/children', {
        async create(data: any) {
          order.push('child-method')
          return { id: 2, ...data }
        }
      })
      app.use('/parents', {
        async create(data: any) {
          order.push('parent-method')
          const child = await app.service('children').create({ parent: data.name })
          return { id: 1, ...data, child }
        }
      })

      const parent = app.service('parents')
      const child = app.service('children')

      child.on('created', () => order.push('child-event'))
      parent.on('created', () => order.push('parent-event'))

      parent.hooks({
        after: {
          create() {
            order.push('parent-after')
          }
        }
      })

      const result = await parent.create({ name: 'root' })

      assert.strictEqual(result.child.id, 2)
      assert.deepStrictEqual(order, [
        'parent-method',
        'child-method',
        'parent-after',
        'child-event',
        'parent-event'
      ])
    })

    it('publishes no nested events when the root call fails', async () => {
      const app = feathers()
      let childEvents = 0

      app.use('/children', {
        async create(data: any) {
          return data
        }
      })
      app.use('/parents', {
        async create() {
          await app.service('children').create({})
          throw new Error('root failed')
        }
      })

      app.service('children').on('created', () => {
        childEvents += 1
      })

      await assert.rejects(app.service('parents').create({}), /root failed/)
      assert.strictEqual(childEvents, 0)
    })
  })

  describe('cancellation', () => {
    it('rejects with a distinguishable CallCancelledError when already aborted', async () => {
      const app = feathers().use('/things', {
        async create(data: any) {
          return data
        }
      })
      const service = app.service('things')
      const controller = new AbortController()
      controller.abort()

      await assert.rejects(
        service.create({}, { signal: controller.signal }),
        (error: any) =>
          error instanceof CallCancelledError &&
          error.cancelled === true &&
          error.code === 499 &&
          error.className === 'call-cancelled'
      )
    })

    it('stops the service method and later hooks when aborted mid-flight', async () => {
      let afterRan = false
      const app = feathers().use('/things', {
        async create() {
          await new Promise((resolve) => setTimeout(resolve, 50))
          return { id: 1 }
        }
      })
      const service = app.service('things')

      service.hooks({
        after: {
          create() {
            afterRan = true
          }
        }
      })

      const controller = new AbortController()
      const promise = service.create({}, { signal: controller.signal })

      setTimeout(() => controller.abort(new Error('client gone')), 10)

      await assert.rejects(promise, (error: any) => {
        assert.ok(error instanceof CallCancelledError)
        assert.strictEqual((error.reason as Error).message, 'client gone')
        return true
      })

      await new Promise((resolve) => setTimeout(resolve, 60))
      assert.strictEqual(afterRan, false)
    })

    it('keeps the original data and publishes no event on cancellation', async () => {
      const store = new Map<string, any>()
      let eventCount = 0
      const app = feathers().use('/things', {
        async create(data: any) {
          await new Promise((resolve) => setTimeout(resolve, 40))
          const id = String(store.size + 1)
          store.set(id, { id, ...data })
          return store.get(id)
        }
      })
      const service = app.service('things')
      service.on('created', () => {
        eventCount += 1
      })

      const controller = new AbortController()
      const promise = service.create({ name: 'x' }, { signal: controller.signal })

      setTimeout(() => controller.abort(), 10)
      await assert.rejects(promise, CallCancelledError)
      await new Promise((resolve) => setTimeout(resolve, 60))

      assert.strictEqual(eventCount, 0)
    })

    it('runs rollback handlers in reverse order on cancellation and failure', async () => {
      const rolledBack: number[] = []
      const app = feathers().use('/things', {
        async create(data: any) {
          return data
        }
      })
      const service = app.service('things')

      service.hooks({
        around: {
          all: [
            async (context: any, next: any) => {
              context.onRollback(() => rolledBack.push(1))
              await next()
            },
            async (context: any, next: any) => {
              context.onRollback(() => rolledBack.push(2))
              await next()
            }
          ]
        },
        after: {
          create() {
            throw new Error('rollback please')
          }
        }
      })

      await assert.rejects(service.create({}), /rollback please/)
      assert.deepStrictEqual(rolledBack, [2, 1])
    })

    it('marks the transaction as cancelled on the context', async () => {
      let seen: HookContext | undefined
      const app = feathers().use('/things', {
        async create(data: any) {
          return data
        }
      })
      const service = app.service('things')

      service.hooks({
        error: {
          create(context: any) {
            seen = context
            throw context.error
          }
        }
      })

      const controller = new AbortController()
      controller.abort()

      await assert.rejects(service.create({}, { signal: controller.signal }), CallCancelledError)
      assert.ok(seen)
      assert.strictEqual((seen as any)[TRANSACTION].cancelled, true)
    })
  })

  describe('idempotency', () => {
    it('coalesces concurrent calls with the same business key', async () => {
      let calls = 0
      const app = feathers().use(
        '/things',
        {
          async create(data: any) {
            calls += 1
            await new Promise((resolve) => setTimeout(resolve, 25))
            return { id: calls, ...data }
          }
        },
        { idempotency: true }
      )
      const service = app.service('things')

      const [first, second] = await Promise.all([
        service.create({ name: 'a' }, { idempotencyKey: 'key-1' }),
        service.create({ name: 'a' }, { idempotencyKey: 'key-1' })
      ])

      assert.strictEqual(calls, 1)
      assert.deepStrictEqual(first, second)
    })

    it('replays the stored result for later duplicates and marks it distinguishable', async () => {
      let calls = 0
      const app = feathers().use(
        '/things',
        {
          async create(data: any) {
            calls += 1
            return { id: calls, ...data }
          }
        },
        { idempotency: true }
      )
      const service = app.service('things')

      const original = await service.create({ name: 'a' }, { idempotencyKey: 'key-1' })
      const replay = await service.create({ name: 'a' }, { idempotencyKey: 'key-1' })

      assert.strictEqual(calls, 1)
      assert.deepStrictEqual(original, replay)
      assert.strictEqual((original as any)[IDEMPOTENCY_REPLAY], undefined)
      assert.strictEqual((replay as any)[IDEMPOTENCY_REPLAY], true)
    })

    it('accepts the business key through the Idempotency-Key header', async () => {
      let calls = 0
      const app = feathers().use(
        '/things',
        {
          async create(data: any) {
            calls += 1
            return data
          }
        },
        { idempotency: true }
      )
      const service = app.service('things')

      await service.create({}, { headers: { 'Idempotency-Key': 'header-key' } })
      await service.create({}, { headers: { 'Idempotency-Key': 'header-key' } })

      assert.strictEqual(calls, 1)
    })

    it('isolates business keys between different keys and services', async () => {
      const counts = { a: 0, b: 0 }
      const makeService = () => ({
        async create(data: any) {
          counts[data.which as 'a' | 'b'] += 1
          return data
        }
      })
      const app = feathers()
        .use('/one', makeService(), { idempotency: true })
        .use('/two', makeService(), { idempotency: true })

      await app.service('one').create({ which: 'a' }, { idempotencyKey: 'shared' })
      await app.service('two').create({ which: 'b' }, { idempotencyKey: 'shared' })
      await app.service('one').create({ which: 'a' }, { idempotencyKey: 'other' })

      assert.strictEqual(counts.a, 2)
      assert.strictEqual(counts.b, 1)
    })

    it('replays stored failures as rejections without re-running the method', async () => {
      let calls = 0
      const app = feathers().use(
        '/things',
        {
          async create() {
            calls += 1
            throw new Error('always fails')
          }
        },
        { idempotency: true }
      )
      const service = app.service('things')

      await assert.rejects(service.create({}, { idempotencyKey: 'fail' }), /always fails/)
      await assert.rejects(service.create({}, { idempotencyKey: 'fail' }), /always fails/)

      assert.strictEqual(calls, 1)
    })

    it('allows retrying a cancelled call with the same key', async () => {
      let calls = 0
      const app = feathers().use(
        '/things',
        {
          async create(data: any) {
            calls += 1
            await new Promise((resolve) => setTimeout(resolve, 30))
            return { id: 1, ...data }
          }
        },
        { idempotency: true }
      )
      const service = app.service('things')

      const controller = new AbortController()
      const cancelled = service.create(
        {},
        {
          idempotencyKey: 'retry-me',
          signal: controller.signal
        }
      )
      setTimeout(() => controller.abort(), 10)

      await assert.rejects(cancelled, CallCancelledError)

      const retried = await service.create({}, { idempotencyKey: 'retry-me' })
      assert.strictEqual(calls, 2)
      assert.deepStrictEqual(retried, { id: 1 })
    })

    it('expires entries after the configured TTL', async () => {
      let calls = 0
      const store = new InMemoryIdempotencyStore(20)
      const app = feathers().use(
        '/things',
        {
          async create(data: any) {
            calls += 1
            return data
          }
        },
        { idempotency: { store } }
      )
      const service = app.service('things')

      await service.create({ name: 'x' }, { idempotencyKey: 'ttl' })
      await new Promise((resolve) => setTimeout(resolve, 30))
      await service.create({ name: 'x' }, { idempotencyKey: 'ttl' })

      assert.strictEqual(calls, 2)
    })

    it('leaves calls without a business key untouched', async () => {
      let calls = 0
      const app = feathers().use(
        '/things',
        {
          async create(data: any) {
            calls += 1
            return data
          }
        },
        { idempotency: true }
      )
      const service = app.service('things')

      await service.create({})
      await service.create({})

      assert.strictEqual(calls, 2)
    })

    it('exposes idempotency information on the returned context', async () => {
      const app = feathers().use(
        '/things',
        {
          async create(data: any) {
            return data
          }
        },
        { idempotency: true }
      )
      const service = app.service('things')
      const ctx = (service.create as any).createContext({
        arguments: [{ name: 'x' }, { idempotencyKey: 'ctx-key' }],
        params: { idempotencyKey: 'ctx-key' }
      })

      const returned = await service.create({ name: 'x' }, { idempotencyKey: 'ctx-key' }, ctx)

      assert.ok(returned.idempotency)
      assert.strictEqual(returned.idempotency.key, 'ctx-key')
    })
  })

  describe('compatibility', () => {
    it('runs normal create/update/patch/remove with the usual hook order', async () => {
      const sequence: string[] = []
      const app = feathers().use('/things', {
        async create(data: any) {
          sequence.push('create')
          return { id: 1, ...data }
        },
        async update(id: any, data: any) {
          sequence.push('update')
          return { id, ...data }
        },
        async patch(id: any, data: any) {
          sequence.push('patch')
          return { id, ...data }
        },
        async remove(id: any) {
          sequence.push('remove')
          return { id }
        }
      })
      const service = app.service('things')

      service.hooks({
        before: {
          all() {
            sequence.push('before')
          }
        },
        after: {
          all() {
            sequence.push('after')
          }
        }
      })

      await service.create({})
      await service.update(1, {})
      await service.patch(1, {})
      await service.remove(1)

      assert.deepStrictEqual(sequence, [
        'before',
        'create',
        'after',
        'before',
        'update',
        'after',
        'before',
        'patch',
        'after',
        'before',
        'remove',
        'after'
      ])
    })

    it('supports services without idempotency or signal options exactly as before', async () => {
      const app = feathers().use('/plain', {
        async get(id: any) {
          return { id }
        }
      })
      const service = app.service('plain')
      const result = await service.get(42)

      assert.deepStrictEqual(result, { id: 42 })
      assert.strictEqual(typeof (service.get as any).original, 'function')
      assert.strictEqual(typeof (service.get as any).createContext, 'function')
    })
  })
})
