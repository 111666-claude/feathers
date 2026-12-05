/* eslint-disable @typescript-eslint/no-explicit-any */
import { strict as assert } from 'assert'
import {
  CallCancelled,
  CallRegistry,
  Transport,
  PendingCall,
  defaultIdempotentMethods,
  serviceTransport
} from '../src/fallback'
import resilientClient from '../src/fallback'

class MockTransport implements Transport {
  available = true
  sent: Array<{ path: string; method: string; args: any[]; call: PendingCall }> = []
  pending: Array<{
    path: string
    method: string
    resolve(value: any): void
    reject(error: any): void
    call: PendingCall
  }> = []
  subscriptions: Array<{ path: string; event: string; generation: number }> = []
  unsubscriptions: Array<{ path: string; event: string }> = []
  cancellations: PendingCall[] = []
  disposed = false

  send(path: string, method: string, args: any[], call: PendingCall) {
    return new Promise<any>((resolve, reject) => {
      this.sent.push({ path, method, args, call })
      this.pending.push({ path, method, resolve, reject, call })
    })
  }

  cancel(call: PendingCall) {
    const index = this.pending.findIndex((entry) => entry.call.id === call.id)

    if (index !== -1) {
      const [entry] = this.pending.splice(index, 1)
      this.cancellations.push(call)
      entry.reject(new CallCancelled(`Mock call ${call.id} cancelled`))
    }
  }

  resolveFirst(value: any) {
    const entry = this.pending.shift()

    entry?.resolve(value)
  }

  rejectFirst(error: any) {
    const entry = this.pending.shift()

    entry?.reject(error)
  }

  subscribe(path: string, event: string, _listener: any, generation: number) {
    this.subscriptions.push({ path, event, generation })
  }

  unsubscribe(path: string, event: string) {
    this.unsubscriptions.push({ path, event })
  }

  dispose() {
    this.disposed = true
  }
}

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

// Permit release happens in a `.finally` microtask after the caller's
// promise settles, so permit/queue assertions need one extra tick.
const tick = () => Promise.resolve().then(() => Promise.resolve())

describe('fallback CallRegistry', () => {
  let primary: MockTransport
  let fallback: MockTransport
  let registry: CallRegistry

  beforeEach(() => {
    primary = new MockTransport()
    fallback = new MockTransport()
    registry = new CallRegistry({ primary, fallback })
  })

  afterEach(async () => {
    await registry.close()
  })

  it('exposes the default idempotent (read-only) methods', () => {
    assert.deepEqual(Array.from(defaultIdempotentMethods), ['find', 'get'])
  })

  it('reaches the success terminal state and removes all bookkeeping', async () => {
    const result = registry.run('todos', 'get', [1, {}])

    assert.equal(registry.size, 1)
    assert.equal(primary.sent.length, 1)

    primary.resolveFirst({ id: 1 })

    assert.deepEqual(await result, { id: 1 })
    await tick()
    assert.equal(registry.size, 0)
    assert.equal(registry.activeCount, 0)
    assert.equal(registry.queuedCount, 0)
  })

  it('reaches the failure terminal state with the original error', async () => {
    const failure = new Error('Something went wrong')
    const result = registry.run('todos', 'get', [1, {}])

    primary.rejectFirst(failure)

    await assert.rejects(result, (error: any) => error === failure)
    assert.equal(registry.size, 0)
  })

  it('reaches the cancelled terminal state on abort', async () => {
    const controller = new AbortController()
    const result = registry.run('todos', 'get', [1, {}], { signal: controller.signal })

    controller.abort()

    await assert.rejects(result, (error: any) => error instanceof CallCancelled)
    assert.equal(registry.size, 0)
    assert.equal(registry.activeCount, 0)
  })

  it('rejects immediately when already aborted', async () => {
    const controller = new AbortController()
    controller.abort()

    await assert.rejects(
      registry.run('todos', 'get', [1, {}], { signal: controller.signal }),
      (error: any) => error instanceof CallCancelled
    )
    assert.equal(registry.size, 0)
  })

  it('assigns stable, unique call ids and records the generation', async () => {
    const first = registry.run('todos', 'find', [{}])
    const second = registry.run('todos', 'get', [2, {}])

    assert.equal(primary.sent[0].call.id, 1)
    assert.equal(primary.sent[1].call.id, 2)
    assert.equal(primary.sent[0].call.generation, 0)

    primary.resolveFirst(null)
    primary.resolveFirst(null)
    await Promise.all([first, second])
  })

  it('falls back to REST for idempotent calls on transport errors', async () => {
    const result = registry.run('todos', 'find', [{}])

    primary.rejectFirst(Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' }))

    await delay(5)
    assert.equal(fallback.sent.length, 1)
    assert.equal(fallback.sent[0].method, 'find')
    // The logical call id is preserved across transports
    assert.equal(fallback.sent[0].call.id, primary.sent[0].call.id)

    fallback.resolveFirst([{ id: 0 }])
    assert.deepEqual(await result, [{ id: 0 }])
    assert.equal(registry.size, 0)
  })

  it('never replays non-idempotent calls on another transport', async () => {
    const result = registry.run('todos', 'create', [{ text: 'new' }, {}])

    primary.rejectFirst(Object.assign(new Error('reset'), { code: 'ECONNRESET' }))

    await assert.rejects(result, (error: any) => error.code === 'ECONNRESET')
    assert.equal(fallback.sent.length, 0)
    assert.equal(primary.sent[0].call.idempotent, false)
  })

  it('uses the fallback directly when the primary transport is unavailable', async () => {
    primary.available = false

    const result = registry.run('todos', 'find', [{}])
    await tick()

    assert.equal(primary.sent.length, 0)
    assert.equal(fallback.sent.length, 1)
    assert.equal(fallback.sent[0].method, 'find')

    fallback.resolveFirst([{ id: 0 }])
    assert.deepEqual(await result, [{ id: 0 }])
    assert.equal(registry.size, 0)
  })

  it('fails fast without a transport attempt when the primary is unavailable', async () => {
    primary.available = false
    const noFallback = new CallRegistry({ primary })

    const result = noFallback.run('todos', 'get', [1, {}])

    await assert.rejects(result, (error: any) => error.name === 'TransportError')
    assert.equal(primary.sent.length, 0)
    await noFallback.close()
  })

  it('never starts a non-idempotent call on an unavailable primary and does not replay', async () => {
    primary.available = false

    const result = registry.run('todos', 'create', [{ text: 'new' }, {}])

    await assert.rejects(result, (error: any) => error.name === 'TransportError')
    assert.equal(primary.sent.length, 0)
    assert.equal(fallback.sent.length, 0)
    assert.equal(registry.size, 0)
  })

  it('does not switch transports on service-level errors', async () => {
    const result = registry.run('todos', 'get', [1, {}])

    primary.rejectFirst(Object.assign(new Error('Not found'), { code: 404, className: 'not-found' }))

    await assert.rejects(result)
    assert.equal(fallback.sent.length, 0)
  })

  it('allows declaring an otherwise non-idempotent method safe per call', async () => {
    const result = registry.run('todos', 'remove', [1, {}], { idempotent: true })

    primary.rejectFirst(Object.assign(new Error('reset'), { code: 'ECONNRESET' }))
    await delay(5)

    assert.equal(fallback.sent.length, 1)
    fallback.resolveFirst({ id: 1 })
    assert.deepEqual(await result, { id: 1 })
  })

  it('allows declaring additional safe methods globally', () => {
    const custom = new CallRegistry({
      primary,
      fallback,
      idempotent: ['find', 'get', 'customMethod']
    })

    const result = custom.run('todos', 'customMethod', [{ hello: 'world' }, {}])

    assert.equal(primary.sent[0].call.idempotent, true)
    primary.resolveFirst('ok')

    return result.then(() => custom.close())
  })

  it('consumes duplicate responses exactly once', async () => {
    const result = registry.run('todos', 'get', [1, {}])
    const entry = primary.pending[0]

    entry.resolve('first')
    entry.resolve('second')
    await delay(5)

    assert.equal(await result, 'first')
    assert.equal(registry.size, 0)
  })

  it('ignores late failures after the call already succeeded', async () => {
    const result = registry.run('todos', 'get', [1, {}])
    const entry = primary.pending[0]

    entry.resolve('ok')
    entry.reject(new Error('late and stale'))
    await delay(5)

    assert.equal(await result, 'ok')
  })

  it('bumps the transport generation and cancels pending waiters', async () => {
    const pending = registry.run('todos', 'get', [1, {}])

    assert.equal(registry.bump('disconnect'), 1)
    assert.equal(registry.generation, 1)

    await assert.rejects(
      pending,
      (error: any) => error instanceof CallCancelled && /generation 0/.test(error.message)
    )
    assert.equal(registry.size, 0)

    // New calls belong to the new generation
    const next = registry.run('todos', 'find', [{}])
    assert.equal(primary.sent[1].call.generation, 1)
    primary.resolveFirst(null)
    await next
  })

  it('does not bump again while closed', async () => {
    await registry.close()
    assert.equal(registry.bump(), 0)
    assert.equal(registry.generation, 0)
  })

  it('keeps resumable subscriptions across generation changes', async () => {
    const listener: (...args: any[]) => void = () => undefined

    registry.subscribe('todos', 'created', listener)
    assert.deepEqual(primary.subscriptions, [{ path: 'todos', event: 'created', generation: 0 }])

    registry.bump('reconnect')

    assert.equal(primary.subscriptions.length, 2)
    assert.deepEqual(primary.subscriptions[1], { path: 'todos', event: 'created', generation: 1 })
    assert.equal(registry.subscriptionCount, 1)

    registry.unsubscribe('todos', 'created', listener)
    assert.deepEqual(primary.unsubscriptions[0], { path: 'todos', event: 'created' })
    assert.equal(registry.subscriptionCount, 0)
  })

  it('bounds concurrency with a semaphore and never runs queued, cancelled work', async () => {
    const limited = new CallRegistry({ primary, fallback, concurrency: 2 })
    const controller = new AbortController()

    const a = limited.run('todos', 'find', [{}])
    const b = limited.run('todos', 'find', [{}])
    const c = limited.run('todos', 'find', [{}], { signal: controller.signal })

    assert.equal(limited.activeCount, 2)
    assert.equal(limited.queuedCount, 1)

    controller.abort()
    await assert.rejects(c, (error: any) => error instanceof CallCancelled)
    assert.equal(limited.queuedCount, 0)

    primary.resolveFirst('a')
    primary.resolveFirst('b')
    await Promise.all([a, b])
    await tick()

    // The cancelled queued call never reached the transport
    assert.equal(primary.sent.length, 2)
    assert.equal(limited.activeCount, 0)
    assert.equal(limited.size, 0)
    await limited.close()
  })

  it('releases permits on every terminal state', async () => {
    const limited = new CallRegistry({ primary, fallback, concurrency: 1 })
    const controller = new AbortController()

    const cancelled = limited.run('todos', 'find', [{}], { signal: controller.signal })
    assert.equal(limited.activeCount, 1)
    controller.abort()
    await assert.rejects(cancelled)
    await tick()

    const next = limited.run('todos', 'find', [{}])
    assert.equal(limited.activeCount, 1)
    primary.resolveFirst(null)
    await next
    await tick()
    assert.equal(limited.activeCount, 0)
    await limited.close()
  })

  it('does not accumulate state over repeated executions', async () => {
    for (let index = 0; index < 20; index++) {
      const call = registry.run('todos', 'get', [index, {}])
      primary.resolveFirst({ id: index })
      await call
    }

    await tick()
    assert.equal(registry.size, 0)
    assert.equal(registry.activeCount, 0)
    assert.equal(registry.queuedCount, 0)
  })

  it('whenIdle resolves once everything settles', async () => {
    registry.run('todos', 'find', [{}])
    registry.run('todos', 'get', [1, {}])

    const idle = registry.whenIdle()
    let settled = false
    idle.then(() => {
      settled = true
    })

    primary.resolveFirst(null)
    await delay(5)
    assert.equal(settled, false)

    primary.resolveFirst(null)
    await idle
    assert.equal(settled, true)
  })

  it('close cancels waiters, clears subscriptions and rejects new calls', async () => {
    const listener: (...args: any[]) => void = () => undefined
    const pending = registry.run('todos', 'get', [1, {}])
    registry.subscribe('todos', 'created', listener)

    await registry.close()

    await assert.rejects(pending, (error: any) => error instanceof CallCancelled)
    assert.equal(registry.closed, true)
    assert.equal(registry.subscriptionCount, 0)
    assert.deepEqual(primary.unsubscriptions, [{ path: 'todos', event: 'created' }])
    // Both transports release their resources exactly once
    assert.equal(primary.disposed, true)
    assert.equal(fallback.disposed, true)

    await assert.rejects(registry.run('todos', 'find', [{}]), (error: any) => error instanceof CallCancelled)
    assert.equal(primary.sent.length, 1)
  })

  it('close is idempotent and disposes transports only once', async () => {
    await registry.close()
    await registry.close()
    assert.equal(registry.closed, true)
    assert.equal(primary.disposed, true)
    assert.equal(fallback.disposed, true)
  })
})

describe('fallback resilientClient', () => {
  it('configures an application and routes calls through the registry', async () => {
    const primary = new MockTransport()
    const fallback = new MockTransport()
    const connection = resilientClient({
      primary,
      fallback,
      methods: ['find', 'get', 'create', 'customMethod'],
      events: ['created']
    })
    const app: any = { mixins: [], teardown: async (): Promise<void> => undefined }

    connection(app)

    const service = app.defaultService('todos')

    assert.equal(service.path, 'todos')
    const result = service.find({ query: { $limit: 5 } })

    assert.deepEqual(primary.sent[0].args, [{ query: { $limit: 5 } }])
    primary.resolveFirst({ total: 0, data: [] })
    assert.deepEqual(await result, { total: 0, data: [] })

    const custom = service.customMethod({ hello: 'there' }, {})
    assert.equal(primary.sent[1].method, 'customMethod')
    primary.resolveFirst('ok')
    await custom

    await app.teardown()
  })

  it('keeps the BadRequest validation contract for missing ids', async () => {
    const primary = new MockTransport()
    const connection = resilientClient({ primary })
    const app: any = { mixins: [], teardown: async (): Promise<void> => undefined }

    connection(app)
    const service = app.defaultService('todos')

    await assert.rejects(service.get(''), (error: any) => error.className === 'bad-request')
    await assert.rejects(service.patch(undefined, {}), (error: any) => error.className === 'bad-request')
    await app.teardown()
  })

  it('services support resumable subscriptions through the registry', async () => {
    const primary = new MockTransport()
    const connection = resilientClient({ primary, events: ['created'] })
    const app: any = { mixins: [], teardown: async (): Promise<void> => undefined }

    connection(app)
    const service = app.defaultService('todos')
    const listener: (...args: any[]) => void = () => undefined

    service.on('created', listener)
    connection.registry.bump('reconnect')

    assert.equal(primary.subscriptions.length, 2)
    service.off('created', listener)
    assert.equal(primary.unsubscriptions.length, 1)

    await app.teardown()
  })

  it('serviceTransport adapts Feathers-style client services', async () => {
    const calls: any[] = []
    const listeners: Record<string, any[]> = {}
    const transport = serviceTransport((path) => ({
      find(params: any) {
        calls.push([path, 'find', params])
        return Promise.resolve([])
      },
      on(event: string, listener: any) {
        ;(listeners[event] ||= []).push(listener)
      },
      off(event: string, listener: any) {
        listeners[event] = (listeners[event] || []).filter((current) => current !== listener)
      }
    }))

    assert.deepEqual(await transport.send('todos', 'find', [{ query: {} }], {} as PendingCall), [])
    assert.deepEqual(calls[0], ['todos', 'find', { query: {} }])

    const listener: (...args: any[]) => void = () => undefined
    transport.subscribe?.('todos', 'created', listener, 0)
    assert.equal(listeners.created.length, 1)
    transport.unsubscribe?.('todos', 'created', listener)
    assert.equal(listeners.created.length, 0)
  })
})
