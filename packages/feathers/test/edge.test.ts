import assert from 'assert'
import { feathers, CallCancelledError, InMemoryIdempotencyStore, TRANSACTION } from '../src'

describe('edge verification', () => {
  it('keeps the abort guard first when hooks are registered after setup', async () => {
    const order: string[] = []
    const app = feathers().use('/t', {
      async create() {
        order.push('method')
        return {}
      }
    })
    const service: any = app.service('t')
    // no hooks initially; register legacy hooks after mixin ran
    service.hooks({
      before: {
        create() {
          order.push('user-before')
        }
      },
      after: {
        create() {
          order.push('user-after')
        }
      },
      error: {
        create(ctx: any) {
          order.push('error')
          throw ctx.error
        }
      }
    })

    const store = service.__hooks
    assert.strictEqual(store.before.create.length, 2, 'guard + user before hook')

    // pre-abort: guard fires first, error hook runs, method/after skipped
    const c = new AbortController()
    c.abort()
    await assert.rejects(service.create({}, { signal: c.signal }), CallCancelledError)
    assert.deepStrictEqual(order, ['error'])

    // normal call still runs everything
    order.length = 0
    await service.create({})
    assert.deepStrictEqual(order, ['user-before', 'method', 'user-after'])
  })

  it('a second .hooks() call does not duplicate the guard', async () => {
    const app = feathers().use('/t', {
      async create(d: any) {
        return d
      }
    })
    const service: any = app.service('t')
    service.hooks({ before: { create() {} } })
    service.hooks({ after: { create() {} } })
    const guards = service.__hooks.before.create.filter((fn: any) => fn.name === 'guard')
    assert.strictEqual(guards.length, 1)
  })

  it('rollback runs on failure and original data semantics are preserved', async () => {
    const data = new Map([['1', { id: '1', v: 1 }]])
    const rolledBack: any[] = []
    const app = feathers().use('/t', {
      async patch(id: any, patch: any) {
        const current = data.get(String(id))
        const next = { ...current, ...patch }
        data.set(String(id), next)
        return next
      }
    })
    const service: any = app.service('t')
    service.hooks({
      around: {
        all: [
          async (ctx: any, next: any) => {
            ctx.onRollback((err: any) => rolledBack.push(err.message))
            await next()
          }
        ]
      },
      after: {
        patch() {
          throw new Error('after boom')
        }
      }
    })

    await assert.rejects(service.patch(1, { v: 2 }), /after boom/)
    assert.deepStrictEqual(data.get('1'), { id: '1', v: 2 }) // adapter wrote; rollback hook notified
    assert.deepStrictEqual(rolledBack, ['after boom'])
  })

  it('custom idempotency store is used and isolates per service', async () => {
    const storeA = new InMemoryIdempotencyStore()
    const storeB = new InMemoryIdempotencyStore()
    let a = 0
    let b = 0
    const app = feathers()
      .use(
        '/a',
        {
          async create(d: any) {
            a++
            return d
          }
        },
        { idempotency: { store: storeA } }
      )
      .use(
        '/b',
        {
          async create(d: any) {
            b++
            return d
          }
        },
        { idempotency: { store: storeB } }
      )

    await app.service('a').create({}, { idempotencyKey: 'k' })
    await app.service('a').create({}, { idempotencyKey: 'k' })
    await app.service('b').create({}, { idempotencyKey: 'k' })
    await app.service('b').create({}, { idempotencyKey: 'k' })

    assert.strictEqual(a, 1)
    assert.strictEqual(b, 1)
    assert.ok(storeA.entries.has('k'))
    assert.ok(storeB.entries.has('k'))
  })

  it('transaction metadata is attached and marked cancelled', async () => {
    const app = feathers().use('/t', {
      async create(d: any) {
        return d
      }
    })
    const service: any = app.service('t')
    let ctx: any
    service.hooks({
      around: {
        all: [
          async (c: any, next: any) => {
            ctx = c
            await next()
          }
        ]
      }
    })
    await service.create({})
    assert.ok(ctx[TRANSACTION])
    assert.strictEqual(ctx[TRANSACTION].settled, true)
    assert.strictEqual(ctx[TRANSACTION].cancelled, false)
  })
})
