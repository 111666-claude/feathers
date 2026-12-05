import assert from 'assert'
import { feathers, CallCancelledError } from '../src'

describe('hook composition with abort guard', () => {
  it('around-only hooks still run in order', async () => {
    const order: string[] = []
    const app = feathers().use('/t', {
      async get() {
        order.push('method')
        return { id: 1 }
      }
    })
    const service = app.service('t')
    service.hooks({
      get: [
        async (_ctx: any, next: any) => {
          order.push('around-before')
          await next()
          order.push('around-after')
        }
      ]
    })
    await service.get(1)
    assert.deepStrictEqual(order, ['around-before', 'method', 'around-after'])
  })

  it('app-level hooks still apply', async () => {
    const order: string[] = []
    const app = feathers().use('/t', {
      async get() {
        order.push('method')
        return { id: 1 }
      }
    })
    app.hooks({
      before: {
        all() {
          order.push('app-before')
        }
      },
      after: {
        all() {
          order.push('app-after')
        }
      }
    })
    await app.service('t').get(1)
    assert.deepStrictEqual(order, ['app-before', 'method', 'app-after'])
  })

  it('all-method hooks compose with the guard', async () => {
    const order: string[] = []
    const app = feathers().use('/t', {
      async get() {
        order.push('method')
        return { id: 1 }
      }
    })
    const service = app.service('t')
    service.hooks({
      before: {
        all() {
          order.push('all-before')
        }
      }
    })
    const c = new AbortController()
    c.abort()
    await assert.rejects(service.get(1, { signal: c.signal }), CallCancelledError)
    // The method-level guard still prevents the service method from running.
    assert.deepStrictEqual(order, ['all-before'])

    order.length = 0
    await service.get(1)
    assert.deepStrictEqual(order, ['all-before', 'method'])
  })

  it('error hook can recover from a cancellation', async () => {
    const app = feathers().use('/t', {
      async get() {
        return { id: 1 }
      }
    })
    const service = app.service('t')
    service.hooks({
      error: {
        get(ctx: any) {
          ctx.result = { recovered: true }
        }
      }
    })
    const c = new AbortController()
    c.abort()
    const result = await service.get(1, { signal: c.signal })
    assert.deepStrictEqual(result, { recovered: true })
  })
})
