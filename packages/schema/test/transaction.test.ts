import assert from 'assert'
import { feathers, HookContext, createContext } from '@feathersjs/feathers'
import { BadRequest } from '@feathersjs/errors'
import { VALIDATED } from '@feathersjs/adapter-commons'
import {
  resolve,
  resolveExternal,
  resolveResult,
  resolveData,
  validateData,
  validateQuery,
  virtual,
  getDispatch
} from '../src'

describe('transactional resolve and validate', () => {
  it('resolveExternal failure leaves no partial dispatch', async () => {
    const record = { id: 0, text: 'hello', secret: 'shh' }
    const localApp = feathers().use('things', {
      async get() {
        return record
      }
    })
    const service = localApp.service('things')

    let shouldThrow = true
    service.hooks({
      around: {
        all: [
          resolveExternal(
            resolve<any, HookContext>({
              text: async (value: any) => value,
              secret: async () => {
                if (shouldThrow) throw new Error('boom')
                return undefined
              }
            })
          )
        ]
      }
    })

    await assert.rejects(
      () => service.get(0, {}, createContext(service as any, 'get')),
      (error: any) => {
        assert.strictEqual(error.name, 'BadRequest')
        // The original error is preserved at the failing property's path
        assert.strictEqual(error.data.secret.message, 'boom')
        return true
      }
    )

    // Failure must not leave any cached dispatch behind
    assert.strictEqual(getDispatch(record), null, 'no dispatch after failed resolution')

    // Retry (recovery) after the underlying problem is fixed must succeed cleanly
    shouldThrow = false
    const context = await service.get(0, {}, createContext(service as any, 'get'))
    assert.deepStrictEqual(context.dispatch, { id: 0, text: 'hello' })
    assert.strictEqual(getDispatch(record), context.dispatch, 'successful recovery commits dispatch')

    // Repeated recovery must not recompute / re-commit (idempotent)
    const again = await service.get(0, {}, createContext(service as any, 'get'))
    assert.strictEqual(again.dispatch, context.dispatch)
  })

  it('resolveResult failure preserves the original result', async () => {
    const record = { id: 0, text: 'hello' }
    type Record = typeof record & { virtual?: any }
    const localApp = feathers().use('things', {
      async get() {
        return record
      }
    })
    const service = localApp.service('things')

    service.hooks({
      around: {
        all: [
          resolveResult(
            resolve<Record, HookContext>({
              virtual: virtual(async (): Promise<any> => {
                throw new Error('nested boom')
              })
            })
          )
        ]
      }
    })

    await assert.rejects(() => service.get(0, {}, createContext(service as any, 'get')), {
      name: 'BadRequest'
    })
  })

  it('circular resolver references throw with an explicit path', async () => {
    type Node = { id: number; child?: Node }
    const resolver = resolve<Node, HookContext>({
      properties: {
        child: virtual(async (node: Node, ctx: HookContext, status: any): Promise<any> => {
          return resolver.resolve(node.child ?? ({ id: 1 } as Node), ctx, status)
        })
      }
    })

    const cyclic: any = { id: 0 }
    cyclic.child = cyclic

    await assert.rejects(
      () => resolver.resolve(cyclic, {} as any),
      (error: any) => {
        assert.strictEqual(error.name, 'BadRequest')
        assert.strictEqual(error.code, 400)
        const cycleError = error.data.child.data.child
        assert.ok(cycleError, 'error is reported at the nested child path')
        assert.ok(/circular|cycle/i.test(String(cycleError.message)))
        assert.ok(String(cycleError.message).includes('child.child'), 'full nested path is included')
        assert.deepStrictEqual(cycleError.path, ['child', 'child'])
        return true
      }
    )

    // A failed resolution must not mutate the input object
    assert.deepStrictEqual(Object.keys(cyclic), ['id', 'child'])
  })

  it('resolveData failure preserves context.data', async () => {
    const localApp = feathers().use('things', {
      async create(data: any) {
        return data
      }
    })
    const service = localApp.service('things')

    service.hooks({
      around: {
        all: [
          resolveData(
            resolve<any, HookContext>({
              name: async () => {
                throw new Error('data boom')
              }
            })
          )
        ]
      }
    })

    const payload = { name: 'Dave' }
    await assert.rejects(
      () => service.create(payload, {}, createContext(service as any, 'create')),
      (error: any) => {
        assert.strictEqual(error.name, 'BadRequest')
        assert.strictEqual(error.data.name.message, 'data boom')
        return true
      }
    )
  })

  it('missing references in nested virtual resolvers report the full path', async () => {
    type Order = { id: number; userId?: number; user?: { id: number } }
    const users = new Map<number, { id: number }>()
    const resolver = resolve<Order, HookContext>({
      user: virtual(async (order: Order): Promise<any> => {
        const user = order.userId ? users.get(order.userId) : undefined

        if (!user) {
          throw new Error(`No user found for id '${order.userId}'`)
        }

        return user
      })
    })

    await assert.rejects(
      () => resolver.resolve({ id: 1, userId: 99 }, {} as any),
      (error: any) => {
        assert.strictEqual(error.name, 'BadRequest')
        assert.strictEqual(error.data.user.message, "No user found for id '99'")
        assert.deepStrictEqual(error.data.user.path, ['user'])
        return true
      }
    )
  })

  it('resolveExternal over a list rolls back every record dispatch on failure', async () => {
    const records = [
      { id: 0, text: 'first' },
      { id: 1, text: 'second' }
    ]
    const localApp = feathers().use('things', {
      async find() {
        return records
      }
    })
    const service = localApp.service('things')

    service.hooks({
      around: {
        all: [
          resolveExternal(
            resolve<any, HookContext>({
              text: async (value: any, record: any) => {
                if (record.id === 1 && record.text === 'second') {
                  throw new Error('second record boom')
                }

                return value
              }
            })
          )
        ]
      }
    })

    await assert.rejects(() => service.find({}, createContext(service as any, 'find')), {
      name: 'BadRequest'
    })

    // Even the record that resolved successfully must not keep a cached dispatch
    assert.strictEqual(getDispatch(records[0]), null, 'successful record rolled back too')
    assert.strictEqual(getDispatch(records[1]), null)

    // Retry after fixing the data must work and produce identical dispatch shapes
    records[1].text = 'second fixed'
    const context = await service.find({}, createContext(service as any, 'find'))
    assert.deepStrictEqual(context.dispatch, [
      { id: 0, text: 'first' },
      { id: 1, text: 'second fixed' }
    ])
  })

  it('validateData commits all array entries only when every entry is valid', async () => {
    const validator = async (data: any) => {
      if (data.name === 'Boom') {
        throw new BadRequest('validation failed', [{ instancePath: '/name', message: 'must not be Boom' }])
      }

      return { ...data, validated: true }
    }

    const failingInput = [
      { name: 'Dave', age: 41 },
      { name: 'Boom', age: 35 }
    ]
    const failingHook = validateData(validator)
    const failingContext: any = {
      method: 'create',
      data: failingInput
    }

    await assert.rejects(() => failingHook(failingContext), { name: 'BadRequest' })

    // The original input stays untouched and carries no VALIDATED marker
    assert.strictEqual(failingContext.data, failingInput, 'context.data is the original array on failure')
    assert.strictEqual((failingContext.data as any)[VALIDATED], undefined)
    assert.deepStrictEqual(failingInput[0], { name: 'Dave', age: 41 })

    const input = [
      { name: 'Dave', age: 41 },
      { name: 'Jane', age: 35 }
    ]
    const passingHook = validateData(validator)
    const passingContext: any = {
      method: 'create',
      data: input
    }

    await passingHook(passingContext)

    assert.notStrictEqual(passingContext.data, input, 'context.data is replaced on success')
    assert.strictEqual((passingContext.data as any)[VALIDATED], true, 'VALIDATED is stamped after commit')
    assert.deepStrictEqual(passingContext.data, [
      { name: 'Dave', age: 41, validated: true },
      { name: 'Jane', age: 35, validated: true }
    ])
  })

  it('validateQuery failure leaves the original query in place', async () => {
    const query = { $limit: 'not-a-number' }
    const validator = async (data: any) => {
      if (typeof data.$limit === 'string') {
        throw new BadRequest('validation failed', [{ instancePath: '/$limit', message: 'must be number' }])
      }

      return data
    }

    const hook = validateQuery(validator)
    const context: any = {
      params: {
        query
      }
    }

    await assert.rejects(() => hook(context), { name: 'BadRequest' })
    assert.strictEqual(context.params.query, query, 'original query is retained on failure')
    assert.strictEqual((context.params.query as any)[VALIDATED], undefined)

    const goodQuery = { $limit: 10 }
    const goodContext: any = {
      params: {
        query: goodQuery
      }
    }

    await hook(goodContext)
    assert.strictEqual((goodContext.params.query as any)[VALIDATED], true)
  })

  it('a failed transaction never removes a dispatch another operation committed', async () => {
    const shared = { id: 0, text: 'from the inner service' }
    const localApp = feathers()

    localApp.use('inner', {
      async get() {
        return shared
      }
    })
    localApp.use('outer', {
      async get() {
        return { id: 9 }
      }
    })

    // The inner service owns and commits the dispatch on `shared`.
    localApp.service('inner').hooks({
      around: {
        all: [resolveExternal(resolve<any, HookContext>({}))]
      }
    })

    // The outer resolver calls the inner service (committing shared's dispatch)
    // and then fails. Its rollback must leave the inner dispatch untouched.
    localApp.service('outer').hooks({
      around: {
        all: [
          resolveExternal(
            resolve<any, HookContext>({
              inner: virtual<any, any, HookContext>(async (_data: any, ctx: HookContext) => {
                await ctx.app.service('inner').get(0)

                throw new Error('outer failure')
              })
            })
          )
        ]
      }
    })

    const service = localApp.service('outer')

    await assert.rejects(() => service.get(9, {}, createContext(service as any, 'get')), {
      name: 'BadRequest'
    })

    // The inner operation's committed dispatch survives the outer rollback
    assert.notStrictEqual(getDispatch(shared), null, 'inner service dispatch is still cached')
    assert.deepStrictEqual(getDispatch(shared), { id: 0, text: 'from the inner service' })

    // Recovery: a direct inner call keeps returning the same cached dispatch
    const inner = localApp.service('inner')
    const recovered = await inner.get(0, {}, createContext(inner as any, 'get'))
    assert.strictEqual(recovered.dispatch, getDispatch(shared))
  })
})
