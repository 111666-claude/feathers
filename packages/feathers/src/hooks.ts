import {
  getManager,
  HookContextData,
  HookManager,
  HookMap as BaseHookMap,
  hooks,
  Middleware,
  collect
} from '@feathersjs/hooks'
import {
  Service,
  ServiceOptions,
  HookContext,
  FeathersService,
  HookMap,
  AroundHookFunction,
  HookFunction,
  HookType
} from './declarations'
import { defaultServiceArguments, getHookMethods } from './service'
import { idempotencyHook, throwIfAborted, wrapAbortableMethod } from './transaction'

type ConvertedMap = { [type in HookType]: ReturnType<typeof convertHookData> }

type HookStore = {
  around: { [method: string]: AroundHookFunction[] }
  before: { [method: string]: HookFunction[] }
  after: { [method: string]: HookFunction[] }
  error: { [method: string]: HookFunction[] }
  collected: { [method: string]: AroundHookFunction[] }
  collectedAll: { before?: AroundHookFunction[]; after?: AroundHookFunction[] }
}

type HookEnabled = { __hooks: HookStore }

const types: HookType[] = ['before', 'after', 'error', 'around']

const isType = (value: any): value is HookType => types.includes(value)

// Converts different hook registration formats into the
// same internal format
export function convertHookData(input: any) {
  const result: { [method: string]: HookFunction[] | AroundHookFunction[] } = {}

  if (Array.isArray(input)) {
    result.all = input
  } else if (typeof input !== 'object') {
    result.all = [input]
  } else {
    for (const key of Object.keys(input)) {
      const value = input[key]
      result[key] = Array.isArray(value) ? value : [value]
    }
  }

  return result
}

export function collectHooks(target: HookEnabled, method: string) {
  const { collected, collectedAll, around } = target.__hooks

  return [
    ...(around.all || []),
    ...(around[method] || []),
    ...(collectedAll.before || []),
    ...(collected[method] || []),
    ...(collectedAll.after || [])
  ] as AroundHookFunction[]
}

// Add `.hooks` functionality to an object
export function enableHooks(object: any) {
  const store: HookStore = {
    around: {},
    before: {},
    after: {},
    error: {},
    collected: {},
    collectedAll: {}
  }

  Object.defineProperty(object, '__hooks', {
    configurable: true,
    value: store,
    writable: true
  })

  return function registerHooks(this: HookEnabled, input: HookMap<any, any>) {
    const store = this.__hooks
    const map = Object.keys(input).reduce((map, type) => {
      if (!isType(type)) {
        throw new Error(`'${type}' is not a valid hook type`)
      }

      map[type] = convertHookData(input[type])

      return map
    }, {} as ConvertedMap)
    const types = Object.keys(map) as HookType[]

    types.forEach((type) =>
      Object.keys(map[type]).forEach((method) => {
        const mapHooks = map[type][method]
        const storeHooks: any[] = (store[type][method] ||= [])

        storeHooks.push(...mapHooks)

        if (method === 'all') {
          if (store.before[method] || store.error[method]) {
            const beforeAll = collect({
              before: store.before[method] || [],
              error: store.error[method] || []
            })
            store.collectedAll.before = [beforeAll]
          }

          if (store.after[method]) {
            const afterAll = collect({
              after: store.after[method] || []
            })
            store.collectedAll.after = [afterAll]
          }
        } else {
          if (store.before[method] || store.after[method] || store.error[method]) {
            const collected = collect({
              before: store.before[method] || [],
              after: store.after[method] || [],
              error: store.error[method] || []
            })

            store.collected[method] = [collected]
          }
        }
      })
    )

    return this
  }
}

export function createContext(service: Service, method: string, data: HookContextData = {}) {
  const createContext = (service as any)[method].createContext

  if (typeof createContext !== 'function') {
    throw new Error(`Can not create context for method ${method}`)
  }

  return createContext(data) as HookContext
}

export class FeathersHookManager<A> extends HookManager {
  constructor(
    public app: A,
    public method: string
  ) {
    super()
    this._middleware = []
  }

  collectMiddleware(self: any, args: any[]): Middleware[] {
    const appHooks = collectHooks(this.app as any as HookEnabled, this.method)
    const middleware = super.collectMiddleware(self, args)
    const methodHooks = collectHooks(self, this.method)

    return [...appHooks, ...middleware, ...methodHooks]
  }

  initializeContext(self: any, args: any[], context: HookContext) {
    const ctx = super.initializeContext(self, args, context)

    ctx.params = ctx.params || {}

    return ctx
  }

  middleware(mw: Middleware[]) {
    this._middleware.push(...mw)
    return this
  }
}

export function hookMixin<A>(this: A, service: FeathersService<A>, path: string, options: ServiceOptions) {
  if (typeof service.hooks === 'function') {
    return service
  }

  const hookMethods = getHookMethods(service, options)

  // Make every hook-enabled method honour `params.signal` at its deepest
  // point, so a cancellation is raised through the normal error-hook path and
  // never reaches `after` hooks. Wrapping happens before the hooks engine
  // binds the method, preserving `.original`, `.createContext` etc.
  hookMethods.forEach((method) => {
    const original = (service as any)[method]

    if (typeof original === 'function') {
      ;(service as any)[method] = wrapAbortableMethod(original, method)
    }
  })

  const serviceMethodHooks = hookMethods.reduce((res, method) => {
    const params = (defaultServiceArguments as any)[method] || ['data', 'params']

    res[method] = new FeathersHookManager<A>(this, method)
      .params(...params)
      .props({
        app: this,
        path,
        method,
        service,
        event: null,
        type: 'around',
        get statusCode() {
          return this.http?.status
        },
        set statusCode(value: number) {
          this.http = this.http || {}
          this.http.status = value
        }
      })
      .middleware([idempotencyHook])

    return res
  }, {} as BaseHookMap)

  const registerHooks = enableHooks(service)

  hooks(service, serviceMethodHooks)

  // Register an internal `before` guard per method, folded into the same
  // `collect()` wrapper that runs user before/after/error hooks. Throwing the
  // cancellation there routes it through `error` hooks and prevents `after`
  // hooks from running. It is kept separate from user hooks so it never shows
  // up in registered hook lists.
  const hookStore = (service as any).__hooks as HookStore
  const abortGuards = new Map<string, HookFunction>()

  hookMethods.forEach((method) => {
    const guard: HookFunction = (context: HookContext) => {
      throwIfAborted(context)
      return context
    }

    abortGuards.set(method, guard)
    // Before: the guard leads so an already-aborted call skips user before
    // hooks. After: the engine reverses the list, so appending the guard makes
    // it run first in the after phase, stopping user after hooks on an abort
    // that landed during the method while leaving error-hook recovery intact.
    hookStore.before[method] = [guard, ...(hookStore.before[method] || [])]
    hookStore.after[method] = [...(hookStore.after[method] || []), guard]
    hookStore.collected[method] = [
      collect({
        before: hookStore.before[method],
        after: hookStore.after[method],
        error: hookStore.error[method] || []
      })
    ]
  })

  service.hooks = function (this: any, hookOptions: any) {
    if (hookOptions.before || hookOptions.after || hookOptions.error || hookOptions.around) {
      const result = registerHooks.call(this, hookOptions)

      // User-registered legacy hooks rebuild `collected`; re-attach the abort
      // guards (leading before hook, trailing after hook) of every method.
      hookMethods.forEach((method) => {
        const store = (this as any).__hooks as HookStore
        const guard = abortGuards.get(method)

        store.before[method] = [guard, ...(store.before[method] || [])].filter(
          (fn, index, all) => all.indexOf(fn) === index
        )
        store.after[method] = [...(store.after[method] || []), guard].filter(
          (fn, index, all) => all.indexOf(fn) === index
        )
        store.collected[method] = [
          collect({
            before: store.before[method],
            after: store.after[method],
            error: store.error[method] || []
          })
        ]
      })

      return result
    }

    if (Array.isArray(hookOptions)) {
      return hooks(this, hookOptions)
    }

    Object.keys(hookOptions).forEach((method) => {
      const manager = getManager(this[method])

      if (!(manager instanceof FeathersHookManager)) {
        throw new Error(`Method ${method} is not a Feathers hooks enabled service method`)
      }

      manager.middleware(hookOptions[method])
    })

    return this
  }

  return service
}
