import { EventEmitter } from 'events'
import { createDebug, createSymbol } from '@feathersjs/commons'
import { HookContext, IdempotencyOptions, IdempotencyStore, ServiceOptions } from './declarations'
import { defaultServiceArguments, getServiceOptions } from './service'

const debug = createDebug('@feathersjs/feathers/transactions')

/**
 * Symbol used to store the active {@link Transaction} on the hook context.
 */
export const TRANSACTION = createSymbol('@feathersjs/transaction')

/**
 * Symbol used to mark a result that was returned from the idempotency store
 * instead of being produced by a new service method call.
 */
export const IDEMPOTENCY_REPLAY = createSymbol('@feathersjs/idempotency-replay')

/**
 * Symbol under which a service keeps a reference to its original
 * `EventEmitter.prototype.emit` implementation.
 */
export const ORIGINAL_EMIT = createSymbol('@feathersjs/original-emit')

/**
 * The error thrown (and stored) when a service call is cancelled through
 * an `AbortSignal` passed in `params.signal`.
 */
export class CallCancelledError extends Error {
  readonly type = 'CallCancelledError'
  readonly code = 499
  readonly className = 'call-cancelled'
  readonly cancelled = true

  constructor(
    message = 'Service call has been cancelled',
    public readonly reason?: any,
    public readonly idempotencyKey?: string
  ) {
    super(message)
    this.name = 'CallCancelledError'
  }

  toJSON() {
    return {
      name: this.name,
      message: this.message,
      code: this.code,
      className: this.className,
      data: this.reason !== undefined ? { reason: this.reason } : undefined
    }
  }
}

/**
 * A rollback handler registered through `context.onRollback`. Handlers run
 * in reverse registration order when the call fails or is cancelled.
 */
export type RollbackHandler = (error: any, context: HookContext) => Promise<void> | void

export interface Transaction {
  /** Unique identifier of this (root) service call */
  readonly id: string
  /** The hook context that opened the transaction */
  readonly root: HookContext
  /** All hook contexts participating in this transaction (nested calls included) */
  readonly contexts: HookContext[]
  /** Service events captured while the transaction is open */
  readonly bufferedEvents: { service: any; event: string; args: any[] }[]
  /** Rollback handlers, executed in reverse order on failure or cancellation */
  readonly rollbackHandlers: RollbackHandler[]
  /** Set once the transaction has been committed, rolled back or cancelled */
  settled: boolean
  cancelled: boolean
  /** The cancellation error for cancelled transactions */
  cancellationError?: CallCancelledError
}

export interface ActiveStore {
  transaction: Transaction
}

// AsyncLocalStorage is only available in Node.js. In environments without it
// (browser bundles) the require is guarded and nested service calls simply
// run without joining the parent transaction.
let storage: { run: (store: ActiveStore, callback: () => any) => any; getStore(): ActiveStore | undefined }

try {
  // eslint-disable-next-line @typescript-eslint/no-var-requires
  const { AsyncLocalStorage } = require('async_hooks')
  storage = new AsyncLocalStorage()
} catch {
  storage = {
    run: (_store, callback) => callback(),
    getStore: () => undefined
  }
}

export function getActiveTransaction(): Transaction | undefined {
  return storage.getStore()?.transaction
}

export function isCancelled(context: HookContext): boolean {
  return (context as any)[TRANSACTION]?.cancelled === true
}

/**
 * Throws a {@link CallCancelledError} if the call's `AbortSignal` has aborted.
 */
export function throwIfAborted(context: HookContext): void {
  const signal = context.params && context.params.signal

  if (signal && signal.aborted) {
    throw new CallCancelledError(
      typeof signal.reason === 'object' && signal.reason && signal.reason.message
        ? signal.reason.message
        : undefined,
      signal.reason,
      context.idempotencyKey
    )
  }
}

function emitBufferedEvents(transaction: Transaction) {
  for (const { service, event, args } of transaction.bufferedEvents) {
    if (service && typeof service[ORIGINAL_EMIT] === 'function') {
      service[ORIGINAL_EMIT].call(service, event, ...args)
    } else if (service && typeof service.emit === 'function') {
      service.emit(event, ...args)
    }
  }
}

async function runRollback(transaction: Transaction, error: any) {
  const handlers = [...transaction.rollbackHandlers].reverse()

  for (const handler of handlers) {
    try {
      await handler(error, transaction.root)
    } catch (handlerError) {
      debug('Error in rollback handler', handlerError)
    }
  }
}

/**
 * The outermost application hook. Opens a transaction for every service call,
 * joins nested calls to the transaction of their root call and makes sure that
 * events are only published after the whole call (including every `after`
 * hook) committed successfully.
 */
export async function transactionHook(context: HookContext, next: () => Promise<void>) {
  const existing = getActiveTransaction()

  // Nested service call: join the transaction of the root call instead of
  // opening a new one so nothing gets published or rolled back prematurely.
  if (existing) {
    Object.defineProperty(context, TRANSACTION, {
      value: existing,
      enumerable: false,
      configurable: true,
      writable: true
    })
    existing.contexts.push(context)

    return next()
  }

  const transaction: Transaction = {
    id: createTransactionId(),
    root: context,
    contexts: [context],
    bufferedEvents: [],
    rollbackHandlers: [],
    settled: false,
    cancelled: false
  }

  Object.defineProperty(context, TRANSACTION, {
    value: transaction,
    enumerable: false,
    configurable: true,
    writable: true
  })

  context.onRollback = (handler: RollbackHandler) => {
    if (transaction.settled) {
      throw new Error('Can not register a rollback handler on a settled transaction')
    }
    transaction.rollbackHandlers.push(handler)
  }

  const activeStore: ActiveStore = { transaction }

  try {
    await storage.run(activeStore, next)

    transaction.settled = true
    // Single publication point: every captured event is emitted exactly once,
    // only after the full call committed.
    emitBufferedEvents(transaction)
  } catch (error) {
    transaction.settled = true
    transaction.cancelled = error instanceof CallCancelledError
    transaction.cancellationError = transaction.cancelled ? (error as CallCancelledError) : undefined

    await runRollback(transaction, error)
    // Nothing is ever published for a failed or cancelled call.
    transaction.bufferedEvents.length = 0

    throw error
  }
}

function makeCancelledError(context: HookContext): CallCancelledError {
  const signal = context.params && context.params.signal
  const reason = signal && signal.reason

  return new CallCancelledError(
    reason && typeof reason === 'object' && (reason as Error).message ? (reason as Error).message : undefined,
    reason,
    context.idempotencyKey
  )
}

/**
 * Wraps a raw service method so it honours `params.signal`. The returned
 * method rejects with a {@link CallCancelledError} when already aborted, races
 * the underlying method against abort so a long-running adapter cannot delay
 * cancellation and discards any result produced after an abort. Because this
 * wrapper is the actual method invoked at the bottom of the hook chain, a
 * cancellation flows through the regular `error` hooks and never reaches
 * `after` hooks.
 */
export function wrapAbortableMethod(original: (...args: any[]) => any, method?: string) {
  const argNames = (defaultServiceArguments as any)[method || ''] || ['data', 'params']
  const paramsIndex = argNames.indexOf('params')

  const abortable = function (this: any, ...args: any[]) {
    const params =
      (paramsIndex !== -1 ? args[paramsIndex] : undefined) ||
      args.find((arg) => arg && typeof arg === 'object' && 'query' in arg)
    const signal = params && params.signal

    if (!signal || typeof signal.addEventListener !== 'function') {
      return original.apply(this, args)
    }

    if (signal.aborted) {
      return Promise.reject(makeCancelledError({ params } as HookContext))
    }

    let onAbort: () => void
    const abortPromise = new Promise<never>((_, reject) => {
      onAbort = () => reject(makeCancelledError({ params } as HookContext))
      signal.addEventListener('abort', onAbort, { once: true })
    })

    return Promise.race([original.apply(this, args), abortPromise]).finally(() => {
      signal.removeEventListener('abort', onAbort!)
    })
  }

  // Preserve the original method's own properties and symbols (the hooks
  // engine manager, user-attached symbols, etc.) so the wrapped method stays
  // indistinguishable from the original for the rest of the framework.
  const descriptors = Object.getOwnPropertyNames(original)
    .concat(Object.getOwnPropertySymbols(original) as any)
    .reduce((result, prop) => {
      result[prop as any] = Object.getOwnPropertyDescriptor(original, prop)
      return result
    }, {} as PropertyDescriptorMap)

  Object.defineProperties(abortable, descriptors)

  return abortable
}

/**
 * Mixin that buffers service events while a transaction is open. Events stay
 * on the service's `EventEmitter` and are flushed in their original order by
 * {@link transactionHook} once the call committed. Calls without an active
 * transaction keep the original, synchronous emit behaviour.
 */
export function eventBufferMixin(service: any) {
  if (typeof service[ORIGINAL_EMIT] === 'function') {
    return service
  }

  const originalEmit = service.emit.bind(service)

  Object.defineProperty(service, ORIGINAL_EMIT, {
    value: originalEmit,
    enumerable: false,
    configurable: true,
    writable: true
  })

  const serviceEvents = (getServiceOptions(service) || {}).serviceEvents || []

  service.emit = function (this: EventEmitter, event: string, ...args: any[]) {
    const transaction = getActiveTransaction()

    if (transaction && !transaction.settled && serviceEvents.includes(event)) {
      transaction.bufferedEvents.push({ service, event, args })
      return true
    }

    return originalEmit(event, ...args)
  }

  return service
}

export interface IdempotencyEntry {
  key: string
  status: 'pending' | 'completed' | 'error' | 'cancelled'
  result?: any
  error?: any
  context?: HookContext
  createdAt: number
  expiresAt: number
  promise?: Promise<any>
}

const DEFAULT_TTL = 5 * 60 * 1000

/**
 * The default, process-local idempotency store. Finished entries expire after
 * `ttl` milliseconds and are removed lazily on access - no background timers
 * are created. A custom store implementing {@link IdempotencyStore} can be
 * shared between processes or backed by a database or cache.
 */
export class InMemoryIdempotencyStore implements IdempotencyStore {
  readonly entries = new Map<string, IdempotencyEntry>()

  constructor(public readonly ttl: number = DEFAULT_TTL) {}

  private sweep(now: number) {
    for (const [key, entry] of this.entries) {
      if (entry.expiresAt <= now) {
        this.entries.delete(key)
      }
    }
  }

  reserve(key: string): IdempotencyEntry | undefined {
    const now = Date.now()
    this.sweep(now)

    const existing = this.entries.get(key)

    if (existing && existing.expiresAt > now) {
      return existing
    }

    const entry: IdempotencyEntry = {
      key,
      status: 'pending',
      createdAt: now,
      expiresAt: now + this.ttl
    }

    this.entries.set(key, entry)

    return undefined
  }

  async create(key: string): Promise<IdempotencyEntry | undefined> {
    return this.reserve(key)
  }

  async get(key: string): Promise<IdempotencyEntry | undefined> {
    const entry = this.entries.get(key)

    if (!entry) {
      return undefined
    }

    if (entry.expiresAt <= Date.now()) {
      this.entries.delete(key)
      return undefined
    }

    return entry
  }

  async update(key: string, patch: Partial<IdempotencyEntry>): Promise<IdempotencyEntry> {
    const entry = await this.get(key)

    if (!entry) {
      throw new Error(`No idempotency entry found for key '${key}'`)
    }

    Object.assign(entry, patch)
    entry.expiresAt = Date.now() + this.ttl

    return entry
  }

  async remove(key: string): Promise<void> {
    this.entries.delete(key)
  }

  async clear(): Promise<void> {
    this.entries.clear()
  }
}

export function getIdempotencyKey(context: HookContext): string | undefined {
  const params = context.params || ({} as any)
  const headers = params.headers || {}

  return params.idempotencyKey || headers['Idempotency-Key'] || headers['idempotency-key']
}

/**
 * Around hook exposing the idempotency business key and status on the hook
 * context so hooks and transports can inspect them without knowing the
 * parameter conventions.
 */
export async function idempotencyHook(context: HookContext, next: () => Promise<void>) {
  const key = getIdempotencyKey(context)

  if (key) {
    context.idempotencyKey = key
    context.idempotency = context.idempotency || {
      key,
      status: 'pending'
    }
  }

  await next()

  if (key && context.idempotency && context.idempotency.status === 'pending') {
    context.idempotency.status = 'completed'
  }
}

/**
 * Mixin implementing business-key idempotency. When a service is configured
 * with `options.idempotency`, concurrent calls carrying the same
 * `params.idempotencyKey` (or `Idempotency-Key` header) are coalesced onto the
 * first call and finished calls replay their stored, distinguishable result.
 * Keys are always scoped per service (and configurable per method).
 */
export function idempotencyMixin(service: any, _path: string, options: ServiceOptions = {}) {
  const configured = options.idempotency

  if (!configured) {
    return service
  }

  const settings: IdempotencyOptions = configured === true ? {} : (configured as IdempotencyOptions)
  const methods = settings.methods || options.methods || []
  const store = settings.store || new InMemoryIdempotencyStore(settings.ttl)

  for (const method of methods) {
    const original = service[method]

    if (typeof original !== 'function') {
      continue
    }

    const wrapper = function (this: any, ...args: any[]) {
      // A context passed as the last argument means the caller wants the
      // HookContext back instead of the plain result.
      const returnContext =
        args.length &&
        typeof args[args.length - 1] === 'object' &&
        args[args.length - 1] !== null &&
        args[args.length - 1].method === method &&
        typeof args[args.length - 1].app !== 'undefined'
      const contextArg = returnContext ? args[args.length - 1] : undefined
      const argNames = (defaultServiceArguments as any)[method] || ['data', 'params']
      const paramsIndex = argNames.indexOf('params')
      const params =
        (contextArg && contextArg.params) ||
        (paramsIndex !== -1 && args[paramsIndex]) ||
        args.find((arg) => arg && typeof arg === 'object' && 'query' in arg) ||
        {}
      const key =
        params.idempotencyKey || params.headers?.['Idempotency-Key'] || params.headers?.['idempotency-key']

      if (!key) {
        return original.apply(this, args)
      }

      return Promise.resolve(store.reserve ? store.reserve(key) : store.create(key)).then((existing) => {
        if (!existing) {
          // First call for this business key. The in-flight promise stored on
          // the entry only settles once the entry itself is finalized, so
          // concurrent duplicates can await it and replay a stable outcome.
          let settleGate: () => void
          const gate = new Promise<void>((resolve) => {
            settleGate = resolve
          })
          const work: Promise<any> = gate.then(() => store.get(key))

          const run = original
            .apply(this, args)
            .then(async (result: any) => {
              const context = contextArg || extractContext(result)

              await store.update(key, {
                status: 'completed',
                result,
                context,
                promise: undefined
              })

              return result
            })
            .catch(async (error: any) => {
              if (error instanceof CallCancelledError) {
                // Cancellations stay recoverable: dropping the entry lets the
                // same business key be retried immediately.
                await store.remove(key)
              } else {
                await store.update(key, {
                  status: 'error',
                  error,
                  promise: undefined
                })
              }

              throw error
            })

          // `store.reserve` guarantees the entry exists; for async-only stores
          // the promise is attached on the next tick through `update`.
          if (store.reserve) {
            store.update(key, { promise: work }).catch((): void => undefined)
          } else {
            store.update(key, { promise: work })
          }

          run.then(settleGate!, settleGate!)

          return run
        }

        if (existing.status === 'pending') {
          // A concurrent call with the same business key never runs twice.
          // `work` resolves to the finalized entry once the first call settles.
          return Promise.resolve(existing.promise)
            .catch((): void => undefined)
            .then(() => replayEntry(store, key, contextArg, () => original.apply(this, args)))
        }

        return replayEntry(store, key, contextArg, () => original.apply(this, args), existing)
      })
    }

    copyWrapperProperties(wrapper, original)
    service[method] = wrapper
  }

  return service
}

function markReplay(result: any) {
  if (!result || typeof result !== 'object') {
    return result
  }

  // Tag a copy so the stored entry (and any reference the original caller
  // still holds) is never mutated with the replay marker.
  const replay = Array.isArray(result) ? [...result] : { ...result }

  Object.defineProperty(replay, IDEMPOTENCY_REPLAY, {
    value: true,
    enumerable: false,
    configurable: true,
    writable: true
  })

  return replay
}

/**
 * Replays a stored idempotency entry. Entries that can not be replayed
 * (missing, cancelled) release the business key and run the call again.
 */
async function replayEntry(
  store: IdempotencyStore,
  key: string,
  contextArg: HookContext | undefined,
  retry: () => Promise<any>,
  known?: IdempotencyEntry
): Promise<any> {
  const entry = known || (await store.get(key))

  if (!entry || entry.status === 'cancelled') {
    // The first call was cancelled (or its entry expired); retry instead of
    // replaying a non-existent result.
    if (entry) {
      await store.remove(key)
    }

    return retry()
  }

  if (entry.status === 'error') {
    throw entry.error
  }

  if (entry.status === 'pending' && entry.promise) {
    await entry.promise

    return replayEntry(store, key, contextArg, retry)
  }

  if (contextArg) {
    assignReplayContext(contextArg, entry)
    return contextArg
  }

  return markReplay(entry.result)
}

function assignReplayContext(target: HookContext, entry: IdempotencyEntry) {
  if (entry.context) {
    target.result = entry.context.result
    target.dispatch = entry.context.dispatch
    target.event = entry.context.event
    target.idempotency = {
      key: entry.key,
      status: entry.status,
      replayed: true
    }
  }
}

function extractContext(result: any): HookContext | undefined {
  if (result && typeof result === 'object' && typeof result.method === 'string') {
    return result as HookContext
  }

  return undefined
}

function copyWrapperProperties(target: any, original: any) {
  const descriptors = Object.getOwnPropertyNames(original)
    .concat(Object.getOwnPropertySymbols(original) as any)
    .reduce((result, prop) => {
      result[prop as any] = Object.getOwnPropertyDescriptor(original, prop)
      return result
    }, {} as PropertyDescriptorMap)

  Object.defineProperties(target, descriptors)
}

let transactionCounter = 0

function createTransactionId() {
  transactionCounter += 1

  return `tx-${Date.now().toString(36)}-${transactionCounter.toString(36)}`
}
