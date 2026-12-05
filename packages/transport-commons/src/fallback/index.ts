import { BadRequest } from '@feathersjs/errors'
import { Id, NullableId, Params, ServiceInterface, defaultServiceMethods } from '@feathersjs/feathers'
import { createDebug } from '@feathersjs/commons'

const debug = createDebug('@feathersjs/transport-commons/fallback')

/**
 * Methods that are safe to replay on another transport by default.
 * Only read-only operations are idempotent unless declared otherwise.
 */
export const defaultIdempotentMethods = ['find', 'get']

/**
 * Error codes that indicate a transport-level failure (the request never
 * reached the service or no acknowledgement came back) rather than a
 * service-level error which must never trigger a fallback.
 */
export const transportErrorCodes = [
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'ECONNABORTED',
  'EAI_AGAIN',
  'EPIPE',
  'ENOTFOUND'
]

export class TransportError extends Error {
  isTransportError = true
  cause: any

  constructor(message: string, cause?: any) {
    super(message)
    this.name = 'TransportError'
    this.cause = cause
  }
}

export class CallCancelled extends Error {
  code = 'ECANCELLED'

  constructor(message = 'Call has been cancelled') {
    super(message)
    this.name = 'CallCancelled'
  }
}

export function toTransportError(error: any): TransportError {
  if (error instanceof TransportError) {
    return error
  }

  return new TransportError(error?.message || 'Transport call failed', error)
}

/**
 * Default classification of transport-level failures. Service errors
 * (any Feathers error coming back through a working transport) are left
 * untouched and terminate the call.
 */
export function defaultIsTransportError(error: any): boolean {
  if (!error) {
    return false
  }

  if (error.isTransportError === true) {
    return true
  }

  return transportErrorCodes.includes(error.code) || transportErrorCodes.includes(error.errno)
}

/**
 * A single logical call. The same `id` is presented to every transport
 * attempt so that retries can be correlated and duplicate responses can
 * be recognised. `generation` identifies the transport generation the
 * call was started in; responses from older generations are ignored.
 */
export interface PendingCall {
  id: number
  generation: number
  method: string
  args: any[]
  idempotent: boolean
  state: 'pending' | 'succeeded' | 'failed' | 'cancelled'
  attempts: number
  /** The transport the current attempt is running on, if any. */
  transport?: Transport
  resolve(value: any): void
  reject(error: any): void
}

export interface RunOptions {
  /**
   * Marks this individual call as safe to replay on another transport.
   * Defaults to whether the method is in the registry's idempotent list.
   */
  idempotent?: boolean
  /** Aborting the signal cancels the call in any state. */
  signal?: AbortSignal
}

export interface Transport {
  /**
   * Whether the transport can currently deliver a call. A disconnected
   * socket reports `false` so the registry never starts a call whose
   * acknowledgement could never arrive.
   */
  readonly available: boolean
  /**
   * Performs `method` on `path` with the given arguments. The `call`
   * carries the stable call id and current transport generation.
   */
  send(path: string, method: string, args: any[], call: PendingCall): Promise<any>
  /**
   * Best-effort cancellation of an in-flight attempt. Implementations
   * MUST cause the corresponding {@link Transport.send} promise to
   * settle; the registry ignores the settlement of cancelled calls.
   */
  cancel?(call: PendingCall): void
  /**
   * (Re)establishes a resumable subscription. Subscriptions are not
   * cancelled when a transport generation ends; `subscribe` is invoked
   * again on the new generation so listeners survive reconnects.
   */
  subscribe?(path: string, event: string, listener: (...args: any[]) => void, generation: number): void
  /** Releases any resources held for a subscription. */
  unsubscribe?(path: string, event: string, listener: (...args: any[]) => void): void
  /** Sends a service event to the server (socket transports only). */
  emitEvent?(path: string, event: string, args: any[]): void
  /**
   * Releases all transport-level resources (socket listeners, timers,
   * abort controllers) when the registry closes. After `dispose` the
   * transport must perform no further background reads or writes.
   */
  dispose?(): void
}

export interface Subscription {
  path: string
  event: string
  listener: (...args: any[]) => void
}

export interface CallRegistrySettings {
  primary: Transport
  fallback?: Transport
  /** Methods that are allowed to switch transports. */
  idempotent?: string[]
  /** Maximum number of calls that may be in flight at the same time. */
  concurrency?: number
  isTransportError?: (error: any) => boolean
  onGenerationChange?: (generation: number, reason: string) => void
}

interface QueueEntry {
  call: PendingCall
  options: RunOptions
}

/**
 * Keeps track of every in-flight logical call across transports and
 * serialises access through a bounded semaphore. All bookkeeping is
 * removed when a call reaches a terminal state so repeated execution
 * can not accumulate entries, permits or queued work.
 */
export class CallRegistry {
  readonly primary: Transport
  readonly fallback: Transport
  readonly idempotentMethods: Set<string>

  private calls = new Map<number, PendingCall>()
  private queue: QueueEntry[] = []
  private active = 0
  private permits: number
  private sequence = 0
  private generationValue = 0
  private idleWaiters: Array<() => void> = []
  private subscriptions = new Map<string, Map<string, Set<(...args: any[]) => void>>>()
  private closedValue = false
  private isTransportError: (error: any) => boolean
  private onGenerationChange?: (generation: number, reason: string) => void

  constructor(settings: CallRegistrySettings) {
    if (!settings.primary) {
      throw new Error('A primary transport needs to be provided')
    }

    this.primary = settings.primary
    this.fallback = settings.fallback
    this.idempotentMethods = new Set(settings.idempotent || defaultIdempotentMethods)
    this.permits = settings.concurrency && settings.concurrency > 0 ? settings.concurrency : 10
    this.isTransportError = settings.isTransportError || defaultIsTransportError
    this.onGenerationChange = settings.onGenerationChange
  }

  get generation() {
    return this.generationValue
  }

  get closed() {
    return this.closedValue
  }

  /** Number of calls currently waiting for or holding a permit. */
  get size() {
    return this.calls.size
  }

  /** Number of calls actually in flight on a transport. */
  get activeCount() {
    return this.active
  }

  /** Number of calls queued behind the concurrency limit. */
  get queuedCount() {
    return this.queue.length
  }

  get subscriptionCount() {
    return this.subscriptions.size
  }

  /**
   * Runs a logical call. The returned promise reaches exactly one of the
   * three terminal states: resolved, rejected with the service/transport
   * error, or rejected with a {@link CallCancelled}.
   */
  run(path: string, method: string, args: any[], options: RunOptions = {}): Promise<any> {
    if (this.closedValue) {
      return Promise.reject(new CallCancelled('Transport client has been closed'))
    }

    const id = ++this.sequence
    const idempotent =
      typeof options.idempotent === 'boolean' ? options.idempotent : this.idempotentMethods.has(method)

    return new Promise<any>((resolve, reject) => {
      const call: PendingCall = {
        id,
        generation: this.generationValue,
        method,
        args,
        idempotent,
        state: 'pending',
        attempts: 0,
        resolve,
        reject
      }

      this.calls.set(id, call)

      if (options.signal) {
        if (options.signal.aborted) {
          this.cancel(call, new CallCancelled('Call was aborted'))
          return
        }

        options.signal.addEventListener('abort', () => {
          this.cancel(call, new CallCancelled('Call was aborted'))
        })
      }

      this.queue.push({ call, options })
      this.pump(path)
    })
  }

  /**
   * Ends the current transport generation. Waiting calls are cancelled,
   * resumable subscriptions are kept and re-established on the next
   * generation. Safe to call repeatedly; only real changes bump.
   */
  bump(reason = 'disconnect'): number {
    const previous = this.generationValue
    this.generationValue += 1

    if (this.closedValue) {
      this.generationValue = previous
      return previous
    }

    debug(`Transport generation ${previous} -> ${this.generationValue} (${reason})`)

    const pending = Array.from(this.calls.values()).filter((call) => call.state === 'pending')

    pending.forEach((call) => {
      this.cancel(
        call,
        new CallCancelled(`Transport generation ${previous} ended before call ${call.id} completed`)
      )
    })

    this.subscriptions.forEach((events, path) => {
      events.forEach((listeners, event) => {
        listeners.forEach((listener) => this.primary.subscribe?.(path, event, listener, this.generationValue))
      })
    })

    this.onGenerationChange?.(this.generationValue, reason)

    return this.generationValue
  }

  subscribe(path: string, event: string, listener: (...args: any[]) => void): Subscription {
    let events = this.subscriptions.get(path)

    if (!events) {
      events = new Map()
      this.subscriptions.set(path, events)
    }

    let listeners = events.get(event)

    if (!listeners) {
      listeners = new Set()
      events.set(event, listeners)
    }

    const isNew = !listeners.has(listener)
    listeners.add(listener)

    if (isNew) {
      this.primary.subscribe?.(path, event, listener, this.generationValue)
    }

    return { path, event, listener }
  }

  unsubscribe(path: string, event: string, listener: (...args: any[]) => void) {
    const events = this.subscriptions.get(path)
    const listeners = events?.get(event)

    if (listeners?.delete(listener)) {
      this.primary.unsubscribe?.(path, event, listener)

      if (listeners.size === 0) {
        events?.delete(event)
      }

      if (events && events.size === 0) {
        this.subscriptions.delete(path)
      }
    }
  }

  /** Removes every resumable subscription for a service path. */
  unsubscribePath(path: string) {
    const events = this.subscriptions.get(path)

    events?.forEach((listeners, event) => {
      listeners.forEach((listener) => this.primary.unsubscribe?.(path, event, listener))
    })
    this.subscriptions.delete(path)
  }

  listenerCount(path: string, event: string): number {
    return this.subscriptions.get(path)?.get(event)?.size || 0
  }

  listeners(path: string, event: string): Array<(...args: any[]) => void> {
    return Array.from(this.subscriptions.get(path)?.get(event) || [])
  }

  eventNames(path: string): string[] {
    return Array.from(this.subscriptions.get(path)?.keys() || [])
  }

  /** Resolves once every call has reached a terminal state. */
  whenIdle(): Promise<void> {
    if (this.active === 0 && this.queue.length === 0) {
      return Promise.resolve()
    }

    return new Promise<void>((resolve) => {
      this.idleWaiters.push(resolve)
    })
  }

  /**
   * Closes the client: cancels all waiters, drops queued work and
   * tears down resumable subscriptions. No further transport I/O is
   * initiated after this settles.
   */
  async close(): Promise<void> {
    if (this.closedValue) {
      return
    }

    this.closedValue = true
    this.queue = []

    Array.from(this.calls.values()).forEach((call) => {
      this.cancel(call, new CallCancelled('Transport client has been closed'))
    })

    this.subscriptions.forEach((events, path) => {
      events.forEach((listeners, event) => {
        listeners.forEach((listener) => this.primary.unsubscribe?.(path, event, listener))
      })
    })
    this.subscriptions.clear()
    this.checkIdle()

    await this.whenIdle()

    // All calls have settled; release every transport-level resource so
    // no background listener, timer or controller outlives the client.
    this.primary.dispose?.()
    this.fallback?.dispose?.()
  }

  private pump(path: string) {
    while (this.active < this.permits && this.queue.length > 0) {
      const entry = this.queue.shift() as QueueEntry

      // The call may have been cancelled (disconnect, abort, close)
      // while it was waiting in the queue. Never start stale work.
      if (!this.calls.has(entry.call.id) || entry.call.state !== 'pending') {
        continue
      }

      this.active += 1
      this.execute(path, entry).finally(() => {
        this.active -= 1
        this.pump(path)
        // Check for idle waiters only after the freed permit has been
        // offered to queued work, so an active call never looks idle.
        this.checkIdle()
      })
    }
  }

  private async execute(path: string, entry: QueueEntry) {
    const { call } = entry

    // If the primary transport can not deliver (e.g. the socket is
    // disconnected), never start a call whose acknowledgement could
    // never arrive. Idempotent calls use the fallback directly; anything
    // else fails fast so non-idempotent work is never replayed.
    if (this.primary.available === false) {
      if (this.fallback && call.idempotent) {
        debug(`Primary transport unavailable for idempotent call ${call.id}, using fallback`)
        await this.runFallback(path, call)
      } else {
        this.settle(call, 'failed', () => call.reject(new TransportError('Primary transport is unavailable')))
      }

      return
    }

    call.attempts += 1
    call.transport = this.primary

    try {
      const value = await this.primary.send(path, call.method, call.args, call)
      this.settle(call, 'succeeded', () => call.resolve(value))
    } catch (error: any) {
      // A newer generation already cancelled this call; ignore every
      // late response, success or failure.
      if (!this.calls.has(call.id) || call.state !== 'pending') {
        debug(`Ignoring late primary response for call ${call.id}`)
        return
      }

      if (!this.fallback || !call.idempotent || !this.isTransportError(error)) {
        this.settle(call, 'failed', () => call.reject(error))
        return
      }

      debug(`Primary transport failed for idempotent call ${call.id}, using fallback`)
      await this.runFallback(path, call)
    }
  }

  private async runFallback(path: string, call: PendingCall) {
    if (!this.fallback) {
      return
    }

    call.attempts += 1
    call.transport = this.fallback

    try {
      const value = await this.fallback.send(path, call.method, call.args, call)
      // Duplicate or late delivery is consumed exactly once.
      this.settle(call, 'succeeded', () => call.resolve(value))
    } catch (fallbackError: any) {
      if (!this.calls.has(call.id) || call.state !== 'pending') {
        debug(`Ignoring late fallback response for call ${call.id}`)
        return
      }

      this.settle(call, 'failed', () => call.reject(fallbackError))
    }
  }

  private settle(call: PendingCall, state: PendingCall['state'], finish: () => void) {
    if (!this.calls.has(call.id) || call.state !== 'pending') {
      debug(`Ignoring duplicate terminal response for call ${call.id}`)
      return
    }

    call.state = state
    this.calls.delete(call.id)

    // Drop any still-queued entry so a cancelled call never occupies
    // the queue (or a permit) and queuedCount stays accurate.
    const queuedIndex = this.queue.findIndex((entry) => entry.call.id === call.id)

    if (queuedIndex !== -1) {
      this.queue.splice(queuedIndex, 1)
    }

    if (state === 'cancelled') {
      // Stop any in-flight transport I/O. The transport is responsible
      // for settling its own send promise; that settlement is ignored.
      const transport = call.transport

      call.transport = undefined
      transport?.cancel?.(call)
    }

    finish()
  }

  private cancel(call: PendingCall, error: CallCancelled) {
    this.settle(call, 'cancelled', () => call.reject(error))
  }

  private checkIdle() {
    if (this.active === 0 && this.queue.length === 0 && this.idleWaiters.length > 0) {
      const waiters = this.idleWaiters
      this.idleWaiters = []
      waiters.forEach((resolve) => resolve())
    }
  }
}

export interface ResilientSettings extends CallRegistrySettings {
  /** Service methods exposed on every generated service. */
  methods?: string[]
  /** Events that resumable subscriptions can be created for. */
  events?: string[]
}

export interface ResilientConnection {
  (app: any): void
  registry: CallRegistry
  service(path: string): ResilientService
  Service: typeof ResilientService
}

/**
 * A Feathers-compatible service that routes every logical call through
 * the shared {@link CallRegistry}. Arguments (query, route and body) are
 * passed through unchanged so existing service paths and serialized
 * errors stay compatible.
 */
export class ResilientService<T = any, D = Partial<T>, P extends Params = Params> implements ServiceInterface<
  T,
  D,
  P
> {
  events: string[]
  path: string
  registry: CallRegistry

  constructor(path: string, registry: CallRegistry, events: string[] = []) {
    this.path = path
    this.registry = registry
    this.events = events
  }

  run(method: string, args: any[], options?: RunOptions) {
    return this.registry.run(this.path, method, args, options)
  }

  /**
   * Extracts call-level options from params without mutating them. The
   * `signal` field carries an optional AbortSignal; it is stripped from
   * the params sent over the wire so existing services never see it.
   */
  private callOptions(params: Params | undefined): { params: Params; options: RunOptions } {
    const { signal, ...rest } = (params || {}) as Params & { signal?: AbortSignal }

    return {
      params: rest as Params,
      options: signal ? { signal } : {}
    }
  }

  methods(this: any, ...names: string[]) {
    names.forEach((method) => {
      this[method] = function (data: any, params: Params = {}) {
        const { params: wireParams, options } = this.callOptions(params)

        return this.run(method, [data, wireParams], options)
      }
    })

    return this
  }

  find(params: P = {} as P) {
    const { params: wireParams, options } = this.callOptions(params)

    return this.run('find', [wireParams], options)
  }

  get(id: Id, params: P = {} as P) {
    if (id === undefined || id === '') {
      return Promise.reject(new BadRequest('id for .get is required'))
    }

    const { params: wireParams, options } = this.callOptions(params)

    return this.run('get', [id, wireParams], options)
  }

  create(data: D, params: P = {} as P) {
    const { params: wireParams, options } = this.callOptions(params)

    return this.run('create', [data, wireParams], options)
  }

  update(id: NullableId, data: D, params: P = {} as P) {
    if (id === undefined || id === '') {
      return Promise.reject(new BadRequest('id for .update is required'))
    }

    const { params: wireParams, options } = this.callOptions(params)

    return this.run('update', [id, data, wireParams], options)
  }

  patch(id: NullableId, data: D, params: P = {} as P) {
    if (id === undefined || id === '') {
      return Promise.reject(new BadRequest('id for .patch is required'))
    }

    const { params: wireParams, options } = this.callOptions(params)

    return this.run('patch', [id, data, wireParams], options)
  }

  remove(id: NullableId, params: P = {} as P) {
    if (id === undefined || id === '') {
      return Promise.reject(new BadRequest('id for .remove is required'))
    }

    const { params: wireParams, options } = this.callOptions(params)

    return this.run('remove', [id, wireParams], options)
  }

  on(event: string, listener: (...args: any[]) => void) {
    this.registry.subscribe(this.path, event, listener)

    return this
  }

  addListener(event: string, listener: (...args: any[]) => void) {
    return this.on(event, listener)
  }

  once(event: string, listener: (...args: any[]) => void) {
    const wrapper = (...args: any[]) => {
      this.off(event, wrapper)
      listener(...args)
    }

    return this.on(event, wrapper)
  }

  prependListener(event: string, listener: (...args: any[]) => void) {
    // Resumable subscriptions have no ordering guarantee; register it
    // the same way as a regular listener.
    return this.on(event, listener)
  }

  prependOnceListener(event: string, listener: (...args: any[]) => void) {
    const wrapper = (...args: any[]) => {
      this.off(event, wrapper)
      listener(...args)
    }

    return this.on(event, wrapper)
  }

  /**
   * Emitting a service event forwards it to the server over the primary
   * transport, mirroring the socket.io client service. Local listeners
   * are server-push subscriptions managed through `on`, so `emit` does
   * not invoke them directly.
   */
  emit(event: string, ...args: any[]) {
    this.registry.primary.emitEvent?.(this.path, event, args)

    return true
  }

  off(event?: string, listener?: (...args: any[]) => void) {
    if (typeof event === 'undefined') {
      this.registry.unsubscribePath(this.path)
    } else if (typeof listener === 'function') {
      this.registry.unsubscribe(this.path, event, listener)
    }

    return this
  }

  removeListener(event: string, listener: (...args: any[]) => void) {
    return this.off(event, listener)
  }

  removeAllListeners(event?: string) {
    if (typeof event === 'undefined') {
      this.registry.unsubscribePath(this.path)
    } else {
      this.off(event)
    }

    return this
  }

  addEventListener(event: string, listener: (...args: any[]) => void) {
    return this.on(event, listener)
  }

  removeEventListener(event: string, listener: (...args: any[]) => void) {
    return this.off(event, listener)
  }

  listenerCount(event: string) {
    return this.registry.listenerCount(this.path, event)
  }

  listeners(event: string) {
    return this.registry.listeners(this.path, event)
  }

  eventNames() {
    return this.registry.eventNames(this.path)
  }

  async teardown() {
    this.registry.unsubscribePath(this.path)
  }
}

/**
 * Creates a transport connection for a Feathers client application that
 * combines a primary (usually socket) transport with a REST fallback.
 * Transport switches only happen for methods declared safe.
 */
export default function resilientClient(settings: ResilientSettings): ResilientConnection {
  const registry = new CallRegistry(settings)
  const events = settings.events || []
  const customMethods = (settings.methods || []).filter((method) => !defaultServiceMethods.includes(method))

  const service = (path: string) => new ResilientService(path, registry, events).methods(...customMethods)

  const initialize = function (app: any) {
    if (app.resilient !== undefined) {
      throw new Error('Only one default client provider can be configured')
    }

    app.resilient = registry
    app.defaultService = (location: string) => service(location)

    if (typeof app.teardown === 'function') {
      const originalTeardown = app.teardown

      app.teardown = function (this: any, ...args: any[]) {
        return registry.close().then(() => originalTeardown.apply(this, args))
      }
    }
  } as ResilientConnection

  initialize.registry = registry
  initialize.service = service
  initialize.Service = ResilientService

  return initialize
}

/**
 * Adapts Feathers client service factories (e.g. from the socket.io and
 * REST providers) to the {@link Transport} interface without changing
 * how queries, routes or errors are serialized.
 */
export function serviceTransport(connect: (path: string) => any): Transport {
  return {
    available: true,

    send(path, method, args) {
      const service = connect(path)

      return service[method](...args)
    },

    subscribe(path, event, listener) {
      connect(path).on(event, listener)
    },

    unsubscribe(path, event, listener) {
      connect(path).off(event, listener)
    }
  }
}

export { SocketTransport, socketArguments } from './socket'
export { RestTransport } from './rest'
