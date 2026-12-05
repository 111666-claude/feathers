import { convert } from '@feathersjs/errors'
import { createDebug } from '@feathersjs/commons'
import { CallCancelled, CallRegistry, PendingCall, Transport, TransportError } from './index'

const debug = createDebug('@feathersjs/transport-commons/fallback/socket')

interface PendingAck {
  reject(error: any): void
  timer?: any
}

/**
 * Shapes standard Feathers service call arguments into the argument
 * list (without method and path) a socket provider expects. This mirrors
 * the socket.io client service one-to-one so queries, route parameters
 * and custom methods keep their existing wire format.
 *
 * Wire formats (see transport-commons runMethod paramsPositions):
 *  - find:   [query]          (route is applied to the path, not sent)
 *  - get:    [id, query]
 *  - create: [data, query]
 *  - update: [id, data, query]
 *  - patch:  same as update
 *  - remove: [id, query]
 */
export function socketArguments(method: string, args: any[]): any[] {
  const params = args[args.length - 1] || {}
  const query = params.query || {}

  switch (method) {
    case 'find':
      return [query]
    case 'get':
    case 'remove':
      return [args[0], query]
    case 'update':
    case 'patch':
      return [args[0], args[1], query]
    default:
      // `create` and custom methods send the body first
      return [args[0], query]
  }
}

function applyRoute(path: string, route: Record<string, any>) {
  let result = path

  Object.keys(route || {}).forEach((key) => {
    result = result.replace(`:${key}`, route[key])
  })

  return result
}

export interface SocketTransportOptions {
  /**
   * Bumps the registry generation on socket disconnects when a registry
   * is provided, cancelling waiters while keeping subscriptions.
   */
  registry?: CallRegistry
}

/**
 * Transport adapter for socket.io-compatible connections. Acknowledgement
 * callbacks are tracked by stable call id so that (a) a call can be
 * cancelled and (b) late acks from an older generation are dropped.
 */
export class SocketTransport implements Transport {
  readonly connection: any
  private registry?: CallRegistry
  private pending = new Map<number, PendingAck>()
  private subscriptions = new Set<string>()
  private connectedValue: boolean
  private onDisconnect: () => void
  private onConnect: () => void

  constructor(connection: any, options: SocketTransportOptions = {}) {
    if (!connection) {
      throw new Error('Socket.io connection needs to be provided')
    }

    this.connection = connection
    this.registry = options.registry
    this.connectedValue = connection.connected === true

    this.onDisconnect = () => {
      this.connectedValue = false

      if (this.registry) {
        // The registry cancels every waiter (which rejects the tracked
        // acknowledgement through `cancel`) while keeping subscriptions.
        this.registry.bump('disconnect')
      } else {
        const error = new TransportError('Socket connection disconnected')

        this.pending.forEach((ack) => {
          clearTimeout(ack.timer)
          ack.reject(error)
        })
        this.pending.clear()
      }
    }

    this.onConnect = () => {
      this.connectedValue = true
    }

    connection.on?.('disconnect', this.onDisconnect)
    connection.on?.('connect', this.onConnect)
  }

  get available(): boolean {
    // Prefer the live socket state when it reports one.
    if (typeof this.connection.connected === 'boolean') {
      return this.connection.connected
    }

    return this.connectedValue
  }

  /** Wires a registry created after this transport. */
  bindRegistry(registry: CallRegistry) {
    this.registry = registry
  }

  send(path: string, method: string, args: any[], call: PendingCall): Promise<any> {
    const params = args[args.length - 1] || {}
    const routePath = applyRoute(path, params.route || {})
    const callArgs = socketArguments(method, args)

    return new Promise<any>((resolve, reject) => {
      const socketTimeout = this.connection.flags?.timeout || this.connection._opts?.ackTimeout
      const finish = (error: any, data: any, timeoutError?: any) => {
        if (!this.pending.has(call.id)) {
          // The call was cancelled or its response was already consumed
          debug(`Ignoring stale socket acknowledgement for call ${call.id}`)
          return
        }

        const ack = this.pending.get(call.id) as PendingAck
        clearTimeout(ack.timer)
        this.pending.delete(call.id)

        if (timeoutError || error) {
          reject(convert(timeoutError || error))
        } else {
          resolve(data)
        }
      }

      this.pending.set(call.id, { reject })

      const ack =
        socketTimeout !== undefined
          ? (timeoutError: any, error: any, data: any) => finish(error, data, timeoutError)
          : (error: any, data: any) => finish(error, data)

      debug(`Sending socket.emit ${method} ${routePath} (call ${call.id})`)

      this.connection.emit(method, routePath, ...callArgs, ack)

      if (socketTimeout !== undefined) {
        const entry = this.pending.get(call.id)

        if (entry) {
          entry.timer = setTimeout(() => {
            if (this.pending.delete(call.id)) {
              reject(new TransportError(`Socket acknowledgement for call ${call.id} timed out`))
            }
          }, socketTimeout)
        }
      }
    })
  }

  cancel(call: PendingCall): void {
    const ack = this.pending.get(call.id)

    if (ack) {
      this.pending.delete(call.id)
      clearTimeout(ack.timer)
      ack.reject(new CallCancelled(`Socket call ${call.id} has been cancelled`))
    }
  }

  subscribe(path: string, event: string, listener: (...args: any[]) => void, generation: number): void {
    const key = `${path} ${event}`

    // socket.io replays registered listeners after reconnects; never
    // register the same logical listener twice across generations
    if (this.subscriptions.has(key)) {
      return
    }

    this.subscriptions.add(key)
    debug(`Subscribing to '${key}' (generation ${generation})`)
    this.connection.on(key, listener)
  }

  unsubscribe(path: string, event: string, listener: (...args: any[]) => void): void {
    const key = `${path} ${event}`

    this.subscriptions.delete(key)
    this.connection.off(key, listener)
  }

  /** Sends a service event to the server, mirroring the socket client. */
  emitEvent(path: string, event: string, args: any[]): void {
    this.connection.emit(`${path} ${event}`, ...args)
  }

  /** Removes the disconnect listener and clears tracked state. */
  dispose(): void {
    this.connection.off?.('disconnect', this.onDisconnect)
    this.connection.off?.('connect', this.onConnect)
    this.pending.clear()
    this.subscriptions.clear()
  }
}

export default SocketTransport
