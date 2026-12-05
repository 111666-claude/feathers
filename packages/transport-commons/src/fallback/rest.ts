import { createDebug } from '@feathersjs/commons'
import { PendingCall, Transport } from './index'

const debug = createDebug('@feathersjs/transport-commons/fallback/rest')

/**
 * Transport adapter around an existing Feathers REST client service
 * factory (e.g. `restClient(url).fetch(fetch)`). Every attempt gets its
 * own `AbortController` propagated through `params.connection.signal`
 * so cancellation stops the underlying HTTP request.
 */
export class RestTransport implements Transport {
  private connect: (path: string) => any
  private controllers = new Map<number, AbortController>()

  // HTTP is connectionless; a REST transport is always available and
  // every request establishes its own connection.
  readonly available = true

  constructor(connect: (path: string) => any) {
    if (typeof connect !== 'function') {
      throw new Error('A REST client service factory needs to be provided')
    }

    this.connect = connect
  }

  send(path: string, method: string, args: any[], call: PendingCall): Promise<any> {
    const params = (args[args.length - 1] as any) || {}
    const controller = new AbortController()

    this.controllers.set(call.id, controller)

    // Never mutate caller-provided params; the REST clients merge
    // `connection` into the request options.
    const restParams = {
      ...params,
      connection: {
        ...(params.connection || {}),
        signal: controller.signal
      }
    }
    const restArgs = [...args.slice(0, -1), restParams]

    debug(`REST ${method} ${path} (call ${call.id})`)

    const service = this.connect(path)
    const promise = service[method](...restArgs)

    promise.finally(() => this.controllers.delete(call.id))

    return promise
  }

  cancel(call: PendingCall): void {
    const controller = this.controllers.get(call.id)

    if (controller) {
      controller.abort()
      this.controllers.delete(call.id)
    }
  }

  dispose(): void {
    // Abort any request that has not settled so no HTTP work continues
    // after the client is closed, then drop the references.
    this.controllers.forEach((controller) => controller.abort())
    this.controllers.clear()
  }
}

export default RestTransport
