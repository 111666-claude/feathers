import {
  HookContext,
  Application,
  RealTimeConnection,
  createContext,
  getServiceOptions
} from '@feathersjs/feathers'
import { NotFound, MethodNotAllowed, BadRequest } from '@feathersjs/errors'
import { createDebug } from '@feathersjs/commons'
import isEqual from 'lodash/isEqual'
import { CombinedChannel } from '../channels/channel/combined'
import { keys } from '../channels/mixins'

const debug = createDebug('@feathersjs/transport-commons')

export const DEFAULT_PARAMS_POSITION = 1

export const paramsPositions: { [key: string]: number } = {
  find: 0,
  update: 2,
  patch: 2
}

export function normalizeError(e: any) {
  const hasToJSON = typeof e.toJSON === 'function'
  const result = hasToJSON ? e.toJSON() : {}

  if (!hasToJSON) {
    Object.getOwnPropertyNames(e).forEach((key) => {
      result[key] = e[key]
    })
  }

  if (process.env.NODE_ENV === 'production') {
    delete result.stack
  }

  delete result.hook

  return result
}

export function getDispatcher(
  emit: string,
  socketMap: WeakMap<RealTimeConnection, any>,
  socketKey?: any,
  app?: Application
) {
  return function (event: string, channel: CombinedChannel, context: HookContext, data?: any) {
    debug(`Dispatching '${event}' to ${channel.length} connections`)

    // Validate the committed rule generation once, before any socket is
    // touched. A batch whose generation is older than the current one was
    // still waiting on its publisher when the rules were hot-swapped, so the
    // new rules own this and every subsequent event and the stale batch is
    // suppressed. The check never runs again below: once iteration starts it
    // cannot be interrupted by a rule change, and every target selected for
    // this batch is delivered to.
    if (app && channel.rulesVersion) {
      const { service, path } = context as any
      const serviceVersion =
        (service && service[keys.RULES_VERSION]) ||
        (path && (app.service(path) as any)?.[keys.RULES_VERSION]) ||
        0
      const appVersion = (app as any)[keys.RULES_VERSION] || 0

      if (channel.rulesVersion < serviceVersion + appVersion) {
        debug(`Skipping '${event}' committed under an outdated rule generation`)
        return
      }
    }

    channel.connections.forEach((connection) => {
      // The reference between connection and socket is set in `app.setup`
      const socket = socketKey ? connection[socketKey] : socketMap.get(connection)

      if (!socket) {
        debug(`Not dispatching to connection without a socket`)
        return
      }

      // The socket already disconnected (the channel cleanup may still be in
      // flight). Plain EventEmitter-based test doubles have no `connected`
      // flag and are treated as live to preserve backwards compatibility.
      // Only this connection is skipped; every other target keeps receiving.
      if (socket.connected === false) {
        debug(`Not dispatching '${event}' to disconnected socket ${socket.id ?? ''}`.trim())
        return
      }

      // Re-validate membership against the live named channels so events never
      // reach a connection that was removed after the snapshot was committed.
      if (typeof channel.containsConnection === 'function' && !channel.containsConnection(connection)) {
        debug(`Not dispatching '${event}' to connection that left the channel`)
        return
      }

      const eventName = `${context.path || ''} ${event}`.trim()

      let result = channel.dataFor(connection) || context.dispatch || context.result

      // If we are getting events from an array but try to dispatch individual data
      // try to get the individual item to dispatch from the correct index.
      if (!Array.isArray(data) && Array.isArray(context.result) && Array.isArray(result)) {
        result = result.find((resultData) => isEqual(resultData, data))
      }

      debug(`Dispatching '${eventName}' to Socket ${socket.id} with`, result)

      socket[emit](eventName, result)
    })
  }
}

export async function runMethod(
  app: Application,
  connection: RealTimeConnection,
  _path: string,
  _method: string,
  args: any[]
) {
  const path = typeof _path === 'string' ? _path : null
  const method = typeof _method === 'string' ? _method : null
  const trace = `method '${method}' on service '${path}'`
  const methodArgs = args.slice(0)
  const callback =
    // eslint-disable-next-line @typescript-eslint/no-empty-function
    typeof methodArgs[methodArgs.length - 1] === 'function' ? methodArgs.pop() : function () {}

  debug(`Running ${trace}`, connection, args)

  const handleError = (error: any) => {
    debug(`Error in ${trace}`, error)
    callback(normalizeError(error))
  }

  try {
    const lookup = app.lookup(path)

    // No valid service was found throw a NotFound error
    if (lookup === null) {
      throw new NotFound(path === null ? `Invalid service path` : `Service '${path}' not found`)
    }

    const { service, params: route = {} } = lookup
    const { methods } = getServiceOptions(service)

    // Only service methods are allowed
    if (!methods.includes(method)) {
      throw new MethodNotAllowed(`Method '${method}' not allowed on service '${path}'`)
    }

    const position = paramsPositions[method] !== undefined ? paramsPositions[method] : DEFAULT_PARAMS_POSITION
    const query = Object.assign({}, methodArgs[position])
    // `params` have to be re-mapped to the query and added with the route
    const params = Object.assign({ query, route, connection }, connection)

    // `params` is always the last parameter. Error if we got more arguments.
    if (methodArgs.length > position + 1) {
      throw new BadRequest(`Too many arguments for '${method}' method`)
    }

    methodArgs[position] = params

    const ctx = createContext(service, method)
    const returnedCtx: HookContext = await (service as any)[method](...methodArgs, ctx)
    const result = returnedCtx.dispatch !== undefined ? returnedCtx.dispatch : returnedCtx.result

    debug(`Returned successfully ${trace}`, result)
    callback(null, result)
  } catch (error: any) {
    handleError(error)
  }
}
