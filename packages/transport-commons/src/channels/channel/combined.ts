import { RealTimeConnection } from '@feathersjs/feathers'
import { Channel, getRegistration, isTrackedChannel } from './base'

export interface ChannelSnapshot {
  connections: RealTimeConnection[]
  mappings: WeakMap<RealTimeConnection, any>
  membership: WeakMap<RealTimeConnection, Set<Channel>>
}

function leafChannels(channel: Channel): Channel[] {
  const combined = channel as CombinedChannel

  if (combined instanceof CombinedChannel) {
    return combined.children.reduce(
      (result: Channel[], child: Channel) => result.concat(leafChannels(child)),
      []
    )
  }

  const { source } = channel as any

  return source ? leafChannels(source) : [channel]
}

function collectConnections(children: Channel[]): ChannelSnapshot {
  const mappings = new WeakMap<RealTimeConnection, any>()
  const membership = new WeakMap<RealTimeConnection, Set<Channel>>()
  const connections: RealTimeConnection[] = []

  children.forEach((channel) => {
    // Only channels joined through `.join` participate in leave tracking;
    // directly constructed channels keep their legacy "always valid" behavior.
    const leaves = leafChannels(channel).filter(isTrackedChannel)

    channel.connections.forEach((connection) => {
      if (!mappings.has(connection)) {
        connections.push(connection)
        mappings.set(connection, channel.data)
      }

      if (leaves.length) {
        let targets = membership.get(connection)

        if (!targets) {
          targets = new Set<Channel>()
          membership.set(connection, targets)
        }

        leaves.forEach((leaf) => targets.add(leaf))
      }
    })
  })

  return { connections, mappings, membership }
}

export class CombinedChannel extends Channel {
  children: Channel[]
  mappings: WeakMap<RealTimeConnection, any>
  membership: WeakMap<RealTimeConnection, Set<Channel>>
  // The rule generation (service and app publishers) this snapshot was built
  // for. The dispatcher skips targets once a newer generation is published.
  rulesVersion = 0

  constructor(children: Channel[], data: any = null) {
    const { mappings, membership, connections } = collectConnections(children)

    super(connections, data)

    this.children = children
    this.mappings = mappings
    this.membership = membership
  }

  refresh() {
    // Re-collect from the children instead of mutating the existing arrays so
    // that a dispatcher iterating an earlier snapshot is never disturbed while
    // membership changes take effect for subsequent events.
    const collected = collectConnections(this.children)

    return Object.assign(this, collected)
  }

  leave(...connections: RealTimeConnection[]) {
    return this.callChildren('leave', connections)
  }

  join(...connections: RealTimeConnection[]) {
    return this.callChildren('join', connections)
  }

  dataFor(connection: RealTimeConnection) {
    return this.mappings.get(connection)
  }

  /**
   * Checks whether `connection` is still a valid target of this snapshot.
   * A connection is valid when it was part of the snapshot and is still a
   * member of at least one of the named channels the snapshot was collected
   * from. Detached channels (from `.send` or `.filter`) are resolved back to
   * their source channels.
   */
  containsConnection(connection: RealTimeConnection) {
    if (this.connections.indexOf(connection) === -1) {
      return false
    }

    const targets = this.membership.get(connection)

    if (!targets || targets.size === 0) {
      return true
    }

    const registration = getRegistration(connection)

    if (!registration) {
      return false
    }

    for (const target of targets) {
      if (registration.channels.has(target)) {
        return true
      }
    }

    return false
  }

  private callChildren(method: string, connections: RealTimeConnection[]) {
    this.children.forEach((child: any) => child[method](...connections))
    this.refresh()

    return this
  }
}
