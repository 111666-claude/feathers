import { EventEmitter } from 'events'
import { RealTimeConnection } from '@feathersjs/feathers'

export type ConnectionRegistration = {
  channels: Set<Channel>
}

const registrations = new WeakMap<RealTimeConnection, ConnectionRegistration>()
// Every channel a connection joined through `.join` participates in leave
// tracking. A channel constructed directly with connections (e.g.
// `new Channel([connection])`) stays untracked and keeps legacy behavior.
const trackedChannels = new WeakSet<Channel>()

export function getRegistration(connection: RealTimeConnection): ConnectionRegistration | undefined {
  return registrations.get(connection)
}

export function isTrackedChannel(channel: Channel) {
  return trackedChannels.has(channel)
}

export class Channel extends EventEmitter {
  connections: RealTimeConnection[]
  data: any
  // Set on detached channels created by `.filter` and `.send` so combined
  // channels can resolve them back to the named channel they came from when
  // validating whether a connection is still a valid target.
  source?: Channel

  constructor(connections: RealTimeConnection[] = [], data: any = null) {
    super()

    this.connections = connections
    this.data = data
  }

  get length() {
    return this.connections.length
  }

  leave(...connections: RealTimeConnection[]) {
    const targets = new Set<RealTimeConnection>()

    connections.forEach((current) => {
      if (typeof current === 'function') {
        const callback = current as (connection: RealTimeConnection) => boolean

        this.connections.filter(callback).forEach((connection) => targets.add(connection))
      } else if (current) {
        targets.add(current)
      }
    })

    // Re-assign the membership array in one step so a dispatch already in
    // flight keeps iterating the snapshot it started with while every event
    // published after this call only sees the updated membership.
    this.connections = this.connections.filter((connection) => !targets.has(connection))

    targets.forEach((connection) => {
      const registration = registrations.get(connection)

      registration?.channels.delete(this)
    })

    if (this.length === 0) {
      this.emit('empty')
    }

    return this
  }

  join(...connections: RealTimeConnection[]) {
    const additions: RealTimeConnection[] = []

    connections.forEach((connection) => {
      if (!connection || this.connections.indexOf(connection) !== -1) {
        return
      }

      let registration = registrations.get(connection)

      if (!registration) {
        registration = { channels: new Set<Channel>() }
        registrations.set(connection, registration)
      }

      registration.channels.add(this)
      additions.push(connection)
    })

    if (additions.length) {
      trackedChannels.add(this)
      this.connections = this.connections.concat(additions)
    }

    return this
  }

  filter(fn: (connection: RealTimeConnection) => boolean) {
    const channel = new Channel(this.connections.filter(fn), this.data)

    channel.source = this

    return channel
  }

  send(data: any) {
    const channel = new Channel(this.connections, data)

    channel.source = this

    return channel
  }
}
