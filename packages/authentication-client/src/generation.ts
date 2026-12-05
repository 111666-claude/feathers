/**
 * A monotonic session generation (epoch).
 *
 * Every authentication transaction captures the generation that is current
 * when it starts. A commit is accepted only while the captured generation is
 * still current. Logout and session-invalidating failures advance the
 * generation, which fences every transaction started earlier: their
 * credentials can never be written back to the cache.
 *
 * The counter is in-memory by design. It coordinates the concurrent
 * transactions of one client instance; durable credential state lives in
 * the versioned storage envelope.
 */
export class GenerationTracker {
  private value: number
  private listeners = new Set<(generation: number, reason: string) => void>()

  constructor(initial = 0) {
    this.value = initial
  }

  /** The current generation number. Starts at `0` for a fresh client. */
  get current(): number {
    return this.value
  }

  /** True when `generation` is the generation that owns the current session. */
  isCurrent(generation: number): boolean {
    return generation === this.value
  }

  /**
   * Advance to a new generation and notify subscribers synchronously.
   * Advancing is the invalidation primitive used by logout and revocation
   * handling; it must happen before any asynchronous cleanup so that an
   * in-flight transaction reaching its commit point observes the new epoch.
   *
   * @returns The new current generation.
   */
  bump(reason = 'generation-bump'): number {
    this.value += 1
    const generation = this.value

    this.listeners.forEach((listener) => {
      try {
        listener(generation, reason)
      } catch {
        // Listener failures must not break authentication state transitions.
      }
    })

    return generation
  }

  /**
   * Subscribe to generation changes. Returns an unsubscribe function.
   * Listeners receive the new generation and the machine-readable reason.
   */
  onChange(listener: (generation: number, reason: string) => void): () => void {
    this.listeners.add(listener)

    return () => {
      this.listeners.delete(listener)
    }
  }
}
