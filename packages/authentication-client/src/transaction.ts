import { AuthenticationRequest, AuthenticationResult } from '@feathersjs/authentication'
import { Params } from '@feathersjs/feathers'
import { GenerationTracker } from './generation'
import { CommitResult, CredentialStore, StoredCredentials } from './credential-store'
import { attachClassification, createSupersededError } from './classify'
import { authDebug, redactObject } from './security'

/**
 * The lifecycle kind of an authentication transaction. `refresh` re-validates
 * a stored token with the JWT strategy; `login` submits credentials (local,
 * OAuth, ...) and establishes a new identity.
 */
export type AuthTransactionKind = 'login' | 'refresh'

export interface AuthTransactionContext {
  /** Monotonic id of this transaction (diagnostics only). */
  id: number
  /** Generation captured when the transaction started. */
  generation: number
  kind: AuthTransactionKind
  /** Coalescing slot, when the transaction was shared. */
  coalesceKey?: string
}

export interface RunAuthTransactionInput {
  kind: AuthTransactionKind
  /** The request handed to the authentication service. */
  request: AuthenticationRequest
  params?: Params
  /**
   * Stable, non-sensitive coalescing key. Concurrent transactions with the same
   * key share one service call and one commit. Never derive this from a token.
   */
  coalesceKey?: string
  /** Invoked after credentials passed validation and committed, before resolution. */
  onCommitted?: (result: AuthenticationResult, context: AuthTransactionContext) => void | Promise<void>
  /** Invoked when the transaction fails (service error, validation or supersession). */
  onFailure?: (error: unknown, context: AuthTransactionContext) => void | Promise<void>
}

export interface AuthTransactionCoordinatorDeps {
  generation: GenerationTracker
  store: CredentialStore
  /** Calls the `/authentication` service `create` method. */
  createAuthentication: (request: AuthenticationRequest, params?: Params) => Promise<AuthenticationResult>
}

let transactionSequence = 0

/**
 * Chains refresh, validation and persistence into one generation-bearing
 * authentication transaction.
 *
 * Concurrency rules:
 *  - Calls sharing a `coalesceKey` (concurrent refreshes of the same session)
 *    join a single in-flight transaction: the authentication service is hit
 *    once and the credential is committed once.
 *  - Every transaction captures the current generation and hands it to
 *    {@link CredentialStore.commit}; only the current generation can commit.
 *  - A transaction superseded by a logout/revocation rejects with a classified
 *    `NotAuthenticated` and never publishes its result.
 */
export class AuthTransactionCoordinator {
  private readonly generation: GenerationTracker
  private readonly store: CredentialStore
  private readonly createAuthentication: AuthTransactionCoordinatorDeps['createAuthentication']
  private readonly inflight = new Map<string, Promise<AuthenticationResult>>()

  constructor(deps: AuthTransactionCoordinatorDeps) {
    this.generation = deps.generation
    this.store = deps.store
    this.createAuthentication = deps.createAuthentication
  }

  /** Number of coalesced transactions currently in flight (testing/observability). */
  get pendingCount(): number {
    return this.inflight.size
  }

  /** Run a transaction, coalescing with an identical in-flight slot if given. */
  run(input: RunAuthTransactionInput): Promise<AuthenticationResult> {
    const key = input.coalesceKey

    if (key) {
      const existing = this.inflight.get(key)

      if (existing) {
        authDebug('joining in-flight authentication transaction', { key })

        return existing
      }

      const promise = this.execute(input).finally(() => {
        // Only delete the slot if it still belongs to this settlement; a newer
        // transaction may already have replaced it in theory.
        if (this.inflight.get(key) === promise) {
          this.inflight.delete(key)
        }
      })

      this.inflight.set(key, promise)

      return promise
    }

    return this.execute(input)
  }

  private async execute(input: RunAuthTransactionInput): Promise<AuthenticationResult> {
    const id = ++transactionSequence
    const generation = this.generation.current
    const context: AuthTransactionContext = {
      id,
      generation,
      kind: input.kind,
      coalesceKey: input.coalesceKey
    }

    authDebug(
      'authentication transaction start',
      redactObject({ id, generation, kind: input.kind, key: input.coalesceKey })
    )

    try {
      // 1. Refresh / authenticate against the server.
      const authResult = await this.createAuthentication(input.request, input.params)

      // 2. Validate the server response before anything is persisted.
      const credentials = this.extractCredentials(authResult, input.request)

      // 3. Persist through the generation-fenced store commit.
      const commit: CommitResult = await this.store.commit({
        generation,
        credentials,
        source: input.kind,
        transactionId: id
      })

      if (commit.committed === false) {
        const staleCommit = commit
        const error = createSupersededError(generation)

        authDebug('authentication transaction not committed', {
          id,
          generation,
          reason: staleCommit.reason,
          current: staleCommit.currentGeneration
        })

        // Fall through to the single catch block below, which attaches the
        // classification and invokes `onFailure` exactly once.
        throw error
      }

      // 4. Publish the committed identity to the client. The app-level
      //    authentication promise resolves to this exact result, so every
      //    subsequent hook/request sees the new identity and permissions.
      await input.onCommitted?.(authResult, context)

      authDebug('authentication transaction committed', {
        id,
        generation,
        envelopePersisted: commit.envelopePersisted
      })

      return authResult
    } catch (error) {
      attachClassification(error)
      await input.onFailure?.(error, context)

      throw error
    }
  }

  /**
   * Extract and validate the credential from an authentication result.
   * A missing/empty `accessToken` is an invalid server response and is turned
   * into a classified error rather than persisting `undefined`.
   */
  private extractCredentials(
    authResult: AuthenticationResult | null | undefined,
    request: AuthenticationRequest
  ): StoredCredentials {
    const accessToken = (authResult as any)?.accessToken

    if (typeof accessToken !== 'string' || accessToken.length === 0) {
      const error = new Error('Authentication response did not contain an accessToken') as Error & {
        name: string
        code: number
      }

      error.name = 'InvalidAuthenticationResponse'
      error.code = 502
      attachClassification(error, {
        category: 'invalid-response',
        code: 502,
        name: error.name,
        retryable: false,
        invalidatesSession: false,
        message: error.message
      })

      throw error
    }

    return {
      accessToken,
      strategy: (authResult as any)?.authentication?.strategy || request.strategy
    }
  }
}
