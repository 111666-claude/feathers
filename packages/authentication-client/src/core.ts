import { NotAuthenticated, FeathersError } from '@feathersjs/errors'
import { Application, Params } from '@feathersjs/feathers'
import { AuthenticationRequest, AuthenticationResult } from '@feathersjs/authentication'
import { Storage, StorageWrapper } from './storage'
import { GenerationTracker } from './generation'
import {
  CredentialStore,
  CredentialMigrationResult,
  StorageDegradationInfo,
  DEFAULT_CREDENTIAL_STORAGE_KEY
} from './credential-store'
import { AuthTransactionCoordinator, AuthTransactionKind } from './transaction'
import { attachClassification, classifyAuthError } from './classify'
import { authDebug, redactObject } from './security'

class OauthError extends FeathersError {
  constructor(message: string, data?: any) {
    super(message, 'OauthError', 401, 'oauth-error', data)
  }
}

const getMatch = (location: Location, key: string): [string, RegExp] => {
  const regex = new RegExp(`(?:\&?)${key}=([^&]*)`)
  const match = location.hash ? location.hash.match(regex) : null

  if (match !== null) {
    const [, value] = match

    return [value, regex]
  }

  return [null, regex]
}

export type ClientConstructor = new (
  app: Application,
  options: AuthenticationClientOptions
) => AuthenticationClient

export interface AuthenticationClientOptions {
  storage: Storage
  header: string
  scheme: string
  /** Legacy storage key holding the bare access token. Kept for compatibility. */
  storageKey: string
  /** New versioned envelope key used by the generation-aware format. */
  credentialStorageKey?: string
  locationKey: string
  locationErrorKey: string
  jwtStrategy: string
  path: string
  Authentication: ClientConstructor
  /**
   * Storage format migration mode.
   * - `auto` (default): migrate the legacy key lazily into the versioned
   *   envelope, with runtime degradation/rollback.
   * - `v2`: always use the envelope path (legacy data is still read once).
   * - `legacy`: never write the envelope; use the original raw-key contract.
   */
  storageFormat?: 'auto' | 'v2' | 'legacy'
  /**
   * Optional token validator used while converting legacy/envelope credentials.
   * A rejection or `false` result forces the explicit degraded path.
   */
  validateCredential?: (
    accessToken: string,
    context: { source: 'legacy' | 'envelope' | 'commit' }
  ) => boolean | Promise<boolean>
  /** Called when storage migration cannot be completed safely. */
  onStorageDegraded?: (info: StorageDegradationInfo) => void
  /** Clock injection for deterministic tests. */
  now?: () => number
}

export interface AuthenticateTransactionOptions {
  /** Transaction lifecycle kind; defaults to `login` for explicit requests. */
  kind?: AuthTransactionKind
  /** Coalescing slot for concurrent identical transactions. */
  coalesceKey?: string
}

export class AuthenticationClient {
  app: Application
  authenticated: boolean
  options: AuthenticationClientOptions

  /** Monotonic generation tracker fencing authentication transactions. */
  readonly generationTracker: GenerationTracker

  /**
   * Current session generation number. Every transaction captures the
   * generation when it starts; only a commit matching this value is accepted.
   * Logout and session-invalidating failures advance it.
   */
  get generation(): number {
    return this.generationTracker.current
  }

  /** Versioned credential storage with migration and degradation. */
  readonly credentialStore: CredentialStore

  /** Coalescing, generation-fenced authentication transactions. */
  readonly transactions: AuthTransactionCoordinator

  /** Resolves once the initial storage migration pass has settled. */
  readonly ready: Promise<CredentialMigrationResult>

  constructor(app: Application, options: AuthenticationClientOptions) {
    const socket = app.io
    const storage = new StorageWrapper(app.get('storage') || options.storage)

    this.app = app
    this.options = options
    this.authenticated = false
    this.app.set('storage', storage)

    this.generationTracker = new GenerationTracker(0)
    this.credentialStore = new CredentialStore(storage, {
      legacyKey: options.storageKey,
      envelopeKey: options.credentialStorageKey || DEFAULT_CREDENTIAL_STORAGE_KEY,
      format: options.storageFormat || 'auto',
      generation: this.generationTracker,
      now: options.now,
      validateCredential: options.validateCredential,
      onEvent: (event, payload) => this.handleStorageEvent(event, payload)
    })
    this.transactions = new AuthTransactionCoordinator({
      generation: this.generationTracker,
      store: this.credentialStore,
      createAuthentication: (request, params) => this.service.create(request, params)
    })

    // Start migration immediately but never block construction; every token
    // operation awaits the store readiness/queue itself.
    this.ready = this.credentialStore.init()
    this.ready.catch((error) => {
      authDebug('credential storage initialization failed', redactObject({ error }))
    })

    this.generationTracker.onChange((generation, reason) => {
      authDebug('session generation changed', { generation, reason })
      this.app.emit('auth-generation-change', { generation, reason })
    })

    if (socket) {
      this.handleSocket(socket)
    }
  }

  get service() {
    return this.app.service(this.options.path)
  }

  get storage() {
    return this.app.get('storage') as Storage
  }

  /** Current session generation number (alias of {@link AuthenticationClient.generation}). */
  get generationValue(): number {
    return this.generation
  }

  /** Migration/status of the credential storage (`pending`/`empty`/`migrated`/`legacy`/`degraded`). */
  get storageStatus(): CredentialMigrationResult['status'] {
    return this.credentialStore.status
  }

  /** The storage path currently in use (`v2` envelope or `legacy` raw key). */
  get storageFormatActive(): 'v2' | 'legacy' {
    return this.credentialStore.activeFormat
  }

  /** Resolves once the initial storage migration pass has completed. */
  whenReady(): Promise<CredentialMigrationResult> {
    return this.ready
  }

  /** Run (or re-run) the storage format migration pass at runtime. */
  migrateStorage(): Promise<CredentialMigrationResult> {
    return this.credentialStore.migrate('explicit-migration')
  }

  /**
   * Switch the default storage path back to the legacy key immediately,
   * without restarting the client or reloading the page.
   */
  rollbackStorage(reason = 'runtime-rollback'): Promise<CredentialMigrationResult> {
    return this.credentialStore.rollback(reason)
  }

  private handleStorageEvent(event: string, payload: any) {
    authDebug('credential storage event', redactObject({ event, payload }))

    if (event === 'degraded') {
      this.app.emit('auth-storage-degraded', payload)

      if (typeof this.options.onStorageDegraded === 'function') {
        try {
          this.options.onStorageDegraded(payload as StorageDegradationInfo)
        } catch (error) {
          authDebug('onStorageDegraded callback failed', redactObject({ error }))
        }
      }
    } else if (event === 'migrated') {
      this.app.emit('auth-storage-migrated', payload)
    } else if (event === 'rollback') {
      this.app.emit('auth-storage-rollback', payload)
    } else if (event === 'cleared') {
      this.app.emit('auth-storage-cleared', payload)
    }
  }

  handleSocket(socket: any) {
    // When the socket disconnects and we are still authenticated, try to reauthenticate right away
    // the websocket connection will handle timeouts and retries
    socket.on('disconnect', () => {
      if (this.authenticated) {
        this.reAuthenticate(true)
      }
    })
  }

  /**
   * Parse the access token or authentication error from the window location hash. Will remove it from the hash
   * if found.
   *
   * @param location The window location
   * @returns The access token if available, will throw an error if found, otherwise null
   */
  getFromLocation(location: Location) {
    const [accessToken, tokenRegex] = getMatch(location, this.options.locationKey)

    if (accessToken !== null) {
      location.hash = location.hash.replace(tokenRegex, '')

      return Promise.resolve(accessToken)
    }

    const [message, errorRegex] = getMatch(location, this.options.locationErrorKey)

    if (message !== null) {
      location.hash = location.hash.replace(errorRegex, '')

      return Promise.reject(new OauthError(decodeURIComponent(message)))
    }

    return Promise.resolve(null)
  }

  /**
   * Set the access token in storage through the generation-aware credential
   * store (writes the legacy key and, when active, the versioned envelope).
   *
   * @param accessToken The access token to set
   * @returns The commit result
   */
  setAccessToken(accessToken: string) {
    return this.credentialStore.saveToken(accessToken, { source: 'set-access-token' })
  }

  /**
   * Returns the access token from storage (new envelope or legacy key) or the
   * window location hash.
   *
   * @returns The access token from storage or location hash
   */
  getAccessToken(): Promise<string | null> {
    return this.credentialStore.readToken().then((accessToken: string | null) => {
      if (!accessToken && typeof window !== 'undefined' && window.location) {
        return this.getFromLocation(window.location)
      }

      return accessToken || null
    })
  }

  /**
   * Remove the access token and every sensitive credential cache entry
   * (legacy key and versioned envelope).
   * @returns The clear result
   */
  removeAccessToken() {
    return this.credentialStore.clear('remove-access-token')
  }

  /**
   * Reset the internal authentication state. Usually not necessary to call directly.
   *
   * @returns null
   */
  reset() {
    this.app.set('authentication', null)
    this.authenticated = false

    return Promise.resolve(null)
  }

  /**
   * Apply the legacy error cleanup policy: auth-range errors (and revoked 410)
   * purge the credential cache and advance the generation; all other errors
   * only reset the in-memory state so a still-valid token is preserved.
   */
  private applyErrorCleanup(error: any): Promise<void> {
    const classification = attachClassification(error).authClassification || classifyAuthError(error)
    const purge = classification.invalidatesSession

    return (async () => {
      if (purge) {
        // Fence every transaction that captured an older generation before
        // (or while) the sensitive cache is removed.
        this.generationTracker.bump(classification.category === 'revoked' ? 'token-revoked' : 'auth-failure')
        await this.removeAccessToken()
      }

      await this.reset()
    })()
  }

  handleError(error: FeathersError | any, type: 'authenticate'): Promise<never>
  handleError(error: FeathersError | any, type: 'logout'): Promise<AuthenticationResult | null>
  handleError(error: FeathersError | any, type: 'authenticate' | 'logout'): Promise<any> {
    // For NotAuthenticated, PaymentError, Forbidden, NotFound, MethodNotAllowed, NotAcceptable
    // errors (and Gone/revoked), remove the access token and invalidate the generation.
    const cleanup = this.applyErrorCleanup(error)
    const classification = classifyAuthError(error)

    if (type === 'logout') {
      // Logout error handling historically resolves after cleanup for
      // auth-range errors; for other errors the rejection is preserved.
      if (classification.invalidatesSession) {
        return cleanup.then((): AuthenticationResult | null => null)
      }

      return cleanup.then(() => Promise.reject(error))
    }

    return cleanup.then(() => Promise.reject(error))
  }

  /**
   * Try to reauthenticate using the token from storage. Will do nothing if already authenticated unless
   * `force` is true.
   *
   * @param force force reauthentication with the server
   * @param strategy The name of the strategy to use. Defaults to `options.jwtStrategy`
   * @param authParams Additional authentication parameters
   * @returns The reauthentication result
   */
  reAuthenticate(force = false, strategy?: string, authParams?: Params): Promise<AuthenticationResult> {
    // Either returns the authentication state or
    // tries to re-authenticate with the stored JWT and strategy
    let authPromise = this.app.get('authentication') as Promise<AuthenticationResult> | null | undefined

    if (!authPromise || force === true) {
      const jwtStrategy = strategy || this.options.jwtStrategy
      authPromise = this.getAccessToken().then((accessToken) => {
        if (!accessToken) {
          return this.handleError(new NotAuthenticated('No accessToken found in storage'), 'authenticate')
        }

        return this.authenticate(
          {
            strategy: jwtStrategy,
            accessToken
          },
          authParams,
          {
            kind: 'refresh',
            // One refresh slot per client/strategy and generation; the key is
            // non-sensitive (never contains the token).
            coalesceKey: `refresh:${jwtStrategy}:g${this.generation}`
          }
        )
      })
      this.app.set('authentication', authPromise)
    }

    return authPromise
  }

  /**
   * Authenticate using a specific strategy and data. The call runs as a
   * generation-bearing transaction: the server response is validated, then
   * persisted through the generation-fenced store; only the current
   * generation commits and publishes the identity.
   *
   * @param authentication The authentication data
   * @param params Additional parameters
   * @param transactionOptions Optional transaction/coalescing controls
   * @returns The authentication result
   */
  authenticate(
    authentication?: AuthenticationRequest,
    params?: Params,
    transactionOptions?: AuthenticateTransactionOptions
  ): Promise<AuthenticationResult> {
    if (!authentication) {
      return this.reAuthenticate()
    }

    // A JWT-shaped request carrying a stored token is a refresh even when the
    // caller invokes `authenticate` directly; coalesce concurrent refreshes in
    // the current generation so the same token is not refreshed/written twice.
    const looksLikeTokenRefresh =
      transactionOptions?.kind === 'refresh' ||
      (authentication.strategy === this.options.jwtStrategy && typeof authentication.accessToken === 'string')

    const coalesceKey =
      transactionOptions?.coalesceKey ??
      (looksLikeTokenRefresh
        ? `refresh:${authentication.strategy || this.options.jwtStrategy}:g${this.generation}`
        : undefined)

    const promise = this.transactions.run({
      kind: transactionOptions?.kind ?? (looksLikeTokenRefresh ? 'refresh' : 'login'),
      request: authentication,
      params,
      coalesceKey,
      onCommitted: (authResult: AuthenticationResult) => {
        this.authenticated = true
        this.app.emit('login', authResult)
        this.app.emit('authenticated', authResult)
      },
      onFailure: (error: unknown) => this.applyErrorCleanup(error)
    })

    this.app.set('authentication', promise)

    return promise
  }

  /**
   * Log out the current user and remove their token. The generation is
   * advanced before the server call so any in-flight refresh from the old
   * generation can no longer write credentials back; the sensitive cache is
   * cleared after the server acknowledges.
   *
   * @returns The log out result.
   */
  async logout(): Promise<AuthenticationResult | null> {
    this.generationTracker.bump('logout')
    authDebug('logout started; session generation advanced', { generation: this.generation })

    try {
      await Promise.resolve(this.app.get('authentication'))

      const authResult: AuthenticationResult = await this.service.remove(null)

      await this.removeAccessToken()
      await this.reset()

      this.app.emit('logout', authResult)

      return authResult
    } catch (error) {
      return this.handleError(error, 'logout')
    }
  }
}
