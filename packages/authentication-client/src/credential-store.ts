import { FeathersError } from '@feathersjs/errors'
import { Storage } from './storage'
import { GenerationTracker } from './generation'
import { attachClassification } from './classify'
import { authDebug, inspectCredentialToken, redactObject, sanitizeMessage } from './security'

/** Marker stored inside the versioned credential envelope. */
export const CREDENTIAL_FORMAT = 'feathers.authentication.credentials'

/** Version of the envelope format produced by this client. */
export const CREDENTIAL_FORMAT_VERSION = 1

/**
 * New-format key. The legacy raw-token key (the configurable `storageKey`,
 * default `'feathers-jwt'`) keeps holding the bare access token so that old
 * clients and the existing storage contract keep working side by side.
 */
export const DEFAULT_CREDENTIAL_STORAGE_KEY = 'feathers-auth'

/** Safe key alphabet: fixed option keys and constants only — never token-derived. */
const SAFE_KEY = /^[A-Za-z0-9][A-Za-z0-9_:.-]{0,127}$/

export interface StoredCredentials {
  /** The bearer access token. Never used to build a storage key. */
  accessToken: string
  /** Strategy that produced the credential, when known. */
  strategy?: string
  /** JWT `iat` in epoch milliseconds, when the token is a parseable JWT. */
  issuedAt?: number | null
  /** JWT `exp` in epoch milliseconds, when the token is a parseable JWT. */
  expiresAt?: number | null
}

export interface CredentialEnvelope {
  format: typeof CREDENTIAL_FORMAT
  version: number
  /** Generation of the client session that committed this envelope. */
  generation: number
  credentials: StoredCredentials
  /** Epoch milliseconds when the envelope was committed. */
  committedAt: number
}

export type CredentialStorageStatus = 'pending' | 'empty' | 'migrated' | 'legacy' | 'degraded'

export type CredentialFormatMode = 'auto' | 'v2' | 'legacy'

export interface StorageDegradationInfo {
  /** Machine-readable reason the safe migration path could not be used. */
  reason: string
  /** Epoch milliseconds of the degradation decision. */
  at: number
  /** Sanitized, token-free message from the underlying failure, if any. */
  message: string
  /** Original error name, if any. */
  name?: string
}

export interface CredentialMigrationResult {
  status: CredentialStorageStatus
  /** The storage path the client actually uses for reads and writes. */
  activeFormat: 'v2' | 'legacy'
  /** Machine-readable transition reason. */
  reason: string
  /** Whether a legacy record was converted and committed to the new format. */
  migrated: boolean
  /** Whether a corrupt new-format envelope was rebuilt from the legacy key. */
  recovered: boolean
  /** The new-format key (non-sensitive). */
  envelopeKey: string
  /** The legacy raw-token key (non-sensitive). */
  legacyKey: string
  at: number
  /** Present when `status === 'degraded'`. */
  degradation?: StorageDegradationInfo
  /** Generation recorded in a valid envelope, when one was found. */
  envelopeGeneration?: number
}

export interface CommitCredentialsInput {
  /** Generation captured by the transaction. */
  generation: number
  credentials: StoredCredentials
  /** Origin of the commit for diagnostics (`login`/`refresh`/`set`/`migration`). */
  source?: string
  /** Correlation id of the transaction, used in redacted debug logs only. */
  transactionId?: string | number
}

export type CommitResult =
  | {
      committed: true
      generation: number
      envelope: CredentialEnvelope
      /** Whether the new-format envelope was persisted (false in legacy/degraded mode). */
      envelopePersisted: boolean
    }
  | {
      committed: false
      reason: 'stale-generation' | 'generation-changed-during-commit'
      generation: number
      currentGeneration: number
    }

export interface ClearCredentialsResult {
  cleared: true
  reason: string
  at: number
  keys: string[]
}

export interface CredentialStoreOptions {
  /** Legacy key holding the raw access token (defaults to `options.storageKey`). */
  legacyKey: string
  /** New versioned-envelope key. */
  envelopeKey?: string
  /** Format selection. `auto` migrates lazily; `legacy` never uses the envelope. */
  format?: CredentialFormatMode
  generation: GenerationTracker
  now?: () => number
  /**
   * Optional asynchronous validator for a token before it is converted into
   * the new format. Returning `false` (or throwing) makes migration take the
   * explicit degradation path instead of guessing.
   */
  validateCredential?: (
    accessToken: string,
    context: { source: 'legacy' | 'envelope' | 'commit' }
  ) => boolean | Promise<boolean>
  /** Observability hook for storage lifecycle events (payloads are redacted). */
  onEvent?: (event: CredentialStoreEvent, payload: any) => void
}

export type CredentialStoreEvent = 'migrated' | 'degraded' | 'rollback' | 'committed' | 'cleared'

/**
 * Thrown internally when a credential record cannot be safely parsed or
 * verified. It is always caught by the migration pass and turned into an
 * explicit degradation result rather than crashing authentication.
 */
export class CredentialStorageError extends FeathersError {
  constructor(message: string, data?: any) {
    super(message, 'CredentialStorageError', 500, 'credential-storage-error', data)
  }
}

function safeKey(key: string): string {
  if (typeof key !== 'string' || !SAFE_KEY.test(key)) {
    // Keys are developer-configured constants; refuse anything that could
    // accidentally embed credential material or break the storage contract.
    throw new CredentialStorageError(`Invalid credential storage key: ${JSON.stringify(key)}`)
  }

  return key
}

/**
 * Generation-aware, versioned credential storage.
 *
 * Responsibilities:
 *  - read the legacy raw-token key (`feathers-jwt`) and the new envelope key
 *    (`feathers-auth`), supporting old and new data/clients at the same time;
 *  - convert legacy records only after structural (and optional custom)
 *    validation, persisting the envelope and reading it back before switching
 *    the active path;
 *  - degrade explicitly to the legacy path when conversion is unsafe;
 *  - serialize every check/write/remove section through one queue so a
 *    logout (generation bump + clear) cannot race a commit;
 *  - fence commits with the generation: a transaction from an older
 *    generation never writes, and a generation change mid-write is rolled
 *    back immediately.
 */
export class CredentialStore {
  readonly storage: Storage
  readonly legacyKey: string
  readonly envelopeKey: string

  private readonly generation: GenerationTracker
  private readonly format: CredentialFormatMode
  private readonly now: () => number
  private readonly validateCredential?: CredentialStoreOptions['validateCredential']
  private readonly onEvent?: CredentialStoreOptions['onEvent']

  private queueTail: Promise<void> = Promise.resolve()
  private readyPromise: Promise<CredentialMigrationResult> | null = null
  private activeFormatValue: 'v2' | 'legacy'
  private statusValue: CredentialStorageStatus = 'pending'
  private cachedEnvelope: CredentialEnvelope | null = null
  private degradationInfo: StorageDegradationInfo | null = null
  private rollbackInfo: { reason: string; at: number } | null = null

  constructor(storage: Storage, options: CredentialStoreOptions) {
    this.storage = storage
    this.legacyKey = safeKey(options.legacyKey)
    this.envelopeKey = safeKey(options.envelopeKey || DEFAULT_CREDENTIAL_STORAGE_KEY)
    this.generation = options.generation
    this.format = options.format || 'auto'
    this.now = options.now || (() => Date.now())
    this.validateCredential = options.validateCredential
    this.onEvent = options.onEvent

    this.activeFormatValue = this.format === 'legacy' ? 'legacy' : 'v2'
  }

  /** The path currently used for reads and writes. Switchable at runtime. */
  get activeFormat(): 'v2' | 'legacy' {
    return this.activeFormatValue
  }

  /** Explicit migration status (`pending` until the first pass completes). */
  get status(): CredentialStorageStatus {
    return this.statusValue
  }

  /** Non-sensitive degradation details, when the store is in degraded mode. */
  get degradation(): StorageDegradationInfo | null {
    return this.degradationInfo
  }

  /** The last runtime rollback marker, if any. */
  get lastRollback(): { reason: string; at: number } | null {
    return this.rollbackInfo
  }

  /**
   * Run the initial migration pass. Idempotent: concurrent callers share the
   * same promise. All public operations either await this or are ordered
   * behind its queued task.
   */
  init(): Promise<CredentialMigrationResult> {
    if (!this.readyPromise) {
      this.readyPromise = this.runMigrationPass('initial-migration')
    }

    return this.readyPromise
  }

  /**
   * Run a fresh migration pass (for example after a runtime rollback or to
   * pick up legacy data written by an older client). Always serialized.
   */
  migrate(reason = 'explicit-migration'): Promise<CredentialMigrationResult> {
    this.readyPromise = this.runMigrationPass(reason)

    return this.readyPromise
  }

  /**
   * Switch the default path back to the legacy key at runtime. This is an
   * in-memory state change: it takes effect immediately and never requires a
   * restart. The envelope on disk is preserved so a later {@link migrate} can
   * adopt it again.
   */
  rollback(reason = 'runtime-rollback'): Promise<CredentialMigrationResult> {
    return this.enqueue(async () => {
      this.activeFormatValue = 'legacy'
      this.statusValue = 'legacy'
      this.rollbackInfo = { reason, at: this.now() }

      const result = this.result('legacy', { reason })
      this.emit('rollback', result)
      authDebug('credential storage rolled back to legacy path', { reason })

      return result
    })
  }

  /**
   * Read the current raw access token from the active path, falling back
   * across formats so old/new data remain readable during coexistence.
   */
  async readToken(): Promise<string | null> {
    await this.init()

    if (this.activeFormatValue === 'v2') {
      // The in-memory envelope is the authoritative cache for credentials this
      // client itself committed or migrated; `clear` drops it.
      if (this.cachedEnvelope?.credentials?.accessToken) {
        return this.cachedEnvelope.credentials.accessToken
      }

      const envelope = await this.readValidEnvelope()

      if (envelope?.credentials?.accessToken) {
        this.cachedEnvelope = envelope

        return envelope.credentials.accessToken
      }
    }

    const legacyRaw = await this.readKeySafe(this.legacyKey)
    const token = this.extractToken(legacyRaw)

    return token || null
  }

  /**
   * Persist credentials through a generation-fenced transaction commit.
   * In `v2` mode the versioned envelope is written and read back; the raw
   * legacy key is always mirrored so old clients keep working. In `legacy`
   * or degraded mode only the legacy key is written.
   */
  async commit(input: CommitCredentialsInput): Promise<CommitResult> {
    return this.enqueue(async () => {
      const { generation, credentials, source = 'commit', transactionId } = input

      if (!credentials || typeof credentials.accessToken !== 'string' || !credentials.accessToken) {
        throw new CredentialStorageError('Refusing to commit empty credentials')
      }

      const validation = await this.validateToken(credentials.accessToken, { source: 'commit' })

      if (!validation.ok) {
        throw new CredentialStorageError(
          `Refusing to commit credentials that fail validation: ${validation.reason}`
        )
      }

      // Authoritative generation check inside the serialized critical section.
      if (!this.generation.isCurrent(generation)) {
        authDebug('commit rejected: stale generation', {
          transactionId,
          generation,
          current: this.generation.current,
          source
        })

        return {
          committed: false,
          reason: 'stale-generation',
          generation,
          currentGeneration: this.generation.current
        }
      }

      const useEnvelope = this.activeFormatValue === 'v2' && this.format !== 'legacy'
      const envelope = this.buildEnvelope(generation, credentials, validation)

      if (useEnvelope) {
        await this.writeKey(this.envelopeKey, JSON.stringify(envelope))

        // Mirror the bare token to the legacy key for old clients.
        await this.writeKey(this.legacyKey, credentials.accessToken)

        // Complete validation + commit verification before the new path is
        // considered durable.
        const readback = await this.readKeySafe(this.envelopeKey)
        const verified = this.parseEnvelope(readback)

        if (!verified || verified.credentials.accessToken !== credentials.accessToken) {
          throw new CredentialStorageError('Credential envelope failed read-back verification')
        }

        // A logout/revocation may have advanced the generation while the
        // awaited writes were in flight. Undo the writes so the old
        // generation can never leave credentials in the cache.
        if (!this.generation.isCurrent(generation)) {
          await this.removeKeyBestEffort(this.envelopeKey)
          await this.removeKeyBestEffort(this.legacyKey)

          return {
            committed: false,
            reason: 'generation-changed-during-commit',
            generation,
            currentGeneration: this.generation.current
          }
        }

        this.cachedEnvelope = verified
      } else {
        await this.writeKey(this.legacyKey, credentials.accessToken)

        if (!this.generation.isCurrent(generation)) {
          await this.removeKeyBestEffort(this.legacyKey)

          return {
            committed: false,
            reason: 'generation-changed-during-commit',
            generation,
            currentGeneration: this.generation.current
          }
        }
      }

      this.emit('committed', {
        source,
        generation,
        transactionId,
        format: useEnvelope ? 'v2' : 'legacy',
        envelopeKey: this.envelopeKey,
        legacyKey: this.legacyKey
      })

      authDebug(
        'credentials committed',
        redactObject({ source, generation, transactionId, format: useEnvelope ? 'v2' : 'legacy' })
      )

      return {
        committed: true,
        generation,
        envelope,
        envelopePersisted: useEnvelope
      }
    })
  }

  /**
   * Low-level token setter used by the public `setAccessToken` primitive.
   * Commits against the current generation through the same guarded path.
   */
  async saveToken(accessToken: string, meta: { source?: string } = {}): Promise<CommitResult> {
    await this.init()

    return this.commit({
      generation: this.generation.current,
      credentials: { accessToken },
      source: meta.source || 'set-access-token'
    })
  }

  /**
   * Remove every sensitive cache entry managed by this client (new envelope
   * and legacy raw key). Non-sensitive control state is not stored in these
   * keys. Serialized with commits so a clear can never interleave with a
   * partially written credential.
   */
  async clear(reason = 'clear'): Promise<ClearCredentialsResult> {
    return this.enqueue(async () => {
      const keys = [this.envelopeKey, this.legacyKey]

      for (const key of keys) {
        await this.removeKeyBestEffort(key)
      }

      this.cachedEnvelope = null
      this.emit('cleared', { reason, keys })
      authDebug('sensitive credential cache cleared', { reason, keys })

      return { cleared: true, reason, at: this.now(), keys }
    })
  }

  // ---------------------------------------------------------------------------
  // Migration
  // ---------------------------------------------------------------------------

  private async runMigrationPass(reason: string): Promise<CredentialMigrationResult> {
    return this.enqueue(async () => {
      authDebug('credential migration pass', { reason })

      try {
        if (this.format === 'legacy') {
          this.activeFormatValue = 'legacy'
          this.statusValue = 'legacy'

          return this.result('legacy', { reason: 'configured-legacy-format' })
        }

        // 1. A valid new-format envelope already exists: adopt it.
        const existingEnvelope = await this.readValidEnvelope()

        if (existingEnvelope) {
          this.cachedEnvelope = existingEnvelope
          this.activeFormatValue = 'v2'
          this.statusValue = 'migrated'
          this.degradationInfo = null

          const result = this.result('migrated', {
            reason: 'valid-envelope-present',
            envelopeGeneration: existingEnvelope.generation
          })

          this.emit('migrated', result)
          authDebug('using existing credential envelope', {
            envelopeGeneration: existingEnvelope.generation
          })

          return result
        }

        // 2. Inspect the legacy raw-token key (old storage format / old client).
        const envelopeRaw = await this.readKeySafe(this.envelopeKey)
        const legacyRaw = await this.readKeySafe(this.legacyKey)
        const legacyToken = this.extractToken(legacyRaw)

        if (legacyToken) {
          const validation = await this.validateToken(legacyToken, { source: 'legacy' })

          if (validation.ok) {
            const envelope = this.buildEnvelope(
              this.generation.current,
              { accessToken: legacyToken },
              validation
            )

            // Validate + commit the new format, then read it back before the
            // default path is switched to the envelope.
            await this.writeKey(this.envelopeKey, JSON.stringify(envelope))

            const readback = await this.readKeySafe(this.envelopeKey)
            const verified = this.parseEnvelope(readback)

            if (verified && verified.credentials.accessToken === legacyToken) {
              this.cachedEnvelope = verified
              this.activeFormatValue = 'v2'
              this.statusValue = 'migrated'
              this.degradationInfo = null

              const recovered = envelopeRaw !== null && envelopeRaw !== undefined && envelopeRaw !== ''
              const result = this.result('migrated', {
                reason: recovered ? 'corrupt-envelope-recovered-from-legacy' : 'legacy-key-converted',
                migrated: true,
                recovered,
                envelopeGeneration: verified.generation
              })

              this.emit('migrated', result)
              authDebug('legacy credential converted to versioned envelope', { recovered })

              return result
            }

            throw new CredentialStorageError('Migration envelope failed read-back verification')
          }

          return this.degrade(
            `unsafe-legacy-credential:${validation.reason}`,
            new CredentialStorageError(`Legacy credential cannot be safely converted (${validation.reason})`)
          )
        }

        // 3. New-format data exists but is unusable and there is no legacy
        //    credential to recover from: explicit degradation.
        if (envelopeRaw !== null && envelopeRaw !== undefined && envelopeRaw !== '') {
          return this.degrade('invalid-envelope-without-legacy-credential')
        }

        // 4. Nothing stored yet: the next authenticated commit establishes
        //    the new format.
        this.activeFormatValue = 'v2'
        this.statusValue = 'empty'

        return this.result('empty', { reason: 'no-stored-credentials' })
      } catch (error) {
        attachClassification(error)

        return this.degrade(
          `migration-failed:${(error as any)?.authClassification?.category || 'unknown'}`,
          error
        )
      }
    })
  }

  private degrade(reason: string, cause?: unknown): CredentialMigrationResult {
    this.activeFormatValue = 'legacy'
    this.statusValue = 'degraded'

    const info: StorageDegradationInfo = {
      reason,
      at: this.now(),
      message: sanitizeMessage((cause as any)?.message || reason),
      name: (cause as any)?.name || 'CredentialStorageError'
    }

    this.degradationInfo = info

    const result = this.result('degraded', { reason, degradation: info })
    this.emit('degraded', result)
    authDebug('credential storage degraded to legacy path', redactObject(info))

    return result
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  private enqueue<T>(task: () => Promise<T> | T): Promise<T> {
    const run = this.queueTail.then(() => task())
    this.queueTail = run.then(
      (): void => undefined,
      (): void => undefined
    )

    return run
  }

  private emit(event: CredentialStoreEvent, payload: any): void {
    if (!this.onEvent) {
      return
    }

    try {
      this.onEvent(event, payload)
    } catch (error) {
      authDebug('storage event listener failed', redactObject({ event, error }))
    }
  }

  private result(
    status: CredentialStorageStatus,
    extra: Partial<CredentialMigrationResult> = {}
  ): CredentialMigrationResult {
    return {
      status,
      activeFormat: this.activeFormatValue,
      reason: '',
      migrated: false,
      recovered: false,
      envelopeKey: this.envelopeKey,
      legacyKey: this.legacyKey,
      at: this.now(),
      ...extra
    }
  }

  private buildEnvelope(
    generation: number,
    credentials: StoredCredentials,
    validation?: ReturnType<typeof inspectCredentialToken>
  ): CredentialEnvelope {
    return {
      format: CREDENTIAL_FORMAT,
      version: CREDENTIAL_FORMAT_VERSION,
      generation,
      credentials: {
        accessToken: credentials.accessToken,
        strategy: credentials.strategy,
        issuedAt: credentials.issuedAt ?? validation?.issuedAt ?? null,
        expiresAt: credentials.expiresAt ?? validation?.expiresAt ?? null
      },
      committedAt: this.now()
    }
  }

  private async validateToken(
    token: string,
    context: { source: 'legacy' | 'envelope' | 'commit' }
  ): Promise<ReturnType<typeof inspectCredentialToken>> {
    const shape = inspectCredentialToken(token)

    if (!shape.ok) {
      return shape
    }

    if (this.validateCredential) {
      try {
        const allowed = await this.validateCredential(token, context)

        if (allowed !== true) {
          return { ok: false, reason: 'custom-validator-rejected' }
        }
      } catch (error) {
        return { ok: false, reason: 'custom-validator-threw' }
      }
    }

    return shape
  }

  private parseEnvelope(raw: unknown): CredentialEnvelope | null {
    if (raw === null || raw === undefined || raw === '') {
      return null
    }

    let value: any = raw

    if (typeof raw === 'string') {
      try {
        value = JSON.parse(raw)
      } catch {
        return null
      }
    }

    if (value === null || typeof value !== 'object' || Array.isArray(value)) {
      return null
    }

    if (value.format !== CREDENTIAL_FORMAT || value.version !== CREDENTIAL_FORMAT_VERSION) {
      return null
    }

    const credentials = value.credentials

    if (!credentials || typeof credentials !== 'object') {
      return null
    }

    if (typeof credentials.accessToken !== 'string' || credentials.accessToken.length === 0) {
      return null
    }

    return value as CredentialEnvelope
  }

  private async readValidEnvelope(): Promise<CredentialEnvelope | null> {
    const raw = await this.readKeySafe(this.envelopeKey)
    const envelope = this.parseEnvelope(raw)

    if (!envelope) {
      return null
    }

    const validation = await this.validateToken(envelope.credentials.accessToken, { source: 'envelope' })

    if (!validation.ok) {
      authDebug('existing envelope failed validation', { reason: validation.reason })

      return null
    }

    return envelope
  }

  /**
   * Extract a raw token from a legacy storage value. Old clients stored the
   * bare token string; tolerant readers also accept an object carrying an
   * `accessToken` (e.g. a custom storage that serialized an auth result).
   */
  private extractToken(raw: unknown): string | null {
    if (typeof raw === 'string') {
      const trimmed = raw.trim()

      if (trimmed === '') {
        return null
      }

      // A JSON envelope/object at the legacy key is not the old raw format;
      // try to pull an accessToken out of it before giving up.
      if (trimmed.startsWith('{')) {
        try {
          const parsed = JSON.parse(trimmed)

          if (parsed && typeof parsed === 'object' && typeof parsed.accessToken === 'string') {
            return parsed.accessToken
          }
        } catch {
          // Fall through: treat the whole string as an opaque token.
        }
      }

      return raw
    }

    if (raw && typeof raw === 'object' && typeof (raw as any).accessToken === 'string') {
      return (raw as any).accessToken
    }

    return null
  }

  private async readKey(key: string): Promise<unknown> {
    return this.storage.getItem(key)
  }

  private async readKeySafe(key: string): Promise<unknown> {
    try {
      return await this.readKey(key)
    } catch (error) {
      authDebug('storage read failed', redactObject({ key, error }))

      return undefined
    }
  }

  private async writeKey(key: string, value: string): Promise<void> {
    if (typeof this.storage.setItem !== 'function') {
      throw new CredentialStorageError('Storage does not support setItem')
    }

    await this.storage.setItem(key, value)
  }

  private async removeKeyBestEffort(key: string): Promise<void> {
    try {
      if (typeof this.storage.removeItem === 'function') {
        await this.storage.removeItem(key)
      } else if (typeof this.storage.setItem === 'function') {
        await this.storage.setItem(key, null)
      }
    } catch (error) {
      authDebug('storage remove failed', redactObject({ key, error }))
    }
  }
}
