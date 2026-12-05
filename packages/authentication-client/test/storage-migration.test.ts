import assert from 'assert'
import { MemoryStorage } from '../src/storage'
import { GenerationTracker } from '../src/generation'
import {
  CredentialStore,
  DEFAULT_CREDENTIAL_STORAGE_KEY,
  CREDENTIAL_FORMAT,
  CREDENTIAL_FORMAT_VERSION,
  CredentialMigrationResult
} from '../src/credential-store'

const LEGACY_KEY = 'feathers-jwt'
const ENVELOPE_KEY = DEFAULT_CREDENTIAL_STORAGE_KEY

const makeJwt = (payload: Record<string, any>): string => {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url')
  const body = Buffer.from(JSON.stringify(payload)).toString('base64url')

  return `${header}.${body}.signature`
}

interface Harness {
  storage: MemoryStorage
  tracker: GenerationTracker
  store: CredentialStore
  events: Array<[string, any]>
}

const createHarness = (
  options: {
    storage?: MemoryStorage
    validateCredential?: CredentialStore['validateCredential']
    format?: 'auto' | 'v2' | 'legacy'
  } = {}
): Harness => {
  const storage = options.storage || new MemoryStorage()
  const tracker = new GenerationTracker()
  const events: Array<[string, any]> = []
  const store = new CredentialStore(storage, {
    legacyKey: LEGACY_KEY,
    envelopeKey: ENVELOPE_KEY,
    generation: tracker,
    format: options.format,
    validateCredential: options.validateCredential,
    onEvent: (event, payload) => events.push([event, payload])
  })

  return { storage, tracker, store, events }
}

const readEnvelope = async (storage: MemoryStorage) =>
  JSON.parse((await storage.getItem(ENVELOPE_KEY)) as string)

describe('CredentialStore versioned storage and migration', () => {
  it('commits a versioned envelope and mirrors the raw legacy key', async () => {
    const { storage, tracker, store } = createHarness()
    await store.init()

    const result = await store.commit({
      generation: tracker.current,
      credentials: { accessToken: 'tok-1', strategy: 'jwt' },
      source: 'login'
    })

    assert.strictEqual(result.committed, true)
    if (result.committed) {
      assert.strictEqual(result.envelopePersisted, true)
      assert.strictEqual(result.envelope.format, CREDENTIAL_FORMAT)
      assert.strictEqual(result.envelope.version, CREDENTIAL_FORMAT_VERSION)
      assert.strictEqual(result.envelope.generation, 0)
    }

    const envelope = await readEnvelope(storage)
    assert.strictEqual(envelope.credentials.accessToken, 'tok-1')
    assert.strictEqual(envelope.credentials.strategy, 'jwt')
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'tok-1')
    assert.strictEqual(await store.readToken(), 'tok-1')
  })

  it('fences commits from a generation that is no longer current', async () => {
    const { storage, tracker, store } = createHarness()
    await store.init()

    const first = await store.commit({
      generation: 0,
      credentials: { accessToken: 'tok-1' }
    })
    assert.strictEqual(first.committed, true)

    // Logout / revocation advances the generation.
    tracker.bump('logout')

    const stale = await store.commit({
      generation: 0,
      credentials: { accessToken: 'tok-stale' }
    })
    assert.strictEqual(stale.committed, false)
    if (!stale.committed) {
      assert.strictEqual(stale.reason, 'stale-generation')
      assert.strictEqual(stale.currentGeneration, 1)
    }

    // The stale credential never reached either key.
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'tok-1')
    const envelope = await readEnvelope(storage)
    assert.strictEqual(envelope.credentials.accessToken, 'tok-1')

    // A transaction from the current generation commits normally.
    const fresh = await store.commit({
      generation: 1,
      credentials: { accessToken: 'tok-2' },
      source: 'refresh'
    })
    assert.strictEqual(fresh.committed, true)
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'tok-2')
    assert.strictEqual((await readEnvelope(storage)).credentials.accessToken, 'tok-2')
  })

  it('migrates a legacy raw token into the envelope while preserving the old key', async () => {
    const storage = new MemoryStorage()
    await storage.setItem(LEGACY_KEY, 'legacy-opaque-token')
    const { store, events } = createHarness({ storage })

    const result: CredentialMigrationResult = await store.migrate()

    assert.strictEqual(result.status, 'migrated')
    assert.strictEqual(result.activeFormat, 'v2')
    assert.strictEqual(result.migrated, true)
    assert.strictEqual(result.recovered, false)
    assert.ok(events.some(([event]) => event === 'migrated'))

    const envelope = await readEnvelope(storage)
    assert.strictEqual(envelope.format, CREDENTIAL_FORMAT)
    assert.strictEqual(envelope.version, CREDENTIAL_FORMAT_VERSION)
    assert.strictEqual(envelope.credentials.accessToken, 'legacy-opaque-token')

    // Old clients keep reading the raw token from the old key.
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'legacy-opaque-token')
    assert.strictEqual(await store.readToken(), 'legacy-opaque-token')
    assert.strictEqual(store.status, 'migrated')
    assert.strictEqual(store.activeFormat, 'v2')
  })

  it('converts a well-formed JWT legacy token and records claims', async () => {
    const jwt = makeJwt({ sub: 'user-1', exp: Math.floor(Date.now() / 1000) + 3600 })
    const storage = new MemoryStorage()
    await storage.setItem(LEGACY_KEY, jwt)
    const { store } = createHarness({ storage })

    const result = await store.migrate()
    assert.strictEqual(result.status, 'migrated')

    const envelope = await readEnvelope(storage)
    assert.strictEqual(envelope.credentials.accessToken, jwt)
    assert.ok(envelope.credentials.expiresAt && envelope.credentials.expiresAt > Date.now())
  })

  it('adopts an existing valid envelope when new-format data is already present', async () => {
    const storage = new MemoryStorage()
    const envelope = {
      format: CREDENTIAL_FORMAT,
      version: CREDENTIAL_FORMAT_VERSION,
      generation: 7,
      credentials: { accessToken: 'new-format-token' },
      committedAt: 123
    }
    await storage.setItem(ENVELOPE_KEY, JSON.stringify(envelope))
    await storage.setItem(LEGACY_KEY, 'old-mirror-token')

    const { store } = createHarness({ storage })
    const result = await store.migrate()

    assert.strictEqual(result.status, 'migrated')
    assert.strictEqual(result.reason, 'valid-envelope-present')
    assert.strictEqual(result.envelopeGeneration, 7)
    assert.strictEqual(await store.readToken(), 'new-format-token')
  })

  it('recovers a corrupt envelope from a valid legacy credential', async () => {
    const storage = new MemoryStorage()
    await storage.setItem(ENVELOPE_KEY, '{"format":"something-else"}')
    await storage.setItem(LEGACY_KEY, 'legacy-recovery-token')

    const { store } = createHarness({ storage })
    const result = await store.migrate()

    assert.strictEqual(result.status, 'migrated')
    assert.strictEqual(result.recovered, true)
    assert.strictEqual(result.migrated, true)
    assert.strictEqual((await readEnvelope(storage)).credentials.accessToken, 'legacy-recovery-token')
  })

  it('enters explicit degradation when a legacy value is not safely convertible', async () => {
    const storage = new MemoryStorage()
    await storage.setItem(LEGACY_KEY, 'a.b.c')
    const { store, events } = createHarness({ storage })

    const result = await store.migrate()

    assert.strictEqual(result.status, 'degraded')
    assert.strictEqual(result.activeFormat, 'legacy')
    assert.ok(result.degradation)
    assert.match(result.degradation!.reason, /unsafe-legacy-credential/)
    assert.ok(events.some(([event, payload]) => event === 'degraded' && payload.reason))

    // The unsafe legacy data is left untouched and the legacy path keeps working.
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'a.b.c')
    assert.strictEqual(await storage.getItem(ENVELOPE_KEY), undefined)
    assert.strictEqual(await store.readToken(), 'a.b.c')

    // Commits in degraded mode persist only to the legacy key.
    const commit = await store.commit({ generation: 0, credentials: { accessToken: 'still-works' } })
    assert.strictEqual(commit.committed, true)
    if (commit.committed) {
      assert.strictEqual(commit.envelopePersisted, false)
    }
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'still-works')
    assert.strictEqual(await storage.getItem(ENVELOPE_KEY), undefined)
  })

  it('degrades when a custom validator rejects or throws', async () => {
    const rejected = new MemoryStorage()
    await rejected.setItem(LEGACY_KEY, 'opaque')
    const harnessReject = createHarness({ storage: rejected, validateCredential: () => false })
    const resultReject = await harnessReject.store.migrate()
    assert.strictEqual(resultReject.status, 'degraded')
    assert.match(resultReject.degradation!.reason, /custom-validator-rejected/)

    const throwing = new MemoryStorage()
    await throwing.setItem(LEGACY_KEY, 'opaque')
    const harnessThrow = createHarness({
      storage: throwing,
      validateCredential: () => {
        throw new Error('validator boom')
      }
    })
    const resultThrow = await harnessThrow.store.migrate()
    assert.strictEqual(resultThrow.status, 'degraded')
    assert.match(resultThrow.degradation!.reason, /custom-validator-threw/)
  })

  it('degrades when the envelope is corrupt and no legacy credential exists', async () => {
    const storage = new MemoryStorage()
    await storage.setItem(ENVELOPE_KEY, '{broken-json')
    const { store } = createHarness({ storage })

    const result = await store.migrate()
    assert.strictEqual(result.status, 'degraded')
    assert.strictEqual(result.activeFormat, 'legacy')
    assert.match(result.degradation!.reason, /invalid-envelope-without-legacy/)
  })

  it('supports explicit legacy format mode without reading the envelope path', async () => {
    const storage = new MemoryStorage()
    await storage.setItem(ENVELOPE_KEY, JSON.stringify({ junk: true }))
    await storage.setItem(LEGACY_KEY, 'legacy-only')
    const { store } = createHarness({ storage, format: 'legacy' })

    const result = await store.migrate()
    assert.strictEqual(result.status, 'legacy')
    assert.strictEqual(result.activeFormat, 'legacy')
    assert.strictEqual(await store.readToken(), 'legacy-only')

    await store.saveToken('written-legacy')
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'written-legacy')
  })

  it('rolls back to the legacy path at runtime without recreating the client', async () => {
    const storage = new MemoryStorage()
    await storage.setItem(LEGACY_KEY, 'migrated-token')
    const { store } = createHarness({ storage })
    await store.migrate()
    assert.strictEqual(store.activeFormat, 'v2')

    const rollback = await store.rollback('operator-rollback')
    assert.strictEqual(rollback.activeFormat, 'legacy')
    assert.strictEqual(store.status, 'legacy')
    assert.strictEqual(store.lastRollback?.reason, 'operator-rollback')

    // Subsequent writes/read use the legacy key immediately.
    await store.saveToken('after-rollback')
    assert.strictEqual(await storage.getItem(LEGACY_KEY), 'after-rollback')
    assert.strictEqual(await store.readToken(), 'after-rollback')

    // The versioned envelope from the migration is preserved (non-destructive rollback).
    const envelope = await readEnvelope(storage)
    assert.strictEqual(envelope.credentials.accessToken, 'migrated-token')
  })

  it('clears both sensitive keys and reports the removed key names', async () => {
    const { storage, store } = createHarness()
    await store.init()
    await store.commit({ generation: 0, credentials: { accessToken: 'secret' } })

    const result = await store.clear('logout')
    assert.deepStrictEqual(result.keys.sort(), [ENVELOPE_KEY, LEGACY_KEY].sort())
    assert.strictEqual(result.reason, 'logout')
    assert.strictEqual(await storage.getItem(ENVELOPE_KEY), undefined)
    assert.strictEqual(await storage.getItem(LEGACY_KEY), undefined)
    assert.strictEqual(await store.readToken(), null)
  })

  it('never builds storage keys from token material', async () => {
    const { storage, store } = createHarness()
    await store.init()
    const secret = 'tok-with-secret-value-123456'
    await store.commit({ generation: 0, credentials: { accessToken: secret } })

    const keys = Object.keys(storage.store)
    assert.deepStrictEqual(keys.sort(), [ENVELOPE_KEY, LEGACY_KEY].sort())
    assert.ok(!keys.some((key) => key.includes(secret)))
  })

  it('serializes concurrent commits so all writes are ordered through the queue', async () => {
    const { storage, store } = createHarness()
    await store.init()

    await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        store.commit({ generation: 0, credentials: { accessToken: `tok-${index}` } })
      )
    )

    // Every commit used generation 0 (still current); the final stored value
    // is one of the committed tokens and the envelope is always valid.
    const legacy = (await storage.getItem(LEGACY_KEY)) as string
    assert.ok(/^tok-\d+$/.test(legacy))
    const envelope = await readEnvelope(storage)
    assert.strictEqual(envelope.credentials.accessToken, legacy)
  })
})
