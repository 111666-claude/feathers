/* eslint-disable @typescript-eslint/no-explicit-any */
import assert from 'assert'
import { feathers, Application } from '@feathersjs/feathers'
import { NotAuthenticated } from '@feathersjs/errors'
import { setDebug } from '@feathersjs/commons'
import client from '../src'
import { MemoryStorage } from '../src/storage'
import { DEFAULT_CREDENTIAL_STORAGE_KEY } from '../src/credential-store'
import { AuthenticationClient } from '../src/core'

const LEGACY_KEY = 'feathers-jwt'
const ENVELOPE_KEY = DEFAULT_CREDENTIAL_STORAGE_KEY

interface Deferred<T> {
  promise: Promise<T>
  resolve: (value: T) => void
  reject: (error: unknown) => void
}

const deferred = <T>(): Deferred<T> => {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })

  return { promise, resolve, reject }
}

const waitFor = async (predicate: () => boolean, timeoutMs = 3000): Promise<void> => {
  const started = Date.now()

  while (!predicate()) {
    if (Date.now() - started > timeoutMs) {
      throw new Error('waitFor timed out waiting for condition')
    }

    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

interface AuthHarness {
  app: Application
  auth: AuthenticationClient
  storage: MemoryStorage
  createCalls: number
  gate: Deferred<any> | null
  setCreate: (fn: (data: any) => any) => void
}

const createHarness = (
  options: {
    seedLegacyToken?: string
    degradedValidator?: (token: string) => boolean | Promise<boolean>
    onStorageDegraded?: (info: any) => void
  } = {}
): AuthHarness => {
  const storage = new MemoryStorage()

  if (options.seedLegacyToken) {
    storage.store[LEGACY_KEY] = options.seedLegacyToken
  }

  const app = feathers()
  app.configure(
    client({
      storage,
      validateCredential: options.degradedValidator,
      onStorageDegraded: options.onStorageDegraded
    })
  )

  const harness: AuthHarness = {
    app,
    auth: app.authentication,
    storage,
    createCalls: 0,
    gate: null,
    setCreate(fn) {
      const service: any = {
        async create(data: any) {
          harness.createCalls += 1

          return fn(data)
        },
        async remove(): Promise<{ id: null }> {
          return { id: null }
        }
      }

      app.use('/authentication', service)
    }
  }

  // Default controllable authentication service.
  harness.setCreate((data) => {
    if (harness.gate) {
      return harness.gate.promise
    }

    return {
      accessToken: data.accessToken || 'access-token',
      data,
      user: { id: 1, email: 'test@example.com' },
      authentication: { strategy: data.strategy || 'jwt', payload: { sub: 1 } }
    }
  })

  app.use('dummy', {
    async find(params: any) {
      return params
    }
  })

  return harness
}

describe('generation-aware authentication transactions (client)', () => {
  it('coalesces concurrent refreshes of the same token into one service call and commit', async () => {
    const harness = createHarness({ seedLegacyToken: 'same-token' })
    harness.gate = deferred<any>()
    await harness.auth.whenReady()

    const first = harness.auth.reAuthenticate(true)
    const second = harness.auth.reAuthenticate(true)

    await waitFor(() => harness.createCalls === 1)
    assert.strictEqual(harness.auth.transactions.pendingCount >= 1, true)

    harness.gate.resolve({
      accessToken: 'same-token',
      authentication: { strategy: 'jwt', payload: {} },
      user: { id: 1 }
    })

    const [r1, r2] = await Promise.all([first, second])

    assert.strictEqual(harness.createCalls, 1, 'authentication service must be called once')
    assert.strictEqual(r1.accessToken, 'same-token')
    assert.strictEqual(r2, r1, 'concurrent callers share the transaction result')
    assert.strictEqual(harness.auth.transactions.pendingCount, 0)
  })

  it('coalesces concurrent direct JWT authenticate calls as well', async () => {
    const harness = createHarness()
    harness.gate = deferred<any>()

    const p1 = harness.auth.authenticate({ strategy: 'jwt', accessToken: 'direct-token' })
    const p2 = harness.auth.authenticate({ strategy: 'jwt', accessToken: 'direct-token' })

    await waitFor(() => harness.createCalls === 1)
    harness.gate.resolve({ accessToken: 'direct-token', authentication: { strategy: 'jwt' } })

    const results = await Promise.all([p1, p2])
    assert.strictEqual(harness.createCalls, 1)
    assert.strictEqual(results[0], results[1])
  })

  it('prevents an in-flight refresh from writing a rotated token back after logout', async () => {
    const harness = createHarness({ seedLegacyToken: 'old-token' })
    const refreshGate = deferred<any>()
    harness.setCreate(() => refreshGate.promise)
    await harness.auth.whenReady()

    assert.strictEqual(await harness.auth.getAccessToken(), 'old-token')

    // A refresh is in flight against the server.
    const refreshPromise = harness.auth.reAuthenticate(true)
    await waitFor(() => harness.createCalls === 1)

    // Logout advances the generation synchronously and then drains the
    // pending authentication promise.
    const logoutPromise = harness.app.logout()
    await waitFor(() => harness.auth.generationValue === 1)

    // The stale refresh now returns a (rotated) credential.
    refreshGate.resolve({
      accessToken: 'rotated-after-logout',
      authentication: { strategy: 'jwt', payload: {} },
      user: { id: 2 }
    })

    const [refreshOutcome, logoutOutcome] = await Promise.allSettled([refreshPromise, logoutPromise])

    assert.strictEqual(refreshOutcome.status, 'rejected', 'stale transaction must not publish')
    assert.strictEqual(logoutOutcome.status, 'fulfilled', 'logout settles after cleanup')

    if (refreshOutcome.status === 'rejected') {
      const error = refreshOutcome.reason as any
      assert.strictEqual(error.name, 'NotAuthenticated')
      assert.strictEqual(error.authClassification?.category, 'unauthenticated')
      assert.strictEqual(error.authClassification?.invalidatesSession, true)
      assert.ok(!String(error.message).includes('rotated-after-logout'))
    }

    // Neither storage key may hold the old or rotated credential.
    assert.strictEqual(await harness.storage.getItem(LEGACY_KEY), undefined)
    assert.strictEqual(await harness.storage.getItem(ENVELOPE_KEY), undefined)
    assert.ok(
      !JSON.stringify(harness.storage.store).includes('rotated-after-logout'),
      'rotated token must never be written to the cache'
    )
    assert.ok(!JSON.stringify(harness.storage.store).includes('old-token'))

    assert.strictEqual(await harness.auth.getAccessToken(), null)
    assert.strictEqual(harness.app.get('authentication'), null)
    assert.strictEqual(harness.auth.authenticated, false)
  })

  it('logout increments the generation and clears both sensitive cache keys', async () => {
    const harness = createHarness()
    await harness.auth.authenticate({ strategy: 'testing' })

    assert.strictEqual(harness.auth.generationValue, 0, 'login does not advance the generation')
    assert.strictEqual(harness.auth.generation, 0)
    assert.strictEqual(await harness.storage.getItem(LEGACY_KEY), 'access-token')
    assert.ok(await harness.storage.getItem(ENVELOPE_KEY))

    const logoutResult = await harness.auth.logout()
    assert.deepStrictEqual(logoutResult, { id: null })

    assert.strictEqual(harness.auth.generation, 1)
    assert.strictEqual(harness.auth.generationValue, 1)
    assert.strictEqual(await harness.storage.getItem(LEGACY_KEY), undefined)
    assert.strictEqual(await harness.storage.getItem(ENVELOPE_KEY), undefined)
    assert.strictEqual(harness.app.get('authentication'), null)
  })

  it('preserves a classifiable 401 refresh failure and purges credentials + generation', async () => {
    const harness = createHarness({ seedLegacyToken: 'expired-token' })
    harness.setCreate(() => Promise.reject(new NotAuthenticated('Invalid login')))
    await harness.auth.whenReady()

    await assert.rejects(() => harness.auth.reAuthenticate(), {
      name: 'NotAuthenticated',
      code: 401,
      message: 'Invalid login'
    })

    assert.strictEqual(await harness.storage.getItem(LEGACY_KEY), undefined)
    assert.strictEqual(await harness.storage.getItem(ENVELOPE_KEY), undefined)
    assert.ok(harness.auth.generationValue >= 1)
    assert.strictEqual(harness.app.get('authentication'), null)
  })

  it('keeps the cached token for retryable network failures while resetting state', async () => {
    const harness = createHarness({ seedLegacyToken: 'still-valid-token' })
    const networkError = Object.assign(new Error('Network Error'), { code: 'ECONNREFUSED' })
    harness.setCreate(() => Promise.reject(networkError))
    await harness.auth.whenReady()

    let caught: any
    try {
      await harness.auth.reAuthenticate()
      assert.fail('should reject')
    } catch (error) {
      caught = error
    }

    assert.strictEqual(caught.message, 'Network Error', 'original error is preserved')
    assert.strictEqual(caught.authClassification?.category, 'network')
    assert.strictEqual(caught.authClassification?.retryable, true)
    assert.strictEqual(caught.authClassification?.invalidatesSession, false)

    // The token is retained because the failure is transport-level.
    assert.strictEqual(await harness.storage.getItem(LEGACY_KEY), 'still-valid-token')
    assert.strictEqual(harness.app.get('authentication'), null)
  })

  it('applies refreshed identity and permission changes to subsequent requests', async () => {
    const harness = createHarness({ seedLegacyToken: 'jwt-token' })
    let role = 'user'
    harness.setCreate(() =>
      Promise.resolve({
        accessToken: 'jwt-token',
        user: { id: 7, role },
        authentication: { strategy: 'jwt', payload: { sub: 7, role } }
      })
    )
    await harness.auth.whenReady()

    await harness.auth.reAuthenticate()
    let found = await harness.app.service('dummy').find()
    assert.strictEqual(found.user.role, 'user')

    // Server-side permission change followed by a forced refresh.
    role = 'admin'
    await harness.auth.reAuthenticate(true)

    found = await harness.app.service('dummy').find()
    assert.strictEqual(found.user.role, 'admin', 'new permissions must reach later operations')
    assert.strictEqual(found.authentication.payload.role, 'admin')
  })

  it('continues normal login in explicit degraded storage mode and notifies via callback/event', async () => {
    const degradedInfos: any[] = []
    const harness = createHarness({
      seedLegacyToken: 'a.b.c', // malformed JWT-shaped legacy value -> unsafe conversion
      onStorageDegraded: (info) => degradedInfos.push(info)
    })

    await harness.auth.whenReady()
    assert.strictEqual(harness.auth.storageStatus, 'degraded')
    assert.strictEqual(harness.auth.storageFormatActive, 'legacy')
    assert.strictEqual(degradedInfos.length, 1)
    assert.match(degradedInfos[0].reason, /unsafe-legacy-credential/)

    const degradedEvents: any[] = []
    harness.app.on('auth-storage-degraded', (info) => degradedEvents.push(info))
    // A second explicit migration re-emits the degradation.
    await harness.auth.migrateStorage()
    assert.ok(degradedEvents.length >= 1)

    // Normal login still works through the legacy path.
    const result = await harness.auth.authenticate({ strategy: 'local', email: 'a@b.c', password: 'pw' })
    assert.strictEqual(result.accessToken, 'access-token')
    assert.strictEqual(await harness.storage.getItem(LEGACY_KEY), 'access-token')
    assert.strictEqual(harness.auth.storageFormatActive, 'legacy')

    const found = await harness.app.service('dummy').find()
    assert.strictEqual(found.accessToken, 'access-token')
    assert.deepStrictEqual(found.user, { id: 1, email: 'test@example.com' })
  })

  it('runtime rollback switches the default path without restarting the client', async () => {
    const harness = createHarness({ seedLegacyToken: 'legacy-before-rollback' })
    await harness.auth.whenReady()
    assert.strictEqual(harness.auth.storageFormatActive, 'v2')

    await harness.auth.rollbackStorage('tests')
    assert.strictEqual(harness.auth.storageFormatActive, 'legacy')

    const result = await harness.auth.authenticate({ strategy: 'testing' })
    assert.strictEqual(result.accessToken, 'access-token')
    assert.strictEqual(await harness.storage.getItem(LEGACY_KEY), 'access-token')
    // The client keeps functioning on the old key with no reconstruction.
    assert.strictEqual(await harness.auth.getAccessToken(), 'access-token')
  })

  it('never writes credential material into ordinary debug logs', async () => {
    const logs: any[][] = []
    setDebug((name: string) => (...args: any[]) => {
      if (name === '@feathersjs/authentication-client') {
        logs.push(args)
      }
    })

    try {
      const harness = createHarness()
      harness.setCreate(() =>
        Promise.resolve({
          accessToken: 'log-secret-token-xyz-abc',
          user: { id: 1 },
          authentication: { strategy: 'testing' }
        })
      )

      await harness.auth.authenticate({ strategy: 'testing' })
      await harness.auth.logout().catch((): void => undefined)

      const serialized = JSON.stringify(logs)
      assert.ok(!serialized.includes('log-secret-token-xyz-abc'), 'debug logs must not contain tokens')
    } finally {
      setDebug(() => (): void => undefined)
    }
  })

  it('keeps OAuth location-hash error classification free of token leakage', async () => {
    const auth = createHarness().auth
    const location = { hash: 'x=1&error=Token%20revoked' } as Location

    await assert.rejects(() => auth.getFromLocation(location), {
      name: 'OauthError',
      message: 'Token revoked'
    })
    assert.strictEqual(location.hash as string, 'x=1')
  })
})
