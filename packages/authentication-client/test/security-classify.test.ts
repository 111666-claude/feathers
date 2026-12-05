import assert from 'assert'
import { NotAuthenticated, Forbidden } from '@feathersjs/errors'
import { GenerationTracker } from '../src/generation'
import { classifyAuthError, attachClassification, isSessionInvalidatingError } from '../src/classify'
import {
  redactObject,
  redactValue,
  sanitizeMessage,
  isJwtLike,
  decodeJwtPayload,
  inspectCredentialToken,
  maskSecret,
  REDACTED
} from '../src/security'

const makeJwt = (payload: Record<string, any>): string => {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url')
  const body = Buffer.from(JSON.stringify(payload)).toString('base64url')

  return `${header}.${body}.signature`
}

describe('authentication security primitives', () => {
  describe('token inspection and JWT decoding', () => {
    it('accepts opaque tokens (including the legacy test token shape)', () => {
      const result = inspectCredentialToken('testing')

      assert.strictEqual(result.ok, true)
      assert.strictEqual(result.claims, undefined)
      assert.strictEqual(isJwtLike('testing'), false)
    })

    it('decodes a well-formed JWT payload and extracts exp/iat', () => {
      const jwt = makeJwt({ sub: 'user-42', exp: 1_900_000_000, iat: 1_899_999_000 })
      const claims = decodeJwtPayload(jwt)

      assert.ok(claims)
      assert.strictEqual(claims!.sub, 'user-42')
      assert.strictEqual(isJwtLike(jwt), true)

      const inspected = inspectCredentialToken(jwt)
      assert.strictEqual(inspected.ok, true)
      assert.strictEqual(inspected.expiresAt, 1_900_000_000_000)
      assert.strictEqual(inspected.issuedAt, 1_899_999_000_000)
    })

    it('rejects JWT-shaped values whose payload is not JSON', () => {
      assert.strictEqual(decodeJwtPayload('a.b.c'), null)
      assert.strictEqual(inspectCredentialToken('a.b.c').ok, false)
      assert.strictEqual(inspectCredentialToken('a.b.c').reason, 'malformed-jwt-payload')
    })

    it('rejects empty, oversized and whitespace-containing tokens', () => {
      assert.strictEqual(inspectCredentialToken('').ok, false)
      assert.strictEqual(inspectCredentialToken('token with space').ok, false)
      assert.strictEqual(inspectCredentialToken('x'.repeat(32 * 1024 + 1)).ok, false)
    })
  })

  describe('redaction', () => {
    it('masks secrets without exposing any fragment', () => {
      assert.strictEqual(maskSecret('super-secret'), REDACTED)
      assert.strictEqual(maskSecret(''), '')
      assert.strictEqual(maskSecret(null), '')
    })

    it('redacts sensitive keys regardless of value', () => {
      assert.strictEqual(redactValue('accessToken', 'abc'), REDACTED)
      assert.strictEqual(redactValue('refreshToken', 'abc'), REDACTED)
      assert.strictEqual(redactValue('password', 'p@ss'), REDACTED)
      assert.strictEqual(redactValue('Authorization', 'Bearer x'), REDACTED)
      assert.strictEqual(redactValue('storageKey', 'feathers-jwt'), 'feathers-jwt')
    })

    it('redacts JWT-shaped and bearer values under neutral keys', () => {
      const jwt = makeJwt({ sub: 'u' })

      assert.strictEqual(redactValue('note', jwt), REDACTED)
      assert.strictEqual(redactValue('note', `Bearer ${jwt}`), REDACTED)
    })

    it('sanitizes tokens embedded in error messages', () => {
      const jwt = makeJwt({ sub: 'u' })
      const message = sanitizeMessage(`rejected Bearer ${jwt} for request`)

      assert.ok(!message.includes(jwt))
      assert.ok(message.includes(REDACTED))
      assert.strictEqual(sanitizeMessage('plain message'), 'plain message')
    })

    it('deep-redacts authentication result objects for logs', () => {
      const jwt = makeJwt({ sub: 'u' })
      const authResult = {
        accessToken: jwt,
        user: { id: 1, email: 'a@example.com' },
        authentication: { strategy: 'jwt', accessToken: jwt, payload: { sub: 1 } },
        nested: { authorization: `Bearer ${jwt}` }
      }
      const redacted = redactObject(authResult) as any
      const serialized = JSON.stringify(redacted)

      assert.ok(!serialized.includes(jwt), 'JWT must not survive redaction')
      assert.strictEqual(redacted.accessToken, REDACTED)
      assert.strictEqual(redacted.authentication.accessToken, REDACTED)
      assert.strictEqual(redacted.nested.authorization, REDACTED)
      // Non-secret identity data may remain.
      assert.strictEqual(redacted.user.email, 'a@example.com')
    })

    it('redacts Error messages while preserving name/code', () => {
      const jwt = makeJwt({ sub: 'u' })
      const error = new NotAuthenticated(`bad token ${jwt}`)
      const redacted = redactObject(error) as any

      assert.strictEqual(redacted.name, 'NotAuthenticated')
      assert.strictEqual(redacted.code, 401)
      assert.ok(!redacted.message.includes(jwt))
    })
  })

  describe('classifyAuthError', () => {
    it('classifies 401 as unauthenticated and session-invalidating', () => {
      const classification = classifyAuthError(new NotAuthenticated('Invalid login'))

      assert.strictEqual(classification.category, 'unauthenticated')
      assert.strictEqual(classification.code, 401)
      assert.strictEqual(classification.name, 'NotAuthenticated')
      assert.strictEqual(classification.invalidatesSession, true)
      assert.strictEqual(classification.retryable, false)
      assert.strictEqual(isSessionInvalidatingError(new NotAuthenticated('x')), true)
    })

    it('classifies 403 as forbidden and 410 as revoked', () => {
      assert.strictEqual(classifyAuthError(new Forbidden('no')).category, 'forbidden')

      const gone = Object.assign(new Error('key revoked'), { name: 'Gone', code: 410 })
      const classification = classifyAuthError(gone)
      assert.strictEqual(classification.category, 'revoked')
      assert.strictEqual(classification.invalidatesSession, true)
    })

    it('classifies transport failures as retryable network/timeout without invalidating', () => {
      const refused = Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })
      const network = classifyAuthError(refused)
      assert.strictEqual(network.category, 'network')
      assert.strictEqual(network.retryable, true)
      assert.strictEqual(network.invalidatesSession, false)

      const timedOut = Object.assign(new Error('timeout'), { code: 'ETIMEDOUT' })
      assert.strictEqual(classifyAuthError(timedOut).category, 'timeout')
      assert.strictEqual(classifyAuthError(timedOut).retryable, true)
    })

    it('classifies plain errors as unknown and preserves them as rejections', async () => {
      const error = new Error('Did not work')
      const classification = classifyAuthError(error)
      assert.strictEqual(classification.category, 'unknown')
      assert.strictEqual(classification.invalidatesSession, false)

      attachClassification(error)
      assert.ok((error as any).authClassification)
      await assert.rejects(Promise.reject(error), { message: 'Did not work' })
    })

    it('never leaks token material through the classification message', () => {
      const jwt = makeJwt({ sub: 'u' })
      const classification = classifyAuthError(new NotAuthenticated(`token ${jwt} invalid`))

      assert.ok(!classification.message.includes(jwt))
    })
  })

  describe('GenerationTracker', () => {
    it('starts at zero and only accepts the current generation', () => {
      const tracker = new GenerationTracker()
      assert.strictEqual(tracker.current, 0)
      assert.strictEqual(tracker.isCurrent(0), true)
      assert.strictEqual(tracker.isCurrent(1), false)
    })

    it('bumps monotonically, notifies listeners with a reason and supports unsubscribe', () => {
      const tracker = new GenerationTracker()
      const events: Array<[number, string]> = []
      const unsubscribe = tracker.onChange((generation, reason) => events.push([generation, reason]))

      assert.strictEqual(tracker.bump('logout'), 1)
      assert.strictEqual(tracker.bump('revoked'), 2)
      assert.deepStrictEqual(events, [
        [1, 'logout'],
        [2, 'revoked']
      ])

      unsubscribe()
      tracker.bump('later')
      assert.strictEqual(events.length, 2)
      assert.strictEqual(tracker.isCurrent(2), false)
      assert.strictEqual(tracker.isCurrent(3), true)
    })
  })
})
