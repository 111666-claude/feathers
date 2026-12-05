import { createDebug } from '@feathersjs/commons'

/**
 * Debug logger for the authentication client. It is a no-op unless the
 * `DEBUG` environment variable (or `setDebug`) enables this namespace, so
 * credentials are never written to ordinary logs. Every payload passed to
 * `authDebug` should first go through {@link redactObject}.
 */
export const authDebug = createDebug('@feathersjs/authentication-client')

/** Replacement used for every sensitive value that must not leave the client. */
export const REDACTED = '[redacted]'

/**
 * Keys (case-insensitive, matching whole-ish name fragments) that always hold
 * sensitive material. Cache keys themselves are fixed option strings and are
 * never derived from token values.
 */
const SENSITIVE_KEY_PATTERN =
  /(?:^|[_-])(?:access[-_]?)?tokens?$|refresh[-_]?token|secret|password|passwd|authorization|cookie|credentials?|api[-_]?key|private[-_]?key|session[-_]?id/i

/** A compact JWT shape: three base64url segments separated by dots. */
const JWT_SHAPE = /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/

/** Full JWTs embedded in free text (e.g. an error message). */
const JWT_IN_TEXT = /eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g

/** `Bearer <token>` / `JWT <token>` authorization fragments in free text. */
const SCHEME_IN_TEXT = /((?:Bearer|JWT|Token)\s+)([A-Za-z0-9._~+/-]+)/gi

/** Values that are structurally tokens even when the key name is neutral. */
const BEARER_VALUE = /^(?:Bearer|JWT)\s+[A-Za-z0-9._~+/-]+$/i

/**
 * Returns `true` when `value` has the three-segment JWT shape. This is a
 * structural check only; cryptographic verification stays the server's job
 * (the client never holds the signing secret).
 */
export function isJwtLike(value: unknown): value is string {
  return typeof value === 'string' && JWT_SHAPE.test(value)
}

/**
 * Decode the payload segment of a JWT without verifying its signature.
 * Returns `null` when the value is not a JWT or its payload is not a JSON
 * object. Safe in both Node and the browser.
 */
export function decodeJwtPayload(token: string): Record<string, any> | null {
  if (!isJwtLike(token)) {
    return null
  }

  const segment = token.split('.')[1]

  try {
    const base64 = segment.replace(/-/g, '+').replace(/_/g, '/')
    const padded = base64.padEnd(base64.length + ((4 - (base64.length % 4)) % 4), '=')
    let json: string

    if (typeof atob === 'function') {
      json = decodeURIComponent(
        atob(padded)
          .split('')
          .map((c) => '%' + ('00' + c.charCodeAt(0).toString(16)).slice(-2))
          .join('')
      )
    } else if (typeof Buffer !== 'undefined') {
      json = Buffer.from(padded, 'base64').toString('utf8')
    } else {
      return null
    }

    const payload = JSON.parse(json)

    if (payload === null || typeof payload !== 'object' || Array.isArray(payload)) {
      return null
    }

    return payload as Record<string, any>
  } catch {
    return null
  }
}

/**
 * Validate the *shape* of a credential before it is converted into the
 * versioned storage format. Opaque tokens (for example the `'testing'` token
 * used by the in-memory test service) are accepted; only malformed JWT-shaped
 * values and obviously unsafe strings are rejected.
 *
 * Returns parsed JWT claims when the token is a well-formed JWT.
 */
export function inspectCredentialToken(token: unknown): {
  ok: boolean
  reason?: string
  claims?: Record<string, any>
  expiresAt?: number | null
  issuedAt?: number | null
} {
  if (typeof token !== 'string' || token.length === 0) {
    return { ok: false, reason: 'empty-token' }
  }

  if (token.length > 32 * 1024) {
    return { ok: false, reason: 'token-too-long' }
  }

  if (/[\u0000-\u001f\u007f]/.test(token) || /\s/.test(token)) {
    return { ok: false, reason: 'token-contains-whitespace-or-control-chars' }
  }

  if (isJwtLike(token)) {
    const claims = decodeJwtPayload(token)

    if (claims === null) {
      return { ok: false, reason: 'malformed-jwt-payload' }
    }

    const expiresAt = typeof claims.exp === 'number' ? claims.exp * 1000 : null
    const issuedAt = typeof claims.iat === 'number' ? claims.iat * 1000 : null

    return { ok: true, claims, expiresAt, issuedAt }
  }

  return { ok: true }
}

/**
 * Redact a single sensitive value for logging or public errors. Tokens are
 * never partially exposed.
 */
export function maskSecret(value: unknown): string {
  if (value === null || value === undefined || value === '') {
    return ''
  }

  return REDACTED
}

/**
 * Remove credentials from a free-text message (for example an error message
 * that accidentally embeds an `Authorization` header or a JWT).
 */
export function sanitizeMessage(message: unknown): string {
  if (message === null || message === undefined) {
    return ''
  }

  return String(message).replace(SCHEME_IN_TEXT, `$1${REDACTED}`).replace(JWT_IN_TEXT, REDACTED)
}

function isSensitiveKey(key: string | undefined): boolean {
  return !!key && SENSITIVE_KEY_PATTERN.test(key)
}

/**
 * Redact one value given its property name. Sensitive keys are always
 * redacted; string values that themselves look like tokens or bearer headers
 * are redacted regardless of the key name.
 */
export function redactValue(key: string | undefined, value: unknown): unknown {
  if (isSensitiveKey(key)) {
    return value === null || value === undefined || value === '' ? value : REDACTED
  }

  if (typeof value === 'string') {
    if (BEARER_VALUE.test(value) || isJwtLike(value) || JWT_IN_TEXT.test(value)) {
      return REDACTED
    }

    if (SCHEME_IN_TEXT.test(value) || JWT_IN_TEXT.test(value)) {
      return sanitizeMessage(value)
    }
  }

  return value
}

/**
 * Deeply clone a value with every sensitive field redacted. Used before
 * debug logging so that ordinary log output can never contain tokens.
 * Errors keep their `name`/`code` but their message is sanitized.
 */
export function redactObject<T>(input: T, seen: WeakMap<object, unknown> = new WeakMap()): T {
  if (input === null || typeof input !== 'object') {
    return redactValue(undefined, input) as T
  }

  if (seen.has(input as object)) {
    return seen.get(input as object) as T
  }

  if (input instanceof Error) {
    const redacted = new Error(sanitizeMessage(input.message)) as any

    redacted.name = input.name
    if ((input as any).code !== undefined) {
      redacted.code = (input as any).code
    }

    seen.set(input as object, redacted)
    return redacted as T
  }

  if (Array.isArray(input)) {
    const out: unknown[] = []
    seen.set(input as object, out)
    input.forEach((item) => out.push(redactObject(item, seen)))
    return out as T
  }

  const out: Record<string, unknown> = {}
  seen.set(input as object, out)

  for (const [key, value] of Object.entries(input as Record<string, unknown>)) {
    if (value !== null && typeof value === 'object') {
      out[key] = redactObject(value, seen)
    } else {
      out[key] = redactValue(key, value)
    }
  }

  return out as T
}
