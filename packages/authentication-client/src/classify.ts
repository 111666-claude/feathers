import { NotAuthenticated } from '@feathersjs/errors'
import { sanitizeMessage } from './security'

/**
 * Stable, machine-readable categories for authentication failures. Callers
 * can branch on these without string-matching messages, and the original
 * Feathers error (with its `name`/`code`) is always preserved as the rejection.
 */
export type AuthErrorCategory =
  | 'missing-token'
  | 'unauthenticated'
  | 'forbidden'
  | 'revoked'
  | 'invalid-response'
  | 'network'
  | 'timeout'
  | 'migration'
  | 'unknown'

export interface AuthErrorClassification {
  category: AuthErrorCategory
  /** Numeric HTTP/Feathers status code when available. */
  code?: number
  /** Original error name (e.g. `NotAuthenticated`). */
  name: string
  /** Whether retrying the same transaction may succeed (network/timeout/5xx). */
  retryable: boolean
  /**
   * Whether the failure invalidates the current credential generation: the
   * cached credential must be purged and older in-flight transactions must
   * not be allowed to commit.
   */
  invalidatesSession: boolean
  /** Sanitized, token-free description suitable for logs and public errors. */
  message: string
}

const NETWORK_ERROR_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ECONNABORTED',
  'EAI_AGAIN',
  'EPIPE',
  'ENOTFOUND',
  'ENETUNREACH',
  'ERR_NETWORK',
  'ERR_CANCELED',
  'ECANCELLED'
])

const TIMEOUT_ERROR_CODES = new Set(['ETIMEDOUT', 'ESOCKETTIMEDOUT', 'ECONNABORTED'])

/**
 * The historical client purge range: 401..407 (NotAuthenticated through
 * NotAcceptable / ProxyAuthenticationRequired). 410 Gone is additionally
 * treated as a revocation signal because a revoked key/token is commonly
 * reported as Gone.
 */
export function isCredentialPurgeCode(code: unknown): boolean {
  const numeric = typeof code === 'number' ? code : Number(code)

  if (!Number.isFinite(numeric)) {
    return false
  }

  return (numeric > 400 && numeric < 408) || numeric === 410
}

function readCode(error: any): { numeric?: number; stringCode?: string } {
  if (!error) {
    return {}
  }

  const candidates = [error.code, error.status, error.statusCode, error.response?.status]

  for (const candidate of candidates) {
    if (typeof candidate === 'number' && Number.isFinite(candidate)) {
      return { numeric: candidate }
    }

    if (typeof candidate === 'string' && candidate.length > 0) {
      if (/^\d{3}$/.test(candidate)) {
        return { numeric: Number(candidate) }
      }

      return { stringCode: candidate }
    }
  }

  return {}
}

/**
 * Classify any rejection from an authentication transaction. The result never
 * contains credentials: the message is run through {@link sanitizeMessage}.
 */
export function classifyAuthError(error: unknown): AuthErrorClassification {
  const err = error as any
  const { numeric, stringCode } = readCode(err)
  const name: string = err?.name || 'Error'
  const message = sanitizeMessage(
    err?.message || (typeof error === 'string' ? error : 'Authentication failed')
  )

  if (err?.authClassification && typeof err.authClassification === 'object') {
    return err.authClassification as AuthErrorClassification
  }

  if (stringCode && TIMEOUT_ERROR_CODES.has(stringCode)) {
    return { category: 'timeout', name, code: numeric, retryable: true, invalidatesSession: false, message }
  }

  if (stringCode && NETWORK_ERROR_CODES.has(stringCode)) {
    const timeout = TIMEOUT_ERROR_CODES.has(stringCode)
    return {
      category: timeout ? 'timeout' : 'network',
      name,
      retryable: true,
      invalidatesSession: false,
      message
    }
  }

  if (numeric !== undefined) {
    if (numeric === 401) {
      return {
        category: 'unauthenticated',
        code: numeric,
        name,
        retryable: false,
        invalidatesSession: true,
        message
      }
    }

    if (numeric === 403) {
      return {
        category: 'forbidden',
        code: numeric,
        name,
        retryable: false,
        invalidatesSession: true,
        message
      }
    }

    if (numeric === 410) {
      return { category: 'revoked', code: numeric, name, retryable: false, invalidatesSession: true, message }
    }

    if (numeric > 400 && numeric < 408) {
      return {
        category: 'unauthenticated',
        code: numeric,
        name,
        retryable: false,
        invalidatesSession: true,
        message
      }
    }

    if (numeric === 408 || numeric === 429 || (numeric >= 500 && numeric < 600)) {
      return { category: 'network', code: numeric, name, retryable: true, invalidatesSession: false, message }
    }

    if (numeric >= 400 && numeric < 500) {
      return {
        category: 'unknown',
        code: numeric,
        name,
        retryable: false,
        invalidatesSession: false,
        message
      }
    }
  }

  // axios-style errors that only carry a response without a status mapping
  if (err?.response) {
    return { category: 'network', code: numeric, name, retryable: true, invalidatesSession: false, message }
  }

  return { category: 'unknown', name, retryable: false, invalidatesSession: false, message }
}

/**
 * Attach a stable {@link AuthErrorClassification} to the original error and
 * return it. The original error (message, name, code, prototype) is preserved
 * so existing `assert.rejects(..., { name, message })` checks keep working.
 */
export function attachClassification<T>(
  error: T,
  classification?: AuthErrorClassification
): T & {
  authClassification: AuthErrorClassification
} {
  if (error === null || typeof error !== 'object') {
    return error as T & { authClassification: AuthErrorClassification }
  }

  const target = error as any
  const resolved = classification || classifyAuthError(error)

  if (!target.authClassification) {
    Object.defineProperty(target, 'authClassification', {
      value: resolved,
      enumerable: true,
      configurable: true,
      writable: true
    })
  }

  return target
}

/** True when an error represents a revoked/invalid session that must be purged. */
export function isSessionInvalidatingError(error: unknown): boolean {
  return classifyAuthError(error).invalidatesSession
}

/**
 * Build the classified `NotAuthenticated` used when a transaction cannot
 * commit because a newer generation (logout/revocation) superseded it. The
 * message is static and never embeds a token.
 */
export function createSupersededError(generation: number): NotAuthenticated & {
  authClassification: AuthErrorClassification
} {
  const error = new NotAuthenticated(
    `Authentication transaction for generation ${generation} was superseded by a newer session generation`
  )

  return attachClassification(error, {
    category: 'unauthenticated',
    code: 401,
    name: 'NotAuthenticated',
    retryable: false,
    invalidatesSession: true,
    message: sanitizeMessage(error.message)
  })
}
