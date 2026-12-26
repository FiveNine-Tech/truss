const UNKNOWN_ERROR = 'Unknown error'

export function formatErrorMessage(error: unknown): string {
  if (error instanceof Error) {
    try {
      const message: unknown = error.message
      if (typeof message === 'string') return message
    } catch {
      // Fall through to the fixed safe text.
    }
    return UNKNOWN_ERROR
  }
  if (typeof error === 'string') return error
  if (error === null || (typeof error !== 'object' && typeof error !== 'function')) {
    try {
      const text = String(error)
      if (typeof text === 'string') return text
    } catch {
      // Fall through to the fixed safe text.
    }
  }
  return UNKNOWN_ERROR
}

export function safeError(error: unknown): Error {
  if (error instanceof Error) {
    try {
      if (typeof error.message === 'string') return error
    } catch {
      // Fall through to a wrapper with fixed safe text.
    }
  }
  return new Error(formatErrorMessage(error))
}
