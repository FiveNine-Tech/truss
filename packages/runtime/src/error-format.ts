const UNKNOWN_ERROR = 'Unknown error'

export function formatErrorMessage(error: unknown): string {
  try {
    if (error instanceof Error) {
      const message: unknown = error.message
      if (typeof message === 'string') return message
      return UNKNOWN_ERROR
    }
    if (typeof error === 'string') return error
    if (error !== null && (typeof error === 'object' || typeof error === 'function')) {
      return UNKNOWN_ERROR
    }
    const text = String(error)
    return typeof text === 'string' ? text : UNKNOWN_ERROR
  } catch {
    return UNKNOWN_ERROR
  }
}

export function safeError(error: unknown): Error {
  try {
    if (error instanceof Error && typeof error.message === 'string') return error
  } catch {
    // Fall through to a wrapper with fixed safe text.
  }
  return new Error(formatErrorMessage(error))
}
