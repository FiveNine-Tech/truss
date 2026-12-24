import type { RpcErrorBody, RpcErrorCode } from '@truss/protocol'

export class TrussRpcError extends Error {
  readonly code: RpcErrorCode
  readonly data?: unknown

  constructor(code: RpcErrorCode, message: string, data?: unknown) {
    super(message)
    this.name = 'TrussRpcError'
    this.code = code
    this.data = data
  }

  toBody(): RpcErrorBody {
    return {
      code: this.code,
      message: this.message,
      ...(this.data !== undefined ? { data: this.data } : {})
    }
  }
}

export function toRpcErrorBody(error: unknown): RpcErrorBody {
  if (error instanceof TrussRpcError) {
    return error.toBody()
  }
  if (error instanceof Error) {
    return { code: 'INTERNAL_ERROR', message: error.message }
  }
  return { code: 'INTERNAL_ERROR', message: String(error) }
}
