import { zstdDecompressSync } from 'node:zlib'
import { MalformedError } from './errors.js'

// Generous against the segment target size, tight enough to bound a hostile
// frame. Mirrors the server's maxDecodedBlockBytes.
export const MAX_DECODED_BLOCK_BYTES = 1 << 30 // 1 GiB

/**
 * Decompresses one stored zstd frame (an archive block). `maxDecodedBytes`
 * is the zstd-bomb guard: zlib aborts the inflate past it, and a result over
 * it is rejected all the same.
 */
export function decompressBlock(
  frame: Uint8Array,
  maxDecodedBytes = MAX_DECODED_BLOCK_BYTES,
): Uint8Array {
  let out: Buffer
  try {
    out = zstdDecompressSync(frame, { maxOutputLength: maxDecodedBytes })
  } catch (err) {
    if ((err as { code?: string }).code === 'ERR_BUFFER_TOO_LARGE') {
      throw new MalformedError('decompressed block exceeds size cap', {
        cause: err,
      })
    }
    throw new MalformedError('invalid zstd frame', { cause: err })
  }
  if (out.byteLength > maxDecodedBytes) {
    throw new MalformedError('decompressed block exceeds size cap')
  }
  return new Uint8Array(out.buffer, out.byteOffset, out.byteLength)
}
