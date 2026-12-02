import type { Agent } from '@atproto/lex-client'
import { cidForRecord, eventFromRow } from '../decode-event.js'
import type { DecodedEvent, EventBatch } from '../events.js'
import type { WireRecordCbor } from '../records.js'
import { type RowSelector, decodeBlockFrame } from '../segment/block.js'
import type { PlanEntry } from '../xrpc/plan.js'
import type { RetryPolicy } from '../xrpc/retry.js'
import { blockSource } from './block-source.js'

export interface BackfillPipelineOpts {
  agent: Agent
  entries: PlanEntry[]
  selector: RowSelector
  signal?: AbortSignal | undefined
  outstandingHwmBytes?: number | undefined
  tailHwmBytes?: number | undefined
  blockConcurrency?: number | undefined
  retry?: RetryPolicy | undefined
}

/**
 * Decompresses and decodes each block frame of the plan into one batch per
 * block, selector-filtered, in seq order. `lastCursor` covers the block's
 * in-window rows the selector dropped, so the watermark passes them. Fails
 * fast: a decode error or a propagating DownloadError throws after the clean
 * ascending prefix already yielded.
 */
export async function* backfillBatches(
  opts: BackfillPipelineOpts,
): AsyncGenerator<EventBatch<DecodedEvent<WireRecordCbor>>> {
  for await (const chunk of blockSource(opts)) {
    const { rows, lastSeq } = decodeBlockFrame(chunk.frame, opts.selector)
    if (lastSeq === 0) continue
    yield {
      events: rows.map((row) => eventFromRow(row, cidForRecord)),
      lastCursor: lastSeq,
    }
  }
}
