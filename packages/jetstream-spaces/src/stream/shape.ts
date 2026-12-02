import type { RecordSchema, Space } from '@atproto/lex-schema'
import { MalformedError, RecordValidationError } from './errors.js'
import type { EventBatch, WireEvent } from './events.js'
import { type ConvertedEvent, toEvent } from './records.js'

/**
 * Flattens a batch stream into the events a read yields: records converted
 * to atproto data and, for schema filters, validated. A record the schema
 * rejects is yielded with its `validationError`; one that is not valid
 * atproto data, or not a `$type`'d object, has no representation: it is
 * skipped and reported as a {@link RecordValidationError}.
 */
export async function* shape<S extends Space>(
  src: AsyncIterable<EventBatch<WireEvent<S>>>,
  schemasByNsid: ReadonlyMap<string, RecordSchema>,
  onError?: (err: Error) => void,
): AsyncGenerator<ConvertedEvent<S>> {
  for await (const batch of src) {
    for (const e of batch.events) {
      let event: ConvertedEvent<S>
      try {
        event = toEvent(e, schemasByNsid)
      } catch (err) {
        // Only a put's record fails conversion.
        if (!(err instanceof MalformedError) || e.kind !== 'commit') throw err
        onError?.(
          new RecordValidationError({
            did: e.did,
            collection: e.commit.collection,
            rkey: e.commit.rkey,
            seq: e.seq,
            cause: err,
          }),
        )
        continue
      }
      yield event
    }
  }
}
