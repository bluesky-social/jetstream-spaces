import {
  type LexiconRecordKey,
  type Main,
  type RecordSchema,
  type Space,
  getMain,
} from '@atproto/lex-schema'

/** The record collections a space type declares. */
export type SpaceCollection<S extends Space> = S['collections'][number]

/** A record schema of a collection the space type `S` declares. */
export type SpaceRecordSchema<S extends Space = Space> = RecordSchema<
  LexiconRecordKey,
  SpaceCollection<S>
>

/**
 * A `collections` filter entry, naming a collection the space type `S`
 * declares: an NSID, whose records are only checked to be `$type`'d objects,
 * or a record schema (bare or namespace form), which always validates and
 * types the records it selects.
 */
export type CollectionFilter<S extends Space = Space> =
  SpaceCollection<S> | Main<SpaceRecordSchema<S>>

/**
 * Resolves a `collections` filter against the space type: the NSIDs for the
 * wire, and the schemas that validate records. Throws a TypeError for a
 * collection the space type does not declare (namespace wildcards included:
 * they name no record type).
 */
export function parseCollectionFilters(
  space: Space,
  filters: readonly CollectionFilter[],
): { nsids: string[]; schemasByNsid: Map<string, RecordSchema> } {
  const nsids: string[] = []
  const schemasByNsid = new Map<string, RecordSchema>()
  const declare = (nsid: string): void => {
    if (!space.collections.includes(nsid as never)) {
      throw new TypeError(
        `jetstream-spaces: ${nsid} is not a collection of ${space.nsid}`,
      )
    }
    if (!nsids.includes(nsid)) nsids.push(nsid)
  }
  for (const f of filters) {
    if (typeof f === 'string') {
      // Registers no schema: never removes one another entry registered.
      declare(f)
      continue
    }
    const schema = getMain(f) as RecordSchema
    declare(schema.$type)
    schemasByNsid.set(schema.$type, schema)
  }
  return { nsids, schemasByNsid }
}

/** Exact match against parsed filter NSIDs; an empty list matches everything. */
export function collectionMatches(
  collection: string,
  filters: readonly string[],
): boolean {
  return filters.length === 0 || filters.includes(collection)
}
