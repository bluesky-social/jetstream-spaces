import type { Main, Space } from '@atproto/lex-schema'
import {
  type DidString,
  type NsidString,
  type RecordKeyString,
  SpaceRef,
} from '@atproto/syntax'

/** A space reference of the space type `S`. */
export type SpaceRefOf<S extends Space> = SpaceRef & {
  readonly spaceType: S['nsid']
}

/**
 * A space type schema, or the generated lexicon namespace exporting it as
 * `main` (e.g. `com.example.board`).
 */
export type SpaceSchema<S extends Space> = Main<S>

/**
 * A space reference the daemon sent, `at://<authority>/space/<type>/<skey>`,
 * split without validation: the daemon is trusted.
 */
export function readSpaceRef(uri: string): SpaceRef {
  const [, , authority, , type, skey] = uri.split('/')
  return new SpaceRef(
    authority as DidString,
    type as NsidString,
    skey as RecordKeyString,
  )
}
