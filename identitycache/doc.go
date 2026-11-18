// Package identitycache caches account and authority identities for jetstream-spaces.
//
// The default directory uses Indigo's resolver. This package supplies a cache
// because the pinned Indigo cache only removes stored entries on Purge.
// A lookup already in progress can restore stale data afterward. A later caller
// can also join that older lookup instead of resolving again.
//
// Jetstream-spaces refreshes identities before it accepts deletion from a hosting
// endpoint. An account or space authority can move to another host while its
// former host reports deletion. The deletion decision must use the current host
// even when an older identity lookup is still running.
//
// [Directory.Purge] prevents older lookups from restoring the purged entry.
// Later lookups cannot join the invalidated work. Existing callers still receive
// their original result. A DID purge also invalidates pending handle lookups
// because their account identifiers are not yet known. A handle purge blocks
// pending DID lookups from restoring that handle mapping while allowing those
// lookups to cache their DID identities.
//
// [NewCacheDirectory] keeps separate caches for DID identities and handle
// mappings, with the configured capacity applied to each cache. Concurrent
// lookups for the same identifier share pending work and receive its result
// directly. Cache eviction therefore does not make a completed lookup fail for
// waiting callers. Cancellation and deadline errors are not cached.
package identitycache
