// Package identitycache configures SSRF-hardened ATProto identity resolution
// backed by Indigo's [identity.CacheDirectory].
//
// Standard LRU eviction on [identity.Directory.Purge] is sufficient without
// custom in-flight lookup fencing: callers only purge after talking to a host
// whose DID document was already resident in the cache, and any racing or
// transient resolution failure is retried by the scheduler backoff loop after
// in-flight requests have settled.
package identitycache
