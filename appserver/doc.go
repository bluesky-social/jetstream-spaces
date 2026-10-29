// Package appserver connects an existing Go app to a space-sync daemon.
// It serves the app's managed-space catalogue and authorization provider,
// verifies signed authority notifications, and forwards them to the private
// daemon. It can also send a hint after the app registers a new space.
//
// # Setup
//
// Supply the app's space store and saved-grant logic through [Backend].
// Construct a [Server] with [New], then mount its routes with
// [Server.RegisterPublic] and [Server.RegisterPrivate]. New does not make
// network requests. The app owns its HTTP listeners, timeouts, and shutdown.
//
// The public routes receive signed callbacks from space authorities. The private
// routes serve the daemon's catalogue and authorization requests. Keep the
// catalogue private through listener or proxy restrictions: it has no built-in
// authentication. The authorization provider requires the shared broker secret.
// Both registration methods return errors for route conflicts. If either fails,
// discard the router and stop startup. Earlier routes can remain registered.
//
// # App responsibilities
//
// The app still owns OAuth login, saved sessions, refresh, logout, and user
// access policy. Publish the notification service in the app's DID document.
// This package does not publish that document or OAuth client metadata.
//
// The app also owns record writes and its projection, the local view of records.
// Consume the daemon's record and lifecycle stream separately. Apply updates,
// save stream progress, recover history, and enforce viewer access in app code.
// This package does not run the daemon, consume its stream, or fetch blobs.
//
// # Authorization and privacy
//
// [Backend.Authorize] obtains a fresh delegation from a current saved grant for
// each request. It must check actual granted scope, managed membership, exclusions,
// and the grant's current consent ID and version. Hold the app's policy guard
// through the response callback so logout cannot race response publication.
// See [Backend.Authorize] for the full callback contract and error handling.
//
// Give the daemon only the fresh proofs in [Authorization]. Keep OAuth access
// tokens, refresh tokens, sessions, and private client keys in the app. Backend
// sync permission does not authorize a browser to read archived records.
//
// Catalogue and authorization errors are returned as sanitized protocol errors.
// Known authorization failures use [ErrSpaceNotManaged], [ErrNoEligibleGrant],
// [ErrInsufficientScope], and [ErrUnavailable]. Server recognizes wrapped
// sentinel errors with errors.Is. Do not log or expose delegation and
// attestation values.
package appserver
