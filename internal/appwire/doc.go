// Package appwire implements the internal WebSocket transport shared by the
// app client and the daemon. Public message types and constants live in protocol.
// Requests belong to one connection and are never replayed after a disconnect.
// Handlers must honor cancellation and hold policy guards through response writes.
package appwire
