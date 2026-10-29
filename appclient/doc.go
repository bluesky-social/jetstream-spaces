// Package appclient connects an app to a local space-sync daemon over an
// authenticated, reconnecting WebSocket. It opens no HTTP listeners and serves
// no public notification routes. Signed authority notifications go directly to
// the daemon's separate public listener.
//
// Construct a Client with Config{SyncURL, BrokerSecret, Backend}, then run
// Client.Run with the app's lifetime context. SyncURL is the daemon's local
// HTTP(S) root; the transport uses /app and the spacesync.app.v1 subprotocol.
// Plain HTTP is allowed only on local networks. Keep BrokerSecret out of
// browsers and use the same secret on the daemon. Run reconnects automatically;
// requests are not replayed after a disconnect.
//
// Backend.ListManagedSpaces returns a consistent immutable snapshot of unique
// valid space references. The client sorts its own copy, computes a revision,
// and returns bounded pages. A changed snapshot invalidates an older cursor.
// The notification service identity belongs to the daemon, not this catalogue.
//
// Backend.Authorize must use an eligible saved consent and fresh delegation
// proofs for each request. Before remote work, check membership, exclusions and
// actual whole-space read scope, and capture the consent ID and version. After
// remote work, recheck those values under the app's policy guard. Call respond
// while holding that guard and return its error as the final action. The client
// serializes and writes the response before respond returns. Never retain the
// callback or invoke it from a separate goroutine. Backend errors are mapped to
// fixed protocol codes; private backend messages are never sent to the daemon.
//
// After the app saves membership changes, Client.NotifySpaceAvailable can ask
// the daemon to refresh a space. Successful completion means the daemon accepted
// a durable hint, not that it granted membership or finished syncing. When the
// connection is unavailable, callers receive Unavailable and may retry later.
package appclient
