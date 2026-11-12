// Package testhttp provides HTTP clients with test-owned connection pools.
package testhttp

import (
	"net/http"
	"sync"
	"testing"
)

var clients sync.Map

// Client returns a reusable client whose transport is owned by this test.
// httptest.Server.Close also closes http.DefaultTransport's idle connections,
// so parallel fixtures must use an independent pool for their requests.
func Client(t *testing.T) *http.Client {
	t.Helper()
	if client, ok := clients.Load(t); ok {
		return client.(*http.Client)
	}
	client := &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	actual, loaded := clients.LoadOrStore(t, client)
	if loaded {
		return actual.(*http.Client)
	}
	t.Cleanup(func() {
		clients.Delete(t)
		client.CloseIdleConnections()
	})
	return client
}
