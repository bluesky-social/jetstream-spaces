package jetstreamspaces

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPublicOriginNormalization(t *testing.T) {
	t.Parallel()

	for _, origin := range []string{"https://sync.example.com", "https://Sync.Example.com/", "https://Sync.Example.com:443/"} {
		t.Run(origin, func(t *testing.T) {
			m, err := New(Options{PublicOrigin: origin, PublicJetstreamURL: "https://jetstream.example", App: testAppCaller{root: "http://127.0.0.1:1"}, Authorization: fixtureAuthorization(), DataDir: t.TempDir()})
			require.NoError(t, err)
			t.Cleanup(func() { _ = m.Close() })
			require.Equal(t, "https://sync.example.com", m.notification.origin)
			require.Equal(t, m.notification.origin, m.opts.PublicOrigin)
		})
	}
}

func TestPublicOriginRejectsInvalidOrigins(t *testing.T) {
	t.Parallel()

	for _, origin := range []string{"", "http://sync.example.com", "https://sync.example.com:8443", "https://sync.example.com:80", "https://user@sync.example.com", "https://sync.example.com/path", "https://sync.example.com/?query=value", "https://sync.example.com/#fragment", "https://127.0.0.1", "https://[::1]", "https://localhost", "https://bad_host.example", "https://-bad.example", "https://sync..example", "sync.example.com"} {
		t.Run(origin, func(t *testing.T) {
			m, err := New(Options{PublicOrigin: origin, PublicJetstreamURL: "https://jetstream.example", App: testAppCaller{root: "http://127.0.0.1:1"}, Authorization: fixtureAuthorization(), DataDir: t.TempDir(), AllowLoopback: true})
			if err == nil {
				_ = m.Close()
				t.Fatal("invalid public origin accepted, even with loopback upstreams allowed")
			}
		})
	}
}

func TestPublicRoutesBeforeAppConnectionAndListenerIsolation(t *testing.T) {
	t.Parallel()

	m, err := New(Options{PublicOrigin: "https://sync.example.com", PublicJetstreamURL: "https://jetstream.example", BrokerSecret: appBrokerTestSecret, Authorization: fixtureAuthorization(), DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	public := http.NewServeMux()
	for _, route := range m.PublicRoutes() {
		public.Handle(route.Pattern, route.Handler)
	}
	for _, scenario := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/.well-known/did.json", http.StatusNotFound},
		{http.MethodHead, "/.well-known/did.json", http.StatusNotFound},
		{http.MethodPost, "/.well-known/did.json", http.StatusNotFound},
		{http.MethodPost, "/xrpc/com.atproto.space.confirmRegistration", http.StatusUnsupportedMediaType},
		{http.MethodPost, "/xrpc/com.atproto.space.notifySpaceUpdate", http.StatusUnsupportedMediaType},
		{http.MethodGet, "/unknown", http.StatusNotFound},
		{http.MethodGet, "/xrpc/network.bsky.jetstream.spaces.getStatus", http.StatusNotFound},
		{http.MethodGet, "/xrpc/network.bsky.jetstream.subscribeEvents", http.StatusNotFound},
		{http.MethodGet, "/xrpc/network.bsky.spacesync.connectApp", http.StatusNotFound},
	} {
		response := httptest.NewRecorder()
		public.ServeHTTP(response, httptest.NewRequest(scenario.method, scenario.path, nil))
		if response.Code != scenario.status {
			t.Errorf("public %s %s status=%d, want %d", scenario.method, scenario.path, response.Code, scenario.status)
		}
	}
	private := http.NewServeMux()
	for _, route := range m.Routes() {
		private.Handle(route.Pattern, route.Handler)
	}
	response := httptest.NewRecorder()
	private.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/app", nil))
	if response.Code != http.StatusUnauthorized {
		t.Errorf("private listener does not protect app control: %d", response.Code)
	}
	response = httptest.NewRecorder()
	public.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/app", nil))
	if response.Code != http.StatusNotFound {
		t.Errorf("public listener exposes app control: %d", response.Code)
	}
	response = httptest.NewRecorder()
	private.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/.well-known/did.json", nil))
	if response.Code != http.StatusNotFound {
		t.Errorf("private listener serves a DID document: %d", response.Code)
	}
}

func TestLoopbackPublicOriginRequiresLoopbackOptIn(t *testing.T) {
	t.Parallel()

	for _, origin := range []string{"http://localhost:4300", "http://LocalHost:04300/"} {
		t.Run(origin, func(t *testing.T) {
			if _, err := newNotificationConfig(origin, false); err == nil {
				t.Fatal("loopback public origin accepted without opt-in")
			}
			m, err := New(Options{PublicOrigin: origin, PublicJetstreamURL: "https://jetstream.example", App: testAppCaller{root: "http://127.0.0.1:1"}, Authorization: fixtureAuthorization(), DataDir: t.TempDir(), AllowLoopback: true})
			require.NoError(t, err)
			t.Cleanup(func() { _ = m.Close() })
			require.Equal(t, "http://localhost:4300", m.notification.origin)
			require.Equal(t, m.notification.origin, m.opts.PublicOrigin)
		})
	}
	for _, origin := range []string{"http://localhost", "http://localhost:", "http://localhost:0", "http://localhost:70000", "http://localhost:4300/path", "http://localhost:4300?query", "http://localhost:4300#fragment", "http://user@localhost:4300", "http://127.0.0.1:4300", "http://[::1]:4300", "http://sync.example.com:4300"} {
		if _, err := newNotificationConfig(origin, true); err == nil {
			t.Errorf("%s accepted as a loopback public origin", origin)
		}
	}
}
