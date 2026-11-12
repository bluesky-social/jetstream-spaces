package spacesync

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bluesky-social/indigo/atproto/identity"
)

func TestPublicOriginNormalization(t *testing.T) {
	t.Parallel()

	for _, origin := range []string{"https://sync.example.com", "https://Sync.Example.com/", "https://Sync.Example.com:443/"} {
		t.Run(origin, func(t *testing.T) {
			m, err := New(Options{PublicOrigin: origin, PublicJetstreamURL: "https://jetstream.example", App: testAppCaller{root: "http://127.0.0.1:1"}, Authorization: fixtureAuthorization(), DataDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			mux := http.NewServeMux()
			for _, route := range m.PublicRoutes() {
				mux.Handle(route.Pattern, route.Handler)
			}
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/.well-known/did.json", nil))
			if response.Code != http.StatusOK {
				t.Fatalf("document status = %d: %s", response.Code, response.Body.String())
			}
			var document identity.DIDDocument
			if err := json.Unmarshal(response.Body.Bytes(), &document); err != nil {
				t.Fatal(err)
			}
			resolved := identity.ParseIdentity(&document)
			endpoint, ok := resolved.Services["space-sync"]
			if document.DID.String() != "did:web:sync.example.com" || !ok || endpoint.Type != "AtprotoSpaceService" || endpoint.URL != "https://sync.example.com" {
				t.Fatalf("unexpected resolved identity: %+v", resolved)
			}
			if len(document.Service) != 1 || document.Service[0].ID != "did:web:sync.example.com#space-sync" {
				t.Fatalf("unexpected service identity: %+v", document.Service)
			}
		})
	}
}

func TestPublicOriginRejectsUnresolvableOrigins(t *testing.T) {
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

func TestPublicIdentityBeforeAppConnectionAndListenerIsolation(t *testing.T) {
	t.Parallel()

	m, err := New(Options{PublicOrigin: "https://sync.example.com", PublicJetstreamURL: "https://jetstream.example", BrokerSecret: appBrokerTestSecret, Authorization: fixtureAuthorization(), DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	public := http.NewServeMux()
	for _, route := range m.PublicRoutes() {
		public.Handle(route.Pattern, route.Handler)
	}
	server := httptest.NewServer(public)
	defer server.Close()
	for _, host := range []string{"sync.example.com", "attacker.example"} {
		request, err := http.NewRequest(http.MethodGet, server.URL+"/.well-known/did.json", nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Host = host
		request.Header.Set("Forwarded", "host=attacker.example;proto=http")
		request.Header.Set("X-Forwarded-Host", "attacker.example")
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var document identity.DIDDocument
		err = json.NewDecoder(response.Body).Decode(&document)
		_ = response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK || document.DID.String() != "did:web:sync.example.com" || len(document.Service) != 1 || document.Service[0].ServiceEndpoint != "https://sync.example.com" {
			t.Fatalf("unstarted identity depends on request host: status=%d document=%+v err=%v", response.StatusCode, document, err)
		}
	}
	for _, scenario := range []struct {
		method, path string
		status       int
	}{
		{http.MethodPost, "/.well-known/did.json", http.StatusMethodNotAllowed},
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
		t.Errorf("private listener exposes identity: %d", response.Code)
	}
}

func TestLoopbackPublicOriginRequiresLoopbackOptIn(t *testing.T) {
	t.Parallel()

	for _, origin := range []string{"http://localhost:4300", "http://LocalHost:04300/"} {
		t.Run(origin, func(t *testing.T) {
			if _, err := newNotificationIdentity(origin, false); err == nil {
				t.Fatal("loopback public origin accepted without opt-in")
			}
			m, err := New(Options{PublicOrigin: origin, PublicJetstreamURL: "https://jetstream.example", App: testAppCaller{root: "http://127.0.0.1:1"}, Authorization: fixtureAuthorization(), DataDir: t.TempDir(), AllowLoopback: true})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close() })
			mux := http.NewServeMux()
			for _, route := range m.PublicRoutes() {
				mux.Handle(route.Pattern, route.Handler)
			}
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/.well-known/did.json", nil))
			var document identity.DIDDocument
			if err := json.Unmarshal(response.Body.Bytes(), &document); err != nil {
				t.Fatal(err)
			}
			endpoint, ok := identity.ParseIdentity(&document).Services["space-sync"]
			if document.DID.String() != "did:web:localhost%3A4300" || !ok || endpoint.URL != "http://localhost:4300" ||
				len(document.Service) != 1 || document.Service[0].ID != "did:web:localhost%3A4300#space-sync" {
				t.Fatalf("unexpected loopback identity: %s", response.Body.String())
			}
		})
	}
	for _, origin := range []string{"http://localhost", "http://localhost:", "http://localhost:0", "http://localhost:70000", "http://localhost:4300/path", "http://localhost:4300?query", "http://localhost:4300#fragment", "http://user@localhost:4300", "http://127.0.0.1:4300", "http://[::1]:4300", "http://sync.example.com:4300"} {
		if _, err := newNotificationIdentity(origin, true); err == nil {
			t.Errorf("%s accepted as a loopback public origin", origin)
		}
	}
}
