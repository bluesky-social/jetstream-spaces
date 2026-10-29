package appserver_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/appserver"
)

const owner = "did:web:authority.example"
const service = "did:web:app.example#space-sync"
const broker = "test-broker"
const cataloguePath = "/xrpc/network.bsky.spacesync.listManagedSpaces"
const authorizationPath = "/xrpc/network.bsky.spacesync.getAuthorization"
const writePath = "/xrpc/com.atproto.space.notifyWrite"
const deletedPath = "/xrpc/com.atproto.space.notifySpaceDeleted"
const availablePath = "/xrpc/network.bsky.spacesync.notifySpaceAvailable"

var refA = syntax.NewSpaceRef(owner, "com.example.board", "a")
var refB = syntax.NewSpaceRef(owner, "com.example.board", "b")

type memoryCatalogue struct {
	managed    []syntax.SpaceRef
	known      map[syntax.SpaceRef]bool
	listError  error
	knownError error
	knownCalls int
}

func (c *memoryCatalogue) ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error) {
	return c.managed, c.listError
}

func (c *memoryCatalogue) IsKnownSpace(_ context.Context, ref syntax.SpaceRef) (bool, error) {
	c.knownCalls++
	return c.known[ref], c.knownError
}

type memoryBackend struct {
	*memoryCatalogue
	authorize func(context.Context, appserver.AuthorizationRequest, func(appserver.Authorization) error) error
}

func (b *memoryBackend) Authorize(ctx context.Context, input appserver.AuthorizationRequest, respond func(appserver.Authorization) error) error {
	if b.authorize != nil {
		return b.authorize(ctx, input, respond)
	}
	return appserver.ErrNoEligibleGrant
}

func config(c *memoryCatalogue) appserver.Config {
	return appserver.Config{
		SyncURL: "http://127.0.0.1:3002", NotificationService: service, BrokerSecret: broker,
		Backend: &memoryBackend{memoryCatalogue: c}, Directory: identity.NewMockDirectory(),
	}
}

func server(t *testing.T, cfg appserver.Config) *appserver.Server {
	t.Helper()
	s, err := appserver.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func private(s *appserver.Server) *http.ServeMux {
	mux := http.NewServeMux()
	if err := s.RegisterPrivate(mux); err != nil {
		panic(err)
	}
	return mux
}

func public(s *appserver.Server) *http.ServeMux {
	mux := http.NewServeMux()
	if err := s.RegisterPublic(mux); err != nil {
		panic(err)
	}
	return mux
}

func TestRegistrationRejectsNilRouter(t *testing.T) {
	s := server(t, config(&memoryCatalogue{}))
	for _, tc := range []struct {
		name     string
		register func(*http.ServeMux) error
	}{
		{"RegisterPublic", s.RegisterPublic},
		{"RegisterPrivate", s.RegisterPrivate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.register(nil)
			if err == nil {
				t.Fatal("nil router accepted")
			}
			for _, hint := range []string{tc.name, "nil", "http.NewServeMux"} {
				if !strings.Contains(err.Error(), hint) {
					t.Fatalf("nil-router error lacks actionable hint %q: %v", hint, err)
				}
			}
			if strings.Contains(err.Error(), "conflict") {
				t.Fatalf("nil router diagnosed as a route conflict: %v", err)
			}
		})
	}
}

func TestSuppliedClientCookieJarIsIsolated(t *testing.T) {
	cookies := make(chan string, 1)
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookies <- r.Header.Get("Cookie")
		http.SetCookie(w, &http.Cookie{Name: "daemon", Value: "injected", Path: "/"})
		w.WriteHeader(http.StatusNoContent)
	}))
	defer daemon.Close()
	root, err := url.Parse(daemon.URL)
	if err != nil {
		t.Fatal(err)
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	jar.SetCookies(root, []*http.Cookie{{Name: "session", Value: "app-secret", Path: "/"}})
	client := daemon.Client()
	client.Jar = jar
	transport := client.Transport
	cfg := config(&memoryCatalogue{})
	cfg.SyncURL, cfg.HTTPClient = daemon.URL, client
	s := server(t, cfg)
	if err := s.NotifySpaceAvailable(context.Background(), refA); err != nil {
		t.Fatal(err)
	}
	if got := <-cookies; got != "" {
		t.Fatalf("daemon received app cookies: %q", got)
	}
	if client.Jar != jar || client.Transport != transport {
		t.Fatal("constructor changed the app client's jar or transport")
	}
	if got := jar.Cookies(root); len(got) != 1 || got[0].Name != "session" || got[0].Value != "app-secret" {
		t.Fatalf("daemon response changed the app's seeded cookies: %v", got)
	}
}

func TestRegistrationConflictsReturnErrors(t *testing.T) {
	for _, routes := range []struct {
		name     string
		register func(*appserver.Server, *http.ServeMux) error
		patterns []string
	}{
		{"public", (*appserver.Server).RegisterPublic, []string{"POST " + writePath, "POST " + deletedPath}},
		{"private", (*appserver.Server).RegisterPrivate, []string{"GET " + cataloguePath, "POST " + authorizationPath}},
	} {
		t.Run(routes.name, func(t *testing.T) {
			s := server(t, config(&memoryCatalogue{}))
			for _, pattern := range routes.patterns {
				t.Run(pattern, func(t *testing.T) {
					mux := http.NewServeMux()
					mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) {
						w.WriteHeader(http.StatusTeapot)
					})
					if err := routes.register(s, mux); err == nil {
						t.Fatal("conflicting registration succeeded")
					}
					method, path, _ := strings.Cut(pattern, " ")
					if got := request(mux, method, path, nil, "").Code; got != http.StatusTeapot {
						t.Fatalf("registration replaced the existing handler: %d", got)
					}
				})
			}
			t.Run("repeated", func(t *testing.T) {
				mux := http.NewServeMux()
				if err := routes.register(s, mux); err != nil {
					t.Fatal(err)
				}
				if err := routes.register(s, mux); err == nil {
					t.Fatal("repeated registration succeeded")
				}
			})
		})
	}
}

func TestRegistrationAllowsFallbackAndSharedMux(t *testing.T) {
	s := server(t, config(&memoryCatalogue{}))
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})
	if err := s.RegisterPublic(mux); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterPrivate(mux); err != nil {
		t.Fatal(err)
	}
	if got := request(mux, http.MethodGet, cataloguePath, nil, "").Code; got != http.StatusOK {
		t.Fatalf("catalogue did not override fallback: %d", got)
	}
	if got := request(mux, http.MethodGet, "/other", nil, "").Code; got != http.StatusTeapot {
		t.Fatalf("fallback handler changed: %d", got)
	}
}

func request(h http.Handler, method, target string, body []byte, authorization string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if authorization != "" {
		r.Header.Set("Authorization", authorization)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestConstructorValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*appserver.Config)
	}{
		{"backend", func(c *appserver.Config) { c.Backend = nil }},
		{"empty-secret", func(c *appserver.Config) { c.BrokerSecret = "" }},
		{"header-secret", func(c *appserver.Config) { c.BrokerSecret = "one\r\ntwo" }},
		{"empty-url", func(c *appserver.Config) { c.SyncURL = "" }},
		{"public-url", func(c *appserver.Config) { c.SyncURL = "https://public.example" }},
		{"url-path", func(c *appserver.Config) { c.SyncURL += "/path" }},
		{"url-query", func(c *appserver.Config) { c.SyncURL += "?query=value" }},
		{"url-user", func(c *appserver.Config) { c.SyncURL = "http://user@127.0.0.1" }},
		{"service", func(c *appserver.Config) { c.NotificationService = "https://app.example" }},
		{"empty-fragment", func(c *appserver.Config) { c.NotificationService = "did:web:app.example#" }},
		{"two-fragments", func(c *appserver.Config) { c.NotificationService = "did:web:app.example#one#two" }},
		{"fragment-whitespace", func(c *appserver.Config) { c.NotificationService = "did:web:app.example#one two" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config(&memoryCatalogue{})
			tc.edit(&cfg)
			if _, err := appserver.New(cfg); err == nil {
				t.Fatal("invalid integration accepted")
			}
		})
	}
	cfg := config(&memoryCatalogue{})
	cfg.Directory = nil
	cfg.NotificationService = "did:web:app.example"
	if _, err := appserver.New(cfg); err != nil {
		t.Fatal("optional directory or fragment rejected:", err)
	}
}

func TestRoutesStaySeparate(t *testing.T) {
	s := server(t, config(&memoryCatalogue{}))
	for _, tc := range []struct {
		handler http.Handler
		method  string
		path    string
	}{
		{public(s), http.MethodGet, cataloguePath},
		{public(s), http.MethodPost, authorizationPath},
		{private(s), http.MethodPost, writePath},
		{private(s), http.MethodPost, deletedPath},
	} {
		if got := request(tc.handler, tc.method, tc.path, nil, "").Code; got != http.StatusNotFound {
			t.Fatalf("route %s crossed listener boundary: %d", tc.path, got)
		}
	}
}

type unreadableBody struct{ t *testing.T }

func (b unreadableBody) Read([]byte) (int, error) {
	b.t.Fatal("unauthenticated provider read request body")
	return 0, io.EOF
}

func TestAuthorizationAuthenticatesBeforeReadingBody(t *testing.T) {
	cfg := config(&memoryCatalogue{})
	cfg.Backend.(*memoryBackend).authorize = func(context.Context, appserver.AuthorizationRequest, func(appserver.Authorization) error) error {
		t.Fatal("unauthenticated request reached policy")
		return nil
	}
	for _, headers := range [][]string{nil, {"Bearer wrong"}, {"Bearer " + broker, "Bearer " + broker}, {"Bearer  " + broker}} {
		r := httptest.NewRequest(http.MethodPost, authorizationPath+"?invalid=query", unreadableBody{t})
		for _, value := range headers {
			r.Header.Add("Authorization", value)
		}
		w := httptest.NewRecorder()
		private(server(t, cfg)).ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unauthenticated provider returned %d", w.Code)
		}
	}
}

func TestCatalogueFailuresAreSanitized(t *testing.T) {
	c := &memoryCatalogue{listError: errors.New("private proof value")}
	w := request(private(server(t, config(c))), http.MethodGet, cataloguePath, nil, "")
	if w.Code != 500 || strings.Contains(w.Body.String(), "private proof value") {
		t.Fatal("catalogue leaked app failure")
	}
}
