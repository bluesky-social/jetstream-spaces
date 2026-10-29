package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/appserver"
	"github.com/bluesky-social/space-sync/internal/localnet"
)

type Config struct {
	Listen              string
	PDSURL              string
	PublicURL           string
	OAuthClientMode     string
	SyncURL             string
	BrokerTokenFile     string
	DataDir             string
	SpaceType           string
	PostCollection      string
	NotificationService string
}

type ManagedSpace struct {
	Space  string
	Owner  string
	Handle string
}

type Post struct {
	Space, DID, Collection, Rkey, Text, CreatedAt string
}

type Viewer struct {
	DID, Handle, SessionID, CSRF string
}

type Grant struct {
	DID, SessionID, GrantID string
	Version                 int64
	Scopes                  []string
}

type SyncState struct {
	Cursor    uint64
	Error     string
	Connected bool
}

var (
	ErrNoGrant     = errors.New("sign in again to restore access")
	ErrNotSignedIn = errors.New("sign in to continue")
)

type App struct {
	cfg          Config
	store        *Store
	oauth        *oauth.ClientApp
	dir          identity.Directory
	brokerSecret string
	client       *http.Client
	syncServer   *appserver.Server
	policyMu     sync.RWMutex
	syncMu       sync.RWMutex
	syncState    SyncState
}

func (cfg *Config) validate() error {
	mode, err := normalizeOAuthClientMode(cfg.OAuthClientMode)
	if err != nil {
		return err
	}
	cfg.OAuthClientMode = mode
	for name, value := range map[string]*string{"PDS URL": &cfg.PDSURL, "public app URL": &cfg.PublicURL} {
		u, err := url.Parse(*value)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.Port() != "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(*value, "#") {
			return fmt.Errorf("%s must be an HTTPS root URL without a port, credentials, query, or fragment", name)
		}
		u.Path = ""
		u.Host = strings.ToLower(u.Host)
		*value = u.String()
	}
	u, err := localnet.LocalRootURL(cfg.SyncURL)
	if err != nil {
		return fmt.Errorf("invalid private space-sync URL: %w", err)
	}
	cfg.SyncURL = strings.TrimSuffix(u.String(), "/")
	if _, err := syntax.ParseNSID(cfg.SpaceType); err != nil {
		return fmt.Errorf("invalid space type: %w", err)
	}
	if _, err := syntax.ParseNSID(cfg.PostCollection); err != nil {
		return fmt.Errorf("invalid post collection: %w", err)
	}
	if cfg.SpaceType == cfg.PostCollection {
		return errors.New("space type and post collection must have different NSIDs")
	}
	if cfg.Listen == "" || cfg.DataDir == "" || cfg.BrokerTokenFile == "" {
		return errors.New("listen address, data directory, and broker token file are required")
	}
	public, _ := url.Parse(cfg.PublicURL)
	cfg.NotificationService = "did:web:" + public.Hostname() + "#space-sync"
	return nil
}

func newDemoApp(ctx context.Context, cfg Config) (*App, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	secret, err := os.ReadFile(cfg.BrokerTokenFile)
	if err != nil || len(strings.TrimSpace(string(secret))) == 0 {
		return nil, errors.New("broker token file must contain the shared secret accepted by space-sync")
	}
	store, err := openStore(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*App, error) {
		_ = store.Close()
		return nil, err
	}
	if err := store.bindConfig(ctx, cfg); err != nil {
		return fail(err)
	}
	if err := initAuthStore(ctx, store); err != nil {
		return fail(err)
	}
	if err := initWebStore(ctx, store); err != nil {
		return fail(err)
	}
	if err := initProjection(ctx, store, cfg.SyncURL); err != nil {
		return fail(err)
	}
	dir := identity.DefaultDirectory()
	oauthApp, err := newOAuth(ctx, cfg, store, dir)
	if err != nil {
		return fail(err)
	}
	app := &App{
		cfg: cfg, store: store, oauth: oauthApp, dir: dir,
		brokerSecret: strings.TrimSpace(string(secret)),
		client:       &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }},
	}
	app.syncServer, err = app.newSyncServer()
	if err != nil {
		return fail(err)
	}
	return app, nil
}

func (a *App) Handler() (http.Handler, error) {
	mux := http.NewServeMux()
	a.registerAuth(mux)
	a.registerWeb(mux)
	if err := a.syncServer.RegisterPublic(mux); err != nil {
		return nil, err
	}
	if err := a.syncServer.RegisterPrivate(mux); err != nil {
		return nil, err
	}
	mux.HandleFunc("GET /.well-known/did.json", a.serveDID)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		// no-referrer makes ordinary form posts send Origin: null. Keep the
		// origin for CSRF checks without disclosing URL paths or query strings.
		w.Header().Set("Referrer-Policy", "strict-origin")
		w.Header().Set("Content-Security-Policy", pageCSP)
		mux.ServeHTTP(w, r)
	}), nil
}

func (a *App) serveDID(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/did+json")
	did := strings.Split(a.cfg.NotificationService, "#")[0]
	// The service identity receives notifications. It does not sign user records.
	_, _ = fmt.Fprintf(w, `{"@context":["https://www.w3.org/ns/did/v1"],"id":%q,"service":[{"id":%q,"type":"AtprotoSpaceService","serviceEndpoint":%q}]}`, did, a.cfg.NotificationService, a.cfg.PublicURL)
}
