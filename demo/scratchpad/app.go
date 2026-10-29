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
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/appclient"
	"github.com/bluesky-social/space-sync/localnet"
)

const noteKey = "self"
const maxNoteBytes = 64 << 10

// Config contains the scratchpad's deployment and published schema identities.
type Config struct {
	Listen, PDSURL, PublicURL, OAuthClientMode    string
	SyncURL, SyncAppURL, BrokerTokenFile, DataDir string
	SpaceType, Collection                         string
}

type ManagedSpace struct {
	Space, Owner, Handle string
}

type Note struct {
	Space, DID, Collection, Rkey, CID string
	BlobCID, MIMEType, UpdatedAt      string
	Size                              int64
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
	Cursor, Covered uint64
	Connected       bool
	CaughtUp        bool
	Error           string
	SourceError     string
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
	client       *http.Client
	syncClient   *http.Client
	spaceClient  *spaces.Client
	brokerSecret string
	appClient    *appclient.Client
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
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(*value, "#") {
			return fmt.Errorf("%s must be an HTTPS root URL without credentials, query, or fragment", name)
		}
		u.Path = ""
		u.Host = strings.ToLower(u.Host)
		*value = u.String()
	}
	root, err := localnet.LocalRootURL(cfg.SyncURL)
	if err != nil {
		return fmt.Errorf("invalid private space-sync URL: %w", err)
	}
	cfg.SyncURL = strings.TrimSuffix(root.String(), "/")
	for _, id := range []string{cfg.SpaceType, cfg.Collection} {
		if _, err := syntax.ParseNSID(id); err != nil {
			return fmt.Errorf("invalid schema identifier: %w", err)
		}
	}
	if cfg.SpaceType == cfg.Collection {
		return errors.New("space type and note collection must have different identifiers")
	}
	if cfg.Listen == "" || cfg.DataDir == "" || cfg.BrokerTokenFile == "" {
		return errors.New("listen address, data directory, and broker token file are required")
	}
	appURL, err := localnet.LocalRootURL(cfg.SyncAppURL)
	if err != nil {
		return fmt.Errorf("invalid private space-sync app URL: %w", err)
	}
	cfg.SyncAppURL = strings.TrimSuffix(appURL.String(), "/")
	return nil
}

func newScratchpadApp(ctx context.Context, cfg Config) (*App, error) {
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
	fail := func(err error) (*App, error) { _ = store.Close(); return nil, err }
	if err := store.bindConfig(ctx, cfg); err != nil {
		return fail(err)
	}
	if err := initAuthStore(ctx, store); err != nil {
		return fail(err)
	}
	directory := identity.DefaultDirectory()
	oauthApp, err := newOAuth(ctx, cfg, store, directory)
	if err != nil {
		return fail(err)
	}
	client := &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	app := &App{cfg: cfg, store: store, oauth: oauthApp, dir: directory, client: client, brokerSecret: strings.TrimSpace(string(secret))}
	app.syncClient = localnet.HTTPClient(12 * time.Second)
	app.spaceClient = spaces.NewClient(spaces.ClientOptions{Directory: directory, HTTPClient: client})
	app.appClient, err = app.newAppClient()
	if err != nil {
		return fail(err)
	}
	return app, nil
}

func (a *App) Handler() (http.Handler, error) {
	mux := http.NewServeMux()
	a.registerAuth(mux)
	a.registerWeb(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webHeaders(w)
		w.Header().Set("Referrer-Policy", "strict-origin")
		mux.ServeHTTP(w, r)
	}), nil
}
