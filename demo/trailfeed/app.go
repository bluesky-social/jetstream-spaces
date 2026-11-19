package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/spaces"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/appclient"
)

const (
	maxRouteBytes       = 2 << 20
	maxTitleRunes       = 120
	maxDescriptionRunes = 500
	maxMapPoints        = 1200
	maxTrackPoints      = 500_000
)

// Config contains the trail feed's deployment settings and published schema
// identities. Every user owns one private activity space keyed by "self".
type Config struct {
	Listen             string
	PDSURL             string
	PublicURL          string
	OAuthClientMode    string
	SyncURL            string
	BrokerTokenFile    string
	DataDir            string
	SpaceType          string
	ActivityCollection string
	CheerCollection    string
}

type ManagedSpace struct {
	Space  string
	Owner  string
	Handle string
}

// Activity is the local projection of one protected activity record. Route
// bytes are not stored here; RouteBlobCID addresses the protected blob that
// the app downloads on demand for the map view.
type Activity struct {
	Space, DID, Collection, Rkey string
	Title, Sport, Description    string
	StartedAt                    string
	DurationSeconds              int64
	DistanceMeters               float64
	ElevationGainMeters          float64
	RouteFormat, RouteMIMEType   string
	RouteSize                    int64
	RouteBlobCID                 string
	RouteRecordCID               string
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
	client       *http.Client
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
	for _, endpoint := range []struct {
		name  string
		value *string
	}{{"PDS URL", &cfg.PDSURL}, {"public app URL", &cfg.PublicURL}} {
		name, value := endpoint.name, endpoint.value
		u, err := url.Parse(*value)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.Port() != "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(*value, "#") {
			return fmt.Errorf("%s must be an HTTPS root URL without a port, credentials, query, or fragment", name)
		}
		u.Path = ""
		u.Host = strings.ToLower(u.Host)
		*value = u.String()
	}
	syncURL, err := parseRootURL(cfg.SyncURL)
	if err != nil {
		return fmt.Errorf("invalid private jetstream-spaces URL: %w", err)
	}
	cfg.SyncURL = syncURL.String()
	for _, id := range []string{cfg.SpaceType, cfg.ActivityCollection, cfg.CheerCollection} {
		if _, err := syntax.ParseNSID(id); err != nil {
			return fmt.Errorf("invalid schema identifier: %w", err)
		}
	}
	if cfg.SpaceType == cfg.ActivityCollection || cfg.SpaceType == cfg.CheerCollection || cfg.ActivityCollection == cfg.CheerCollection {
		return errors.New("space type, activity collection, and cheer collection must have different NSIDs")
	}
	if cfg.Listen == "" || cfg.DataDir == "" || cfg.BrokerTokenFile == "" {
		return errors.New("listen address, data directory, and broker token file are required")
	}
	return nil
}

func parseRootURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") || (u.Path != "" && u.Path != "/") || (u.RawPath != "" && u.RawPath != "/") {
		return nil, errors.New("expected an absolute root http or https URL without credentials, path, query, or fragment")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, errors.New("port must be numeric and between 1 and 65535")
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return nil, errors.New("URL port must not be empty")
	}
	u.Path = ""
	u.RawPath = ""
	return u, nil
}

func newTrailfeedApp(ctx context.Context, cfg Config) (*App, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	secret, err := os.ReadFile(cfg.BrokerTokenFile)
	if err != nil || len(strings.TrimSpace(string(secret))) == 0 {
		return nil, errors.New("broker token file must contain the shared secret accepted by jetstream-spaces")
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
	client := &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	app := &App{
		cfg: cfg, store: store, oauth: oauthApp, dir: dir,
		brokerSecret: strings.TrimSpace(string(secret)), client: client,
		spaceClient: spaces.NewClient(spaces.ClientOptions{Directory: dir, HTTPClient: client}),
	}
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
