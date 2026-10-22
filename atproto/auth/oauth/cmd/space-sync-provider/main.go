// space-sync-provider is a runnable host-app OAuth/provider example. Its grants
// and browser sessions are in memory; restarting it requires users to log in.
// Serve a public deployment behind an HTTPS reverse proxy. Only the OAuth and
// getAuthorization endpoints are implemented here, not an app's catalogue or
// notification relay.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/gorilla/sessions"
)

type stringFlags []string

func (s *stringFlags) String() string     { return strings.Join(*s, ",") }
func (s *stringFlags) Set(v string) error { *s = append(*s, v); return nil }

func main() {
	if err := run(); err != nil {
		slog.Error("provider stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	var spaces, brokerFiles stringFlags
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address (use an HTTPS reverse proxy for public deployments)")
	publicURL := flag.String("public-url", "", "external HTTPS root URL; omit for loopback public-client development")
	keyFile := flag.String("client-key-file", "", "P-256 multibase private key file for confidential OAuth")
	keyID := flag.String("client-key-id", "primary", "published JWKS key ID")
	flag.Var(&spaces, "space", "managed space reference; repeat for each allowed space")
	flag.Var(&brokerFiles, "broker-token-file", "broker secret file; repeat to allow old/new secrets during rotation")
	flag.Parse()
	if len(spaces) == 0 || len(brokerFiles) == 0 {
		return errors.New("at least one --space and --broker-token-file is required")
	}
	root := strings.TrimRight(*publicURL, "/")
	if root == "" {
		host, _, err := net.SplitHostPort(*listen)
		if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
			return errors.New("localhost development requires a literal loopback --listen address")
		}
		root = "http://" + *listen
	} else {
		u, err := url.Parse(root)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
			return errors.New("--public-url must be an HTTPS root URL")
		}
	}
	allowed := make(map[string]bool)
	scopes := []string{"atproto"}
	types := make(map[string]bool)
	for _, raw := range spaces {
		space, err := syntax.ParseSpaceRef(raw)
		if err != nil {
			return fmt.Errorf("invalid --space: %w", err)
		}
		allowed[space.String()] = true
		if !types[space.SpaceType().String()] {
			types[space.SpaceType().String()] = true
			scopes = append(scopes, "space:"+space.SpaceType().String()+"?authority=*&action=read")
		}
	}
	var config oauth.ClientConfig
	if *publicURL == "" {
		config = oauth.NewLocalhostConfig(root+"/oauth/callback", scopes)
	} else {
		config = oauth.NewPublicConfig(root+"/oauth/client-metadata.json", root+"/oauth/callback", scopes)
	}
	if *keyFile != "" {
		if *publicURL == "" {
			return errors.New("confidential OAuth requires --public-url")
		}
		raw, err := os.ReadFile(*keyFile)
		if err != nil {
			return errors.New("cannot read --client-key-file")
		}
		key, err := atcrypto.ParsePrivateMultibase(strings.TrimSpace(string(raw)))
		if err != nil {
			return errors.New("invalid --client-key-file")
		}
		if err := config.SetClientSecret(key, *keyID); err != nil {
			return err
		}
	}
	var brokers [][32]byte
	for _, path := range brokerFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			return errors.New("cannot read --broker-token-file")
		}
		secret := strings.TrimSpace(string(raw))
		if secret == "" {
			return errors.New("empty --broker-token-file")
		}
		brokers = append(brokers, sha256.Sum256([]byte(secret)))
	}
	store := &flowStore{MemStore: oauth.NewMemStore()}
	cookieKey := make([]byte, 32)
	if _, err := rand.Read(cookieKey); err != nil {
		return err
	}
	cookieStore := sessions.NewCookieStore(cookieKey)
	cookieStore.Options = &sessions.Options{Path: "/", HttpOnly: true, Secure: *publicURL != "", SameSite: http.SameSiteLaxMode, MaxAge: 86400}
	s := &server{OAuth: oauth.NewClientApp(&config, store), Cookies: cookieStore, Brokers: brokers, Allowed: allowed, Grants: make(map[string]grant), Root: root}
	store.onSessionSave = s.sessionSaved
	httpServer := &http.Server{Addr: *listen, Handler: s.routes(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10}
	slog.Info("starting OAuth reference provider", "listen", *listen, "confidential", config.IsConfidential())
	return httpServer.ListenAndServe()
}

func randomID() string {
	var b [24]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("secure random source unavailable")
	}
	return base64.RawURLEncoding.EncodeToString(b[:])
}

type flowStateKey struct{}
type flowStore struct {
	*oauth.MemStore
	onSessionSave func(oauth.ClientSessionData)
}

func (s *flowStore) SaveAuthRequestInfo(ctx context.Context, info oauth.AuthRequestData) error {
	if err := s.MemStore.SaveAuthRequestInfo(ctx, info); err != nil {
		return err
	}
	if state, ok := ctx.Value(flowStateKey{}).(*string); ok {
		*state = info.State
	}
	return nil
}

func (s *flowStore) SaveSession(ctx context.Context, data oauth.ClientSessionData) error {
	if err := s.MemStore.SaveSession(ctx, data); err != nil {
		return err
	}
	if s.onSessionSave != nil {
		s.onSessionSave(data)
	}
	return nil
}
