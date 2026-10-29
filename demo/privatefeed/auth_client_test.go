package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/golang-jwt/jwt/v5"
)

func clientModeTestConfig(mode string) Config {
	return Config{
		PDSURL: "https://pds.example", PublicURL: "https://app.example",
		OAuthClientMode: mode, SpaceType: "com.example.privatefeed", PostCollection: "com.example.privatepost",
		SyncURL: "http://127.0.0.1:3002", SyncAppURL: "http://127.0.0.1:3003",
	}
}

func clientModeTestApp(t *testing.T, s *Store, mode string) *App {
	t.Helper()
	cfg := clientModeTestConfig(mode)
	dir := identity.NewMockDirectory()
	oauthApp, err := newOAuth(context.Background(), cfg, s, dir)
	if err != nil {
		t.Fatal(err)
	}
	app := &App{cfg: cfg, store: s, oauth: oauthApp, dir: dir, brokerSecret: "test-broker"}
	configureAppClient(t, app)
	return app
}

func clientModeMetadata(t *testing.T, app *App) (oauth.ClientMetadata, string) {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, app.oauth.Config.ClientID, nil)
	response := httptest.NewRecorder()
	testHandler(t, app).ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("client metadata status = %d", response.Code)
	}
	body := response.Body.String()
	var metadata oauth.ClientMetadata
	if err := json.Unmarshal([]byte(body), &metadata); err != nil {
		t.Fatal(err)
	}
	return metadata, body
}

func clientModePublicKey(t *testing.T, metadata oauth.ClientMetadata) atcrypto.PublicKey {
	t.Helper()
	if metadata.JWKS == nil || len(metadata.JWKS.Keys) != 1 {
		t.Fatalf("client metadata did not publish exactly one JWK: %+v", metadata.JWKS)
	}
	jwk := metadata.JWKS.Keys[0]
	if jwk.KeyType != "EC" || jwk.Curve != "P-256" {
		t.Fatalf("published JWK is not a P-256 key: %+v", jwk)
	}
	if jwk.KeyID == nil || *jwk.KeyID != oauthClientKeyID {
		t.Fatalf("published JWK key ID = %v, want %q", jwk.KeyID, oauthClientKeyID)
	}
	pub, err := atcrypto.ParsePublicJWK(jwk)
	if err != nil {
		t.Fatalf("published JWK is invalid: %v", err)
	}
	return pub
}

func clientModeVerifyAssertion(t *testing.T, r *http.Request, clientID, audience, target string, pub atcrypto.PublicKey, used map[string]bool) {
	t.Helper()
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	raw := r.PostForm.Get("client_assertion")
	if raw == "" {
		t.Fatalf("request to %s omitted the confidential client assertion", target)
	}
	if got := r.PostForm.Get("client_assertion_type"); got != oauth.ClientAssertionJWTBearer {
		t.Fatalf("client_assertion_type = %q", got)
	}
	claims := &jwt.RegisteredClaims{}
	token, err := jwt.ParseWithClaims(raw, claims, func(token *jwt.Token) (any, error) {
		if kid, _ := token.Header["kid"].(string); kid != oauthClientKeyID {
			return nil, fmt.Errorf("assertion key ID = %v", token.Header["kid"])
		}
		return pub, nil
	}, jwt.WithValidMethods([]string{"ES256"}), jwt.WithExpirationRequired(), jwt.WithAudience(audience))
	if err != nil || !token.Valid {
		t.Fatalf("client assertion signature or claims are invalid: %v", err)
	}
	if claims.Issuer != clientID || claims.Subject != clientID {
		t.Fatalf("client assertion issuer/subject = %q/%q, want %q", claims.Issuer, claims.Subject, clientID)
	}
	if claims.ID == "" || used[claims.ID] {
		t.Fatalf("client assertion ID is missing or reused: %q", claims.ID)
	}
	used[claims.ID] = true
	if claims.ExpiresAt == nil || claims.IssuedAt == nil ||
		claims.ExpiresAt.Sub(claims.IssuedAt.Time) > 2*time.Minute {
		t.Fatalf("client assertion lifetime is invalid")
	}
}

func clientModeRequireNoAssertion(t *testing.T, r *http.Request) {
	t.Helper()
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	if r.PostForm.Get("client_assertion") != "" || r.PostForm.Get("client_assertion_type") != "" {
		t.Fatalf("public client sent a confidential assertion to %s", r.URL)
	}
}

func TestClientIdentityUpgradeClearsLegacyConsentWithoutLosingPosts(t *testing.T) {
	s, _ := authTestStore(t)
	data := authTestData(t)
	_, cookie, _ := authTestConsent(t, s, data)
	if _, err := s.DB.Exec(`UPDATE settings SET value=? WHERE key=?`, "https://app.example/oauth-client-metadata.json", oauthClientIDSetting); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec(`INSERT INTO posts(space,did,collection,rkey,text,created_at) VALUES('saved-space',?,'com.example.privatepost','saved-post','keep this post','2026-10-23T00:00:00Z')`, data.AccountDID.String()); err != nil {
		t.Fatal(err)
	}
	app := clientModeTestApp(t, s, "public")
	request := httptest.NewRequest(http.MethodGet, "https://app.example/", nil)
	request.AddCookie(&http.Cookie{Name: sessionCookieName, Value: cookie})
	if viewer, err := app.currentViewer(request); err != nil || viewer != nil {
		t.Fatalf("legacy browser sign-in survived the client identity change: viewer=%v error=%v", viewer != nil, err)
	}
	if _, err := s.CurrentGrant(t.Context(), data.AccountDID.String()); err != ErrNoGrant {
		t.Fatalf("legacy consent survived the client identity change: %v", err)
	}
	var text string
	if err := s.DB.QueryRow(`SELECT text FROM posts WHERE rkey='saved-post'`).Scan(&text); err != nil || text != "keep this post" {
		t.Fatalf("client identity migration changed the saved post: %q %v", text, err)
	}
	grant, _, _ := authTestConsent(t, s, data)
	clientModeTestApp(t, s, "public")
	if current, err := s.CurrentGrant(t.Context(), data.AccountDID.String()); err != nil || current.GrantID != grant.GrantID || current.Version != grant.Version || current.SessionID != grant.SessionID {
		t.Fatalf("unchanged client identity did not preserve new consent: %v", err)
	}
}

func TestClientModeAuthorizationSurvivesCachedMetadata(t *testing.T) {
	first, _ := authTestStore(t)
	replacement, _ := authTestStore(t)
	cache := make(map[string]oauth.ClientMetadata)
	usedAssertions := make(map[string]bool)
	for _, deployment := range []struct {
		store *Store
		mode  string
	}{
		{first, "public"},
		{first, "confidential"},
		{first, "public"},
		{replacement, "confidential"},
		{replacement, "confidential"},
	} {
		app := clientModeTestApp(t, deployment.store, deployment.mode)
		app.oauth.Client.Transport = authTestTransport(func(r *http.Request) (*http.Response, error) {
			if err := r.ParseForm(); err != nil {
				t.Fatal(err)
			}
			clientID := r.PostForm.Get("client_id")
			metadata, cached := cache[clientID]
			if !cached {
				request := httptest.NewRequest(http.MethodGet, clientID, nil)
				response := httptest.NewRecorder()
				testHandler(t, app).ServeHTTP(response, request)
				if response.Code != http.StatusOK {
					t.Fatalf("authorization server could not fetch client metadata: %d", response.Code)
				}
				if err := json.Unmarshal(response.Body.Bytes(), &metadata); err != nil {
					t.Fatal(err)
				}
				cache[clientID] = metadata
			}
			if metadata.ClientID != clientID {
				t.Fatal("client metadata did not match the requested client identity")
			}
			if metadata.TokenEndpointAuthMethod == "private_key_jwt" {
				clientModeVerifyAssertion(t, r, clientID, "https://auth.example", "https://auth.example/par", clientModePublicKey(t, metadata), usedAssertions)
			} else if r.PostForm.Get("client_assertion") != "" {
				response := authTestResponse(`{"error":"invalid_request"}`)
				response.StatusCode = http.StatusBadRequest
				return response, nil
			}
			return authTestResponse(`{"request_uri":"urn:test:cached-metadata","expires_in":600}`), nil
		})
		info, err := app.oauth.SendAuthRequest(t.Context(), &oauth.AuthServerMetadata{
			Issuer: "https://auth.example", PushedAuthorizationRequestEndpoint: "https://auth.example/par",
		}, app.oauth.Config.Scopes, "")
		if err != nil {
			t.Fatalf("%s client failed with previously cached metadata: %v", deployment.mode, err)
		}
		if info.RequestURI != "urn:test:cached-metadata" {
			t.Fatal("authorization server did not accept the request")
		}
	}
}

func TestClientModePublicClientPublishesNoKey(t *testing.T) {
	s, _ := authTestStore(t)
	app := clientModeTestApp(t, s, "public")
	if app.oauth.Config.IsConfidential() {
		t.Fatal("explicit public mode produced a confidential client")
	}
	metadata, body := clientModeMetadata(t, app)
	if metadata.TokenEndpointAuthMethod != "none" || metadata.TokenEndpointAuthSigningAlg != nil {
		t.Fatalf("public client metadata = %+v", metadata)
	}
	if metadata.JWKS != nil || strings.Contains(body, `"jwks"`) {
		t.Fatalf("public client metadata published keys: %s", body)
	}
	var saved int
	if err := s.DB.QueryRow(`SELECT COUNT(*) FROM settings WHERE key=?`, oauthClientKeySetting).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if saved != 0 {
		t.Fatal("public client created a confidential signing key")
	}
}

func TestClientModeConfidentialKeyPersistsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	s, path := authTestStore(t)
	first := clientModeTestApp(t, s, "confidential")
	metadata, body := clientModeMetadata(t, first)
	if metadata.TokenEndpointAuthMethod != "private_key_jwt" || metadata.TokenEndpointAuthSigningAlg == nil ||
		*metadata.TokenEndpointAuthSigningAlg != "ES256" {
		t.Fatalf("confidential client metadata = %+v", metadata)
	}
	firstKey := clientModePublicKey(t, metadata)
	var saved string
	if err := s.DB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=?`, oauthClientKeySetting).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if saved == "" || strings.Contains(body, saved) || strings.Contains(body, `"d"`) {
		t.Fatal("client metadata exposed private signing key material")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := initAuthStore(ctx, reopened); err != nil {
		t.Fatal(err)
	}
	second := clientModeTestApp(t, reopened, "confidential")
	secondMetadata, _ := clientModeMetadata(t, second)
	secondKey := clientModePublicKey(t, secondMetadata)
	if !firstKey.Equal(secondKey) {
		t.Fatal("confidential signing key changed across restart")
	}
	if err := reopened.DB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=?`, oauthClientKeySetting).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if saved == "" {
		t.Fatal("saved confidential signing key disappeared")
	}
}

func TestClientModeSwitchInvalidatesAuthAndPreservesData(t *testing.T) {
	ctx := context.Background()
	s, path := authTestStore(t)
	if err := initWebStore(ctx, s); err != nil {
		t.Fatal(err)
	}
	confidential := clientModeTestApp(t, s, "confidential")
	confidentialMetadata, _ := clientModeMetadata(t, confidential)
	keyBefore := clientModePublicKey(t, confidentialMetadata)
	sd := authTestData(t)
	authTestConsent(t, s, sd)
	pending := authTestData(t)
	browser := authTestToken(t)
	pendingInfo := oauth.AuthRequestData{
		State: pending.SessionID, AuthServerURL: pending.AuthServerURL,
		AuthServerTokenEndpoint: pending.AuthServerTokenEndpoint, AuthServerRevocationEndpoint: pending.AuthServerRevocationEndpoint,
		DPoPPrivateKeyMultibase: pending.DPoPPrivateKeyMultibase, PKCEVerifier: authTestToken(t), Scopes: pending.Scopes,
	}
	pendingCtx := context.WithValue(ctx, authBrowserKey, authTokenHash(browser))
	if err := s.SaveAuthRequestInfo(pendingCtx, pendingInfo); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`INSERT INTO spaces(space,owner,handle,created_at) VALUES('space-one','did:plc:owner','owner.example','2026-01-01T00:00:00Z')`,
		`INSERT INTO posts(space,did,collection,rkey,text,created_at) VALUES('space-one','did:plc:author','com.example.privatepost','one','saved post','2026-01-01T00:00:00Z')`,
		`INSERT INTO author_state(did,active,deleted) VALUES('did:plc:author',1,0)`,
		`INSERT INTO checkpoint(id,source,cursor) VALUES(1,'https://sync.example',42)`,
		`INSERT INTO reader_denials(space,did) VALUES('space-one','did:plc:reader')`,
	} {
		if _, err := s.DB.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"oauth_requests", "oauth_browsers", "oauth_grants"} {
		var count int
		if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			t.Fatalf("%s has no rows to invalidate", table)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := initAuthStore(ctx, reopened); err != nil {
		t.Fatal(err)
	}
	if err := initWebStore(ctx, reopened); err != nil {
		t.Fatal(err)
	}
	public := clientModeTestApp(t, reopened, "public")
	if public.oauth.Config.IsConfidential() {
		t.Fatal("mode switch did not produce a public client")
	}
	for _, table := range []string{"oauth_requests", "oauth_browsers", "oauth_grants"} {
		var count int
		if err := reopened.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatalf("%s kept %d rows across a mode switch", table, count)
		}
	}
	for _, check := range []struct {
		query string
		args  []any
		want  int
	}{
		{`SELECT COUNT(*) FROM spaces WHERE space='space-one'`, nil, 1},
		{`SELECT COUNT(*) FROM posts WHERE rkey='one' AND text='saved post'`, nil, 1},
		{`SELECT COUNT(*) FROM author_state WHERE did='did:plc:author'`, nil, 1},
		{`SELECT COUNT(*) FROM reader_denials WHERE did='did:plc:reader'`, nil, 1},
		{`SELECT COUNT(*) FROM checkpoint WHERE id=1 AND cursor=42`, nil, 1},
		{`SELECT COUNT(*) FROM settings WHERE key=? AND value='public'`, []any{oauthClientModeSetting}, 1},
		{`SELECT COUNT(*) FROM settings WHERE key=?`, []any{oauthClientKeySetting}, 1},
	} {
		var count int
		if err := reopened.DB.QueryRowContext(ctx, check.query, check.args...).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != check.want {
			t.Fatalf("query %q = %d, want %d", check.query, count, check.want)
		}
	}
	back := clientModeTestApp(t, reopened, "confidential")
	backMetadata, _ := clientModeMetadata(t, back)
	keyAfter := clientModePublicKey(t, backMetadata)
	if !keyBefore.Equal(keyAfter) {
		t.Fatal("mode switch regenerated the saved confidential signing key")
	}
}

func TestClientModeRejectsInvalidSavedKey(t *testing.T) {
	ctx := context.Background()
	t.Run("invalid key", func(t *testing.T) {
		s, _ := authTestStore(t)
		if _, err := s.DB.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES(?,?)`, oauthClientKeySetting, "znotakey"); err != nil {
			t.Fatal(err)
		}
		_, err := newOAuth(ctx, clientModeTestConfig("confidential"), s, identity.NewMockDirectory())
		if err == nil {
			t.Fatalf("invalid saved key did not fail startup: %v", err)
		}
		var saved string
		if err := s.DB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=?`, oauthClientKeySetting).Scan(&saved); err != nil {
			t.Fatal(err)
		}
		if saved != "znotakey" {
			t.Fatal("invalid saved key was replaced")
		}
		var mode int
		if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings WHERE key=?`, oauthClientModeSetting).Scan(&mode); err != nil {
			t.Fatal(err)
		}
		if mode != 0 {
			t.Fatal("failed startup saved a mode")
		}
	})
	t.Run("invalid key while public", func(t *testing.T) {
		s, _ := authTestStore(t)
		if _, err := s.DB.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES(?,?)`, oauthClientKeySetting, "znotakey"); err != nil {
			t.Fatal(err)
		}
		if _, err := newOAuth(ctx, clientModeTestConfig("public"), s, identity.NewMockDirectory()); err == nil {
			t.Fatal("public startup accepted an invalid saved signing key")
		}
	})
	t.Run("missing confidential key", func(t *testing.T) {
		s, _ := authTestStore(t)
		if _, err := s.DB.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES(?,?)`, oauthClientModeSetting, "confidential"); err != nil {
			t.Fatal(err)
		}
		_, err := newOAuth(ctx, clientModeTestConfig("confidential"), s, identity.NewMockDirectory())
		if err == nil {
			t.Fatalf("missing saved confidential key did not fail startup: %v", err)
		}
		var saved int
		if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings WHERE key=?`, oauthClientKeySetting).Scan(&saved); err != nil {
			t.Fatal(err)
		}
		if saved != 0 {
			t.Fatal("failed startup generated a replacement key")
		}
	})
}

func TestClientModeRejectsUnsupportedMode(t *testing.T) {
	ctx := context.Background()
	s, _ := authTestStore(t)
	_, err := newOAuth(ctx, clientModeTestConfig("private"), s, identity.NewMockDirectory())
	if err == nil {
		t.Fatalf("unsupported mode was accepted: %v", err)
	}
	var saved int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings`).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if saved != 0 {
		t.Fatal("rejected mode changed saved settings")
	}
}

func TestConfigRequiresSeparatePrivateAppConnection(t *testing.T) {
	for _, tc := range []struct {
		url   string
		valid bool
	}{
		{url: "http://127.0.0.1:3005", valid: true},
		{url: "http://10.20.30.40:3005", valid: true},
		{url: "", valid: false},
		{url: "http://8.8.8.8:3005", valid: false},
		{url: "http://127.0.0.1:3005/app", valid: false},
		{url: "http://user:secret@127.0.0.1:3005", valid: false},
	} {
		t.Run(tc.url, func(t *testing.T) {
			cfg := clientModeTestConfig("public")
			cfg.Listen = "127.0.0.1:3000"
			cfg.DataDir = t.TempDir()
			cfg.BrokerTokenFile = "test-token"
			cfg.SyncAppURL = tc.url
			if err := cfg.validate(); (err == nil) != tc.valid {
				t.Fatalf("app URL %q validation: %v", tc.url, err)
			}
		})
	}
}
