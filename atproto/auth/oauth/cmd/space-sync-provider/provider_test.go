package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/auth/oauth"
	"github.com/bluesky-social/space-sync/api/spacesync"
)

const providerSpace = "at://did:plc:authority/space/com.example.board/default"

func providerFixture(t *testing.T, handler http.HandlerFunc) (*server, *oauth.MemStore, oauth.ClientSessionData) {
	t.Helper()
	pds := httptest.NewServer(handler)
	t.Cleanup(pds.Close)
	store := oauth.NewMemStore()
	config := oauth.NewPublicConfig("https://app.example/client.json", "https://app.example/callback", []string{"atproto", "space:com.example.board?authority=*&action=read"})
	app := oauth.NewClientApp(&config, store)
	app.Client = pds.Client()
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	data := oauth.ClientSessionData{AccountDID: "did:plc:user", SessionID: "initial", HostURL: pds.URL, AuthServerURL: pds.URL, AuthServerTokenEndpoint: pds.URL + "/token", AccessToken: "access", RefreshToken: "refresh", Scopes: append([]string(nil), config.Scopes...), DPoPPrivateKeyMultibase: key.Multibase()}
	if err := store.SaveSession(context.Background(), data); err != nil {
		t.Fatal(err)
	}
	return &server{OAuth: app, Brokers: [][32]byte{sha256.Sum256([]byte("broker-secret")), sha256.Sum256([]byte("rotating-secret"))}, Allowed: map[string]bool{providerSpace: true}, Grants: make(map[string]grant)}, store, data
}

func providerCall(s *server, broker, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/xrpc/network.bsky.spacesync.getAuthorization", strings.NewReader(body))
	if broker != "" {
		r.Header.Set("Authorization", "Bearer "+broker)
	}
	w := httptest.NewRecorder()
	s.routes().ServeHTTP(w, r)
	return w
}
func providerError(t *testing.T, response *httptest.ResponseRecorder, status int, name string) {
	t.Helper()
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != status || body.Error != name {
		t.Fatalf("got %d %q, want %d %q", response.Code, body.Error, status, name)
	}
	if response.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("authorization response can be cached")
	}
}

func TestProviderBrokerManagedSpaceAndScopeBoundaries(t *testing.T) {
	var upstream atomic.Int32
	s, store, data := providerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		upstream.Add(1)
		writeJSON(w, 200, map[string]string{"token": "delegation"})
	})
	input := `{"space":"` + providerSpace + `"}`
	for _, secret := range []string{"", "wrong"} {
		providerError(t, providerCall(s, secret, input), 401, "AuthenticationRequired")
	}
	providerError(t, providerCall(s, "broker-secret", `{"space":"at://did:plc:authority/space/com.example.board/unmanaged"}`), 400, "SpaceNotManaged")
	providerError(t, providerCall(s, "broker-secret", input), 400, "NoEligibleGrant")
	data.Scopes = []string{"atproto", "space:com.example.board?authority=*&action=read_self"}
	store.SaveSession(context.Background(), data)
	id := s.addGrant(data)
	providerError(t, providerCall(s, "broker-secret", input), 400, "InsufficientScope")
	providerError(t, providerCall(s, "broker-secret", `{"space":"`+providerSpace+`","excludeGrantIds":["`+id+`"]}`), 400, "NoEligibleGrant")
	providerError(t, providerCall(s, "broker-secret", `{"space":"`+providerSpace+`","pds":"https://attacker.example"}`), 400, "InvalidRequest")
	if upstream.Load() != 0 {
		t.Fatal("authorization boundary contacted a PDS")
	}
}

func TestProviderPublicAndFreshConfidentialAttestations(t *testing.T) {
	s, _, data := providerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]string{"token": "delegation"})
	})
	id := s.addGrant(data)
	input := `{"space":"` + providerSpace + `"}`
	read := func(secret string) spacesync.SpacesyncGetAuthorization_Output {
		t.Helper()
		resp := providerCall(s, secret, input)
		if resp.Code != 200 {
			t.Fatalf("provider failed: %s", resp.Body.String())
		}
		var result spacesync.SpacesyncGetAuthorization_Output
		if err := json.Unmarshal(resp.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if result.GrantId != id || result.Space != providerSpace || result.DelegationToken != "delegation" {
			t.Fatal("wrong grant or space")
		}
		return result
	}
	if result := read("broker-secret"); result.ClientAttestation != nil {
		t.Fatal("public client returned attestation")
	}
	key, err := atcrypto.GeneratePrivateKeyP256()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.OAuth.Config.SetClientSecret(key, "current"); err != nil {
		t.Fatal(err)
	}
	first, second := read("broker-secret"), read("rotating-secret")
	if first.ClientAttestation == nil || second.ClientAttestation == nil || *first.ClientAttestation == *second.ClientAttestation {
		t.Fatal("confidential provider reused or omitted attestation")
	}
}

func TestProviderReconsentFencesInFlightDelegation(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	s, store, data := providerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		writeJSON(w, 200, map[string]string{"token": "must-not-leak"})
	})
	s.addGrant(data)
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- providerCall(s, "broker-secret", `{"space":"`+providerSpace+`"}`) }()
	<-started
	data.SessionID = "new-consent"
	if err := store.SaveSession(context.Background(), data); err != nil {
		t.Fatal(err)
	}
	s.addGrant(data)
	close(release)
	response := <-result
	providerError(t, response, 400, "NoEligibleGrant")
	if strings.Contains(response.Body.String(), "must-not-leak") {
		t.Fatal("superseded consent leaked delegation")
	}
	if response := providerCall(s, "broker-secret", `{"space":"`+providerSpace+`"}`); response.Code != 200 {
		t.Fatal("new consent cannot authorize")
	}
}

func TestProviderRefreshedScopeCannotAuthorizeWithOldConsent(t *testing.T) {
	s, _, data := providerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			writeJSON(w, 200, map[string]string{"access_token": "narrowed", "refresh_token": "rotated", "scope": "atproto space:com.example.board?authority=*&action=read_self"})
			return
		}
		if r.Header.Get("Authorization") == "DPoP access" {
			w.Header().Set("WWW-Authenticate", `DPoP error="invalid_token"`)
			w.WriteHeader(401)
			return
		}
		writeJSON(w, 200, map[string]string{"token": "must-not-leak"})
	})
	s.addGrant(data)
	response := providerCall(s, "broker-secret", `{"space":"`+providerSpace+`"}`)
	providerError(t, response, 400, "InsufficientScope")
	if strings.Contains(response.Body.String(), "must-not-leak") {
		t.Fatal("reduced scope leaked delegation")
	}
}

func TestProviderRevocationEndsGrantButTemporaryFailurePreservesIt(t *testing.T) {
	for _, revoked := range []bool{false, true} {
		name := "temporary"
		if revoked {
			name = "revoked"
		}
		t.Run(name, func(t *testing.T) {
			s, _, data := providerFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/token" {
					if revoked {
						writeJSON(w, 400, map[string]string{"error": "invalid_grant", "error_description": "private-refresh-token"})
					} else {
						writeJSON(w, 503, map[string]string{"error": "server_error"})
					}
					return
				}
				w.Header().Set("WWW-Authenticate", `DPoP error="invalid_token"`)
				w.WriteHeader(401)
			})
			id := s.addGrant(data)
			response := providerCall(s, "broker-secret", `{"space":"`+providerSpace+`"}`)
			if revoked {
				providerError(t, response, 400, "NoEligibleGrant")
			} else {
				providerError(t, response, 503, "UpstreamUnavailable")
			}
			s.mu.RLock()
			_, retained := s.Grants[id]
			s.mu.RUnlock()
			if retained == revoked {
				t.Fatal("temporary failure and grant revocation were treated alike")
			}
			if strings.Contains(response.Body.String(), "private-refresh-token") {
				t.Fatal("upstream secret escaped provider")
			}
		})
	}
}
